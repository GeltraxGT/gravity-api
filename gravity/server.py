"""Asyncio TCP server for the Gravity API.

Wire protocol: newline-delimited JSON over TCP, UTF-8.

Client -> server::

    {"type":"declare","intent_id":str,"topic":str,"max_rate_per_min":float,
     "min_change_pct":float,"max_staleness_s":float,"priority":float}
    {"type":"withdraw","intent_id":str}
    {"type":"ping"}

Server -> client::

    {"type":"declared","intent_id":str}
    {"type":"update","intent_id":str,"topic":str,"value":number,
     "ts":float,"reason":"initial"|"change"|"staleness"|"budget"}
    {"type":"pong"}
    {"type":"error","message":str}

The server keeps an in-memory store of the latest value per topic, fed
through :meth:`GravityServer.publish`.  Each connection owns its intents
and its own :class:`~gravity.scheduler.Scheduler`, so intent ids only
need to be unique per connection.  A tick loop re-evaluates every intent
against the latest stored value (this is what lets staleness deadlines
and reopened rate budgets fire without new data); ``publish`` also wakes
the loop immediately so fresh data is not delayed until the next tick.

Honest limits (v1): single process, numeric topics only, no auth, no TLS.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from typing import Any, Dict, Optional, Set

from .intent import Intent
from .scheduler import Scheduler

__all__ = ["GravityServer"]

_MAX_LINE = 1_048_576  # 1 MiB per message; intents are tiny.


class _Connection:
    """Per-connection state: its intents, scheduler and write lock."""

    __slots__ = ("reader", "writer", "scheduler", "intents", "lock", "task")

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.task: Optional[asyncio.Task] = None
        self.scheduler = Scheduler(clock=time.monotonic)
        self.intents: Dict[str, Intent] = {}
        # Serialises handler replies against tick-loop updates so lines
        # never interleave and an intent is never evaluated twice at once.
        self.lock = asyncio.Lock()

    async def send(self, message: Dict[str, Any]) -> None:
        line = (json.dumps(message) + "\n").encode("utf-8")
        self.writer.write(line)
        await self.writer.drain()


class GravityServer:
    """Gravity intent server.

    >>> server = GravityServer("127.0.0.1", 0)   # port 0 = ephemeral
    >>> # await server.start(); server.publish("temp", 21.5)
    >>> # await server.stop()

    ``tick_interval`` is how often (seconds) intents are re-evaluated
    against the stored values when nothing new is published; it bounds
    how late a staleness/budget send can be.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8765,
        tick_interval: float = 0.02,
    ) -> None:
        if tick_interval <= 0:
            raise ValueError(f"tick_interval must be > 0, got {tick_interval!r}")
        self.host = host
        self.port = port
        self.tick_interval = tick_interval
        self._topics: Dict[str, float] = {}
        self._connections: Set[_Connection] = set()
        self._server: Optional[asyncio.AbstractServer] = None
        self._tick_task: Optional[asyncio.Task] = None
        self._wake = asyncio.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    # -- topic store ------------------------------------------------------

    def publish(self, topic: str, value: float) -> None:
        """Store the latest value for ``topic`` and wake the tick loop.

        Safe to call before :meth:`start` (the value is simply stored)
        and from another thread while the server is running.
        """
        if not isinstance(topic, str) or not topic.strip():
            raise ValueError(f"topic must be a non-empty string, got {topic!r}")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"value must be a number, got {value!r}")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"value must be finite, got {value!r}")
        self._topics[topic] = number
        loop = self._loop
        if loop is not None and loop.is_running():
            # Setting an asyncio.Event must happen in the loop thread.
            loop.call_soon_threadsafe(self._wake.set)

    def get_value(self, topic: str) -> Optional[float]:
        """Latest published value for ``topic``, or None if unknown."""
        return self._topics.get(topic)

    def snapshot(self) -> Dict[str, float]:
        """Copy of the topic store."""
        return dict(self._topics)

    # -- lifecycle ----------------------------------------------------------

    async def start(self) -> None:
        """Bind, listen and start the tick loop.  Idempotent."""
        if self._server is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port, limit=_MAX_LINE
        )
        sockets = self._server.sockets
        if sockets:
            # Resolve the real port when 0 (ephemeral) was requested.
            self.port = sockets[0].getsockname()[1]
        self._tick_task = asyncio.ensure_future(self._tick_loop())

    async def stop(self) -> None:
        """Stop ticking, drop connections and close the listener.

        Idempotent; safe to call without a prior :meth:`start`.
        """
        if self._tick_task is not None:
            self._tick_task.cancel()
            try:
                await self._tick_task
            except asyncio.CancelledError:
                pass
            self._tick_task = None
        connections = list(self._connections)
        for conn in connections:
            conn.writer.close()
            if conn.task is not None and not conn.task.done():
                conn.task.cancel()
        if connections:
            try:
                await asyncio.wait_for(asyncio.gather(
                    *(c.task for c in connections if c.task is not None),
                    return_exceptions=True,
                ), timeout=2.0)
            except asyncio.TimeoutError:
                pass  # bounded shutdown: never hang stop() (seen on 3.10 CI)
        self._connections.clear()
        if self._server is not None:
            self._server.close()
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=2.0)
            except asyncio.TimeoutError:
                pass
            self._server = None
        self._loop = None

    async def __aenter__(self) -> "GravityServer":
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    # -- tick loop ------------------------------------------------------------

    async def _tick_loop(self) -> None:
        while True:
            # Plain sleep poll: wait_for(Event.wait()) can deadlock on
            # Python 3.10 when timeout races with set() (observed in CI).
            await asyncio.sleep(self.tick_interval)
            self._wake.clear()
            await self._evaluate_all()

    async def _evaluate_all(self) -> None:
        now = time.monotonic()
        for conn in list(self._connections):
            try:
                async with conn.lock:
                    await self._evaluate_connection(conn, now)
            except ConnectionError:
                self._drop(conn)

    async def _evaluate_connection(self, conn: _Connection, now: float) -> None:
        """Evaluate one connection's intents; caller holds ``conn.lock``."""
        for intent in list(conn.intents.values()):
            value = self._topics.get(intent.topic)
            if value is None:
                continue
            decision = conn.scheduler.evaluate(intent, value, now=now)
            if decision.should_send:
                await conn.send(
                    {
                        "type": "update",
                        "intent_id": intent.intent_id,
                        "topic": intent.topic,
                        "value": value,
                        "ts": time.time(),
                        "reason": decision.reason,
                    }
                )

    def _drop(self, conn: _Connection) -> None:
        self._connections.discard(conn)
        conn.writer.close()

    # -- connection handling ----------------------------------------------------

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn = _Connection(reader, writer)
        conn.task = asyncio.current_task()
        self._connections.add(conn)
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break  # client went away
                line = line.strip()
                if not line:
                    continue
                await self._handle_message(conn, line)
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            self._drop(conn)

    async def _handle_message(self, conn: _Connection, line: bytes) -> None:
        try:
            message = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            await self._send_error(conn, f"invalid JSON: {exc}")
            return
        if not isinstance(message, dict):
            await self._send_error(conn, "message must be a JSON object")
            return

        msg_type = message.get("type")
        try:
            if msg_type == "ping":
                async with conn.lock:
                    await conn.send({"type": "pong"})
            elif msg_type == "declare":
                await self._handle_declare(conn, message)
            elif msg_type == "withdraw":
                await self._handle_withdraw(conn, message)
            else:
                await self._send_error(conn, f"unknown message type: {msg_type!r}")
        except (ConnectionError, asyncio.CancelledError):
            raise
        except Exception as exc:  # keep the connection alive on bad input
            await self._send_error(conn, str(exc))

    async def _handle_declare(
        self, conn: _Connection, message: Dict[str, Any]
    ) -> None:
        try:
            intent = Intent.from_dict(message)
        except ValueError as exc:
            await self._send_error(conn, str(exc))
            return
        async with conn.lock:
            # Re-declaring an id replaces the intent and resets its
            # scheduler state, so the next send is "initial" again.
            conn.intents[intent.intent_id] = intent
            conn.scheduler.register(intent)
            await conn.send({"type": "declared", "intent_id": intent.intent_id})
            # If we already have a value, the initial update follows the
            # "declared" reply immediately instead of waiting for a tick.
            await self._evaluate_connection(conn, time.monotonic())

    async def _handle_withdraw(
        self, conn: _Connection, message: Dict[str, Any]
    ) -> None:
        intent_id = message.get("intent_id")
        if not isinstance(intent_id, str) or not intent_id:
            await self._send_error(conn, "withdraw requires an intent_id string")
            return
        async with conn.lock:
            conn.intents.pop(intent_id, None)
            conn.scheduler.withdraw(intent_id)
        # The protocol defines no "withdrawn" reply; silence is success.

    async def _send_error(self, conn: _Connection, message: str) -> None:
        try:
            async with conn.lock:
                await conn.send({"type": "error", "message": message})
        except ConnectionError:
            self._drop(conn)
