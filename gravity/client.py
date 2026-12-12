"""Async client for the Gravity API wire protocol (see CONTRACT.md).

TCP, newline-delimited JSON, UTF-8. The client declares intents (topic +
freshness budget); the server sends ``update`` messages only when they are
worth it. Updates are delivered to a per-intent async/sync callback and/or
an ``asyncio.Queue``.

Robustness: a server ``error`` message, a malformed line, or an unknown
message type never kills the connection or the reader task. Errors are
recorded on ``client.errors``, passed to the optional ``on_error`` hook,
and -- when exactly one ``declare`` is awaiting its acknowledgement --
used to fail that declare, since the wire format gives errors no
``intent_id`` to correlate with.
"""

from __future__ import annotations

import asyncio
import inspect
import itertools
import json
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, List, Optional, Union

__all__ = ["GravityClient", "GravityError", "Update"]


class GravityError(Exception):
    """Raised for protocol-level failures reported by the server."""


@dataclass(frozen=True)
class Update:
    intent_id: str
    topic: str
    value: float
    ts: float
    reason: str  # "initial" | "change" | "staleness" | "budget"


Callback = Callable[[Update], Union[None, Awaitable[None]]]
ErrorHook = Callable[[str], Union[None, Awaitable[None]]]


class _Intent:
    __slots__ = ("topic", "callback", "queue")

    def __init__(self, topic, callback, queue):
        self.topic = topic
        self.callback = callback
        self.queue = queue


class GravityClient:
    """One connection to a Gravity server.

    Usage::

        async with GravityClient("127.0.0.1", 8765) as client:
            queue = asyncio.Queue()
            intent_id = await client.declare(
                "btc.price", max_rate_per_min=12, min_change_pct=0.5,
                max_staleness_s=15, queue=queue)
            update = await queue.get()
            await client.withdraw(intent_id)
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8765,
        *,
        on_error: Optional[ErrorHook] = None,
    ) -> None:
        self.host = host
        self.port = port
        self._on_error = on_error
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._reader_task: Optional[asyncio.Task] = None
        self._intents: Dict[str, _Intent] = {}
        self._pending_declares: Dict[str, asyncio.Future] = {}
        self._pending_pings: List[asyncio.Future] = []
        self._callback_tasks: set = set()
        self._ids = itertools.count(1)
        self._closed = True
        #: Every server error message / malformed line seen, in order.
        self.errors: List[str] = []
        #: Exceptions raised by user callbacks (they never kill the client).
        self.callback_errors: List[BaseException] = []

    # -- lifecycle ------------------------------------------------------

    @property
    def connected(self) -> bool:
        return not self._closed and self._writer is not None

    async def connect(self) -> "GravityClient":
        if self.connected:
            return self
        self._reader, self._writer = await asyncio.open_connection(
            self.host, self.port
        )
        self._closed = False
        self._reader_task = asyncio.create_task(self._read_loop())
        return self

    async def __aenter__(self) -> "GravityClient":
        return await self.connect()

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the connection. Idempotent; safe to call when not connected."""
        if self._closed and self._writer is None:
            return
        self._closed = True
        for fut in list(self._pending_declares.values()):
            if not fut.done():
                fut.set_exception(GravityError("connection closed"))
        self._pending_declares.clear()
        for fut in self._pending_pings:
            if not fut.done():
                fut.set_exception(GravityError("connection closed"))
        self._pending_pings.clear()
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except (asyncio.CancelledError, Exception):
                pass
            self._reader_task = None
        for task in list(self._callback_tasks):
            task.cancel()
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
            self._writer = None
        self._reader = None
        self._intents.clear()

    # -- protocol operations --------------------------------------------

    async def declare(
        self,
        topic: str,
        *,
        max_rate_per_min: float,
        min_change_pct: float,
        max_staleness_s: float,
        priority: float = 1.0,
        intent_id: Optional[str] = None,
        callback: Optional[Callback] = None,
        queue: Optional["asyncio.Queue[Update]"] = None,
        wait_ack: bool = True,
        ack_timeout: float = 5.0,
    ) -> str:
        """Declare an intent; returns its ``intent_id``.

        Updates go to ``callback`` (sync or async) and/or ``queue``; if
        neither is given an internal queue is created, reachable via
        :meth:`queue_for`. With ``wait_ack`` (default) this waits for the
        server's ``declared`` reply and raises :class:`GravityError` if
        the server answers with an error instead.
        """
        self._require_connected()
        _validate_intent(topic, max_rate_per_min, min_change_pct,
                         max_staleness_s, priority)
        if intent_id is None:
            intent_id = f"intent-{next(self._ids)}"
        if intent_id in self._intents:
            raise ValueError(f"intent_id {intent_id!r} already declared")
        if callback is None and queue is None:
            queue = asyncio.Queue()
        # Register before sending so an initial update that races the
        # "declared" ack is not dropped.
        self._intents[intent_id] = _Intent(topic, callback, queue)
        ack: Optional[asyncio.Future] = None
        if wait_ack:
            ack = asyncio.get_running_loop().create_future()
            self._pending_declares[intent_id] = ack
        try:
            await self._send({
                "type": "declare",
                "intent_id": intent_id,
                "topic": topic,
                "max_rate_per_min": float(max_rate_per_min),
                "min_change_pct": float(min_change_pct),
                "max_staleness_s": float(max_staleness_s),
                "priority": float(priority),
            })
            if ack is not None:
                await asyncio.wait_for(ack, ack_timeout)
        except BaseException:
            self._pending_declares.pop(intent_id, None)
            self._intents.pop(intent_id, None)
            raise
        return intent_id

    async def withdraw(self, intent_id: str) -> None:
        """Withdraw an intent. Later updates for it are dropped locally."""
        self._require_connected()
        self._intents.pop(intent_id, None)
        await self._send({"type": "withdraw", "intent_id": intent_id})

    async def ping(self, timeout: float = 5.0) -> bool:
        """Send ``ping`` and wait for ``pong``. Returns True on pong."""
        self._require_connected()
        fut = asyncio.get_running_loop().create_future()
        self._pending_pings.append(fut)
        try:
            await self._send({"type": "ping"})
            await asyncio.wait_for(fut, timeout)
        finally:
            if fut in self._pending_pings:
                self._pending_pings.remove(fut)
        return True

    def queue_for(self, intent_id: str) -> "asyncio.Queue[Update]":
        """The queue receiving updates for ``intent_id`` (created if needed)."""
        intent = self._intents.get(intent_id)
        if intent is None:
            raise KeyError(f"unknown intent_id {intent_id!r}")
        if intent.queue is None:
            intent.queue = asyncio.Queue()
        return intent.queue

    # -- internals ------------------------------------------------------

    def _require_connected(self) -> None:
        if not self.connected:
            raise GravityError("not connected")

    async def _send(self, message: dict) -> None:
        if self._writer is None:
            raise GravityError("not connected")
        line = json.dumps(message, separators=(",", ":")).encode("utf-8")
        self._writer.write(line + b"\n")
        await self._writer.drain()

    async def _read_loop(self) -> None:
        assert self._reader is not None
        try:
            while True:
                line = await self._reader.readline()
                if not line:  # server closed the connection
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    message = json.loads(line.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    self._record_error(f"malformed line from server: {line!r}")
                    continue
                if not isinstance(message, dict):
                    self._record_error(f"non-object message from server: {message!r}")
                    continue
                self._dispatch(message)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # connection reset etc.: record, don't crash
            if not self._closed:
                self._record_error(f"connection lost: {exc!r}")
        finally:
            if not self._closed:
                self._closed = True
                for fut in list(self._pending_declares.values()):
                    if not fut.done():
                        fut.set_exception(GravityError("connection closed by server"))
                self._pending_declares.clear()
                for fut in self._pending_pings:
                    if not fut.done():
                        fut.set_exception(GravityError("connection closed by server"))
                self._pending_pings.clear()

    def _dispatch(self, message: dict) -> None:
        kind = message.get("type")
        if kind == "declared":
            fut = self._pending_declares.pop(message.get("intent_id"), None)
            if fut is not None and not fut.done():
                fut.set_result(True)
        elif kind == "update":
            self._dispatch_update(message)
        elif kind == "pong":
            while self._pending_pings:
                fut = self._pending_pings.pop(0)
                if not fut.done():
                    fut.set_result(True)
                    break
        elif kind == "error":
            text = str(message.get("message", "unknown server error"))
            self._record_error(text)
            # Errors carry no intent_id; if a single declare is waiting,
            # it is the only plausible cause, so fail it rather than hang.
            if len(self._pending_declares) == 1:
                intent_id, fut = next(iter(self._pending_declares.items()))
                del self._pending_declares[intent_id]
                if not fut.done():
                    fut.set_exception(GravityError(text))
        # Unknown message types are ignored for forward compatibility.

    def _dispatch_update(self, message: dict) -> None:
        intent_id = message.get("intent_id")
        intent = self._intents.get(intent_id)
        if intent is None:
            return  # withdrawn or never ours; drop quietly
        try:
            update = Update(
                intent_id=intent_id,
                topic=str(message.get("topic", intent.topic)),
                value=float(message["value"]),
                ts=float(message.get("ts", 0.0)),
                reason=str(message.get("reason", "change")),
            )
        except (KeyError, TypeError, ValueError):
            self._record_error(f"malformed update from server: {message!r}")
            return
        if intent.queue is not None:
            intent.queue.put_nowait(update)
        if intent.callback is not None:
            # Run callbacks as tasks so a slow one can't stall the reader.
            task = asyncio.create_task(self._run_callback(intent.callback, update))
            self._callback_tasks.add(task)
            task.add_done_callback(self._callback_tasks.discard)

    async def _run_callback(self, callback: Callback, update: Update) -> None:
        try:
            result = callback(update)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.callback_errors.append(exc)

    def _record_error(self, text: str) -> None:
        self.errors.append(text)
        if self._on_error is not None:
            task = asyncio.create_task(self._run_error_hook(text))
            self._callback_tasks.add(task)
            task.add_done_callback(self._callback_tasks.discard)

    async def _run_error_hook(self, text: str) -> None:
        try:
            result = self._on_error(text)  # type: ignore[misc]
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.callback_errors.append(exc)


def _validate_intent(topic, max_rate_per_min, min_change_pct,
                     max_staleness_s, priority) -> None:
    if not isinstance(topic, str) or not topic:
        raise ValueError("topic must be a non-empty string")
    if not (isinstance(max_rate_per_min, (int, float)) and max_rate_per_min > 0):
        raise ValueError("max_rate_per_min must be > 0")
    if not (isinstance(min_change_pct, (int, float)) and min_change_pct >= 0):
        raise ValueError("min_change_pct must be >= 0")
    if not (isinstance(max_staleness_s, (int, float)) and max_staleness_s > 0):
        raise ValueError("max_staleness_s must be > 0")
    if not (isinstance(priority, (int, float)) and priority > 0):
        raise ValueError("priority must be > 0")
