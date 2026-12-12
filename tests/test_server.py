"""Wire-protocol tests for GravityServer on an ephemeral port.

A raw asyncio client speaks newline-delimited JSON exactly as an
external client would.  "No update was sent" is proven by ordering:
after the action under test we send ``ping`` and require the very next
line to be ``pong`` -- any update queued before it would arrive first.
"""

import asyncio
import json
import unittest

from gravity import GravityServer


class RawClient:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    @classmethod
    async def connect(cls, port):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        return cls(reader, writer)

    async def send(self, message):
        if isinstance(message, (bytes, str)):
            line = message if isinstance(message, bytes) else message.encode()
        else:
            line = json.dumps(message).encode()
        self.writer.write(line + b"\n")
        await self.writer.drain()

    async def recv(self, timeout=2.0):
        line = await asyncio.wait_for(self.reader.readline(), timeout)
        if not line:
            raise ConnectionError("server closed the connection")
        return json.loads(line.decode("utf-8"))

    async def expect_pong_next(self):
        await self.send({"type": "ping"})
        message = await self.recv()
        assert message == {"type": "pong"}, f"expected pong, got {message!r}"

    async def close(self):
        self.writer.close()
        try:
            await asyncio.wait_for(self.writer.wait_closed(), timeout=2.0)
        except (ConnectionError, asyncio.TimeoutError):
            pass


def declare(intent_id="i1", topic="temp", **overrides):
    message = {
        "type": "declare",
        "intent_id": intent_id,
        "topic": topic,
        "max_rate_per_min": 6000.0,  # 10ms min interval: effectively open
        "min_change_pct": 5.0,
        "max_staleness_s": 60.0,
    }
    message.update(overrides)
    return message


class ServerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server = GravityServer("127.0.0.1", 0, tick_interval=0.01)
        await self.server.start()
        self.assertGreater(self.server.port, 0)
        self.clients = []

    async def asyncTearDown(self):
        for client in self.clients:
            await client.close()
        await self.server.stop()

    async def connect(self):
        client = await RawClient.connect(self.server.port)
        self.clients.append(client)
        return client

    async def test_ping_pong(self):
        client = await self.connect()
        await client.send({"type": "ping"})
        self.assertEqual(await client.recv(), {"type": "pong"})

    async def test_declare_then_initial_update_on_publish(self):
        client = await self.connect()
        await client.send(declare())
        self.assertEqual(
            await client.recv(), {"type": "declared", "intent_id": "i1"}
        )
        self.server.publish("temp", 100.0)
        update = await client.recv()
        self.assertEqual(update["type"], "update")
        self.assertEqual(update["intent_id"], "i1")
        self.assertEqual(update["topic"], "temp")
        self.assertEqual(update["value"], 100.0)
        self.assertEqual(update["reason"], "initial")
        self.assertIsInstance(update["ts"], float)

    async def test_publish_before_declare_gives_immediate_initial(self):
        self.server.publish("temp", 21.5)
        client = await self.connect()
        await client.send(declare())
        self.assertEqual((await client.recv())["type"], "declared")
        update = await client.recv()
        self.assertEqual(update["reason"], "initial")
        self.assertEqual(update["value"], 21.5)

    async def test_change_update_and_small_change_suppressed(self):
        self.server.publish("temp", 100.0)
        client = await self.connect()
        await client.send(declare())
        await client.recv()  # declared
        await client.recv()  # initial

        self.server.publish("temp", 102.0)  # +2% < 5%: suppressed
        await asyncio.sleep(0.1)
        await client.expect_pong_next()

        self.server.publish("temp", 110.0)  # +10% vs last sent: sent
        update = await client.recv()
        self.assertEqual(update["reason"], "change")
        self.assertEqual(update["value"], 110.0)

    async def test_staleness_update_from_tick_loop(self):
        self.server.publish("temp", 100.0)
        client = await self.connect()
        await client.send(declare(max_staleness_s=0.2))
        await client.recv()  # declared
        self.assertEqual((await client.recv())["reason"], "initial")
        # No new data: the tick loop must fire the staleness deadline.
        update = await client.recv(timeout=2.0)
        self.assertEqual(update["reason"], "staleness")
        self.assertEqual(update["value"], 100.0)

    async def test_budget_coalescing_over_the_wire(self):
        self.server.publish("temp", 100.0)
        client = await self.connect()
        # 600/min -> 0.1s min interval.
        await client.send(declare(max_rate_per_min=600.0))
        await client.recv()  # declared
        self.assertEqual((await client.recv())["reason"], "initial")

        # Burst inside the budget window: coalesced to one latest send.
        self.server.publish("temp", 120.0)
        await asyncio.sleep(0.03)
        self.server.publish("temp", 130.0)
        update = await client.recv(timeout=2.0)
        self.assertEqual(update["value"], 130.0)
        self.assertEqual(update["reason"], "budget")
        await client.expect_pong_next()

    async def test_withdraw_stops_updates(self):
        self.server.publish("temp", 100.0)
        client = await self.connect()
        await client.send(declare())
        await client.recv()
        await client.recv()
        await client.send({"type": "withdraw", "intent_id": "i1"})
        self.server.publish("temp", 200.0)
        await asyncio.sleep(0.1)
        await client.expect_pong_next()

    async def test_invalid_declare_errors_but_connection_survives(self):
        client = await self.connect()
        await client.send(declare(max_rate_per_min=0))
        error = await client.recv()
        self.assertEqual(error["type"], "error")
        self.assertIn("max_rate_per_min", error["message"])
        await client.expect_pong_next()

    async def test_malformed_json_and_unknown_type_error(self):
        client = await self.connect()
        await client.send(b"this is not json")
        self.assertEqual((await client.recv())["type"], "error")
        await client.send({"type": "teleport"})
        self.assertEqual((await client.recv())["type"], "error")
        await client.expect_pong_next()

    async def test_intents_are_per_connection(self):
        self.server.publish("temp", 100.0)
        self.server.publish("humidity", 40.0)
        alice = await self.connect()
        bob = await self.connect()
        # Same intent_id on both connections, different topics: no clash.
        await alice.send(declare(topic="temp"))
        await bob.send(declare(topic="humidity"))
        for client, topic, value in (
            (alice, "temp", 100.0),
            (bob, "humidity", 40.0),
        ):
            self.assertEqual((await client.recv())["type"], "declared")
            update = await client.recv()
            self.assertEqual(update["topic"], topic)
            self.assertEqual(update["value"], value)

        # Withdrawing on one connection does not affect the other.
        await alice.send({"type": "withdraw", "intent_id": "i1"})
        await asyncio.sleep(0.05)  # let bob's 10ms rate budget reopen
        self.server.publish("temp", 200.0)
        self.server.publish("humidity", 50.0)
        await asyncio.sleep(0.1)
        await alice.expect_pong_next()
        update = await bob.recv()
        self.assertEqual(update["topic"], "humidity")
        self.assertEqual(update["reason"], "change")

    async def test_redeclare_resets_to_initial(self):
        self.server.publish("temp", 100.0)
        client = await self.connect()
        await client.send(declare())
        await client.recv()
        await client.recv()
        await client.send(declare(min_change_pct=50.0))
        self.assertEqual((await client.recv())["type"], "declared")
        update = await client.recv()
        self.assertEqual(update["reason"], "initial")

    async def test_publish_validation(self):
        for topic, value in (("", 1.0), ("temp", "hot"), ("temp", True),
                             ("temp", float("inf"))):
            with self.subTest(topic=topic, value=value):
                with self.assertRaises(ValueError):
                    self.server.publish(topic, value)
        self.server.publish("temp", 3)
        self.assertEqual(self.server.get_value("temp"), 3.0)
        self.assertIsNone(self.server.get_value("missing"))

    async def test_start_stop_idempotent_and_context_manager(self):
        await self.server.start()  # already started: no-op
        async with GravityServer("127.0.0.1", 0) as extra:
            client = await RawClient.connect(extra.port)
            await client.send({"type": "ping"})
            self.assertEqual(await client.recv(), {"type": "pong"})
            await client.close()
        await extra.stop()  # already stopped: no-op


if __name__ == "__main__":
    unittest.main()
