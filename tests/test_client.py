"""Client tests against a fake in-test server speaking the wire protocol."""

import asyncio
import json
import unittest

from gravity.client import GravityClient, GravityError, Update


class FakeServer:
    """Minimal protocol peer.

    - declare topic "bad"      -> {"type":"error", ...} (no declared ack)
    - declare topic "noisy"    -> malformed line, unsolicited error,
                                  unknown type, then declared + update
    - declare anything else    -> declared + initial update; a second
                                  "change" update follows immediately
    - ping -> pong; withdraw recorded (and a late update is sent after
      withdraw to prove the client drops it)
    """

    def __init__(self):
        self.received = []
        self.server = None
        self.port = None

    async def start(self):
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        self.server.close()
        await self.server.wait_closed()

    async def _handle(self, reader, writer):
        def send(obj):
            if isinstance(obj, bytes):
                writer.write(obj)
            else:
                writer.write(json.dumps(obj).encode() + b"\n")

        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                msg = json.loads(line)
                self.received.append(msg)
                kind = msg.get("type")
                if kind == "ping":
                    send({"type": "pong"})
                elif kind == "withdraw":
                    send({"type": "update", "intent_id": msg["intent_id"],
                          "topic": "gone", "value": 999.0, "ts": 2.0,
                          "reason": "change"})
                elif kind == "declare":
                    topic = msg["topic"]
                    if topic == "bad":
                        send({"type": "error", "message": "unknown topic: bad"})
                        continue
                    if topic == "noisy":
                        send(b"this is not json\n")
                        send({"type": "error", "message": "unsolicited warning"})
                        send({"type": "something-from-the-future", "x": 1})
                    send({"type": "declared", "intent_id": msg["intent_id"]})
                    send({"type": "update", "intent_id": msg["intent_id"],
                          "topic": topic, "value": 100.0, "ts": 1.0,
                          "reason": "initial"})
                    send({"type": "update", "intent_id": msg["intent_id"],
                          "topic": topic, "value": 101.5, "ts": 1.5,
                          "reason": "change"})
                await writer.drain()
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            writer.close()


class ClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.fake = await FakeServer().start()
        self.client = GravityClient("127.0.0.1", self.fake.port)
        await self.client.connect()

    async def asyncTearDown(self):
        await self.client.close()
        await self.fake.stop()

    async def test_declare_queue_receives_updates(self):
        queue = asyncio.Queue()
        intent_id = await self.client.declare(
            "btc.price", max_rate_per_min=12, min_change_pct=0.5,
            max_staleness_s=15, queue=queue)
        first = await asyncio.wait_for(queue.get(), 2)
        second = await asyncio.wait_for(queue.get(), 2)
        self.assertEqual(first, Update(intent_id, "btc.price", 100.0, 1.0,
                                       "initial"))
        self.assertEqual(second.value, 101.5)
        self.assertEqual(second.reason, "change")
        sent = self.fake.received[-1]
        self.assertEqual(sent["type"], "declare")
        self.assertEqual(sent["priority"], 1.0)  # contract default

    async def test_declare_callback_sync_and_async(self):
        seen = []
        done = asyncio.Event()

        async def on_update(update):
            seen.append(update)
            if len(seen) == 2:
                done.set()

        await self.client.declare(
            "eth.price", max_rate_per_min=60, min_change_pct=0.1,
            max_staleness_s=5, priority=2.0, callback=on_update)
        await asyncio.wait_for(done.wait(), 2)
        self.assertEqual([u.value for u in seen], [100.0, 101.5])

        sync_seen = []
        await self.client.declare(
            "sol.price", max_rate_per_min=60, min_change_pct=0.1,
            max_staleness_s=5, callback=sync_seen.append)
        for _ in range(100):
            if len(sync_seen) == 2:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(len(sync_seen), 2)

    async def test_declare_default_queue_and_unique_ids(self):
        a = await self.client.declare(
            "a", max_rate_per_min=1, min_change_pct=0, max_staleness_s=60)
        b = await self.client.declare(
            "b", max_rate_per_min=1, min_change_pct=0, max_staleness_s=60)
        self.assertNotEqual(a, b)
        update = await asyncio.wait_for(self.client.queue_for(a).get(), 2)
        self.assertEqual(update.topic, "a")

    async def test_ping_pong(self):
        self.assertTrue(await self.client.ping())
        self.assertTrue(await self.client.ping())

    async def test_withdraw_drops_late_updates(self):
        queue = asyncio.Queue()
        intent_id = await self.client.declare(
            "btc.price", max_rate_per_min=12, min_change_pct=0.5,
            max_staleness_s=15, queue=queue)
        await asyncio.wait_for(queue.get(), 2)
        await asyncio.wait_for(queue.get(), 2)
        await self.client.withdraw(intent_id)
        # Server sends a late update for the withdrawn intent; the ping
        # round-trip guarantees it was processed before we assert.
        await self.client.ping()
        self.assertIn({"type": "withdraw", "intent_id": intent_id},
                      self.fake.received)
        self.assertTrue(queue.empty())

    async def test_server_error_fails_declare_but_client_survives(self):
        with self.assertRaises(GravityError) as ctx:
            await self.client.declare(
                "bad", max_rate_per_min=12, min_change_pct=0.5,
                max_staleness_s=15)
        self.assertIn("unknown topic", str(ctx.exception))
        self.assertTrue(self.client.connected)
        self.assertTrue(await self.client.ping())
        # And a good declare still works afterwards.
        queue = asyncio.Queue()
        await self.client.declare(
            "btc.price", max_rate_per_min=12, min_change_pct=0.5,
            max_staleness_s=15, queue=queue)
        self.assertEqual((await asyncio.wait_for(queue.get(), 2)).value, 100.0)

    async def test_malformed_and_unsolicited_error_do_not_kill_client(self):
        errors = []
        self.client._on_error = errors.append
        queue = asyncio.Queue()
        # wait_ack=False: the unsolicited error must not be mistaken for
        # a declare failure when nobody is waiting on an ack.
        await self.client.declare(
            "noisy", max_rate_per_min=12, min_change_pct=0.5,
            max_staleness_s=15, queue=queue, wait_ack=False)
        update = await asyncio.wait_for(queue.get(), 2)
        self.assertEqual(update.value, 100.0)
        self.assertTrue(await self.client.ping())
        self.assertTrue(any("malformed" in e for e in self.client.errors))
        self.assertIn("unsolicited warning", self.client.errors)

    async def test_callback_exception_is_recorded_not_fatal(self):
        def boom(update):
            raise RuntimeError("callback bug")

        await self.client.declare(
            "btc.price", max_rate_per_min=12, min_change_pct=0.5,
            max_staleness_s=15, callback=boom)
        self.assertTrue(await self.client.ping())
        for _ in range(100):
            if self.client.callback_errors:
                break
            await asyncio.sleep(0.01)
        self.assertTrue(self.client.callback_errors)
        self.assertTrue(self.client.connected)

    async def test_validation_rejects_bad_intents_without_sending(self):
        before = len(self.fake.received)
        bad_kwargs = [
            dict(topic="", max_rate_per_min=1, min_change_pct=0,
                 max_staleness_s=1),
            dict(topic="x", max_rate_per_min=0, min_change_pct=0,
                 max_staleness_s=1),
            dict(topic="x", max_rate_per_min=1, min_change_pct=-0.1,
                 max_staleness_s=1),
            dict(topic="x", max_rate_per_min=1, min_change_pct=0,
                 max_staleness_s=0),
            dict(topic="x", max_rate_per_min=1, min_change_pct=0,
                 max_staleness_s=1, priority=0),
        ]
        for kwargs in bad_kwargs:
            with self.assertRaises(ValueError):
                await self.client.declare(**kwargs)
        self.assertEqual(len(self.fake.received), before)

    async def test_close_is_idempotent_and_blocks_further_use(self):
        await self.client.close()
        await self.client.close()  # no raise
        self.assertFalse(self.client.connected)
        with self.assertRaises(GravityError):
            await self.client.ping()
        with self.assertRaises(GravityError):
            await self.client.declare(
                "x", max_rate_per_min=1, min_change_pct=0, max_staleness_s=1)

    async def test_context_manager(self):
        async with GravityClient("127.0.0.1", self.fake.port) as client:
            self.assertTrue(client.connected)
            self.assertTrue(await client.ping())
        self.assertFalse(client.connected)


if __name__ == "__main__":
    unittest.main()
