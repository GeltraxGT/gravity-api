# Gravity API

**Anti-REST: declare intent, not requests.**

Polling wastes requests when nothing changed. Naive push wastes messages when
changes don't matter. Gravity API flips the model: a client declares an
*intent* — "keep me updated on `price:AAPL`, at most 12 messages/minute,
only if it moved more than 0.5%, never let me go more than 15 s stale" —
and the server gravity-pulls an update only when it's worth it.

![Orbit demo](docs/screenshots/demo.png)

Live demo (simulation): https://geltraxgt.github.io/gravity-api/
Protocol spec: [SPEC.md](SPEC.md) (RFC-style, not an IETF document)

## How it works

- **Intent** — topic + freshness budget: `max_rate_per_min`,
  `min_change_pct`, `max_staleness_s`, `priority`.
- **Gravity score** — `priority * max(change_pct / min_change_pct,
  age / max_staleness_s)`. An update is due when change crosses the
  threshold or the staleness deadline hits.
- **Rate budget + coalescing** — due updates inside the rate window are
  held and coalesced: when the budget opens you get the latest value once,
  reason `"budget"`, not a backlog.
- **Wire** — newline-delimited JSON over TCP: `declare`, `withdraw`,
  `ping` → `declared`, `update` (reason `initial|change|staleness|budget`),
  `pong`, `error`.

## Quickstart

```python
import asyncio
from gravity import GravityServer
from gravity.client import GravityClient

async def main():
    server = GravityServer("127.0.0.1", 8765)
    await server.start()
    server.publish("price:AAPL", 100.0)

    async with GravityClient("127.0.0.1", 8765) as client:
        await client.declare(
            "price:AAPL", max_rate_per_min=120, min_change_pct=0.5,
            max_staleness_s=15,
            callback=lambda u: print(u.topic, u.value, u.reason))
        server.publish("price:AAPL", 100.2)   # +0.2%: not worth it, held
        server.publish("price:AAPL", 101.0)   # +1.0%: gravity pulls
        await asyncio.sleep(1)
    await server.stop()

asyncio.run(main())
```

## Benchmark vs polling and naive push

Deterministic simulation (`python3 -m bench.benchmark`, seed 20261212,
300 s simulated, 0.1 s ticks). Messages / mean value error:

| workload | poll-1s | poll-30s | naive push | gravity-tight | gravity-balanced | gravity-frugal |
|---|---|---|---|---|---|---|
| random-walk | 602 / 0.121 | 22 / 0.657 | 3002 / 0 | 275 / 0.113 | 42 / 0.257 | 15 / 0.370 |
| bursty | 602 / 0.142 | 22 / 0.807 | 3002 / 0 | **110 / 0.151** | 31 / 0.350 | 16 / 0.675 |
| step | 602 / 0.061 | 22 / 2.868 | 7 / 0 | 63 / 0 | **22 / 0** | 14 / 0.360 |

Honest reads: on bursty data gravity-tight sends **96% fewer messages**
than naive push (110 vs 3002; 12.8 KB vs 319 KB) at poll-1s-level mean
error. On step data naive push legitimately wins on messages (7) — gravity
pays staleness refreshes — but gravity-balanced catches every jump with
zero error in 22 messages where poll-30s (also 22) sits up to 14.18 stale.
Full table + methodology: `bench/results.json`.

![Demo animation](docs/screenshots/demo.gif)

## Honest limits

Single server, in-memory topics, numeric values in v1, no auth/TLS,
toy simulated workloads. The demo page is a simulation, not connected to a
live server. This is a research example of the intent model, not a
production pub/sub system.

## What it could become

Intent federation across edge nodes, signed intents + auth, non-numeric
diff payloads, adaptive budgets learned per client, WebSocket transport,
backpressure-aware gravity across competing intents.

MIT licence. Part of the Crazy Concepts / out-of-box connections series.
