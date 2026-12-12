# Gravity API — binding build contract

Anti-REST intent protocol. Client declares intent + freshness budget;
server gravity-pulls updates only when worth it. No polling, no wasteful pushes.

## Wire protocol (TCP, newline-delimited JSON, UTF-8)
Client -> server:
- {"type":"declare","intent_id":str,"topic":str,"max_rate_per_min":float>0,
   "min_change_pct":float>=0,"max_staleness_s":float>0,"priority":float>0 (default 1)}
- {"type":"withdraw","intent_id":str}
- {"type":"ping"}
Server -> client:
- {"type":"declared","intent_id":str}
- {"type":"update","intent_id":str,"topic":str,"value":number,"ts":float,
   "reason":"initial"|"change"|"staleness"|"budget"}
- {"type":"pong"} / {"type":"error","message":str}

## Scheduler semantics (core, slice A)
Per intent, track last sent value/time. On each data tick evaluate:
- change_pct = |value-last| / max(|last|,1e-9) * 100 (first send always "initial")
- gravity score = priority * max(change_pct/min_change_pct, age/max_staleness_s)
  (guard min_change_pct=0 -> change term = inf if changed at all)
- Send when (change_pct >= min_change_pct OR age >= max_staleness_s)
  AND rate budget allows: min interval = 60/max_rate_per_min seconds since
  last send. If due but budget-blocked, coalesce: send latest value once
  budget opens, reason "budget" if it was delayed past due time.
- Reason: "change" if change threshold met first, "staleness" if deadline hit.
Pure, clock-injectable scheduler class so tests/benchmarks are deterministic.

## Slices
- A (core): gravity/__init__.py, gravity/intent.py (dataclass+validation),
  gravity/scheduler.py (pure scheduler), gravity/server.py (asyncio TCP
  server + in-memory topic store + publish API), tests/test_core.py,
  tests/test_server.py. Server: GravityServer(host,port), publish(topic,value),
  start()/stop(), handles declare/withdraw/ping, per-connection intents,
  tick loop evaluating scheduler.
- B (client+bench): gravity/client.py (async client: connect, declare with
  async callback/queue, withdraw, close), bench/benchmark.py (deterministic
  simulation: random-walk + bursty + step workloads; compare polling at
  fixed intervals, naive push on every change, gravity intents at several
  budgets; metrics: messages, bytes, mean/max value error vs true value,
  updates delivered; writes bench/results.json + prints table),
  tests/test_client.py, tests/test_bench.py.
- C (spec+demo): SPEC.md (RFC-style: abstract, terminology, intent model,
  wire format, scheduler algorithm, security considerations, honest limits),
  web/index.html + web/gravity.js + web/gravity.css (static demo: intents
  as orbits around topics, simulated data, budget sliders, message counters
  vs polling/push; loading state, no external resources, accessible),
  index.html root redirect to web/, tests/test_web_contract.py.

## Rules
Python stdlib only. unittest, Python 3.10+3.12 CI. MIT. Honest limits:
single server, toy workloads, numeric topics in v1, no auth/TLS.
No backdating, no farming. Real PRs/issues only.
