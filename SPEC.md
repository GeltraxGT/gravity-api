# Gravity API Protocol Specification

```
Gravity API Working Draft                              December 2026
Category: Experimental
Status: Project specification — not an IETF document
```

> **Status of this memo.** This document describes the Gravity API
> protocol as implemented by this project. It is written in an RFC-like
> style for readability. It is **not an IETF document**, has not been
> reviewed by the IETF, and carries no IETF status, endorsement, or
> standardisation. Distribution of this memo is unlimited (MIT licence,
> see `LICENSE`).

## Abstract

Gravity API is an intent-based alternative to polling and to naive
push. Instead of repeatedly asking a server "has anything changed?"
(polling) or receiving every change whether it matters or not (naive
push), a client declares an *intent*: a topic it cares about plus a
*freshness budget* — the maximum message rate it will accept, the
minimum change worth reporting, and the maximum staleness it will
tolerate. The server evaluates each intent against incoming data and
"gravity-pulls" an update to the client only when the update is
worth it under that budget: when the value has moved enough, or when
the client's copy has grown too old, subject to a rate limit that
coalesces bursts into a single latest-value message.

## Table of Contents

1. Introduction
2. Terminology
3. Intent Model
4. Wire Format
5. Scheduler Algorithm
6. Security Considerations
7. Honest Limits
8. Future Work

## 1. Introduction

REST-style polling wastes requests when nothing has changed and still
delivers stale data between polls. WebSocket-style naive push removes
the polling waste but replaces it with push waste: every tick is sent
to every subscriber, including changes too small to act on and bursts
far faster than the client can use.

Gravity API moves the freshness decision to the server, where the
data already is. The client states its budget once, in a `declare`
message. The server then decides, per intent and per data tick,
whether an update has enough "gravity" — enough change, or enough
age — to justify a message, and never sends faster than the client's
declared rate. Updates that become due while the rate budget is
exhausted are *coalesced*: only the latest value is sent, once the
budget opens.

This specification defines version 1 of the protocol: numeric topics,
a single server, newline-delimited JSON over TCP.

## 2. Terminology

The key words "MUST", "MUST NOT", "SHOULD", "SHOULD NOT", and "MAY"
in this document are to be interpreted as described in RFC 2119.
(RFC 2119 itself is an IETF document; this specification is not — see
the status note above.)

- **Topic** — a named stream of numeric values, e.g. `price:AAPL` or
  `sensor:temp-3`. In version 1 every topic value is a JSON number.
- **Intent** — a client's declared interest in one topic, together
  with its freshness budget. Identified by a client-chosen
  `intent_id`, unique per connection.
- **Freshness budget** — the three bounds in an intent:
  `max_rate_per_min`, `min_change_pct`, and `max_staleness_s`
  (Section 3).
- **Data tick** — a new value published for a topic on the server.
- **Gravity score** — a dimensionless measure of how overdue or
  how changed an intent's view is (Section 5.2). A score of 1 means
  "exactly at a threshold".
- **Coalescing** — collapsing several due-but-unsent updates into a
  single message carrying the latest value (Section 5.3).
- **Reason** — why an update was sent: `initial`, `change`,
  `staleness`, or `budget` (Section 5.4).

## 3. Intent Model

An intent is the tuple:

| Field              | Type    | Constraint | Meaning |
|--------------------|---------|------------|---------|
| `intent_id`        | string  | non-empty  | Client-chosen identifier, unique per connection. |
| `topic`            | string  | non-empty  | The topic to watch. |
| `max_rate_per_min` | number  | > 0        | Maximum update messages per minute for this intent. |
| `min_change_pct`   | number  | >= 0       | Minimum percentage change from the last sent value that is worth reporting. `0` means any change at all is worth reporting. |
| `max_staleness_s`  | number  | > 0        | Maximum age, in seconds, of the client's last received value before a refresh is due regardless of change. |
| `priority`         | number  | > 0, default `1` | Relative weight used in the gravity score. Higher priority intents are considered more urgent when the scheduler must order work. |

Semantics:

- A client MAY declare many intents on one connection, including
  several intents on the same topic with different budgets.
- Declaring an `intent_id` that already exists on the connection
  replaces the previous intent with that id.
- Withdrawing an intent stops all further updates for it. Withdrawing
  an unknown `intent_id` is not an error.
- Intents live only for the duration of the connection. When the
  connection closes, all of its intents are discarded. There is no
  persistence, replay, or catch-up in version 1.
- The first update for an intent is always sent as soon as a value
  for the topic is available, with reason `initial`, regardless of
  the budget. A client that declares interest in a topic with no
  value yet receives its `initial` update on the first data tick.

## 4. Wire Format

### 4.1 Transport and framing

- Transport is a plain TCP connection.
- Messages are newline-delimited JSON: each message is one JSON
  object encoded in UTF-8, terminated by a single `\n` (U+000A).
- A message MUST NOT contain a literal newline inside the JSON text
  (standard JSON string escaping applies).
- Receivers MUST tolerate messages arriving split across TCP segments
  or several messages arriving in one segment; framing is by newline,
  not by packet.
- Unknown fields in a message SHOULD be ignored, to allow forward
  compatible extensions. Unknown message `type` values SHOULD be
  answered with an `error` message.

### 4.2 Client to server messages

**declare** — create or replace an intent:

```json
{"type":"declare","intent_id":"i1","topic":"price:AAPL","max_rate_per_min":30,"min_change_pct":0.5,"max_staleness_s":10,"priority":1}
```

`priority` MAY be omitted, in which case it defaults to `1`. All
other fields are required. A `declare` that fails validation
(Section 3 constraints) MUST be answered with `error` and MUST NOT
create an intent.

**withdraw** — remove an intent:

```json
{"type":"withdraw","intent_id":"i1"}
```

**ping** — liveness check:

```json
{"type":"ping"}
```

### 4.3 Server to client messages

**declared** — acknowledgement of a successful `declare`:

```json
{"type":"declared","intent_id":"i1"}
```

**update** — a gravity-pulled value:

```json
{"type":"update","intent_id":"i1","topic":"price:AAPL","value":187.42,"ts":1765574400.125,"reason":"change"}
```

- `value` is the topic's latest numeric value at send time.
- `ts` is the server time of the send, in seconds since the Unix
  epoch, as a JSON number.
- `reason` is one of `initial`, `change`, `staleness`, `budget`
  (Section 5.4).

**pong** — reply to `ping`:

```json
{"type":"pong"}
```

**error** — a rejected or malformed message:

```json
{"type":"error","message":"max_rate_per_min must be > 0"}
```

An `error` does not close the connection; the client MAY continue
with further messages.

### 4.4 Example session

```
C: {"type":"declare","intent_id":"i1","topic":"price:AAPL","max_rate_per_min":30,"min_change_pct":0.5,"max_staleness_s":10}
S: {"type":"declared","intent_id":"i1"}
S: {"type":"update","intent_id":"i1","topic":"price:AAPL","value":187.00,"ts":1765574400.0,"reason":"initial"}
   ... value drifts to 187.40 (+0.21%): below min_change_pct, no message ...
   ... value reaches 188.10 (+0.59%): threshold crossed ...
S: {"type":"update","intent_id":"i1","topic":"price:AAPL","value":188.10,"ts":1765574404.5,"reason":"change"}
   ... value then sits still; 10 s after the last send ...
S: {"type":"update","intent_id":"i1","topic":"price:AAPL","value":188.10,"ts":1765574414.5,"reason":"staleness"}
C: {"type":"ping"}
S: {"type":"pong"}
C: {"type":"withdraw","intent_id":"i1"}
```

## 5. Scheduler Algorithm

The scheduler is a pure, clock-injectable component: given the
intents, the latest topic values, and the current time, it decides
which updates to send. It performs no I/O, which makes it
deterministically testable and benchmarkable.

### 5.1 Per-intent state

For each intent the scheduler tracks:

- `last_value` — the value most recently sent to the client
  (absent before the first send),
- `last_sent_at` — the time of the most recent send,
- whether an update is currently *due but budget-blocked*, and since
  when (for the `budget` reason, Section 5.4).

### 5.2 Gravity score

On each evaluation (each data tick, and on the server's periodic
tick so staleness deadlines are honoured even when data is quiet),
for each intent with a current topic value `value` at time `now`:

```
change_pct = |value - last_value| / max(|last_value|, 1e-9) * 100
age        = now - last_sent_at

change_term    = change_pct / min_change_pct     (see guard below)
staleness_term = age / max_staleness_s
gravity score  = priority * max(change_term, staleness_term)
```

Guard: if `min_change_pct` is `0`, the change term is infinite when
the value has changed at all (`change_pct > 0`) and `0` when it has
not. This avoids division by zero while preserving the meaning
"any change is worth reporting".

A gravity score of `priority` (i.e. the unweighted max term equals
1) means the intent is exactly at one of its thresholds. The score
orders intents by urgency when several are due at once; the send
decision itself is defined by the thresholds in Section 5.3.

### 5.3 Send decision and coalescing

An intent is **due** when either threshold is met:

```
change_pct >= min_change_pct   (with min_change_pct = 0 meaning any change)
OR age >= max_staleness_s
```

The first send for an intent is always due (reason `initial`).

A due intent is **sent** only if its rate budget allows:

```
min_interval = 60 / max_rate_per_min   (seconds)
budget allows iff now - last_sent_at >= min_interval
```

(the `initial` send is not rate-limited; it starts the clock.)

If an intent is due but budget-blocked, the update is **coalesced**:
nothing is queued per tick. The scheduler simply remembers that the
intent became due and when. When the budget opens, it sends the
*latest* value once — intermediate values are never sent. This
bounds the message rate at `max_rate_per_min` while guaranteeing the
client converges to the current value as soon as its budget allows,
rather than receiving a backlog of stale intermediate values.

Note the interaction between the bounds: `max_rate_per_min` is a
hard cap. If `60 / max_rate_per_min > max_staleness_s`, the rate cap
wins and the client's copy can be staler than `max_staleness_s`
between sends; clients that need a hard staleness bound SHOULD
declare a rate of at least `60 / max_staleness_s` per minute.

### 5.4 Reasons

Each `update` carries exactly one reason:

- `initial` — the first value sent for the intent.
- `change` — sent because `change_pct >= min_change_pct`, and the
  change threshold was the one that made it due.
- `staleness` — sent because `age >= max_staleness_s` while the
  change threshold had not been met.
- `budget` — the update became due earlier but was delayed by the
  rate budget (coalesced, Section 5.3); it is sent now, with the
  latest value, because the budget opened. `budget` takes precedence
  over `change`/`staleness` for a delayed send, so clients can see
  that their rate cap is the binding constraint.

### 5.5 Worked example

Intent: `max_rate_per_min = 30` (min interval 2 s),
`min_change_pct = 0.5`, `max_staleness_s = 10`, `priority = 1`.

| t (s) | value | change vs last sent | age | decision |
|-------|-------|---------------------|-----|----------|
| 0.0   | 100.0 | —                   | —   | send `initial` (100.0) |
| 0.5   | 100.2 | 0.20%               | 0.5 | not due |
| 1.0   | 100.6 | 0.60%               | 1.0 | due (change) but budget-blocked until t=2.0; coalesce |
| 1.5   | 101.0 | 1.00%               | 1.5 | still blocked; latest value now 101.0 |
| 2.0   | 101.0 | 1.00%               | 2.0 | budget opens: send `budget` (101.0) — 100.6 is never sent |
| 12.0  | 101.1 | 0.10%               | 10.0 | send `staleness` (101.1) |

Three messages delivered a value that naive push would have sent
five times, and polling every 2 s would have needed seven requests
to learn less.

## 6. Security Considerations

Version 1 is a teaching-scale protocol and is **not safe to expose
to untrusted networks**. Specifically:

- **No authentication or authorisation.** Anyone who can open a TCP
  connection can declare intents on any topic and receive its values.
  Do not serve sensitive topics with this version.
- **No encryption.** Traffic is plaintext JSON. There is no TLS, so
  values and intent declarations are visible to any on-path observer
  and can be tampered with in transit.
- **Resource exhaustion.** A client can declare unboundedly many
  intents, or intents with extreme budgets (e.g.
  `max_rate_per_min` of 1e9, `min_change_pct` of 0), forcing the
  server to evaluate and send at data-tick rate. The per-intent rate
  cap bounds each intent, not the aggregate. Deployments SHOULD cap
  intents per connection and clamp budgets server-side; version 1
  does not.
- **Slow consumers.** A client that stops reading can cause server
  send buffers to grow. Because updates coalesce to the latest value,
  a correct implementation never needs to queue more than one pending
  update per intent; implementations SHOULD drop or disconnect
  consumers that cannot keep up rather than buffering unboundedly.
- **Input validation.** All numeric fields MUST be validated against
  Section 3 before use (in particular, non-finite numbers such as
  NaN/Infinity, which JSON parsers may accept as extensions, MUST be
  rejected), and message size SHOULD be bounded so a single line
  cannot exhaust memory.
- **Topic names** are opaque strings; implementations MUST NOT
  interpret them as filesystem paths, queries, or code.

## 7. Honest Limits

What version 1 does not do, stated plainly:

- **Single server.** No clustering, failover, or shared topic store.
  If the server restarts, all intents and values are gone.
- **Numeric topics only.** Values are JSON numbers. Strings, objects,
  and structured payloads are out of scope for v1; the percentage
  change model assumes a numeric quantity where relative change is
  meaningful. It is a poor fit for values that cross zero or hover
  near it (the `1e-9` guard prevents division blow-ups, but tiny
  absolute moves near zero still read as enormous percentages).
- **No auth, no TLS** (Section 6).
- **No persistence or replay.** A disconnected client misses updates
  and must re-declare; it receives a fresh `initial` value, not a
  history.
- **No delivery guarantees beyond TCP.** Within a connection,
  messages are ordered and reliable because TCP is; there are no
  acknowledgements for `update` messages and no exactly-once
  semantics across reconnects.
- **Toy workloads.** The benchmark workloads shipped with this
  project (random walk, bursty, step) are simulations. They show the
  mechanism and its trade-offs; they are not measurements of any real
  production workload, and the savings versus polling/push depend
  entirely on how the data actually moves and what budgets clients
  declare.
- **The browser demo is a simulation.** `web/` re-implements the
  scheduler decision in JavaScript against simulated data so the
  idea can be seen without running the server. It is labelled as a
  simulation and is not connected to a live Gravity server.
- **Priority is advisory ordering**, not a fairness or admission
  control mechanism; it does not reserve bandwidth.

## 8. Future Work

Possible directions, none of them promised:

- Authentication and TLS (e.g. running the same framing over a TLS
  or WebSocket transport for browser clients).
- Structured (non-numeric) values with pluggable change metrics
  (absolute delta, field-level diffs, semantic distance).
- Server-side budget clamping and per-connection intent caps
  (Section 6).
- Backpressure signals so a slow client can renegotiate its budget
  instead of being disconnected.
- Multi-server topic distribution and intent migration.
- Absolute-change budgets alongside percentage change, for topics
  where relative change is the wrong yardstick.

## References

- RFC 2119, "Key words for use in RFCs to Indicate Requirement
  Levels" — terminology convention borrowed in Section 2.
- `CONTRACT.md` in this repository — the binding build contract this
  specification was written from.
- `bench/` in this repository — deterministic simulation comparing
  polling, naive push, and gravity intents (see Section 7 on toy
  workloads).
