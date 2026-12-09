# Roadmap and deliberate gaps

## permessage-deflate (RFC 7692)

Not in v1. It stays **opt-in** when it lands:

- context takeover gives the best ratio but keeps a zlib state per connection;
- disabling takeover cuts memory and some CPU but hurts the ratio;
- typical cost in production reports: about 2x CPU and memory spikes; `ws`
  keeps it off on the server by default, uWebSockets disables it by default;
- it interacts with BREACH when a response echoes attacker input next to a
  secret, which only the application can judge.

The handshake already ignores extension offers, so a browser that offers
permessage-deflate negotiates nothing and speaks identity frames.

## Presence

Not in v1. The shape when it lands:

- per-channel member list with join/leave events and member metadata;
- authorization on join (the same hook as private channels);
- a single node can keep it in memory; multi-node needs a broker and a lease or
  CRDT so a crashed node's members expire.

## Multi-node

Not in v1. The in-process hub does not cross processes. The seam:

- a `Broker` (NATS/Redis pub-sub) publishes an envelope to a channel;
- every node fans out locally and skips the origin socket id (`toOthers`);
- ordering is per publisher, not global; backpressure is local (each node drops
  for its own slow subscribers); no broker-level flow control is assumed;
- presence needs a consistent membership store, not just pub/sub.

## Retained last value per topic (`retainLast`)

Not in v1. Live state already coalesces queued messages per session, but a
session that joins after the last publish sees nothing until the next one. The
opt-in shape, if it lands:

- `TopicConfig(retainLast: true)` keeps one message per `coalesceKey` (or the
  last message when there is no key) next to the topic config;
- `join` enqueues the retained value after adding the member, under the hub
  lock, so a concurrent publish is ordered either before or after the snapshot
  and never interleaved;
- memory is bounded by `maxTopics * maxRetained`, not by traffic;
- the drop policy still applies: retention is a convenience for late joiners,
  not a delivery guarantee;
- multi-node needs the retained value to be shared (broker or store), the same
  seam as presence.

## Actor / reactor / supervisor

Separate packages, not `pulse`:

- a per-lane reactor with `poll`/`select` over many sockets and mailboxes,
  for a full actor-style `select` and the uWS performance model;
- a supervisor with child specs and restart intensity;
- an OTP-like distribution layer on top of the broker.

`pulse` v1 is the two-task runtime: it gives a process per connection, a
bounded mailbox, PubSub and backpressure without pretending to be BEAM.

## HTTP/2 and TLS

stratus is HTTP/1.1; RFC 8441 (WebSocket over HTTP/2) is out of scope. `wss` is
terminated by a reverse proxy; `std/httpserver` has no TLS today, and a
`dup`-ed descriptor must not be used with a single TLS engine.

## Inertia live props

The first consumer. The server wire layer is `pulse/inertia`: subscribe /
unsubscribe control frames, `__inertia` envelopes, `toOthers` and
public/private authorization. The contract is `docs/inertia-live.md`.

Still next: `stratus/http/inertia` page `liveProps` metadata and the
`drift` `pulseLive` transport. The wire layer is tested with a real client;
the page and browser halves are the remaining vertical slice.

## Module boundaries

The rule that keeps the package from turning into a framework:

- only `pulse/stratus` and `pulse/stdhttp` touch `std/httpserver`, an
  `fd`, `dup(2)` or `shutdown(2)`;
- every other module consumes a value: `Request`/`Exchange` before the 101,
  `SessionInfo` after it (`peer`, `path`, `query`, `headers`,
  `socketId`, `subprotocol`);
- auth, logs, rate-limit, presence and Inertia are written as middleware or
  session readers, never as socket code;
- a module that needs the socket is one layer too high.

This is also why modules are testable without a server: a `Request` and a
`SessionInfo` can be constructed in a test.

## Identity in the session

Not in v1. `SessionInfo` says where the session came from, not who opened it.
It carries `peer`, `path`, `query`, `headers`, `socketId` and
`subprotocol`; it does not carry the authenticated principal.

The next slice, when auth lands:

- auth runs as `.before(auth)` on the WS route, before the 101, and can reject
  with 401/403;
- on success it attaches an opaque `principal` to the session, so post-upgrade
  modules (rate-limit, presence, per-user authorization, logs) do not re-parse
  headers or call back into HTTP;
- `principal` is immutable for the session and set only before the upgrade;
- shape: an opaque, serializable subject (a string or a small tagged value),
  not a dependency on an auth package; the adapter maps the app's identity to
  it;
- presence and multi-node key on it, so it must survive serialization.

Without this, auth guards the handshake but post-upgrade code cannot make
per-user decisions. That is the seam to close before presence or per-user rooms
ship.

## Known issue: two Inertia sessions in one process

**Status (2026-12-06):** after merging `upgrade-hook` into `stratus` main,
`tests/tinertia_two.nim` passed 30/30 runs and two real browser tabs updated
live through `pulseLive`. The starvation did not reproduce. Keep the gate in
CI and reopen this section if it reappears under load.

**Severity: 6/10.** Not a protocol bug, but a production blocker for the one
feature that is multi-user by definition.

### What happens

On 2026-12-05 a two-client `tinertia` run occasionally starved the second
session's reader: the second 101 arrived, but its handler did not get the
subscribe frame. The generic two-client fan-out and `toOthers` tests are
stable, and the one-client Inertia wire test is stable. This looks like a
`.passive`/pool scheduling wake-up under concurrent upgrades, not the wire
layer. The second session stays silent with no error: the client only notices
through its own timeout, which is worse than a crash.

### Why 6/10 and not higher or lower

- **Not higher:** the core is sound. Echo, fan-out, `toOthers`, middleware and
  the one-client wire path are stable. No frames are corrupted and no policy
  is wrong; the failure is a session that does not start reading, not one that
  reads incorrectly.
- **Not lower:** live props is *the* first consumer and it is inherently
  multi-client. A feature that works for one tab and hangs for the second is
  not shippable, however clean the underlying pieces are.
- **It may not be ours:** if it is a `.passive`/pool wake-up in Nimony, it
  affects every concurrent upgraded connection, not just Inertia. That makes it
  more valuable to isolate early and, if confirmed, report upstream.

### What it blocks and how to escalate

- Blocks: calling multi-client Inertia live props production-ready.
- Does not block: core protocol work, single-client live props, benchmarks,
  presence/multi-node design.
- Raise to **7–8** if a real browser session (not the synthetic test) leaves a
  second tab mute under load.
- Single-client live props is stable; the generic fan-out proves the hub and
  writer path, so a two-session failure points at connection start-up, not
  delivery.

### Priority

The upgrade base is merged and the new gate passes. Keep the stress run in
CI. If starvation reappears, spend at most a day on a minimal repro: two raw
clients that log `runSession`/first `recv`, then file upstream if it is the
runtime. The future actor/reactor package with a real `select` loop removes
this class of bug, but it is not a reason to skip the investigation. Treat
any multi-client live-props claim as provisional until a failing repro is
reduced and fixed.