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

## Known issue: two Inertia sessions in one process

On 2026-12-05 a two-client `tinertia` run occasionally starved the second
session's reader: the second 101 arrived, but its handler did not get the
subscribe frame. The generic two-client fan-out and `toOthers` tests are
stable, and the one-client Inertia wire test is stable. This looks like a
`.passive`/pool scheduling wake-up under concurrent upgrades, not the wire
layer. Multi-client live props should not be called production-ready until a
minimal repro is reduced and fixed (or the reactor package takes over the
connection loop).