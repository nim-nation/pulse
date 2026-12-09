# pulse

A WebSocket runtime for Nimony: RFC 6455 over any `Reader`/`Writer`, a bounded
per-connection mailbox, and rooms/topics. It is agnostic at the core and has a
thin stratus adapter (`.ws`) plus a `std/httpserver` adapter.

```nim
import stratus, pulse, pulse/stratus

let hub = newHub()

proc onChat(s: Session) {.passive.} =
  discard s.join("lobby")
  var msg = ""
  while true:
    let k = s.recv(msg)
    if k == kClose: break
    discard s.publish("lobby", k, msg)

let app = stratus(newGraph()).mount("/",
  routes().ws("/chat", hub, onChat))

run(app, defaultConfig(8080))
```

The reader half is the handler's task. The writer half owns a `dup(2)` of the
descriptor, so a publisher on another lane can wake it without racing the
reader's deadline. That is the whole reason `pulse` exists instead of a
single-task wrapper around `std/websocket`.

## Status

Working in this tree:

- RFC 6455 handshake, frames, masking, fragmentation, UTF-8, close codes.
- Split `FrameReader`/`FrameWriter` over `std/streamio`.
- Bounded MPSC queue with control priority and coalescing.
- Sessions, heartbeat, limits, stats, rooms, `publish`, `toOthers`.
- `.ws` on stratus; `upgrade` on plain `std/httpserver`.
- `pulse/inertia`: channel subscribe/unsubscribe, `__inertia` envelopes
  (including the channel), `toOthers` via `socketId`, `publishTo(Exchange)`
  for handlers; public/private channels.
- Tests: frame/handshake, queue, stratus echo, two-client fan-out, `toOthers`,
  middleware/auth, stdhttp echo, Inertia live wire.

Not in v1:

- permessage-deflate (RFC 7692): documented as opt-in later.
- presence and multi-node: documented in `docs/roadmap.md`.
- auth identity in the session (`SessionInfo.principal`): the next auth
  slice, documented in `docs/roadmap.md`.
- Inertia page `liveProps` metadata lives in `stratus/http/inertia`; the
  `drift` transport is `pulseLive`. The vertical slice is covered by
  `tests/tinertia_two.nim` and the live example.
- actor/reactor/supervisor: separate packages, not this one.
- client: reuse `std/websocket`'s client for now.
- TLS/HTTP2: stratus is HTTP/1.1; `wss` terminates at a proxy.

## Requirements

The core needs `HttpConnection.fd` to duplicate the descriptor:

- nim-lang/nimony#3355 (issue #3354) adds `func fd*(c: HttpConnection)`.
- nim-nation/stratus#1 adds the upgrade hook, the real 101 and `Request.version`.

Both landed. `nimony.paths` points at `../stratus/src`, and the compiler must
be a `nimony-src` build with the fd accessor. The old `stratus-upgrade`
worktree is no longer needed.

## Backpressure

```nim
let hub = newHub(Config(
  maxQueueBytes: 64 * 1024,
  overflow: ofDropNewest,      # generic default
  pingEveryMs: 20_000,
  idleMs: 60_000,
  maxSessions: 10_000))

hub.configure("state", TopicConfig(overflow: ofDropOldest, coalesce: true))
```

`s.send` parks while the queue is full (the connection's own backpressure).
`hub.publish` and `s.trySend` never block: they return `PublishStats` /
`SendStatus`. For live state, `ofDropOldest` plus a `coalesceKey` keeps the
newest value and never lets a slow subscriber stall the room.

## Delivery

Rooms are live pub/sub: a message published before a session joined is not
delivered to it, there is no replay, and delivery is at-most-once. Drops
follow the overflow policy and ordering is per publisher, not global. A client
that needs state gets a snapshot after `join` or refetches on reconnect (see
`docs/design.md`).

## Tests

```sh
./ci/check.sh

# Multi-client Inertia gate (the CI runs 5; use 30+ for a stress run).
RUNS=30 ./tests/stress_inertia.sh
```