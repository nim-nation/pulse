# Design

## What was already there

Nimony ships `std/websocket`: a complete RFC 6455 server/client with a
zero-allocation small-frame path, buffered writes and message assembly. The new
package does not reimplement it from zero; it reuses its wire primitives and
adds what a hub needs:

- a **split** reader/writer, because `std/websocket`'s pair is single-owner and
  `std/streamio`'s Reader/Writer share one `Core.dl`;
- a **mailbox** per connection, because a publish from another lane has to wake
  a writer without a busy poll;
- a **bounded backpressure policy**, because a slow subscriber must not stall
  the publisher;
- the stratus upgrade seam, which was a 101 without a stream hand-off.

## Layering

The adapters are the only place that knows about sockets:

- `pulse/ws` and `pulse/queue` are core; they never import `stratus`,
  `vessel`, `jot` or `std/httpserver`.
- `pulse/stratus` and `pulse/stdhttp` own the `fd`, `dup(2)`,
  `shutdown(2)`, the 101 and the hand-off.
- Everything above (auth, logs, rate-limit, presence, Inertia) consumes a
  value: `Request`/`Exchange` before the upgrade, `SessionInfo` after it.
  None of them imports `std/httpserver` or sees an fd.

A module that needs the socket belongs one layer lower. That rule is what keeps
the modules testable without a server and the core agnostic.

## The wake-up problem

A handler parks in `recv`. A publisher on another lane must resume it. The
options:

| Option | Why not |
|---|---|
| Short `recv` timeout + drain | Latency and a wake-up per connection per tick. |
| `cancelPendingOps(fd)` to wake a read | Lost-wake race: the cancel can land before the read is submitted. |
| One shared `Core` for both tasks | `Core.dl` is a plain field; two writers race. |
| **Two tasks, two stream cores** (`dup` + `openStreams`) | **Chosen.** Independent deadlines, independent close, one writer per socket. |

The reader owns the original descriptor. The writer gets a `dup(2)`; the
original Writer is detached (no `SHUT_WR`) and the duplicate gets its own
`Core`. `shutdown(fd, SHUT_RDWR)` wakes a parked reader on close/idle.

## Connection

- Reader task: runs the user `WsHandler`, parses frames, answers pings,
  absorbs pongs, handles close.
- Writer task: drains the queue, writes frames with `flush = false` and flushes
  once per batch (corking). A slow peer parks the writer, not the publisher.
- Heartbeat: the writer wakes on `pingEveryMs`, sends a ping, and closes when
  `lastSeen` passes `idleMs`.
- Close: a close message is queued with priority; the writer sends it, flushes
  and shuts the socket down; the reader sees EOF or the peer's close.
- Limits: `maxMessage`, `maxQueueBytes`, `maxSessions`, `maxTopics`.

## Queue

MPSC: the handler, the hub and the heartbeat produce; one writer consumes. A
lock protects a ring/mailbox; a parked writer is a `Continuation` resumed by a
producer. Control messages (pong/close) are drained first. Coalescing replaces
a queued message with the same `coalesceKey` in place, so live props send the
newest state and not a backlog.

## Rooms

A hub owns `Table[string, seq[Session]]`. `publish` holds the hub lock while it
pushes into each session's queue (a short lock per queue); it never waits for a
socket. `PublishStats` reports delivered/coalesced/dropped/closed. Membership
is per session and capped by `maxTopics`.

## Delivery semantics

The hub is live pub/sub, not a log:

- **Join races publish.** `join` and `publish` linearize on the hub lock. A
  message published before a session joined is not delivered to it; there is
  no history and no replay.
- **At-most-once.** A message is pushed once into each member's mailbox. There
  is no ack, retry or redelivery; a dropped message is gone.
- **Drops are policy.** A full mailbox follows the topic's overflow policy
  (`ofDropNewest` by default, `ofDropOldest` + coalescing for live state). A
  slow subscriber loses messages, never the publisher.
- **Ordering is per publisher.** Two publishers have no global order.
- **Reconnect starts over.** When the socket closes the session is gone; a new
  one has to re-join.

An application that needs state handles the gap outside the socket: send a
snapshot after `join`, or refetch over HTTP on connect/reconnect (Inertia's
props are the first consumer). A per-topic retained last value is a possible
opt-in extension, not v1 (see `docs/roadmap.md`).

## Rejected for v1

- **Reactor / actor / supervisor**: a separate package. It is the path to a
  full `select` over socket + mailbox and to BEAM-style preemption, but it is
  a different I/O layer, not this runtime.
- **permessage-deflate**: off by default; the CPU/memory trade-off is documented
  in `docs/roadmap.md`.
- **A custom client**: `std/websocket`'s client is the test oracle.
- **Macros/plugins**: the API is explicit; no compile-time path in the core.

## References

uWebSockets (corking, maxBackpressure, pub/sub), fastwebsockets (raw frames,
Autobahn/fuzzing), coder/websocket (zero-alloc, close handshake, limits),
gorilla/websocket (prepared messages, read/write pumps), ws (compression off by
default), Phoenix Channels (topics/PubSub), Netty (frame limits, watermarks),
and Nimony's own `std/websocket` as the baseline.