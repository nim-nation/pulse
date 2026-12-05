# pulse benchmarks

This directory is the initial scaffold for the WebSocket benchmark matrix. It
is intentionally a plan plus the competitor list; each server and the load
generator land as their own directory when the runs start.

The benchmark question is not "who wins a microbenchmark". It is: for the
workloads `pulse` is for (echo, rooms/fan-out, live state, large binary), where
does the split reader/writer, the bounded mailbox and the backpressure policy
actually cost or save, compared with the implementations people already use.

## Competitors

Every entry here was part of the initial research. The first column is the
directory the server will live in; the second is what it proves or rules out.

| Directory | Stack | Why it is here |
|---|---|---|
| `nimony/pulse/` | Nimony `pulse` | The target: split RFC 6455, writer task, bounded queue, rooms. |
| `nimony/std/` | Nimony `std/websocket` | The baseline the package is built around; same toolchain, no hub. |
| `uws/cpp/` | C++ uWebSockets | The reference for corking, `maxBackpressure`, pub/sub and per-thread event loops. |
| `uws/js/` | uWebSockets.js (Node/Bun addon) | The JS-facing side of the same engine; useful against `ws`. |
| `rust/fastwebsockets/` | Rust `axum` + `fastwebsockets` | Raw-frame API, Autobahn/fuzzing, `writev`; the modern Rust candidate. |
| `rust/tungstenite/` | Rust `tokio-tungstenite` | Message-level assembly and a large ecosystem; the "batteries" comparison. |
| `go/coder/` | Go `coder/websocket` (nhooyr) | Zero-alloc reads/writes, close handshake, context/deadlines. |
| `go/gorilla/` | Go `gorilla/websocket` | Prepared messages, read/write pumps; the incumbent. |
| `node/ws/` | Node `ws` | permessage-deflate off by default, `bufferedAmount` backpressure. |
| `bun/native/` | Bun native WebSocket | Native server path; the "no library" JS baseline. |
| `elixir/phoenix/` | Elixir Phoenix Channels (Bandit/Cowboy) | Topic/PubSub/process-per-socket; the actor-model reference. |
| `java/netty/` | Java Netty | Frame limits, aggregator and watermark backpressure. |
| `python/websockets/` | Python `websockets` | The common asyncio reference; expected slower, useful as a floor. |
| `python/picows/` | Python `picows` (optional) | Cython frame path, if it installs cleanly; a faster Python point. |
| `cpp/beast/` | Boost.Beast (optional) | Header-only C++ reference, if the uWS result needs a second C++ point. |

`std/websocket` and `pulse` share the toolchain; the other stacks are separate
processes. Never benchmark a server with a load generator written in the same
stack unless the generator is proven not to be the bottleneck.

## Scenarios

| Scenario | Message | Connections | What it measures |
|---|---|---|---|
| echo small | 64 B text | 50 / 500 | messages/s, p50/p99, CPU per message |
| echo medium | 1 KB binary | 50 / 500 | framing and copy cost |
| fan-out | 64 B text | 1 publisher, 1k / 10k subscribers | deliveries/s, p99, drops |
| live state | 256 B JSON, coalescing | 1 publisher, 1k subscribers | deliveries/s with `dropOldest` + coalesce |
| large binary | 1 MiB binary | 10 / 50 | MB/s, copies, RSS |
| churn | handshake only | 10k connect/close | handshakes/s, fd stability |
| slow consumer | 64 B text | 1 publisher, 1 slow + 100 healthy | healthy p99 and drop policy |

The live-state scenario is the Inertia live-props shape: the newest value wins,
so it uses a coalescing `dropOldest` topic. The event scenario uses
`dropNewest` or `closeSession`.

## Method

- Same machine for all stacks; record CPU model, OS, compiler/runtime versions.
- One server process per run; no TLS; `TCP_NODELAY` on; same message sizes and
  limits (`maxMessage`, queue bytes, ping/idle) where the stack exposes them.
- Warm-up, then 3 runs per scenario; publish the median. Keep the raw runs.
- Client: a neutral Go or Rust load generator with echo and fan-out modes. It
  opens N connections, uses a closed loop and a fixed-rate mode, and reports
  p50/p99/p999 plus error counts. The generator's own CPU is recorded.
- Server resources: CPU % and RSS sampled with `ps` during the run; fd count
  before/after; no leak across churn.
- p99 is the primary latency number; p999 is reported to expose scheduling
  tails.
- A change that regresses p99 outside run noise (~3%) blocks the change. Do not
  compare runs from different machines or different client versions.

## Results format

`results.tsv` (app, scenario, median msg/s, mean ms, p99 ms, p999 ms, CPU %,
peak RSS MB, errors) and `results-runs.tsv` (one row per run). The README table
is generated from them; the caveats stay next to the table.

## Layout (as servers land)

```
benchmarks/
  README.md
  run.sh
  loadgen/             # Go or Rust client, echo + fanout modes
  nimony/pulse/        # echo, fanout, live state, binary
  nimony/std/          # std/websocket baseline
  uws/cpp/  uws/js/
  rust/fastwebsockets/  rust/tungstenite/
  go/coder/  go/gorilla/
  node/ws/  bun/native/
  elixir/phoenix/
  java/netty/
  python/websockets/  python/picows/
  cpp/beast/
```

No numbers are claimed yet. The first run happens after the `fd` and stratus
upgrade PRs merge, so every stack is measured against the same released
toolchain.