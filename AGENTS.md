# pulse — agent notes

- Layering: `pulse/ws` and `pulse/queue` are the core. They never import
  `stratus`, `vessel`, `jot` or `std/httpserver`. `pulse/stratus` and
  `pulse/stdhttp` are the only adapters. `ci/check_layering.sh` enforces it.
- Modules consume values, not sockets. Only `pulse/stratus` and
  `pulse/stdhttp` may import `std/httpserver`, read an `fd`, or call
  `dup`/`shutdown`. Auth, logs, rate-limit, presence and Inertia take a
  `Request`/`Exchange` before the 101 and `SessionInfo` after it. A module
  that needs the socket is one layer too high.
- `pulse/ws` owns the split state machine but reuses the pure RFC primitives
  from `std/websocket` in spirit. Keep `tests/tframe.nim` and the RFC vectors
  green; do not "simplify" the framing.
- The connection model is fixed: reader task (the handler) + writer task with a
  `dup(2)` descriptor. Do not reintroduce a single-task fallback, a polling
  timeout, or a shared-deadline race.
- `Session.recv` is non-raising and returns `kClose` on a protocol/I/O error;
  `lastError` says why. Do not add a second raising recv.
- Control frames (pong/close) go to the front of the queue; data never jumps
  them. Do not merge the two paths into one ring.
- `s.send` blocks on a full queue; `publish`/`trySend` never do. Do not make
  `publish` block: one slow subscriber must not stall a room.
- Backpressure is per-hub and per-topic configuration; `ofDropNewest` is the
  generic default, `ofDropOldest` + coalescing is for live state.
- No macros or NIF plugins in the core. An optional plugin needs a non-plugin
  fallback, golden NIF tests and the same benchmarks.
- `pulse/inertia` is an adapter, not core: it imports `jot` for the small
  control frames, `pulse` for sessions and `stratus/http` for
  `publishTo(Exchange)` (`X-Socket-Id`). Keep the envelope wire-compatible
  with `@inertiajs/core`'s `__inertia` shape, including the channel: one
  socket multiplexes every channel.
- `pulse/ws` must stay usable on any `Reader`/`Writer`; the stdhttp test is
  the proof. Keep it green.
- Multi-client tests: wait until every client has joined before any
  publish (`ttoothers`, `tfanout`); the hub does not replay a message to a
  late joiner.
- Run `NIMONY=... ./ci/check.sh` after any change. It also runs the
  two-client Inertia stress (5 runs); use `RUNS=30
  ./tests/stress_inertia.sh` for a longer gate. After router/runtime changes,
  run the websocket benchmark and compare p99 within noise (~3%).
- Keep `README.md`, `docs/design.md` and `docs/roadmap.md` in sync.