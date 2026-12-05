# Benchmarks

The benchmark suite is the next step after the core tests. It is documented
here so the numbers are comparable when they land.

## Scenarios

| Scenario | What it measures |
|---|---|
| echo, 64 B / 1 KB | messages/s and p50/p99 latency, one connection per client |
| fan-out, 64 B | deliveries/s to 1k/10k subscribers, one publisher |
| binary, 1 MB | MB/s and copies in the large-frame path |
| churn | handshakes/s and fd stability |
| slow consumer | healthy p99 and drops while one subscriber stalls |

## Peers

Nimony `pulse`, `std/websocket` baseline, Rust `axum + fastwebsockets`,
Go `coder/websocket`, Node `ws`, Bun native, `uWebSockets.js`.

## Method

Same machine, no TLS, `TCP_NODELAY`, one process per stack, a neutral
Go/Rust load generator (echo and fan-out modes), 3 runs median, p50/p99/p999,
CPU % and RSS sampled with `ps`. Record versions and hardware; do not compare
runs from different machines.

The gate after a runtime/router change: no regression outside run noise
(~3%). Publish the raw TSV and the caveats, never a single cherry-picked run.