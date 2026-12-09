# Inertia live props: the contract

`@inertiajs/core` 3.x already owns live props; the server only has to speak its
shapes. This is the contract for `pulse/inertia` and the `drift` transport.

## Page metadata (server -> client)

```json
"liveProps": {
  "messages": {
    "listeners": [
      { "channel": { "type": "public", "name": "chat.1" },
        "events": ["message.created"] }
    ],
    "throttle": 1000
  }
}
```

The listener pairs a channel with its events; the client subscribes to that
channel/event and marks the props dirty when an envelope arrives.

## Broadcast envelope (server -> client)

```json
{ "__inertia": {
    "event": "message.created",
    "props": { "messages": [] },
    "channel": { "type": "public", "name": "chat.1" },
    "socketId": "origin"
} }
```

The channel is part of the envelope because one browser socket multiplexes
every channel. Without it, two channels that use the same event name cannot
be routed. Core ignores the extra member and still uses `event`/`props`.

`socketId` is how a broadcaster excludes the connection that caused the
change. The client sends its id as `X-Socket-Id` on Inertia requests and drops
an envelope whose `socketId` is its own.

## Transport (client side)

`@inertiajs/core` accepts a `LiveChannelTransport`:

- `subscribeToChannel(channel, handler)` -> unsubscribe function;
- `eventName(payload)` defaults to `__inertia.event`;
- `socketId()` returns the connection id for `X-Socket-Id`;
- `onStatusChange(cb)` reports connected/disconnected; the core refreshes live
  props after a reconnect.

`drift` exposes `pulseLive(url)` implementing that interface over the
browser WebSocket: subscribe/unsubscribe frames, reconnect with backoff,
resubscribe, and its own `socketId`. `createInertiaApp({ live: pulseLive('/live') })`
wires it into core. The transport routes envelopes by the `channel` member and
falls back to broadcasting to every handler for older servers.

There is no replay: an envelope published before a channel subscribed, or
dropped under backpressure, is not resent. Core refreshes live props on
reconnect; while connected, the next envelope is what updates them.

## Wire protocol (v1)

```json
// client -> server
{ "op": "sub",   "channel": { "type": "public", "name": "chat.1" } }
{ "op": "unsub", "channel": { "type": "public", "name": "chat.1" } }
{ "op": "ping" }

// server -> client
{ "op": "subscribed", "channel": { "type": "public", "name": "chat.1" } }
{ "op": "error", "channel": { "type": "public", "name": "chat.1" },
  "code": "unauthorized" }
{ "__inertia": { "event": "...", "props": {}, "channel": { "type": "public", "name": "chat.1" }, "socketId": "..." } }
```

The channel key is `type:name` on both sides. The session's `socketId` comes
from the `sid` query parameter. From a handler, `toOthers` is
`live.publishTo(x, channel, event, props)`, which reads `X-Socket-Id` for you;
the low-level form is
`live.publish(channel, event, props, exceptSocketId = x.header("X-Socket-Id"))`.

v1 supports `public` and `private` (authorization callback). `presence` and
`encrypted-private` are rejected with an error frame and documented as future.