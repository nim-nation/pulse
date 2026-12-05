# Inertia live props: the contract

`@inertiajs/core` 3.x already owns live props; the server only has to speak its
shapes. This is the target for `pulse/inertia` and the `drift` transport.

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
    "socketId": "origin"
} }
```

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

`drift` will expose `pulseLive(url)` implementing that interface over the
browser WebSocket: subscribe/unsubscribe frames, reconnect with backoff,
resubscribe, and ignore its own `socketId`.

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
{ "__inertia": { "event": "...", "props": {}, "socketId": "..." } }
```

The channel key is `type:name` on both sides. The session's `socketId` comes
from the `sid` query parameter; `toOthers` is
`live.publish(channel, event, props, exceptSocketId = x.header("X-Socket-Id"))`.

v1 supports `public` and `private` (authorization callback). `presence` and
`encrypted-private` are rejected with an error frame and documented as future.