## pulse/inertia — the Inertia live-props wire layer.
##
## `@inertiajs/core` owns the client side: it expects a transport that
## subscribes to channels and delivers `{ "__inertia": ... }` envelopes. This
## module is the server half: a subscriber loop over a `Session`, and a
## publisher that builds the envelope. It is not part of the core protocol; it
## imports `pulse` and `jot` (for parsing the small control frames).

import std/strutils
import pulse
import pulse/ws

type
  LiveChannel* = object
    ## `type` is "public" or "private" in v1. The wire key is `type:name`.
    kind*: string
    name*: string

  LiveAuth* = nil proc (s: Session; channel: LiveChannel): bool {.closure.}

  LiveHub* = ref object
    hub: Hub

proc public*(name: string): LiveChannel =
  LiveChannel(kind: "public", name: name)

proc private*(name: string): LiveChannel =
  LiveChannel(kind: "private", name: name)

proc key*(c: LiveChannel): string =
  c.kind & ":" & c.name

proc newLiveHub*(hub: Hub): LiveHub =
  LiveHub(hub: hub)

proc jsonEscape(s: string): string =
  result = ""
  for c in s:
    case c
    of '"': result.add "\\\""
    of '\\': result.add "\\\\"
    of '\n': result.add "\\n"
    of '\r': result.add "\\r"
    of '\t': result.add "\\t"
    else: result.add c

proc ack(ch: LiveChannel; op: string): string =
  "{\"op\":\"" & op & "\",\"channel\":{\"type\":\"" & jsonEscape(ch.kind) &
    "\",\"name\":\"" & jsonEscape(ch.name) & "\"}}"

proc errorFrame(ch: LiveChannel; code: string): string =
  "{\"op\":\"error\",\"channel\":{\"type\":\"" & jsonEscape(ch.kind) &
    "\",\"name\":\"" & jsonEscape(ch.name) & "\"},\"code\":\"" &
    jsonEscape(code) & "\"}"

proc publish*(l: LiveHub; channel: LiveChannel; event: string;
              propsJson: string; exceptSocketId = ""): PublishStats =
  ## `propsJson` is a serialized JSON object; the caller owns its shape. One
  ## envelope is built here and shared by every subscriber's queue.
  var payload = "{\"__inertia\":{\"event\":\"" & jsonEscape(event) &
                "\",\"props\":" & propsJson
  if exceptSocketId.len > 0:
    payload.add ",\"socketId\":\"" & jsonEscape(exceptSocketId) & "\""
  payload.add "}}"
  result = l.hub.publish(channel.key(),
                         Message(kind: kText, data: payload),
                         exceptSocketId)

proc field(msg, key: string): string =
  ## The control frames are ours and canonical; this reads a string member
  ## without a JSON parser on the session path.
  let pat = "\"" & key & "\":\""
  let at = msg.find(pat)
  if at < 0: return ""
  let start = at + pat.len
  var stop = start
  while stop < msg.len and msg[stop] != '"': inc stop
  if stop >= msg.len: return ""
  msg.substr(start, stop - 1)

proc loop(s: Session; auth: LiveAuth) {.passive.} =
  var msg = ""
  while true:
    let k = s.recv(msg)
    if k == kClose: break
    if k != kText: continue
    let op = field(msg, "op")
    let ch = LiveChannel(kind: field(msg, "type"), name: field(msg, "name"))
    if op == "sub":
      if ch.name.len == 0 or (ch.kind != "public" and ch.kind != "private"):
        discard s.send(kText, errorFrame(ch, "bad channel"))
        continue
      if ch.kind == "private":
        if auth == nil or not auth(s, ch):
          discard s.send(kText, errorFrame(ch, "unauthorized"))
          continue
      if not s.join(ch.key()):
        discard s.send(kText, errorFrame(ch, "too many topics"))
        continue
      discard s.send(kText, ack(ch, "subscribed"))
    elif op == "unsub":
      s.leave(ch.key())
      discard s.send(kText, ack(ch, "unsubscribed"))
    elif op == "ping":
      discard s.send(kText, "{\"op\":\"pong\"}")
    else:
      discard s.send(kText, errorFrame(ch, "unknown op"))

proc liveLoop*(s: Session) {.passive.} =
  ## Public channels only.
  loop(s, nil)

proc liveLoopAuth*(s: Session; auth: LiveAuth) {.passive.} =
  ## Public and private channels; `auth` decides private.
  loop(s, auth)