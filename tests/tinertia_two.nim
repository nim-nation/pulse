# Two Inertia live sessions in one process: both subscribe, one publish
# reaches both. This is the multi-client gate for live props.
#
# Run it in a loop to stress the startup hand-off:
#   RUNS=30 ./tests/stress_inertia.sh

import std / [httpserver, websocket, ioring, threadpool, atomics, assertions,
              syncio, strutils]
import vessel
import stratus/http
import stratus/serve
import pulse
import pulse/stratus
import pulse/inertia

let tags = newHttpTags()
let hub = newHub()
let live = newLiveHub(hub)

var gPort: int = 0
var listening: int = 0
var subbed1: int = 0
var subbed2: int = 0
var got1: int = 0
var got2: int = 0

proc awaitFlag(flag: var int; name: string) =
  const BudgetMs = 10_000
  let start = monoNow()
  while atomicLoad(flag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > BudgetMs: break
  assert atomicLoad(flag, moAcquire) == 1, name & " never finished"
  atomicStore(flag, 0, moRelease)

proc onLive(s: Session) {.passive.} =
  liveLoop(s)

proc serverChain() {.passive.} =
  let app = stratus(newGraph()).mount("/", routes().ws("/live", hub, onLive))
  var sealed: Sealed
  try:
    sealed = app.seal().need()
  except:
    quit "seal failed"
  var s = try: listenHttp(0'u16, sealed.tags) except ErrorCode: quit "listen failed"
  gPort = int(boundPort(s.fd))
  atomicStore(listening, 1, moRelease)
  var i = 0
  while i < 2:
    let c = s.accept()
    if c.isClosed: break
    submit(delay(serveConn(sealed, c, defaultConfig(0'u16))), -1)
    inc i
  s.close()

proc client(which: int) {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/live?sid=c" & $which)
    ws.send(mkText,
      "{\"op\":\"sub\",\"channel\":{\"type\":\"public\",\"name\":\"room\"}}")
    var msg = ""
    assert ws.recv(msg) == mkText and msg.contains("subscribed"), "sub " & $which
    if which == 1: atomicStore(subbed1, 1, moRelease)
    else: atomicStore(subbed2, 1, moRelease)

    assert ws.recv(msg) == mkText, "envelope " & $which
    assert msg.contains("\"event\":\"update\""), msg
    assert msg.contains("\"channel\":{\"type\":\"public\",\"name\":\"room\"}"), msg
    if which == 1: atomicStore(got1, 1, moRelease)
    else: atomicStore(got2, 1, moRelease)
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client " & $which & ": " & $e

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(client(1)), 1)
  submit(delay(client(2)), 2)
  awaitFlag(subbed1, "subscription one")
  awaitFlag(subbed2, "subscription two")
  discard live.publish(public("room"), "update", "{\"count\":1}")
  awaitFlag(got1, "envelope one")
  awaitFlag(got2, "envelope two")
  echo "ok: inertia live two clients"

main()

{.feature: "assumeSync".}