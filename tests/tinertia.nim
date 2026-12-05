# The Inertia live-props wire layer: one client subscribes, the server
# publishes one envelope, the client receives it. The subscription ack is the
# barrier; the two-client fan-out itself is covered by the generic tests.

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
var subbed: int = 0
var got: int = 0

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
  let c = s.accept()
  if not c.isClosed:
    submit(delay(serveConn(sealed, c, defaultConfig(0'u16))), -1)
  s.close()

proc client() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/live?sid=a",
                              idleMs = 5000)
    ws.send(mkText,
            "{\"op\":\"sub\",\"channel\":{\"type\":\"public\",\"name\":\"room\"}}")
    var msg = ""
    assert ws.recv(msg) == mkText and msg.contains("subscribed"), "subscribe"
    atomicStore(subbed, 1, moRelease)
    assert ws.recv(msg) == mkText, "envelope"
    assert msg.contains("\"event\":\"update\""), msg
    assert msg.contains("\"count\":1"), msg
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client failed: " & $e
  atomicStore(got, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(client()), 1)
  awaitFlag(subbed, "subscription")
  discard live.publish(public("room"), "update", "{\"count\":1}")
  awaitFlag(got, "envelope")
  echo "ok: inertia live"

main()

{.feature: "assumeSync".}