# A late joiner gets no history: A publishes "old" and finishes before B
# starts, so B's first frame must be the echo of its own "ping", never "old".
# The order is deterministic: nothing races a join against a publish.

import std / [httpserver, websocket, ioring, threadpool, atomics, assertions,
              syncio, strutils]
import vessel
import stratus/http
import stratus/serve
import pulse
import pulse/stratus

let tags = newHttpTags()
let hub = newHub()

var gPort: int = 0
var listening: int = 0
var doneA: int = 0
var doneB: int = 0

proc awaitFlag(flag: var int; name: string) =
  const BudgetMs = 10_000
  let start = monoNow()
  while atomicLoad(flag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > BudgetMs: break
  assert atomicLoad(flag, moAcquire) == 1, name & " never finished"
  atomicStore(flag, 0, moRelease)

proc onRoom(s: Session) {.passive.} =
  discard s.join("room")
  discard s.send(kText, "ready")
  var msg = ""
  while true:
    let k = s.recv(msg)
    if k == kClose: break
    discard s.publish("room", k, msg)

proc serverChain() {.passive.} =
  let app = stratus(newGraph()).mount("/", routes().ws("/room", hub, onRoom))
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

proc clientA() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/room")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "ready", "a ready"
    ws.send(mkText, "old")
    # The echo proves the publish happened while A was the only member.
    assert ws.recv(msg) == mkText and msg == "old", "a got its own"
  except ErrorCode as e:
    assert false, "client A: " & $e
  atomicStore(doneA, 1, moRelease)

proc clientB() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/room")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "ready", "b ready"
    ws.send(mkText, "ping")
    assert ws.recv(msg) == mkText and msg == "ping", "b got '" & msg & "'"
  except ErrorCode as e:
    assert false, "client B: " & $e
  atomicStore(doneB, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(clientA()), 1)
  awaitFlag(doneA, "client A")
  submit(delay(clientB()), 2)
  awaitFlag(doneB, "client B")
  let st = hub.stats()
  assert st.sessionsTotal == 2, "two sessions"
  echo "ok: delivery"

main()

{.feature: "assumeSync".}
