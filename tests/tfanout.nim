# Two clients, one room: a publish from one reaches both. The "ready" frame
# after join is each client's own barrier, but that is not enough: one must
# not publish before two has joined, or two waits forever for a message it
# never subscribed to. Two joins first; one starts only after two's ready.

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
var done1: int = 0
var done2: int = 0
var ready2: int = 0

proc awaitFlag(flag: var int; name: string) =
  const BudgetMs = 10_000
  let start = monoNow()
  while atomicLoad(flag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > BudgetMs: break
  assert atomicLoad(flag, moAcquire) == 1, name & " never finished"
  atomicStore(flag, 0, moRelease)

proc onChat(s: Session) {.passive.} =
  discard s.join("room")
  discard s.send(kText, "ready")
  var msg = ""
  while true:
    let k = s.recv(msg)
    if k == kClose: break
    discard s.publish("room", k, msg)

proc serverChain() {.passive.} =
  let app = stratus(newGraph()).mount("/", routes().ws("/chat", hub, onChat))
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

proc clientOne() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/chat")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "ready", "one ready"
    ws.send(mkText, "one")
    assert ws.recv(msg) == mkText and msg == "one", "one got its own"
    assert ws.recv(msg) == mkText and msg == "two", "one got two"
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client one: " & $e
  atomicStore(done1, 1, moRelease)

proc clientTwo() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/chat")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "ready", "two ready"
    atomicStore(ready2, 1, moRelease)
    assert ws.recv(msg) == mkText and msg == "one", "two got one"
    ws.send(mkText, "two")
    assert ws.recv(msg) == mkText and msg == "two", "two got its own"
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client two: " & $e
  atomicStore(done2, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  # Deterministic join order: two joins first (ready2 is set only after
  # two's "ready", which the handler sends after join), then one starts and
  # its publishes cannot miss two. The wait spins in main, not in a task.
  submit(delay(clientTwo()), 2)
  let bstart = monoNow()
  while atomicLoad(ready2, moAcquire) == 0:
    if millisUntil(monoNow(), bstart) > 10_000: break
  assert atomicLoad(ready2, moAcquire) == 1, "two never ready"
  submit(delay(clientOne()), 1)
  awaitFlag(done1, "client one")
  awaitFlag(done2, "client two")
  let st = hub.stats()
  assert st.sessionsTotal == 2, "two sessions"
  echo "ok: fanout"

main()

{.feature: "assumeSync".}
