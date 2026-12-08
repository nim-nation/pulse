# toOthers: A publishes with exceptSocketId = its own sid, B receives, A does
# not. A's idleMs makes the "no message" assertion a timeout, not a hang.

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
var bReady: int = 0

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
    discard s.publish("room", Message(kind: k, data: msg),
                      exceptSocketId = s.socketId)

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
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/room?sid=a",
                              idleMs = 800)
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "ready", "a ready"
    ws.send(mkText, "to-b")
    # A is the origin: it must not get its own message back.
    var timedOut = false
    try:
      discard ws.recv(msg)
    except ErrorCode as e:
      if e == TimeoutError: timedOut = true
    assert timedOut, "A received its own publish"
  except ErrorCode as e:
    assert false, "client A: " & $e
  atomicStore(doneA, 1, moRelease)

proc clientB() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/room?sid=b")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "ready", "b ready"
    atomicStore(bReady, 1, moRelease)
    assert ws.recv(msg) == mkText and msg == "to-b", "b got the publish"
    ws.close(1000, "bye")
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
  # Deterministic join order: B joins first (bReady is set only after
  # B's "ready", which the handler sends after join), then A starts and
  # its publish cannot miss B. The wait spins in main, not in a task.
  submit(delay(clientB()), 2)
  let bstart = monoNow()
  while atomicLoad(bReady, moAcquire) == 0:
    if millisUntil(monoNow(), bstart) > 10_000: break
  assert atomicLoad(bReady, moAcquire) == 1, "b never ready"
  submit(delay(clientA()), 1)
  awaitFlag(doneB, "client B")
  awaitFlag(doneA, "client A")
  echo "ok: toOthers"

main()

{.feature: "assumeSync".}
