# A real stratus server with a .ws route, and std/websocket as the client.
# The point is the seam: 101 headers, the upgrade hook, the split reader/writer
# (dup + openStreams), frames in both directions, and a clean close handshake.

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
var clientDone: int = 0

proc awaitFlag(flag: var int; name: string) =
  const BudgetMs = 10_000
  let start = monoNow()
  while atomicLoad(flag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > BudgetMs: break
  assert atomicLoad(flag, moAcquire) == 1, name & " never finished"
  atomicStore(flag, 0, moRelease)

proc onEcho(s: Session) {.passive.} =
  var msg = ""
  while true:
    let k = s.recv(msg)
    if k == kClose: break
    discard s.send(k, msg)

proc serverChain() {.passive.} =
  let app = stratus(newGraph()).mount("/", routes().ws("/echo", hub, onEcho))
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
    serveConn(sealed, c, defaultConfig(0'u16))
  s.close()

proc clientChain() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/echo")
    ws.send(mkText, "hola")
    var msg = ""
    let k = ws.recv(msg)
    assert k == mkText, "expected text"
    assert msg == "hola", "expected the echo, got '" & msg & "'"
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client failed: " & $e
  atomicStore(clientDone, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(clientChain()), 1)
  awaitFlag(clientDone, "client")
  let st = hub.stats()
  assert st.sessionsTotal == 1, "one session"
  assert st.messagesIn >= 1 and st.messagesOut >= 1, "echo counted"
  echo "ok: echo"

main()

{.feature: "assumeSync".}
