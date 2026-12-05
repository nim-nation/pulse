# .before runs before the 101: an answered pre-handler short-circuits the
# upgrade, and a header-carrying client gets through to the session.

import std / [httpserver, websocket, ioring, threadpool, atomics, assertions,
              syncio, strutils]
import std/http/httpheaders
import vessel
import stratus/http
import stratus/serve
import pulse
import pulse/stratus

let tags = newHttpTags()
let hub = newHub()

var gPort: int = 0
var listening: int = 0
var refused: int = 0
var accepted: int = 0

proc awaitFlag(flag: var int; name: string) =
  const BudgetMs = 10_000
  let start = monoNow()
  while atomicLoad(flag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > BudgetMs: break
  assert atomicLoad(flag, moAcquire) == 1, name & " never finished"
  atomicStore(flag, 0, moRelease)

proc auth(x: Exchange) {.passive.} =
  if x.header("x-token") != "ok":
    x.respond(text("no", 403))

proc onEcho(s: Session) {.passive.} =
  var msg = ""
  while true:
    let k = s.recv(msg)
    if k == kClose: break
    discard s.send(k, msg)

proc serverChain() {.passive.} =
  let app = stratus(newGraph()).mount("/",
    routes().ws("/private", hub).before(auth).handle(onEcho))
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

proc noHeader() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/private")
    ws.abort()
    assert false, "the upgrade should have been refused"
  except ErrorCode:
    atomicStore(refused, 1, moRelease)

proc withHeader() {.passive.} =
  try:
    var headers = HttpHeaders("")
    headers.add "X-Token", "ok"
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/private",
                              headers = headers)
    ws.send(mkText, "private")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "private", "private echo"
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client failed: " & $e
  atomicStore(accepted, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(noHeader()), 1)
  submit(delay(withHeader()), 2)
  awaitFlag(refused, "refused")
  awaitFlag(accepted, "accepted")
  echo "ok: middleware"

main()

{.feature: "assumeSync".}
