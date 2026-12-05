# The agnostic claim: the same pulse runtime on a plain std/httpserver,
# with std/websocket as the client. No stratus import.

import std / [httpserver, websocket, ioring, threadpool, atomics, assertions,
              syncio, strutils]
import pulse
import pulse/stdhttp

let tags = newHttpTags()
let hub = newHub()

var gPort: int = 0
var listening: int = 0
var done: int = 0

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

proc handle(c: sink HttpConnection) {.passive.} =
  if not c.next(): return
  try:
    if c.path == "/echo":
      discard upgrade(c, hub, onEcho)
    else:
      c.respond(404, "no", "text/plain")
  except ErrorCode:
    c.close()

proc serverChain() {.passive.} =
  var s = try: listenHttp(0'u16, tags) except ErrorCode: quit "listen failed"
  gPort = int(boundPort(s.fd))
  atomicStore(listening, 1, moRelease)
  let c = s.accept()
  if not c.isClosed:
    handle(c)
  s.close()

proc clientChain() {.passive.} =
  try:
    var ws = connectWebSocket("ws://127.0.0.1:" & $gPort & "/echo")
    ws.send(mkText, "agnostic")
    var msg = ""
    assert ws.recv(msg) == mkText and msg == "agnostic", "echo"
    ws.close(1000, "bye")
  except ErrorCode as e:
    assert false, "client failed: " & $e
  atomicStore(done, 1, moRelease)

proc main() =
  initIoRing()
  submit(delay(serverChain()), 0)
  let start = monoNow()
  while atomicLoad(listening, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 5000: break
  assert atomicLoad(listening, moAcquire) == 1, "the listener never came up"
  submit(delay(clientChain()), 1)
  awaitFlag(done, "client")
  echo "ok: stdhttp"

main()

{.feature: "assumeSync".}
