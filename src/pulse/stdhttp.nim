## pulse/stdhttp — the same protocol over std/httpserver.
##
## This is the proof that `pulse/ws` is not stratus-shaped: the adapter builds
## the handshake from an `HttpConnection`, writes the 101 and hands the
## streams to the runtime.

import std/[httpserver, streamio, strutils, threadpool]
import pulse
import pulse/ws

proc queryValue(query, name: string): string =
  var i = 0
  while i < query.len:
    var start = i
    while i < query.len and query[i] != '&': inc i
    let part = query.substr(start, i - 1)
    let eq = part.find('=')
    if eq >= 0 and part.substr(0, eq - 1) == name:
      return part.substr(eq + 1)
    inc i
  result = ""

proc handshakeOf(c: HttpConnection): HandshakeRequest =
  var headers: WsHeaders = @[]
  for name in ["Upgrade", "Connection", "Sec-WebSocket-Version",
               "Sec-WebSocket-Key", "Sec-WebSocket-Protocol"]:
    let value = c.requestHeader(name)
    if value.len > 0:
      headers.add(name, value)
  let httpMethod = if c.meth == tag(mGet): "GET" else: "OTHER"
  let version = if c.version == tag(tV11): "HTTP/1.1" else: "HTTP/1.0"
  result = HandshakeRequest(httpMethod: httpMethod, version: version,
                            path: c.path, query: c.query, peer: $c.peer,
                            headers: headers)

proc upgrade*(c: var HttpConnection; hub: Hub; handler: WsHandler;
              subprotocols: openArray[string] = []): bool {.
    passive, raises.} =
  ## The std/httpserver terminal. Answers a refusal normally and returns
  ## false; on success it writes the 101 and runs the session (which returns
  ## when the connection is over).
  let req = handshakeOf(c)
  let (ok, hs, err) = negotiate(req, subprotocols)
  if not ok:
    c.respond(err.statusFor(), err.messageFor(), "text/plain")
    return false
  if not hub.canAccept():
    c.respond(503, "websocket: server is full", "text/plain")
    return false

  let fd = c.fd
  var (rd, wr) = c.takeStreams()
  var head = "HTTP/1.1 101 Switching Protocols\r\n"
  let headers = responseHeaders(hs)
  var i = 0
  while i < headers.len:
    head.add headers[i].name
    head.add ": "
    head.add headers[i].value
    head.add "\r\n"
    inc i
  head.add "\r\n"
  wr.write(head)
  wr.flush()

  let info = SessionInfo(peer: req.peer, path: req.path, query: req.query,
                         subprotocol: hs.subprotocol,
                         socketId: queryValue(req.query, "sid"),
                         headers: req.headers)
  submit(delay(runSession(fd, rd, wr, hub, handler, info)), -1)
  result = true
