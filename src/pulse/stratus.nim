## pulse/stratus — the only module that knows both stratus and pulse.
##
## `x.websocket` validates the handshake, writes the 101 through stratus's
## upgrade response, and registers the hook that runs the session. `.ws` is
## the route builder; stratus itself never learns what a WebSocket is.

import std/[streamio, threadpool]
import stratus/http
import pulse
import pulse/ws

proc toWsHeaders(h: Headers): WsHeaders =
  result = @[]
  var i = 0
  while i < h.len:
    result.add(h[i].name, h[i].value)
    inc i

proc handshakeOf(x: Exchange): HandshakeRequest =
  result = HandshakeRequest(
    httpMethod: x.methodName(),
    version: x.req.version,
    path: x.req.path,
    query: x.req.query,
    peer: x.req.peer,
    headers: toWsHeaders(x.req.headers))

proc websocket*(x: Exchange; hub: Hub; handler: WsHandler;
                subprotocols: openArray[string] = []): bool =
  ## The terminal of a WebSocket route. Answers 400/405/426/503 on a bad or
  ## unavailable handshake and returns false; on success it registers the hook
  ## and returns true (the 101 goes out when the handler returns).
  if x.isAnswered(): return false
  let req = handshakeOf(x)
  let (ok, hs, err) = negotiate(req, subprotocols)
  if not ok:
    var r = text(err.messageFor(), err.statusFor())
    if err == heVersionHeader:
      r.setHeader("Sec-WebSocket-Version", WsVersion)
    x.respond(r)
    return false
  if not hub.canAccept():
    x.respond(text("websocket: server is full", 503))
    return false

  var r = upgrade("websocket")
  let headers = responseHeaders(hs)
  var i = 0
  while i < headers.len:
    r.setHeader(headers[i].name, headers[i].value)
    inc i
  x.respond(r)

  let info = SessionInfo(
    peer: req.peer,
    path: req.path,
    query: req.query,
    subprotocol: hs.subprotocol,
    socketId: x.queryParam("sid"),
    headers: req.headers)
  x.onUpgrade(proc (x: Exchange; fd: cint; rd: sink Reader;
                    wr: sink Writer) {.passive, closure.} =
    # The HTTP connection is done after the 101. Run the session as its own
    # task so serveConn can return and the worker can pick up the next
    # connection; the session owns the streams from here.
    submit(delay(runSession(fd, rd, wr, hub, handler, info)), -1))
  result = true

# ------------------------------------------------------------------ .ws --

type
  WsRouteDef* = ref object
    router: Router
    path: string
    hub: Hub
    subprotocols: seq[string]
    preds: seq[Handler]
    mws: seq[Middleware]

proc ws*(r: Router; path: string; hub: Hub;
         subprotocols: openArray[string] = []): WsRouteDef =
  ## A route under construction, in the same shape as `.get(path)`.
  ##
  ##   routes().ws("/chat", hub).before(auth).handle(onChat)
  result = WsRouteDef(router: r, path: path, hub: hub,
                      subprotocols: @subprotocols, preds: @[], mws: @[])

proc ws*(r: Router; path: string; hub: Hub; handler: WsHandler): Router =
  ## The short form, no middleware.
  result = r.ws(path, hub).handle(handler)

proc before*(d: WsRouteDef; h: Handler): WsRouteDef =
  ## Runs before the 101. A pre-handler that answers short-circuits the
  ## upgrade; `x.websocket` sees `x.isAnswered`.
  d.preds.add h
  result = d

proc around*(d: WsRouteDef; m: Middleware): WsRouteDef =
  d.mws.add m
  result = d

proc onResponse*(d: WsRouteDef; f: ResponseFilter): WsRouteDef =
  d.mws.add onResponse(f)
  result = d

proc handle*(d: WsRouteDef; handler: WsHandler): Router =
  ## The terminal: registers the GET that carries the handshake. The HTTP
  ## handler only upgrades; the session runs after the 101.
  let httpHandler: Handler = proc (x: Exchange) {.passive, closure.} =
    discard x.websocket(d.hub, handler, d.subprotocols)
  var rd = d.router.get(d.path)
  var i = 0
  while i < d.preds.len:
    rd = rd.before(d.preds[i])
    inc i
  i = 0
  while i < d.mws.len:
    rd = rd.around(d.mws[i])
    inc i
  rd.handle(httpHandler)
