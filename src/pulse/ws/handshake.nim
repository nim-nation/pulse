## pulse/ws/handshake — RFC 6455 §4, as pure values.
##
## The HTTP adapter builds `HandshakeRequest` from whatever it has; this
## module decides. It writes no bytes: the 101 is the adapter's job (it has the
## connection/response type), and the headers to put on it come from here.

import std/[strutils, sha1, base64]
import ./types

type
  HandshakeRequest* = object
    httpMethod*: string
    version*: string
    path*: string
    query*: string
    peer*: string
    headers*: WsHeaders

  Handshake* = object
    accept*: string
    subprotocol*: string

  HandshakeError* = enum
    heOk
    heMethod
    heVersion
    heUpgrade
    heConnection
    heVersionHeader
    heKey

const TokenSeparators = {',', ' ', '\t'}
const TokenWhitespace = {' ', '\t'}

iterator tokens(value: string): string =
  var i = 0
  while i < value.len:
    while i < value.len and value[i] in TokenSeparators:
      inc i
    if i >= value.len: break
    let start = i
    while i < value.len and value[i] != ',':
      inc i
    var stop = i
    while stop > start and value[stop - 1] in TokenWhitespace:
      dec stop
    yield value.substr(start, stop - 1)

proc hasToken*(value, token: string): bool =
  result = false
  for t in tokens(value):
    if cmpIgnoreCase(t, token) == 0: return true

proc isValidKey*(key: string): bool =
  ## 16 random bytes, base64: 24 characters with padding. The accept value's
  ## point is that the client has to have read the RFC, not secrecy.
  const Base64Chars = {'A'..'Z', 'a'..'z', '0'..'9', '+', '/', '='}
  if key.len != 24: return false
  for c in key:
    if c notin Base64Chars: return false
  result = true

proc acceptValue*(key: string): string =
  var ctx = newSha1State()
  ctx.update(key)
  ctx.update(WsGuid)
  let digest = ctx.finalize()
  var raw = newString(20)
  for i in 0 ..< 20:
    raw[i] = char(digest[i])
  result = encode(raw)

proc pickProtocol(supported: openArray[string]; offered: string): string =
  result = ""
  for want in supported:
    if hasToken(offered, want): return want

proc negotiate*(req: HandshakeRequest;
                subprotocols: openArray[string] = []): (bool, Handshake,
                                                        HandshakeError) =
  ## The server side of the opening handshake.
  if req.httpMethod != "GET":
    return (false, Handshake(), heMethod)
  if req.version != "HTTP/1.1":
    return (false, Handshake(), heVersion)
  if not hasToken(req.headers.get("Upgrade"), "websocket"):
    return (false, Handshake(), heUpgrade)
  if not hasToken(req.headers.get("Connection"), "upgrade"):
    return (false, Handshake(), heConnection)
  let versions = req.headers.get("Sec-WebSocket-Version")
  if versions != WsVersion:
    return (false, Handshake(), heVersionHeader)
  let key = req.headers.get("Sec-WebSocket-Key")
  if not isValidKey(key):
    return (false, Handshake(), heKey)
  var hs = Handshake()
  hs.accept = acceptValue(key)
  hs.subprotocol = pickProtocol(subprotocols,
                                req.headers.get("Sec-WebSocket-Protocol"))
  result = (true, hs, heOk)

proc responseHeaders*(hs: Handshake): WsHeaders =
  ## The headers of the 101, in the order they go on the wire.
  result = @[]
  result.add("Upgrade", "websocket")
  result.add("Connection", "Upgrade")
  result.add("Sec-WebSocket-Accept", hs.accept)
  if hs.subprotocol.len > 0:
    result.add("Sec-WebSocket-Protocol", hs.subprotocol)

proc statusFor*(e: HandshakeError): int =
  case e
  of heMethod: 405
  of heVersion, heUpgrade, heConnection, heKey: 400
  of heVersionHeader: 426
  of heOk: 200

proc messageFor*(e: HandshakeError): string =
  case e
  of heMethod: "websocket: only GET speaks WebSocket"
  of heVersion: "websocket: only HTTP/1.1 speaks WebSocket"
  of heUpgrade, heConnection: "websocket: this is not an upgrade request"
  of heVersionHeader: "websocket: this server speaks version 13"
  of heKey: "websocket: Sec-WebSocket-Key is not a nonce"
  of heOk: ""
