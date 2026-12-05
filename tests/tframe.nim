import std/[assertions, strutils, syncio]
import pulse/ws

var checks = 0
proc check(cond: bool; what: string) =
  inc checks
  if not cond: raiseAssert("FAIL: " & what)
proc eq(a, b: string; what: string) =
  inc checks
  if a != b: raiseAssert("FAIL: " & what & " (got '" & a & "', want '" & b & "')")

# RFC 6455 §1.3: the sample nonce and its accept value.
eq(acceptValue("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
   "RFC accept vector")
check(isValidKey("dGhlIHNhbXBsZSBub25jZQ=="), "sample key is a nonce")
check(not isValidKey("short"), "short key is not a nonce")

# A small unmasked text frame: FIN|text, length 5.
var key = default(array[4, char])
let h = frameHeader(opText, 5, false, key)
check(h.len == 2, "small header is two bytes")
check(ord(h[0]) == 0x81, "FIN and text opcode")
check(ord(h[1]) == 5, "length")
var f = FrameHeader()
check(parseFrameHeader(h, f) == 2, "header parses")
check(f.fin and f.opcode == opText and f.len == 5 and not f.masked,
      "header fields")

# The 126 form carries a 16-bit length.
let h2 = frameHeader(opBinary, 126, false, key)
check(h2.len == 4, "126 header is four bytes")
check(ord(h2[1]) == 126, "126 marker")
var f2 = FrameHeader()
check(parseFrameHeader(h2, f2) == 4 and f2.len == 126, "126 length")

# Masking is its own inverse, and the offset restarts the key.
var data = "hello"
applyMask(data, key)
applyMask(data, key)
eq(data, "hello", "mask roundtrip")

var masked = "hello"
key[0] = char(1); key[1] = char(2); key[2] = char(3); key[3] = char(4)
applyMask(masked, key)
check(masked != "hello", "masked differs")
applyMask(masked, key)
eq(masked, "hello", "masked roundtrip")

check(isValidUtf8("hola"), "ascii is utf8")
check(isValidUtf8("\xC3\xA9"), "two-byte utf8")
check(not isValidUtf8("\xFF"), "invalid utf8")
check(isSendableCloseCode(1000), "1000 sendable")
check(not isSendableCloseCode(1006), "1006 not sendable")

# The handshake, with the RFC nonce.
var headers = @[WsHeader(name: "Upgrade", value: "websocket"),
                WsHeader(name: "Connection", value: "keep-alive, Upgrade"),
                WsHeader(name: "Sec-WebSocket-Version", value: "13"),
                WsHeader(name: "Sec-WebSocket-Key",
                         value: "dGhlIHNhbXBsZSBub25jZQ=="),
                WsHeader(name: "Sec-WebSocket-Protocol", value: "chat, chat.v1")]
let req = HandshakeRequest(httpMethod: "GET", version: "HTTP/1.1", path: "/ws",
                           query: "", peer: "127.0.0.1:1", headers: headers)
let (ok, hs, err) = negotiate(req, ["chat.v1"])
check(ok and err == heOk, "handshake accepted")
eq(hs.accept, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", "accept value")
eq(hs.subprotocol, "chat.v1", "subprotocol")
let resp = responseHeaders(hs)
eq(resp.get("Upgrade"), "websocket", "Upgrade header")
eq(resp.get("Connection"), "Upgrade", "Connection header")
eq(resp.get("Sec-WebSocket-Protocol"), "chat.v1", "Protocol header")

# A bad method/version is an error, not a silent upgrade.
let badMethod = HandshakeRequest(httpMethod: "POST", version: "HTTP/1.1",
                                 headers: headers)
let (ok2, _, err2) = negotiate(badMethod)
check(not ok2 and err2 == heMethod, "POST is refused")
let badVersion = HandshakeRequest(httpMethod: "GET", version: "HTTP/1.0",
                                  headers: headers)
let (ok3, _, err3) = negotiate(badVersion)
check(not ok3 and err3 == heVersion, "HTTP/1.0 is refused")

echo "ok: ", checks, " checks"

{.feature: "assumeSync".}
