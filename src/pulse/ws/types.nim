## pulse/ws/types — the values of RFC 6455, no sockets.
##
## A frame header, a message kind, a close code and the header list the
## handshake reads. Nothing here allocates on the frame path; the codec does
## the I/O.

import std/[unicode, strutils]

const
  WsGuid* = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    ## RFC 6455 §4.2.2: appended to the client's key to make the accept.
  WsVersion* = "13"
    ## The only version this implementation speaks.

  ParseIncomplete* = -1
    ## The frame header has not arrived whole yet.
  ParseBad* = -2
    ## The frame header is not RFC 6455.

  DefaultMaxMessage* = 1024 * 1024
  DefaultIdleMs* = 0
  DefaultCloseMs* = 5_000

  MaxBufferedFrame* = 32 * 1024
    ## The largest frame the writer copies into its buffer whole. Past it the
    ## header is buffered and the payload goes to the kernel from the caller.

  # RFC 6455 §7.4.1.
  wscNormal* = 1000
  wscGoingAway* = 1001
  wscProtocolError* = 1002
  wscUnsupported* = 1003
  wscNoStatus* = 1005
  wscAbnormal* = 1006
  wscInvalidPayload* = 1007
  wscPolicy* = 1008
  wscTooBig* = 1009
  wscExtension* = 1010
  wscInternalError* = 1011
  wscTryAgain* = 1013
  wscTlsError* = 1015

type
  Role* = enum
    wrServer
    wrClient

  Opcode* = enum
    opContinuation = 0x0
    opText = 0x1
    opBinary = 0x2
    opClose = 0x8
    opPing = 0x9
    opPong = 0xA

  Kind* = enum
    kText
    kBinary
    kPing
    kPong
    kClose

  FrameHeader* = object
    fin*: bool
    rsv*: int
    opcode*: Opcode
    masked*: bool
    key*: array[4, char]
    len*: int

  Frame* = object
    ## One frame, payload copied. The message-level API is the hot path; this
    ## is for callers that need the raw frames and their control frames.
    fin*: bool
    rsv*: int
    opcode*: Opcode
    masked*: bool
    data*: string
    len*: int

  WsHeader* = object
    name*: string
    value*: string

  WsHeaders* = seq[WsHeader]

proc add*(h: var WsHeaders; name, value: string) =
  h.add WsHeader(name: name, value: value)

proc get*(h: WsHeaders; name: string): string =
  ## Case-insensitive, first match. Header names are ASCII.
  var i = 0
  while i < h.len:
    if cmpIgnoreCase(h[i].name, name) == 0:
      return h[i].value
    inc i
  result = ""

proc has*(h: WsHeaders; name: string): bool =
  result = h.get(name).len > 0

proc isValidUtf8*(s: openArray[char]): bool =
  ## Strict UTF-8: no overlong forms, no surrogates, nothing above U+10FFFF.
  result = validateUtf8(s) < 0

proc isSendableCloseCode*(code: int): bool =
  ## 1005/1006/1015 are never sent; 1004 was never defined; 1000..2999 is
  ## protocol-owned and only the assigned ones may be sent.
  case code
  of 1000..1003, 1007..1014, 3000..4999: true
  else: false

proc emptyFrame*(): Frame =
  Frame(fin: true, rsv: 0, opcode: opContinuation, masked: false,
        data: "", len: 0)
