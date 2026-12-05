## pulse/ws/codec — the split reader and writer.
##
## `FrameReader` owns a `Reader`; `FrameWriter` owns a `Writer`. There is no
## pair: a connection runtime can put each half on its own task, which is what
## lets a writer wake and a reader park independently.

import std/[strutils, streamio, ioring, crypto/sysrand]
import ./types
import ./frame

export types.Role, types.Opcode, types.Kind, types.Frame, types.FrameHeader
export ioring.Deadline, ioring.never, ioring.afterMs, ioring.monoNow

type
  FrameReader* = object
    r: Reader
    role: Role
    maxMessage: int
    idleMs: int
    msgOp: int
    msgBuf: string
    closeSeen*: bool
    closeCode*: int
    failCode*: int
    err: ErrorCode

  FrameWriter* = object
    w: Writer
    role: Role
    closeSent*: bool
    closeCode*: int
    failCode: int

proc initFrameReader*(r: sink Reader; role: Role;
                      maxMessage = DefaultMaxMessage;
                      idleMs = DefaultIdleMs): FrameReader =
  result = FrameReader(r: r, role: role, maxMessage: maxMessage,
                       idleMs: idleMs, msgOp: 0, msgBuf: "", closeSeen: false,
                       closeCode: 0, failCode: 0)

proc initFrameWriter*(w: sink Writer; role: Role): FrameWriter =
  result = FrameWriter(w: w, role: role, closeSent: false, closeCode: 0,
                       failCode: 0)

proc avail(rd: FrameReader): int {.inline.} = rd.r.buffered

proc take(rd: var FrameReader; dest: var openArray[char]): int =
  result = min(dest.len, rd.r.buffered)
  if result > 0:
    copyMem(addr dest[0], addr rd.r.peek[0], result)
    rd.r.consume result

proc ensure(rd: var FrameReader; n: int): bool {.passive, raises.} =
  while rd.avail < n:
    if rd.r.fill() == 0: return false
  result = true

proc buffered*(rd: FrameReader): int {.inline.} = rd.r.buffered

proc deadline*(rd: FrameReader): Deadline {.raises.} = rd.r.deadline
proc renew*(rd: var FrameReader; dl: Deadline) {.raises.} = rd.r.renew(dl)

proc close*(rd: var FrameReader) =
  try:
    rd.r.close()
  except ErrorCode:
    discard

proc lastError*(rd: FrameReader): ErrorCode = rd.err

proc markFailure(rd: var FrameReader; code: int) {.inline.} =
  if rd.failCode == 0: rd.failCode = code

proc readHeader(rd: var FrameReader; f: var FrameHeader): bool {.
    passive, raises.} =
  if not rd.ensure(2): return false
  var head = default(array[14, char])
  discard rd.take(toOpenArray(head, 0, 1))
  let need = headerLen(head[1])
  if need > 2:
    if not rd.ensure(need - 2): raise EndOfStreamError
    discard rd.take(toOpenArray(head, 2, need - 1))
  if parseFrameHeader(toOpenArray(head, 0, need - 1), f) != need:
    raise ProtocolError
  if f.rsv != 0: raise ProtocolError
  if f.len > rd.maxMessage: raise ContentTooLong
  result = true

proc readPayload(rd: var FrameReader; f: FrameHeader; dest: var string): int {.
    passive, raises.} =
  ## The payload of `f`, unmasked, appended to `dest`. Fewer than `f.len`
  ## means the stream ended in the middle of the frame.
  let n = f.len
  if n == 0: return 0
  let old = dest.len
  let dp = beginStore(dest, old + n, old)
  if dp == nil: raise OutOfMemError
  var got = 0
  while got < n:
    if rd.avail == 0:
      if rd.r.fill() == 0: break
    let took = min(n - got, rd.avail)
    let dst = cast[ptr UncheckedArray[char]](
      cast[uint](dp) + uint(got))
    copyMem(addr dst[0], addr rd.r.peek[0], took)
    rd.r.consume took
    if f.masked: maskBytes(dst, took, f.key, got)
    got += took
  dest.endStore()
  if got < n: dest.setLen(old + got)
  result = got

proc nextFrame(rd: var FrameReader; f: var FrameHeader): bool {.
    passive, raises.} =
  result = rd.readHeader(f)
  if result:
    if rd.role == wrServer and not f.masked: raise ProtocolError
    if rd.role == wrClient and f.masked: raise ProtocolError

proc readFrame*(rd: var FrameReader; f: var Frame): bool {.passive, raises.} =
  ## The next frame, payload copied into `f.data`. Returns false at the end
  ## of the stream before a frame begins. A protocol error raises.
  var h = FrameHeader()
  if not rd.nextFrame(h): return false
  f.fin = h.fin
  f.rsv = h.rsv
  f.opcode = h.opcode
  f.masked = h.masked
  f.data.setLen(0)
  f.len = h.len
  if h.len > 0:
    if rd.readPayload(h, f.data) != h.len: raise EndOfStreamError
  result = true

proc messageKind(op: Opcode): Kind {.inline.} =
  if op == opText: kText else: kBinary

proc recvImpl(rd: var FrameReader; msg: var string): Kind {.
    passive, raises.} =
  ## The caller's `msg` is the assembly buffer: emptied here and filled in
  ## place, so a message costs no allocation once it has grown.
  msg.setLen 0
  if rd.msgOp != 0 and rd.msgBuf.len > 0:
    msg = move rd.msgBuf
    rd.msgBuf = ""
  while true:
    if rd.closeSeen:
      msg = ""
      return kClose
    var f = FrameHeader()
    if not rd.nextFrame(f):
      raise EndOfStreamError
    if ord(f.opcode) >= 8:
      if rd.msgOp != 0 and msg.len > 0:
        rd.msgBuf = move msg
        msg = ""
      case f.opcode
      of opClose:
        var payload = ""
        if rd.readPayload(f, payload) < f.len: raise EndOfStreamError
        var code = 0
        if payload.len == 1:
          rd.markFailure(wscProtocolError)
          raise ProtocolError
        if payload.len >= 2:
          code = (ord(payload[0]) shl 8) or ord(payload[1])
          if not isSendableCloseCode(code):
            rd.markFailure(wscProtocolError)
            raise ProtocolError
          if not isValidUtf8(toOpenArray(payload, 2, payload.len - 1)):
            rd.markFailure(wscInvalidPayload)
            raise ProtocolError
        rd.closeCode = code
        rd.closeSeen = true
        msg = if payload.len > 2: payload.substr(2) else: ""
        return kClose
      of opPing:
        var payload = ""
        if rd.readPayload(f, payload) < f.len: raise EndOfStreamError
        msg = payload
        return kPing
      of opPong:
        var payload = ""
        if rd.readPayload(f, payload) < f.len: raise EndOfStreamError
        msg = payload
        return kPong
      else:
        discard
    else:
      if f.opcode == opContinuation:
        if rd.msgOp == 0:
          rd.markFailure(wscProtocolError)
          raise ProtocolError
      else:
        if rd.msgOp != 0:
          rd.markFailure(wscProtocolError)
          raise ProtocolError
        rd.msgOp = ord(f.opcode)
        msg.setLen 0
      if msg.len + f.len > rd.maxMessage:
        raise ContentTooLong
      if rd.readPayload(f, msg) != f.len:
        raise EndOfStreamError
      if f.fin:
        let kind = messageKind(Opcode(rd.msgOp))
        if kind == kText and not isValidUtf8(toOpenArray(msg, 0, msg.len - 1)):
          rd.markFailure(wscInvalidPayload)
          raise ProtocolError
        rd.msgOp = 0
        return kind

proc recv*(rd: var FrameReader; msg: var string): Kind {.passive, raises.} =
  ## The next text/binary message, or a control frame. The runtime answers
  ## pings; a bare reader hands them over.
  try:
    if rd.idleMs > 0: rd.r.renew(afterMs(rd.idleMs))
    result = rd.recvImpl(msg)
  except ErrorCode as e:
    rd.err = e
    if e == EndOfStreamError: rd.close()
    raise

# --------------------------------------------------------------- writer --

proc writeProto(wr: var FrameWriter; data: openArray[char]) {.
    passive, raises.} =
  if data.len == 0: return
  wr.w.write(data)
  wr.w.flush()

proc sendFrame*(wr: var FrameWriter; opcode: Opcode;
                payload: openArray[char]; fin = true; flush = true) {.
    passive, raises.} =
  ## One frame. A client masks with a fresh key; a server does not. The small
  ## path spells header and payload into the writer's buffer and flushes once
  ## for the whole batch; the large path hands the payload to the kernel.
  var key = default(array[4, char])
  let masked = wr.role == wrClient
  if masked:
    var rnd = default(array[4, byte])
    if not urandom(rnd):
      raise IOError
    for i in 0 ..< 4: key[i] = char(int(rnd[i]))
  let n = frameHeaderLen(payload.len, masked) + payload.len
  if n <= MaxBufferedFrame:
    fillFrame(wr.w.grow(n), opcode, payload, masked, key, fin)
  else:
    wr.w.flush()
    var head = newString(frameHeaderLen(payload.len, masked))
    discard fillHeader(head, 0, opcode, payload.len, masked, key, fin)
    wr.w.write(head)
    if payload.len > 0:
      if masked:
        var body = newString(payload.len)
        var i = 0
        while i < payload.len:
          body[i] = char(ord(payload[i]) xor ord(key[i and 3]))
          inc i
        wr.w.write(body)
      else:
        wr.w.write(payload)
  if flush: wr.w.flush()

proc send*(wr: var FrameWriter; kind: Kind; data: openArray[char];
           flush = true) {.passive, raises.} =
  if wr.closeSent: raise BadOperation
  case kind
  of kText:
    if not isValidUtf8(data): raise ValueError
    wr.sendFrame(opText, data, flush = flush)
  of kBinary:
    wr.sendFrame(opBinary, data, flush = flush)
  of kPing:
    if data.len > 125: raise ValueError
    wr.sendFrame(opPing, data, flush = flush)
  of kPong:
    if data.len > 125: raise ValueError
    wr.sendFrame(opPong, data, flush = flush)
  of kClose:
    raise ValueError

proc flush*(wr: var FrameWriter) {.passive, raises.} =
  wr.w.flush()

proc renew*(wr: var FrameWriter; dl: Deadline) {.raises.} =
  ## The writer's own budget. The reader has a separate core, so this cannot
  ## race the reader's deadline.
  wr.w.renew(dl)

proc closePayload(code: int; reason: string): string =
  result = ""
  if code != 0:
    result = newString(2 + reason.len)
    result[0] = char((code shr 8) and 0xFF)
    result[1] = char(code and 0xFF)
    var i = 0
    while i < reason.len:
      result[2 + i] = reason[i]
      inc i

proc close*(wr: var FrameWriter; code = 1000; reason = "") {.
    passive, raises.} =
  if wr.closeSent: return
  if not isSendableCloseCode(code): raise ValueError
  if reason.len > 0 and not isValidUtf8(reason): raise ValueError
  wr.closeCode = code
  wr.closeSent = true
  wr.sendFrame(opClose, closePayload(code, reason))

proc abort*(wr: var FrameWriter) =
  wr.w.abort()

proc safeClose*(wr: var FrameWriter; code = 1000; reason = "") =
  ## Close without letting a dead peer turn teardown into an exception.
  try:
    wr.close(code, reason)
  except ErrorCode:
    wr.abort()
