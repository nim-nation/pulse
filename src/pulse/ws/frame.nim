## pulse/ws/frame — the wire primitives: header parse, header fill, mask.
##
## Derived from Nimony's std/websocket (Andreas Rumpf), kept pure so both the
## codec and the tests can exercise it without a socket.

import std/[strutils]
import ./types

proc maskBytes*(dest: ptr UncheckedArray[char]; n: int; key: array[4, char];
               offset: int) =
  ## XOR with the four-byte mask, eight bytes at a time. The key repeats, so
  ## its repeat is one word for every position.
  var k8: uint64 = 0
  var kk = default(array[8, char])
  for i in 0 ..< 8: kk[i] = key[(offset + i) and 3]
  copyMem(addr k8, addr kk[0], 8)
  var i = 0
  while i + 8 <= n:
    var v: uint64 = 0
    copyMem(addr v, addr dest[i], 8)
    v = v xor k8
    copyMem(addr dest[i], addr v, 8)
    i += 8
  while i < n:
    dest[i] = char(ord(dest[i]) xor ord(key[(offset + i) and 3]))
    inc i

proc applyMask*(data: var openArray[char]; key: array[4, char]; offset = 0) =
  ## Masking is its own inverse. The offset restarts the key at the front of
  ## the frame when the payload arrives in pieces.
  if data.len > 0:
    maskBytes(cast[ptr UncheckedArray[char]](addr data[0]), data.len, key,
              offset)

proc applyMask*(data: var string; key: array[4, char]; offset = 0) =
  ## The string overload; a string is what the wire code actually carries.
  if data.len > 0:
    let dp = beginStore(data, data.len, 0)
    if dp != nil:
      maskBytes(dp, data.len, key, offset)
      data.endStore()

proc parseFrameHeader*(bytes: openArray[char]; f: var FrameHeader): int =
  ## Bytes the header takes, `ParseIncomplete`, or `ParseBad`.
  if bytes.len < 2: return ParseIncomplete
  let b0 = ord(bytes[0])
  let b1 = ord(bytes[1])
  f.fin = (b0 and 0x80) != 0
  f.rsv = (b0 and 0x70) shr 4
  f.masked = (b1 and 0x80) != 0
  var length = b1 and 0x7F
  var ext = 0
  if length == 126:
    if bytes.len < 4: return ParseIncomplete
    length = (ord(bytes[2]) shl 8) or ord(bytes[3])
    if length < 126: return ParseBad
    ext = 2
  elif length == 127:
    if bytes.len < 10: return ParseIncomplete
    var wide = 0'u64
    for i in 0 ..< 8:
      wide = (wide shl 8) or uint64(ord(bytes[2 + i]))
    if (wide and (1'u64 shl 63)) != 0: return ParseBad
    if wide > uint64(high(int)): return ParseBad
    length = int(wide)
    if length <= 65535: return ParseBad
    ext = 8
  case b0 and 0x0F
  of 0: f.opcode = opContinuation
  of 1: f.opcode = opText
  of 2: f.opcode = opBinary
  of 8: f.opcode = opClose
  of 9: f.opcode = opPing
  of 10: f.opcode = opPong
  else: return ParseBad
  if ord(f.opcode) >= 8:
    if not f.fin or length > 125: return ParseBad
  result = 2 + ext + (if f.masked: 4 else: 0)
  if bytes.len < result: return ParseIncomplete
  if f.masked:
    for i in 0 ..< 4:
      f.key[i] = bytes[2 + ext + i]
  f.len = length

proc headerLen*(b1: char): int {.inline.} =
  let n = ord(b1) and 0x7F
  result = 2 + (if n == 126: 2 elif n == 127: 8 else: 0)
  if (ord(b1) and 0x80) != 0: result += 4

proc frameHeaderLen*(payloadLen: int; masked: bool): int {.inline.} =
  ## The header size, in the fewest bytes that hold the length.
  (if payloadLen < 126: 2 elif payloadLen <= 65535: 4 else: 10) +
    (if masked: 4 else: 0)

proc fillHeader*(dest: var string; at: int; opcode: Opcode; payloadLen: int;
                 masked: bool; key: array[4, char]; fin: bool): int =
  ## Spell a header into `dest` from `at`; returns where it ends. Someone
  ## fanning one message out to many connections spells the header once per
  ## delivery, never into a temporary.
  var i = at
  dest[i] = chr(((if fin: 0x80 else: 0) or ord(opcode)) and 0xFF)
  inc i
  let maskBit = if masked: 0x80 else: 0
  if payloadLen < 126:
    dest[i] = chr((payloadLen or maskBit) and 0xFF)
    inc i
  elif payloadLen <= 65535:
    dest[i] = chr(126 or maskBit)
    inc i
    dest[i] = chr((payloadLen shr 8) and 0xFF)
    inc i
    dest[i] = chr(payloadLen and 0xFF)
    inc i
  else:
    dest[i] = chr(127 or maskBit)
    inc i
    let wide = uint64(payloadLen)
    for k in 0 ..< 8:
      dest[i] = char((wide shr (8 * (7 - k))) and 0xFF)
      inc i
  if masked:
    for k in 0 ..< 4:
      dest[i] = key[k]
      inc i
  result = i

proc fillFrame*(dest: var string; opcode: Opcode; payload: openArray[char];
                masked: bool; key: array[4, char]; fin: bool) {.raises.} =
  ## The whole frame in the last bytes of `dest`, which the caller made room
  ## for. One copyMem and one masking pass; nothing is allocated.
  let hlen = frameHeaderLen(payload.len, masked)
  let at = dest.len - hlen - payload.len
  let start = fillHeader(dest, at, opcode, payload.len, masked, key, fin)
  if payload.len > 0:
    let dp = beginStore(dest, dest.len, start)
    if dp == nil: raise OutOfMemError
    copyMem(addr dp[0], unsafeAddr payload[0], payload.len)
    if masked: maskBytes(dp, payload.len, key, 0)
    dest.endStore()

proc frameHeader*(opcode: Opcode; payloadLen: int; masked: bool;
                  key: array[4, char]; fin = true): string =
  ## A standalone header, for a caller that needs the bytes on their own.
  result = newString(frameHeaderLen(payloadLen, masked))
  discard fillHeader(result, 0, opcode, payloadLen, masked, key, fin)
