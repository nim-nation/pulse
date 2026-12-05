## pulse/queue — the bounded mailbox between publishers and one writer.
##
## A session has one writer task and many producers (its handler, the hub's
## publish, the heartbeat). The queue is MPSC: a lock protects the indices,
## and the parked writer is a continuation that a producer resumes. Control
## frames (pong/close) live in their own small ring and are drained first.

import std/[ticketlocks, ioring, threadpool]
import ./ws/types

type
  Overflow* = enum
    ofDropNewest
    ofDropOldest
    ofCloseSession

  Message* = object
    kind*: Kind
    data*: string
    coalesceKey*: string
    code*: int
    reason*: string

  PushResult* = enum
    prOk
    prCoalesced
    prFull
    prClosed

  QueueStats* = object
    queued*: int
    bytes*: int
    dropped*: int
    coalesced*: int

  MsgRing = object
    slots: seq[Message]
    head: int
    count: int

  Queue* = ref object
    lock: TicketLock
    data: MsgRing
    ctrl: MsgRing
    bytes: int
    maxBytes: int
    closed: bool
    writer: Continuation
    senders: seq[Continuation]
    dropped: int
    coalesced: int

const ControlSlots = 16
const MessageOverhead = 40

proc bytesOf(m: Message): int {.inline.} =
  m.data.len + m.reason.len + m.coalesceKey.len + MessageOverhead

proc initRing(cap: int): MsgRing =
  MsgRing(slots: newSeq[Message](cap), head: 0, count: 0)

proc pushBack(r: var MsgRing; m: Message): bool =
  if r.count >= r.slots.len: return false
  r.slots[(r.head + r.count) mod r.slots.len] = m
  inc r.count
  result = true

proc popFront(r: var MsgRing; m: var Message): bool =
  if r.count == 0: return false
  m = r.slots[r.head]
  r.head = (r.head + 1) mod r.slots.len
  dec r.count
  result = true

proc dropOldest(r: var MsgRing; m: var Message): bool =
  result = r.popFront(m)

proc takeFirst(ws: var seq[Continuation]): Continuation =
  result = Continuation(fn: nil, env: nil)
  if ws.len == 0: return
  result = ws[0]
  var i = 1
  while i < ws.len:
    ws[i - 1] = ws[i]
    inc i
  ws.setLen(ws.len - 1)

proc newQueue*(cap: int; maxBytes: int): Queue =
  Queue(lock: TicketLock(), data: initRing(max(1, cap)),
        ctrl: initRing(ControlSlots), bytes: 0, maxBytes: maxBytes,
        closed: false, writer: Continuation(fn: nil, env: nil),
        senders: @[], dropped: 0, coalesced: 0)

proc isClosed*(q: Queue): bool {.inline.} = q.closed

proc wakeWriterLocked(q: Queue): Continuation {.inline.} =
  result = Continuation(fn: nil, env: nil)
  if q.writer.fn != nil:
    result = q.writer
    q.writer = Continuation(fn: nil, env: nil)

proc wakeSendLocked(q: Queue): Continuation {.inline.} =
  takeFirst(q.senders)

proc pushControl*(q: Queue; m: Message): bool =
  ## Pongs and closes. They go out before queued data; if the small control
  ## ring is full, the oldest control frame is discarded (a newer close wins).
  var wake = Continuation(fn: nil, env: nil)
  acquire q.lock
  if q.closed:
    release q.lock
    return false
  if not q.ctrl.pushBack(m):
    var dropped = Message()
    discard q.ctrl.dropOldest(dropped)
    discard q.ctrl.pushBack(m)
  wake = q.wakeWriterLocked()
  release q.lock
  if wake.fn != nil: submit(wake)
  result = true

proc push*(q: Queue; m: Message; overflow: Overflow): PushResult =
  ## A non-blocking publish. The caller never waits for the writer.
  var wake = Continuation(fn: nil, env: nil)
  let size = bytesOf(m)
  acquire q.lock
  if q.closed:
    release q.lock
    return prClosed
  # A coalescable message replaces the queued one with the same key, even when
  # the queue is full: for live props the newest value is the one that matters.
  if m.coalesceKey.len > 0:
    var i = 0
    while i < q.data.count:
      let idx = (q.data.head + i) mod q.data.slots.len
      if q.data.slots[idx].coalesceKey == m.coalesceKey:
        q.bytes -= bytesOf(q.data.slots[idx])
        q.data.slots[idx] = m
        q.bytes += size
        inc q.coalesced
        wake = q.wakeWriterLocked()
        release q.lock
        if wake.fn != nil: submit(wake)
        return prCoalesced
      inc i
  if q.data.count < q.data.slots.len and q.bytes + size <= q.maxBytes:
    discard q.data.pushBack(m)
    q.bytes += size
    wake = q.wakeWriterLocked()
    release q.lock
    if wake.fn != nil: submit(wake)
    return prOk
  case overflow
  of ofDropNewest:
    inc q.dropped
    release q.lock
    result = prFull
  of ofDropOldest:
    var dropped = Message()
    if q.data.dropOldest(dropped):
      q.bytes -= bytesOf(dropped)
      inc q.dropped
    if q.data.pushBack(m):
      q.bytes += size
      wake = q.wakeWriterLocked()
      release q.lock
      if wake.fn != nil: submit(wake)
      result = prOk
    else:
      release q.lock
      result = prFull
  of ofCloseSession:
    release q.lock
    result = prFull

proc pushBlocking*(q: Queue; m: Message): bool {.passive.} =
  ## The session's own send. Parks while the queue is full, so the writer's
  ## flush is the backpressure.
  var msg = m
  while true:
    let r = q.push(msg, ofDropNewest)
    if r != prFull: return r != prClosed
    let k = delay()
    acquire q.lock
    if q.closed:
      release q.lock
      return false
    q.senders.add k
    release q.lock
    suspend()

proc popBatch*(q: Queue; dest: var openArray[Message];
               deadline: Deadline = never): int {.passive.} =
  ## Up to `dest.len` messages, control first. Parks while empty; with a
  ## deadline, returns 0 when it passes so the writer can heartbeat.
  while true:
    var wake = Continuation(fn: nil, env: nil)
    acquire q.lock
    var n = 0
    var m = Message()
    while n < dest.len and q.ctrl.popFront(m):
      dest[n] = m
      inc n
    while n < dest.len and q.data.popFront(m):
      q.bytes -= bytesOf(m)
      dest[n] = m
      inc n
    if n > 0:
      wake = q.wakeSendLocked()
      release q.lock
      if wake.fn != nil: submit(wake)
      return n
    if q.closed:
      release q.lock
      return 0
    let k = delay()
    q.writer = k
    release q.lock
    if deadline != never:
      discard submitTimeout(deadline, delay(wakeQueue(q, k)))
    suspend()

proc wakeQueue(q: Queue; k: Continuation) {.passive.} =
  ## The timer's half of the park: claim the writer only if it is still this
  ## continuation. Whoever claims it first resumes it; the other sees a
  ## different waiter and does nothing.
  var hit = false
  acquire q.lock
  if q.writer.fn == k.fn and q.writer.env == k.env:
    q.writer = Continuation(fn: nil, env: nil)
    hit = true
  release q.lock
  if hit: submit(k)

proc close*(q: Queue) =
  var writer = Continuation(fn: nil, env: nil)
  acquire q.lock
  q.closed = true
  writer = q.wakeWriterLocked()
  var senders = q.senders
  q.senders = @[]
  release q.lock
  if writer.fn != nil: submit(writer)
  var i = 0
  while i < senders.len:
    submit(senders[i])
    inc i

proc stats*(q: Queue): QueueStats =
  acquire q.lock
  result = QueueStats(queued: q.data.count + q.ctrl.count,
                      bytes: q.bytes, dropped: q.dropped,
                      coalesced: q.coalesced)
  release q.lock

proc len*(q: Queue): int =
  acquire q.lock
  result = q.data.count + q.ctrl.count
  release q.lock
