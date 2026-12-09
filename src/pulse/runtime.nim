## pulse/runtime — sessions, rooms and the writer that drains a mailbox.
##
## A session is a reader task (the handler) and a writer task (this module).
## They share a `Session` value and a bounded queue, never a stream half: the
## reader owns the original descriptor, the writer owns a `dup(2)` of it.

import std/[tables, atomics, ticketlocks, ioring, threadpool, streamio,
            strutils]
import ./ws
import ./queue
import ./config

export config.Config, config.TopicConfig, config.Stats, config.PublishStats,
       config.SendStatus, config.defaultConfig, queue.Overflow
export queue.Message, ws.Kind, ws.kText, ws.kBinary, ws.kPing, ws.kPong,
       ws.kClose

when defined(posix):
  proc cDup(fd: cint): cint {.importc: "dup", header: "<unistd.h>".}
  proc cShutdown(fd: cint; how: cint): cint {.
    importc: "shutdown", header: "<sys/socket.h>".}
  const ShutRdWr = cint(2)
else:
  proc cDup(fd: cint): cint = -1
  proc cShutdown(fd: cint; how: cint): cint = -1
  const ShutRdWr = cint(2)

type
  Hub* = ref HubObj
  Session* = ref SessionObj

  SessionInfo* = object
    ## What a session knows about its origin. This is the only request data a
    ## post-upgrade module gets; it never sees the socket. The authenticated
    ## principal is intentionally absent: auth runs before the 101 and attaches
    ## it when that slice lands (docs/roadmap.md).
    peer*: string
    path*: string
    query*: string
    subprotocol*: string
    socketId*: string
    headers*: WsHeaders

  WsHandler* = proc (s: Session) {.passive.}

  SessionObj = object
    id*: uint64
    hub: Hub
    q: Queue
    reader: FrameReader
    fd: cint
    peer*: string
    path*: string
    query*: string
    subprotocol*: string
    socketId*: string
    headers*: WsHeaders
    topics: seq[string]
    lastSeen: int64
    state: int   # 0 open, 1 closing, 2 closed
    lastError*: ErrorCode

  HubObj = object
    cfg*: Config
    lock: TicketLock
    rooms: Table[string, seq[Session]]
    sessions: seq[Session]
    topics: Table[string, TopicConfig]
    nextId: uint64
    open: int
    closed: bool
    stats: Stats

proc newHub*(cfg = defaultConfig()): Hub =
  Hub(cfg: cfg, lock: TicketLock(), rooms: initTable[string, seq[Session]](),
      sessions: @[], topics: initTable[string, TopicConfig](), nextId: 1,
      open: 0, closed: false, stats: Stats())

proc newSession(hub: Hub; info: SessionInfo; fd: cint;
                reader: sink FrameReader): Session =
  result = Session(
    id: 0,
    hub: hub,
    q: newQueue(hub.cfg.maxQueueMessages, hub.cfg.maxQueueBytes),
    reader: ensureMove reader,
    fd: fd,
    peer: info.peer,
    path: info.path,
    query: info.query,
    subprotocol: info.subprotocol,
    socketId: info.socketId,
    headers: info.headers,
    topics: @[],
    lastSeen: int64(monoNow()),
    state: 0)

proc canAccept*(h: Hub): bool =
  acquire h.lock
  result = not h.closed and (h.cfg.maxSessions <= 0 or h.open < h.cfg.maxSessions)
  release h.lock

proc add*(h: Hub; s: Session): bool =
  acquire h.lock
  if h.closed or (h.cfg.maxSessions > 0 and h.open >= h.cfg.maxSessions):
    release h.lock
    return false
  s.id = h.nextId
  inc h.nextId
  h.sessions.add s
  inc h.open
  discard atomicFetchAdd(h.stats.sessionsOpen, int64(1), moRelaxed)
  discard atomicFetchAdd(h.stats.sessionsTotal, int64(1), moRelaxed)
  release h.lock
  result = true

proc removeFromRoom(h: Hub; topic: string; s: Session) =
  if not h.rooms.hasKey(topic): return
  template room: untyped = h.rooms.mgetOrPut(topic, @[])
  var kept: seq[Session] = @[]
  var i = 0
  while i < room.len:
    if room[i] != s:
      kept.add room[i]
    inc i
  if kept.len == 0:
    h.rooms.del(topic)
  else:
    h.rooms[topic] = kept

proc remove*(h: Hub; s: Session) =
  acquire h.lock
  var found = false
  var kept: seq[Session] = @[]
  var i = 0
  while i < h.sessions.len:
    if h.sessions[i] == s:
      found = true
    else:
      kept.add h.sessions[i]
    inc i
  if found:
    h.sessions = kept
  if found:
    dec h.open
    discard atomicFetchAdd(h.stats.sessionsOpen, int64(-1), moRelaxed)
    i = 0
    while i < s.topics.len:
      h.removeFromRoom(s.topics[i], s)
      inc i
    s.topics = @[]
  release h.lock

proc join*(h: Hub; s: Session; topic: string): bool =
  ## Adds the session to the topic. Messages published before this are not
  ## replayed to it.
  acquire h.lock
  if h.closed:
    release h.lock
    return false
  var i = 0
  while i < s.topics.len:
    if s.topics[i] == topic:
      release h.lock
      return true
    inc i
  if h.cfg.maxTopics > 0 and s.topics.len >= h.cfg.maxTopics:
    release h.lock
    return false
  s.topics.add topic
  h.rooms.mgetOrPut(topic, @[]).add s
  release h.lock
  result = true

proc leave*(h: Hub; s: Session; topic: string) =
  acquire h.lock
  var i = 0
  while i < s.topics.len:
    if s.topics[i] == topic:
      var j = i
      while j + 1 < s.topics.len:
        s.topics[j] = s.topics[j + 1]
        inc j
      s.topics.setLen(s.topics.len - 1)
      break
    inc i
  h.removeFromRoom(topic, s)
  release h.lock

proc policyFor(h: Hub; topic: string): Overflow =
  result = h.topics.getOrDefault(topic,
                                 TopicConfig(overflow: h.cfg.overflow)).overflow

proc publish*(h: Hub; topic: string; m: Message;
              exceptSocketId = ""): PublishStats =
  ## Pushes to the topic's current members and never blocks. A full mailbox
  ## drops according to the topic's overflow policy.
  var slow: seq[Session] = @[]
  result = PublishStats()
  acquire h.lock
  if h.closed or not h.rooms.hasKey(topic):
    release h.lock
    return
  let policy = h.policyFor(topic)
  template room: untyped = h.rooms.mgetOrPut(topic, @[])
  var i = 0
  while i < room.len:
    let s = room[i]
    if exceptSocketId.len == 0 or s.socketId != exceptSocketId:
      let r = s.q.push(m, policy)
      case r
      of prOk: inc result.delivered
      of prCoalesced: inc result.coalesced
      of prFull:
        inc result.dropped
        if policy == ofCloseSession: slow.add s
      of prClosed: inc result.closed
    inc i
  release h.lock
  if result.delivered + result.coalesced > 0:
    discard atomicFetchAdd(h.stats.messagesOut,
                   int64(result.delivered + result.coalesced), moRelaxed)
    discard atomicFetchAdd(h.stats.bytesOut,
                   int64(m.data.len) * int64(result.delivered + result.coalesced),
                   moRelaxed)
  if result.dropped > 0:
    discard atomicFetchAdd(h.stats.dropped, int64(result.dropped), moRelaxed)
  if result.coalesced > 0:
    discard atomicFetchAdd(h.stats.coalesced, int64(result.coalesced), moRelaxed)
  i = 0
  while i < slow.len:
    slow[i].close(wscPolicy, "backpressure")
    discard atomicFetchAdd(h.stats.closedSlow, int64(1), moRelaxed)
    inc i

proc configure*(h: Hub; topic: string; cfg: TopicConfig) =
  acquire h.lock
  h.topics[topic] = cfg
  release h.lock

proc stats*(h: Hub): Stats =
  result = Stats()
  acquire h.lock
  result.sessionsOpen = int64(h.open)
  release h.lock
  result.sessionsTotal = atomicLoad(h.stats.sessionsTotal, moAcquire)
  result.messagesIn = atomicLoad(h.stats.messagesIn, moAcquire)
  result.bytesIn = atomicLoad(h.stats.bytesIn, moAcquire)
  result.messagesOut = atomicLoad(h.stats.messagesOut, moAcquire)
  result.bytesOut = atomicLoad(h.stats.bytesOut, moAcquire)
  result.dropped = atomicLoad(h.stats.dropped, moAcquire)
  result.coalesced = atomicLoad(h.stats.coalesced, moAcquire)
  result.closedSlow = atomicLoad(h.stats.closedSlow, moAcquire)

proc shutdown*(h: Hub; code = wscGoingAway) =
  acquire h.lock
  h.closed = true
  var all = h.sessions
  release h.lock
  var i = 0
  while i < all.len:
    all[i].close(code, "server shutdown")
    inc i

proc isOpen*(s: Session): bool = atomicLoad(s.state, moAcquire) == 0
proc isClosed*(s: Session): bool = atomicLoad(s.state, moAcquire) == 2

proc recv*(s: Session; msg: var string): Kind {.passive.} =
  ## The next data message. Pings are answered and pongs are absorbed here;
  ## a close is echoed and returned to the handler. A protocol or I/O error
  ## closes the connection and returns `kClose`; `lastError` says why.
  while true:
    var k: Kind
    try:
      k = s.reader.recv(msg)
    except ErrorCode as e:
      s.lastError = e
      var code = 0
      if e == ProtocolError:
        code = if s.reader.failCode != 0: s.reader.failCode else: wscProtocolError
      elif e == ContentTooLong:
        code = wscTooBig
      if code != 0:
        discard s.q.pushControl(Message(kind: kClose, code: code))
      else:
        atomicStore(s.state, 2, moRelease)
      return kClose
    atomicStore(s.lastSeen, int64(monoNow()), moRelease)
    case k
    of kPing:
      discard s.q.pushControl(Message(kind: kPong, data: msg))
    of kPong:
      discard
    of kClose:
      atomicStore(s.state, 2, moRelease)
      discard s.q.pushControl(Message(kind: kClose, code: s.reader.closeCode))
      return k
    else:
      discard atomicFetchAdd(s.hub.stats.messagesIn, int64(1), moRelaxed)
      discard atomicFetchAdd(s.hub.stats.bytesIn, int64(msg.len), moRelaxed)
      return k

proc send*(s: Session; kind: Kind; data: string): bool {.passive.} =
  if atomicLoad(s.state, moAcquire) == 2: return false
  result = s.q.pushBlocking(Message(kind: kind, data: data))
  if result:
    discard atomicFetchAdd(s.hub.stats.messagesOut, int64(1), moRelaxed)
    discard atomicFetchAdd(s.hub.stats.bytesOut, int64(data.len), moRelaxed)

proc trySend*(s: Session; kind: Kind; data: string;
              overflow = ofDropNewest): SendStatus =
  let r = s.q.push(Message(kind: kind, data: data), overflow)
  case r
  of prOk:
    discard atomicFetchAdd(s.hub.stats.messagesOut, int64(1), moRelaxed)
    discard atomicFetchAdd(s.hub.stats.bytesOut, int64(data.len), moRelaxed)
    result = ssSent
  of prCoalesced:
    discard atomicFetchAdd(s.hub.stats.messagesOut, int64(1), moRelaxed)
    discard atomicFetchAdd(s.hub.stats.bytesOut, int64(data.len), moRelaxed)
    result = ssCoalesced
  of prFull: result = ssDropped
  of prClosed: result = ssClosed

proc join*(s: Session; topic: string): bool = s.hub.join(s, topic)
proc leave*(s: Session; topic: string) = s.hub.leave(s, topic)

proc publish*(s: Session; topic: string; m: Message;
              exceptSocketId = ""): PublishStats =
  s.hub.publish(topic, m, exceptSocketId)

proc publish*(s: Session; topic: string; kind: Kind; data: string): PublishStats =
  s.hub.publish(topic, Message(kind: kind, data: data))

proc close*(s: Session; code = wscNormal; reason = "") =
  ## Ask the writer to close. Idempotent; a peer close has already set state 2.
  if atomicLoad(s.state, moAcquire) == 2: return
  if atomicLoad(s.state, moAcquire) == 1: return
  atomicStore(s.state, 1, moRelease)
  discard s.q.pushControl(Message(kind: kClose, code: code, reason: reason))

proc writerLoop(s: Session; w: sink Writer; cfg: Config) {.passive.} =
  var fw = initFrameWriter(w, wrServer)
  var batch: array[64, Message] = default(array[64, Message])
  if cfg.writeMs > 0:
    try: fw.renew(afterMs(cfg.writeMs))
    except ErrorCode: discard
  while true:
    let dl = if cfg.pingEveryMs > 0: afterMs(cfg.pingEveryMs) else: never
    let n = s.q.popBatch(batch, dl)
    if n == 0:
      if s.q.isClosed(): break
      if cfg.pingEveryMs > 0:
        if cfg.idleMs > 0:
          let idleNs = int64(monoNow()) - atomicLoad(s.lastSeen, moAcquire)
          if idleNs > int64(cfg.idleMs) * 1_000_000:
            safeClose(fw, wscGoingAway, "")
            discard cShutdown(s.fd, ShutRdWr)
            break
        try:
          fw.sendFrame(opPing, "", flush = true)
        except ErrorCode:
          break
      continue
    var closed = false
    if cfg.writeMs > 0:
      try: fw.renew(afterMs(cfg.writeMs))
      except ErrorCode: closed = true
    var i = 0
    while not closed and i < n:
      let m = batch[i]
      try:
        case m.kind
        of kClose:
          fw.close(if m.code != 0: m.code else: wscNormal, m.reason)
          closed = true
        of kPing:
          fw.sendFrame(opPing, m.data, flush = false)
        of kPong:
          fw.sendFrame(opPong, m.data, flush = false)
        of kText:
          fw.sendFrame(opText, m.data, flush = false)
        of kBinary:
          fw.sendFrame(opBinary, m.data, flush = false)
      except ErrorCode:
        closed = true
      inc i
      if closed: break
    if not closed:
      try:
        fw.flush()
      except ErrorCode:
        closed = true
    if closed: break
  s.q.close()
  safeClose(fw, wscNormal, "")
  discard cShutdown(s.fd, ShutRdWr)
  s.hub.remove(s)

proc runSession*(fd: cint; rd: sink Reader; wr: sink Writer; hub: Hub;
                 handler: WsHandler; info: SessionInfo) {.passive.} =
  ## Split the connection and run one session. The reader is the handler's
  ## task; the writer owns a duplicated descriptor. No fallback: without a fd
  ## dup the session cannot be run safely, so it is closed.
  let wfd = cDup(fd)
  if wfd < 0:
    try:
      wr.close()
      rd.close()
    except ErrorCode:
      discard
    return
  detachWriter(wr)
  var wrReader = Reader()
  var writer = Writer()
  try:
    (wrReader, writer) = openStreams(wfd, never)
    wrReader.close()
  except ErrorCode:
    try:
      rd.close()
    except ErrorCode:
      discard
    return
  try:
    rd.renew(never)
  except ErrorCode:
    try:
      writer.abort()
      rd.close()
    except ErrorCode:
      discard
    return
  let fr = initFrameReader(rd, wrServer, hub.cfg.maxMessage, 0)
  let s = newSession(hub, info, fd, fr)
  if not hub.add(s):
    try:
      writer.close()
    except ErrorCode:
      discard
    return
  submit(delay(writerLoop(s, writer, hub.cfg)), -1)
  handler(s)
  if atomicLoad(s.state, moAcquire) == 0:
    s.close(wscNormal, "")
  hub.remove(s)
