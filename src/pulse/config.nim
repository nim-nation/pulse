## pulse/config — values a hub is built with. No globals.

import ./queue

type
  Config* = object
    maxMessage*: int = 1 shl 20
    maxQueueBytes*: int = 64 * 1024
    maxQueueMessages*: int = 1024
    overflow*: Overflow = ofDropNewest
    pingEveryMs*: int = 20_000
    idleMs*: int = 60_000
    closeMs*: int = 5_000
    maxSessions*: int = 10_000
    maxTopics*: int = 64
    writeMs*: int = 10_000

  TopicConfig* = object
    ## Per-topic policy. The queue is per session, so `maxQueueBytes` is the
    ## hub's; the policy and coalescing are the topic's.
    overflow*: Overflow
    coalesce*: bool

  Stats* = object
    sessionsOpen*: int64
    sessionsTotal*: int64
    messagesIn*: int64
    bytesIn*: int64
    messagesOut*: int64
    bytesOut*: int64
    dropped*: int64
    coalesced*: int64
    closedSlow*: int64

  PublishStats* = object
    delivered*: int
    coalesced*: int
    dropped*: int
    closed*: int

  SendStatus* = enum
    ssSent
    ssCoalesced
    ssDropped
    ssClosed

proc defaultConfig*(): Config =
  Config()
