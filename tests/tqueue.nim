import std/[assertions, syncio, threadpool, atomics, ioring]
import pulse/queue
import pulse/ws

var checks = 0
proc check(cond: bool; what: string) =
  inc checks
  if not cond: raiseAssert("FAIL: " & what)

proc drain(q: Queue; n: int): seq[string] =
  result = @[]
  var batch: array[8, Message] = default(array[8, Message])
  var got = 0
  while got < n:
    let k = q.popBatch(batch, afterMs(1000))
    if k == 0: break
    var i = 0
    while i < k:
      result.add batch[i].data
      got += 1
      inc i

var wakeFlag: int = 0
var blockFlag: int = 0

proc consumer(q: Queue) {.passive.} =
  var batch: array[8, Message] = default(array[8, Message])
  let n = q.popBatch(batch, never)
  assert n == 1 and batch[0].data == "wake"
  atomicStore(wakeFlag, 1, moRelease)

proc blockingProducer(q: Queue) {.passive.} =
  let ok = q.pushBlocking(Message(kind: kText, data: "blocked"))
  assert ok
  atomicStore(blockFlag, 1, moRelease)

proc main() =
  let q = newQueue(4, 1000)

  check(q.push(Message(kind: kText, data: "a"), ofDropNewest) == prOk, "push a")
  check(q.push(Message(kind: kText, data: "b"), ofDropNewest) == prOk, "push b")
  check(q.len == 2, "two queued")
  check(q.drain(2) == @["a", "b"], "FIFO order")

  # Coalescing: the newest value with the same key wins, in place.
  check(q.push(Message(kind: kText, data: "v1", coalesceKey: "state"),
               ofDropNewest) == prOk, "push state v1")
  check(q.push(Message(kind: kText, data: "v2", coalesceKey: "state"),
               ofDropNewest) == prCoalesced, "coalesce state v2")
  check(q.drain(1) == @["v2"], "coalesced payload")
  check(q.stats().coalesced == 1, "coalesced counter")

  # dropNewest leaves the queue alone.
  let small = newQueue(1, 1000)
  check(small.push(Message(kind: kText, data: "one"), ofDropNewest) == prOk,
        "one")
  check(small.push(Message(kind: kText, data: "two"), ofDropNewest) == prFull,
        "two dropped")
  check(small.drain(1) == @["one"], "oldest survives")

  # dropOldest keeps the newest.
  let old = newQueue(1, 1000)
  discard old.push(Message(kind: kText, data: "one"), ofDropOldest)
  check(old.push(Message(kind: kText, data: "two"), ofDropOldest) == prOk,
        "two accepted")
  check(old.drain(1) == @["two"], "newest survives")
  check(old.stats().dropped == 1, "dropped counter")

  # Control frames jump the data queue.
  let ctl = newQueue(4, 1000)
  discard ctl.push(Message(kind: kText, data: "data"), ofDropNewest)
  check(ctl.pushControl(Message(kind: kPong, data: "pong")), "control pushed")
  check(ctl.drain(2) == @["pong", "data"], "control first")

  # The writer parks and a producer wakes it.
  submit(delay(consumer(q)), 0)
  let start = monoNow()
  while atomicLoad(wakeFlag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 2000: break
  # The consumer is parked; push wakes it.
  check(q.push(Message(kind: kText, data: "wake"), ofDropNewest) == prOk,
        "wake push")
  while atomicLoad(wakeFlag, moAcquire) == 0:
    if millisUntil(monoNow(), start) > 4000: break
  check(atomicLoad(wakeFlag, moAcquire) == 1, "consumer was woken")

  # pushBlocking parks while full and resumes after a pop.
  let full = newQueue(1, 1000)
  discard full.push(Message(kind: kText, data: "first"), ofDropNewest)
  submit(delay(blockingProducer(full)), 1)
  var batch: array[1, Message] = default(array[1, Message])
  check(full.popBatch(batch, never) == 1 and batch[0].data == "first",
        "pop unblocks")
  let start2 = monoNow()
  while atomicLoad(blockFlag, moAcquire) == 0:
    if millisUntil(monoNow(), start2) > 4000: break
  check(atomicLoad(blockFlag, moAcquire) == 1, "blocked producer resumed")

  # close wakes a parked writer with 0.
  let closed = newQueue(1, 1000)
  closed.close()
  var b2: array[1, Message] = default(array[1, Message])
  check(closed.popBatch(b2, afterMs(100)) == 0, "closed queue returns 0")

  echo "ok: ", checks, " checks"

main()

{.feature: "assumeSync".}
