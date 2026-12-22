import NatsTransport.LeanIn.Client
import Nats.JetStream.Delivery
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Runtime.Push
import Nats.JetStream.Runtime.Flow
import Nats.JetStream.Runtime.Pull
import LeanIn.Async
import LeanIn.Async.Op
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Time
import LeanIn.Task.Error

/-!
# The JetStream runtime loops over the LeanIn carrier

The core `Nats.JetStream.Runtime/{Push,Flow,Pull}` loops take their transport
surface as a parameter: plain `IO` operations over some client, subscription and
error type.  This module supplies that surface for the LeanIn client and runs
each loop's own `run` unchanged, so which deliveries are read, when a control
message is answered, and which settlement a handler's outcome publishes stay
the core runtime's decisions, not a second model.

**How a callback reaches the client.**  The core loop runs on a blocking-pool
thread, because its callbacks are synchronous `IO`.  A client operation is a
`LeanIn.Task.EAsync`: it has to run on the worker lane that owns the client's
connection, so `runClient` spawns the operation through `Runtime.Spawn.spawn`
on the handle executor's worker lane and waits on an `IO.Promise` the
operation's continuation resolves; the core-side thread is the only waiter.
The executor is never driven from a callback, and no callback creates or shuts
down the handle, the pool or the client.

**Ownership.**  Each entrypoint takes the caller's `Runtime.Handle` and
`Runtime.BlockingPool`, and the caller-owned `Client`.  The core loop's
completion ends this module's job; the handle, the pool and the client stay the
caller's to stop, shut down and close, in that order.  A client failure the
core surface can carry is the core failure's own typed `ConnectionError`; a pool
submission failure rides in the entrypoint's outer `Task.EAsync IO.Error`.

The pull loop observes an end without waiting for it.
`Connection.waitClosedDetailed` on the handle's connection blocks until the
connection ends, so the entrypoint starts it once as its own task and each
admission reads that task's cell without parking: unresolved is still open, a
resolved clean end is `none`, and a resolved cause is its text.

This is a transport adapter, not an advertised route.
-/

namespace Nats
namespace Transport
namespace LeanIn
namespace JetStreamRuntime

open _root_.LeanIn

/-! ## The callback bridge -/

/-- Run a plain `IO` action on this module's outer error channel. -/
private def liftIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Re-expose a computation's typed failure as its `Except` value, so the
entrypoint can clean up before it reports the failure. -/
private def capture {ε : Type} {α : Type}
    (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Start one client computation on the handle executor's worker lane and block
the calling (core loop) thread until its continuation delivers the result.

The computation runs with the worker lane's context, so a client operation
started on that executor's worker lane satisfies its owner-lane check; the
continuation resolves the promise, and the calling thread is the only reader of
that promise.  Nothing here drives the executor or waits on the client from
inside a callback. -/
private def runClient {α : Type} {cap : Nat}
    (handle : Runtime.Handle LeanIn.Task.Item cap)
    (op : LeanIn.Task.Async α) : IO α := do
  let promise ← (IO.Promise.new (α := Option α) : IO (IO.Promise (Option α)))
  let computation : LeanIn.Task.Async Unit := do
    let value ← op
    LeanIn.Task.Async.ofIO (IO.Promise.resolve (some value) promise)
  let _ ← Runtime.Spawn.spawn handle.e .normal computation
  match ← IO.wait (IO.Promise.result? promise) with
  | some (some value) => pure value
  | _ =>
    throw (IO.userError
      "the JetStream runtime adapter was resumed without a client result")

/-! ## The settlement body -/

/-- The acknowledgement body a settlement command publishes.  A negative
acknowledgement is immediate and a working acknowledgement keeps the delivery
pending, which is `-NAK` and `+WPI` respectively. -/
private def acknowledgementBody : Nats.JetStream.Delivery.Settlement → ByteArray
  | .ack => Nats.JetStream.Ack.AckKind.body .ack
  | .nak _ => Nats.JetStream.Ack.AckKind.body .nak
  | .working _ => Nats.JetStream.Ack.AckKind.body .inProgress
  | .term => Nats.JetStream.Ack.AckKind.body .term

/-! ## Push -/

namespace Push

/-- The push runtime's transport surface over one LeanIn client.  `next` has no
error channel in the core surface; `Subscription.next` builds its result with
`EAsync.ofAsync`, so its typed error can never be produced, and an unexpected
one is raised rather than turned into a silent end. -/
private def ops {cap : Nat} (handle : Runtime.Handle LeanIn.Task.Item cap)
    (nowMs : IO Nat) :
    Nats.JetStream.Runtime.Push.Ops Client Subscription ConnectionError where
  subscribe := fun client subject => runClient handle (Client.subscribe client subject)
  unsubscribe := fun client subscription =>
    runClient handle (Client.unsubscribe client subscription)
  next := fun subscription => do
    match ← runClient handle (Subscription.next subscription) with
    | .ok message => pure message
    | .error error =>
      throw (IO.userError s!"the subscription read failed: {error.message}")
  settle := fun client subject settlement =>
    runClient handle (Client.publish client subject (acknowledgementBody settlement))
  nowMs := nowMs
  flush := fun client timeoutMs =>
    runClient handle (Connection.flush (Client.connection client) timeoutMs)
  errorMessage := fun error => error.message

/-- Run the core push loop's unchanged `run` on `pool`, bridging its transport
callbacks to `client`.  The core runtime's config, handler and result are
forwarded unchanged; a pool submission failure is the outer error, and a
client refusal stays inside the core failure the loop reports. -/
def run {cap : Nat} (handle : Runtime.Handle LeanIn.Task.Item cap)
    (pool : Runtime.BlockingPool) (client : Client)
    (config : Nats.JetStream.Runtime.Push.Config)
    (handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome) :
    LeanIn.Task.EAsync IO.Error
      (Except (Nats.JetStream.Runtime.Push.Failure ConnectionError) Unit) := do
  let hooks ← (liftIO Runtime.Hooks.new : LeanIn.Task.EAsync IO.Error Runtime.Hooks)
  Runtime.spawnBlockingE pool hooks
    (Nats.JetStream.Runtime.Push.run (ops handle IO.monoMsNow) client config handler)

end Push

/-! ## Flow -/

namespace Flow

/-- The flow loop's transport surface: the push surface, the empty-body control
reply, and a bounded read.  The bounded read races the subscription's next
message against the run's clock; a read that loses the race is cancelled before
it can take a value, so a message already handed over stays in the mailbox for
the recheck.  The timeout is therefore not silence by itself: the mailbox is
read nonblocking first, so a delivery that was already handed over is returned
instead of being lost to the cancelled take. -/
private def ops {cap : Nat} (handle : Runtime.Handle LeanIn.Task.Item cap)
    (clock : Runtime.Clock) (nowMs : IO Nat) :
    Nats.JetStream.Runtime.Flow.Ops Client Subscription ConnectionError where
  push := Push.ops handle nowMs
  reply := fun client subject =>
    runClient handle (Client.publish client subject ByteArray.empty)
  nextWithin := fun subscription timeoutMs => do
    let bounded : LeanIn.Task.Async (Option (Except ConnectionError (Option Nats.Msg))) :=
      Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat timeoutMs)
        (Subscription.next subscription)
    match ← runClient handle bounded with
    | none =>
      -- The bounded take was cancelled while any delivery already handed to the
      -- mailbox stayed queued. Recheck it before reporting the bound; only an
      -- open mailbox with nothing queued is silent, and an ended mailbox is a
      -- clean end. This mirrors the TCP adapter's queued-message check.
      match ← runClient handle (Subscription.tryNext subscription) with
      | .ok (.message message) => pure (.ok (.message message))
      | .ok .ended => pure (.ok .ended)
      | .ok .empty => pure (.ok .silent)
      | .error error => pure (.error error)
    | some (.ok (some message)) => pure (.ok (.message message))
    | some (.ok none) => pure (.ok .ended)
    | some (.error error) => pure (.error error)

/-- Run the core flow loop's unchanged `run` on `pool` through the private
runner every Flow entrypoint shares, with the supplied clock and monotone-now
reading. -/
private def runWith {cap : Nat} (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (nowMs : IO Nat) (handle : Runtime.Handle LeanIn.Task.Item cap)
    (pool : Runtime.BlockingPool) (client : Client)
    (config : Nats.JetStream.Runtime.Flow.Config)
    (handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome) :
    LeanIn.Task.EAsync IO.Error
      (Except (Nats.JetStream.Runtime.Flow.Failure ConnectionError)
        Nats.JetStream.Runtime.Flow.Report) :=
  Runtime.spawnBlockingE pool hooks
    (Nats.JetStream.Runtime.Flow.run (ops handle clock nowMs) client config handler)

/-- Run the core flow loop's unchanged `run` on `pool`, bridging its transport
callbacks to `client`.  The heartbeat bound is measured on one live clock for
the run; the core runtime's config, handler and result are forwarded
unchanged. -/
def run {cap : Nat} (handle : Runtime.Handle LeanIn.Task.Item cap)
    (pool : Runtime.BlockingPool) (client : Client)
    (config : Nats.JetStream.Runtime.Flow.Config)
    (handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome) :
    LeanIn.Task.EAsync IO.Error
      (Except (Nats.JetStream.Runtime.Flow.Failure ConnectionError)
        Nats.JetStream.Runtime.Flow.Report) := do
  let hooks ← (liftIO Runtime.Hooks.new : LeanIn.Task.EAsync IO.Error Runtime.Hooks)
  let clock := Runtime.Clock.live hooks
  runWith hooks clock IO.monoMsNow handle pool client config handler

end Flow

/-! ## The test-only Flow clock seam -/

namespace Testing

/-- **Test-only:** run the same real Flow implementation as `Flow.run` with the
supplied heartbeat clock and monotone-now reading.

The core loop, the adapter callbacks, the supplied config and the supplied
handler are the production ones; only the clock the bounded read races against
and the `nowMs` the nested push operations read are replaced.  `Flow.run` passes
the live clock and `IO.monoMsNow`, so a production run never observes this seam.
A caller must control and advance the supplied clock explicitly. -/
def runFlowWithClock {cap : Nat} (clock : Runtime.Clock) (nowMs : IO Nat)
    (handle : Runtime.Handle LeanIn.Task.Item cap)
    (pool : Runtime.BlockingPool) (client : Client)
    (config : Nats.JetStream.Runtime.Flow.Config)
    (handler : Nats.Msg → Option Nats.JetStream.Ack.AckAddress →
      IO Nats.JetStream.Runtime.Push.Outcome) :
    LeanIn.Task.EAsync IO.Error
      (Except (Nats.JetStream.Runtime.Flow.Failure ConnectionError)
        Nats.JetStream.Runtime.Flow.Report) := do
  let hooks ← (liftIO Runtime.Hooks.new : LeanIn.Task.EAsync IO.Error Runtime.Hooks)
  Flow.runWith hooks clock nowMs handle pool client config handler

end Testing

/-! ## Pull -/

namespace Pull

/-- Read the end watcher without waiting: an unresolved cell is an open client,
a resolved clean end is `none`, and a resolved cause is its text. -/
private def endedValue
    (watcher : LeanIn.Task.Task (Except ConnectionError (Option ConnectionError))) :
    IO (Option (Option String)) := do
  match ← LeanIn.Task.Join.value? watcher.cell with
  | none => pure none
  | some (.ok none) => pure (some none)
  | some (.ok (some cause)) => pure (some (some cause.message))
  | some (.error error) => pure (some (some error.message))

/-- The pull loop's transport surface: the client's one-shot fetch on the
consumer, the settlement publication, the monotonic clock, and the nonblocking
end observation. -/
private def ops {cap : Nat} (handle : Runtime.Handle LeanIn.Task.Item cap)
    (watcher : LeanIn.Task.Task (Except ConnectionError (Option ConnectionError)))
    (stream consumer : String) :
    Nats.JetStream.Runtime.Pull.Ops Client ConnectionError where
  fetch := fun client request timeoutMs =>
    runClient handle (Client.fetch client stream consumer request timeoutMs)
  settle := fun client subject settlement =>
    runClient handle (Client.publish client subject (acknowledgementBody settlement))
  nowMs := IO.monoMsNow
  ended := fun _ => endedValue watcher

/-- Run the core pull loop's unchanged `run` on `pool`, bridging its transport
callbacks to `client`.  The end watcher is started once for the run and retired
when the loop returns, so the observation outlives no callback. -/
def run {cap : Nat} (handle : Runtime.Handle LeanIn.Task.Item cap)
    (pool : Runtime.BlockingPool) (client : Client)
    (stream consumer : String)
    (config : Nats.JetStream.Runtime.Pull.Config)
    (handler : Nats.JetStream.Ack.AckAddress → Nats.Msg →
      IO Nats.JetStream.Runtime.Pull.Outcome) :
    LeanIn.Task.EAsync IO.Error
      (Except (Nats.JetStream.Runtime.Pull.Failure ConnectionError)
        Nats.JetStream.Runtime.Pull.End) := do
  let hooks ← (liftIO Runtime.Hooks.new : LeanIn.Task.EAsync IO.Error Runtime.Hooks)
  let watcher ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.spawn
      (Connection.waitClosedDetailed (Client.connection client)) :
      LeanIn.Task.Async
        (LeanIn.Task.Task
          (Except ConnectionError (Option ConnectionError))))
  let outcome ← capture
    (Runtime.spawnBlockingE pool hooks
      (Nats.JetStream.Runtime.Pull.run
        (ops handle watcher stream consumer) client config handler))
  liftIO (LeanIn.Task.Task.cancel watcher (Runtime.sharedPush handle.e) (.ok none))
  match outcome with
  | .error error => throw error
  | .ok result => pure result

end Pull

end JetStreamRuntime
end LeanIn
end Transport
end Nats
