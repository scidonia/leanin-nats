/-
  WS8b — A finite drain deadline ends the drain cleanly while the PONG is held.

  Actor: a NATS application using a WS client.
  Boundary: the public `Client.flush`, `Client.drain`, and `Client.waitClosed`.
  Given: the loopback peer answered the establishing flush's `PING` and is
  scripted to hold the next `PONG` without ever releasing it.
  When: the application calls `Client.drain` with a finite deadline.
  Then: the peer reads the drain's `PING` and holds its `PONG`; the drain is
  still unresolved before its 400 ms deadline elapses, and returns `.ok ()` no
  sooner than that deadline and within the check's bounded wait, and
  `waitClosed` returns `none`, while the peer's `PONG` count remains at the
  establishing flush's one and the held write has not happened.

  The establishing flush is the positive control on the peer's own `PONG`
  counter: it shows the peer answers a `PING` at all.  After the drain returns,
  the same counter is unchanged and the held write has not happened, so the
  clean end came from the deadline rather than from an acknowledgement.  The
  wait is a floor as well as an upper bound: a drain that returned before its
  deadline would have ended on something other than the deadline.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractLifecyclePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "drain: the finite deadline ends the drain cleanly while the peer holds its PONG"

/-- The drain's own deadline: finite, and the only path to a clean end while the
peer withholds the `PONG`. -/
private def drainTimeoutMs : Nat := 400

/-- The elapsed floor on the drain's completion.  While the peer holds the
`PONG`, the drain's own deadline is the only path to a clean end, so the drain
cannot return before the deadline elapses. -/
private def drainFloorMs : Nat := drainTimeoutMs

/-- When the drain is observed still unresolved: while its deadline is still
running, and far enough before it that the observation is unambiguously inside
the wait. -/
private def unresolvedAtMs : Nat := drainTimeoutMs / 2

/-- How long the peer's reading of the drain's `PING` is awaited. -/
private def pingDeadlineMs : Nat := 2000

/-- How long the peer's confirmation of the establishing flush's `PONG` is
awaited. -/
private def pongDeadlineMs : Nat := 2000

/-- The upper bound on the drain's completion.  It is well beyond the drain's
deadline, so a drain that honours its deadline returns inside it and a drain
that ignores it does not. -/
private def drainBoundMs : Nat := 2500

/-- How long `waitClosed` is awaited. -/
private def closeDeadlineMs : Nat := 2000

/-- Start the client against the drain peer. -/
private def startClient (peer : DrainPeer) : IO Client := do
  match ← start { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the client did not start against the drain peer: {error}")

/-- Drive the application's side and state the property. -/
private def exercise (peer : DrainPeer) : IO Unit := do
  let client ← startClient peer
  let mut draining : Option (Task (Except IO.Error (Except ClientError Unit))) := none
  try
    match ← client.flush 2000 with
    | .error error => throw (IO.userError s!"the establishing flush failed: {error}")
    | .ok () => pure ()
    -- Positive control: the peer answers a PING and its PONG is written.
    if !(← Nats.Transport.WS.Test.awaitPromise peer.firstPongSent pongDeadlineMs) then
      throw (IO.userError
        s!"setup: the peer did not confirm the establishing flush's PONG within {pongDeadlineMs} ms")
    let pongsBefore ← peer.pongsWritten.get
    if pongsBefore != 1 then
      throw (IO.userError
        s!"setup: the peer wrote {pongsBefore} PONGs before the drain, expected the establishing flush's one")
    let completedAt ← IO.mkRef (0 : Nat)
    let started ← IO.monoMsNow
    let task ← IO.asTask do
      let result ← client.drain drainTimeoutMs
      completedAt.set (← IO.monoMsNow)
      return result
    draining := some task
    -- Floor, observed while the wait is still in progress: the held PONG
    -- leaves the deadline as the only clean path, so before it elapses the
    -- drain must still be unresolved.  An immediate close is caught here
    -- rather than at the bound below.
    Nats.Transport.WS.Test.sleepMillis unresolvedAtMs
    if ← IO.hasFinished task then
      let finished ← completedAt.get
      let observedAt ← if finished == 0 then IO.monoMsNow else pure finished
      throw (IO.userError
        s!"the drain completed after {observedAt - started} ms, before its {drainFloorMs} ms deadline elapsed")
    if !(← Nats.Transport.WS.Test.awaitPromise peer.secondPingSeen pingDeadlineMs) then
      throw (IO.userError
        s!"the peer never read the drain's PING within {pingDeadlineMs} ms")
    match ← Nats.Transport.WS.Test.awaitWithin task drainBoundMs with
    | none =>
      throw (IO.userError
        s!"the drain did not return within {drainBoundMs} ms while the peer held its PONG; the finite deadline did not end it")
    | some (.error failure) =>
      throw (IO.userError s!"the drain task failed: {failure}")
    | some (.ok (.error error)) =>
      throw (IO.userError
        s!"the drain failed instead of ending cleanly at its deadline: {error}")
    | some (.ok (.ok ())) => pure ()
    -- The completion time is the task's own, so a stalled observer cannot
    -- stretch it past the floor.
    let finished ← completedAt.get
    let elapsed := finished - started
    if elapsed < drainFloorMs then
      throw (IO.userError
        s!"the drain completed after {elapsed} ms, before its {drainFloorMs} ms deadline elapsed")
    if elapsed > drainBoundMs then
      throw (IO.userError
        s!"the drain completed after {elapsed} ms, past the {drainBoundMs} ms bound")
    -- The clean end must not be the withheld acknowledgement.
    if ← IO.Promise.isResolved peer.pongSent then
      throw (IO.userError
        "the peer wrote the held PONG, so the drain's clean end cannot be attributed to the deadline")
    let pongsAfter ← peer.pongsWritten.get
    if pongsAfter != pongsBefore then
      throw (IO.userError
        s!"the peer's PONG count moved from {pongsBefore} to {pongsAfter} while it was holding the drain PONG")
    let closing ← IO.asTask client.waitClosed
    match ← Nats.Transport.WS.Test.awaitWithin closing closeDeadlineMs with
    | none =>
      throw (IO.userError
        s!"waitClosed did not report the end within {closeDeadlineMs} ms")
    | some (.error failure) =>
      throw (IO.userError s!"waitClosed failed: {failure}")
    | some (.ok none) => pure ()
    | some (.ok (some cause)) =>
      throw (IO.userError s!"waitClosed reported a cause: {cause}")
  finally
    IO.Promise.resolve () peer.releasePong
    match draining with
    | some task =>
      let _ ← Nats.Transport.WS.Test.awaitWithin task 3000
      pure ()
    | none => pure ()
    let _ ← client.close

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← DrainPeer.start
  let outcome ← try
      Nats.Transport.WS.Test.tryIO (exercise peer)
    finally
      DrainPeer.shutdown peer
  report checkName (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
