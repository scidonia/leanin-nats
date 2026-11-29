/-
  WS8a — A drain waits for a pending request and the peer's PONG.

  Actor: a NATS application using a WS client.
  Boundary: the public `Client.request`, `Client.flush`, `Client.drain`, and
  `Client.waitClosed`.
  Given: an unanswered request is pending after an establishing flush (its task
  is observed unfinished before the drain starts), and the loopback peer is
  scripted to hold the next `PONG` until an explicit release.
  When: the application calls `Client.drain` with a finite deadline.
  Then: the peer reads the drain's `PING` and holds its `PONG`; the request
  settles as `.ok (.error .timeout)` while the drain remains unresolved; after
  the peer releases and confirms the `PONG`, the drain returns `.ok ()` and
  `waitClosed` returns `none`.

  Each part is asserted at its own observation: the request's settled result,
  the drain task's unfinished state after that settlement while the PONG is
  still held, the peer's recorded `PONG` write, the drain's own result, and the
  end's cause.  The request's unfinished state after the establishing flush is
  a setup control, not the property: a request that settled there is reported
  as a setup failure rather than as a failed assertion.  Every wait is
  bounded.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractLifecyclePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "drain: a pending request times out while the peer holds the drain PONG, and only the PONG's release completes the drain"

/-- The subject the application requests on; the peer answers nothing. -/
private def subject : String := "transport.contracts.drain-pending"

/-- The request's payload. -/
private def requestPayload : ByteArray := "unanswered".toUTF8

/-- The request's own deadline: finite, so an unanswered request settles
without any help from the drain. -/
private def requestTimeoutMs : Nat := 600

/-- The drain's deadline: well beyond the request's, so the request's timeout,
not the drain's, is the settlement observed while the PONG is held. -/
private def drainTimeoutMs : Nat := 4000

/-- How long the peer's reading of the drain's `PING` is awaited. -/
private def pingDeadlineMs : Nat := 2000

/-- How long the request's settlement is awaited. -/
private def settleDeadlineMs : Nat := 3000

/-- How long the peer's confirmation that it wrote the drain `PONG` is awaited. -/
private def pongDeadlineMs : Nat := 2000

/-- How long the drain's completion after the `PONG` is awaited. -/
private def drainDeadlineMs : Nat := 2000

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
    let call ← IO.asTask (client.request subject requestPayload requestTimeoutMs)
    match ← client.flush 2000 with
    | .error error => throw (IO.userError s!"the establishing flush failed: {error}")
    | .ok () => pure ()
    -- Positive control for the peer: the establishing flush's PONG was written.
    if !(← Nats.Transport.WS.Test.awaitPromise peer.firstPongSent pongDeadlineMs) then
      throw (IO.userError
        s!"setup: the peer did not confirm the establishing flush's PONG within {pongDeadlineMs} ms")
    let pings ← peer.pings.get
    let pongs ← peer.pongsWritten.get
    if pings != 1 then
      throw (IO.userError s!"setup: the peer read {pings} PINGs before the drain, expected one")
    if pongs != 1 then
      throw (IO.userError
        s!"setup: the peer wrote {pongs} PONGs before the drain, expected the establishing flush's one")
    -- Setup control: the unanswered request is still pending after the
    -- establishing flush.  A request that settled early is a setup failure,
    -- not the pending-request property.
    if ← IO.hasFinished call then
      throw (IO.userError
        "setup: the request was no longer pending after the establishing flush, so the drain had no pending request to wait for")
    let task ← IO.asTask (client.drain drainTimeoutMs)
    draining := some task
    if !(← Nats.Transport.WS.Test.awaitPromise peer.secondPingSeen pingDeadlineMs) then
      throw (IO.userError
        s!"the peer never read the drain's PING within {pingDeadlineMs} ms")
    -- The request's own deadline must settle it while the PONG is held.
    match ← Nats.Transport.WS.Test.awaitWithin call settleDeadlineMs with
    | none =>
      throw (IO.userError
        s!"the request did not settle within {settleDeadlineMs} ms")
    | some (.error failure) =>
      throw (IO.userError s!"the request task failed: {failure}")
    | some (.ok (.error refusal)) =>
      throw (IO.userError s!"the request was refused: {refusal}")
    | some (.ok (.ok (.ok msg))) =>
      throw (IO.userError
        s!"the unanswered request was answered on {repr (Nats.Transport.WS.Test.subjectText msg)}")
    | some (.ok (.ok (.error .timeout))) => pure ()
    | some (.ok (.ok (.error error))) =>
      throw (IO.userError s!"the request settled as {repr error}, not timeout")
    -- The request gate has cleared; the held PONG is the remaining gate.
    if ← IO.hasFinished task then
      match ← IO.wait task with
      | .ok (.ok ()) =>
        throw (IO.userError
          "the drain ended while the peer still held its PONG and the request had only just timed out")
      | .ok (.error error) =>
        throw (IO.userError
          s!"the drain failed while the peer still held its PONG: {error}")
      | .error failure =>
        throw (IO.userError s!"the drain task failed: {failure}")
    IO.Promise.resolve () peer.releasePong
    if !(← Nats.Transport.WS.Test.awaitPromise peer.pongSent pongDeadlineMs) then
      throw (IO.userError
        s!"the peer did not confirm writing the drain's PONG within {pongDeadlineMs} ms")
    match ← Nats.Transport.WS.Test.awaitWithin task drainDeadlineMs with
    | none =>
      throw (IO.userError
        s!"the drain did not return within {drainDeadlineMs} ms after the PONG")
    | some (.error failure) =>
      throw (IO.userError s!"the drain task failed: {failure}")
    | some (.ok (.error error)) =>
      throw (IO.userError s!"the drain failed: {error}")
    | some (.ok (.ok ())) => pure ()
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
