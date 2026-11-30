/-
  A slow service handler does not block an unrelated caller's request.

  Actor: an NATS caller using the public `Nats.Transport.TCP.Client.request`
  against a service application started with `Nats.Transport.TCP.Service.start`.
  Boundary: the caller's public TCP request/reply path through the local peer.

  Given: one caller client; its slow exact-key request is already in flight, the
  slow handler has signalled entry while waiting on the unresolved
  test-controlled release promise, the peer has parsed that slow request, and
  the latch is still closed; an unrelated fast exact-key handler returns
  distinctive bytes; and a loopback peer that parses request reply fields and
  response `PUB` fields.

  When: the caller issues the fast request while the slow handler still holds
  that unresolved latch.  That is the scenario's one boundary action.

  Then: the fast request must receive its own distinctive payload before the
  release, with the peer-observed response `PUB.subject` equal to that fast
  request's parsed reply field; after the release, the slow request must receive
  its own different payload with its own parsed reply field equal to the
  response `PUB.subject`.  The two reply fields differ, so neither request's
  answer can satisfy the other's relation.

  Both operands of each relation are read from bytes that crossed the peer's
  socket: the reply field and payload from the caller's own request `PUB`, and
  the answer's subject and payload from every response `PUB` the service
  emitted.  The fast assertion is made while the slow handler's latch is still
  closed, so a service that admits a request only after the previous handler has
  returned cannot satisfy it.
-/
import NatsTransport.Service
import NatsTransportTest.Checks
import NatsTransportTest.ContractServicePeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "service: a slow handler does not block an unrelated caller's request"

/-- The exact subject whose handler holds the latch until it is released. -/
private def slowSubject : String := "transport.contracts.concurrency.slow"

/-- The exact subject whose handler answers at once: the unrelated request. -/
private def fastSubject : String := "transport.contracts.concurrency.fast"

/-- The slow request's payload. -/
private def slowPayload : ByteArray := "slow request".toUTF8

/-- The fast request's payload.  Distinctive, so the peer's parsed request on
each subject is tied to the caller's own input. -/
private def fastPayload : ByteArray := "fast request".toUTF8

/-- What the slow handler answers once it is released: this exact byte string,
and only this one, is the slow request's expected payload. -/
private def slowAnswer : ByteArray := "the slow handler's answer".toUTF8

/-- What the fast handler answers: a different byte string, so an answer
cross-associated between the two requests cannot satisfy this request's
expected-payload relation. -/
private def fastAnswer : ByteArray := "the fast handler's answer".toUTF8

/-- How long the check waits for the slow handler to signal its entry.  Finite,
so a request that never reaches the handler fails the check instead of hanging
it. -/
private def entryDeadlineMs : Nat := 3000

/-- The caller's deadline for the fast request.  Finite and well above the
loopback round trip, so an answer that does not arrive while the latch is
closed fails the check rather than hanging it. -/
private def fastTimeoutMs : Nat := 2000

/-- The caller's deadline for the slow request.  Finite and above the fast
request's deadline, so the slow request is still pending when a red observation
closes the latch and has been answered by the time the run checks it. -/
private def slowTimeoutMs : Nat := 8000

/-- How long the check waits for the slow request to settle after the release. -/
private def slowDeadlineMs : Nat := 5000

/-- How long the handler waits for its release before reporting that it never
came.  Generous, so only a run whose release is never resolved reaches it. -/
private def releaseDeadlineMs : Nat := 30000

/-- Poll `ready` until it holds or `deadlineMs` passes.  Each wait is bounded
without leaving a losing task behind. -/
private partial def pollUntil (deadlineMs : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  else if (← IO.monoMsNow) ≥ deadlineMs then
    return false
  else do
    sleepMillis 5
    pollUntil deadlineMs ready

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
private def awaitPromiseWithin (promise : IO.Promise Unit) (milliseconds : Nat) : IO Bool := do
  pollUntil ((← IO.monoMsNow) + milliseconds) (do return (← IO.Promise.isResolved promise))

/-- Wait for a task for at most `milliseconds`; `true` when it finished. -/
private def awaitTaskBounded (task : Task α) (milliseconds : Nat) : IO Bool := do
  pollUntil ((← IO.monoMsNow) + milliseconds) (do return (← IO.hasFinished task))

/-- Wait for the latch the slow handler holds.  The wait sleeps between reads
rather than blocking a runtime thread, so the rest of the application keeps
running while this handler is held. -/
private partial def waitForRelease (release : IO.Promise Unit) (deadlineMs : Nat) :
    IO Unit := do
  if ← IO.Promise.isResolved release then
    return ()
  else if (← IO.monoMsNow) ≥ deadlineMs then
    throw (IO.userError "the slow handler's release never arrived")
  else do
    sleepMillis 5
    waitForRelease release deadlineMs

/-- Start a client on the peer's loopback endpoint.

The peer is listening before `start` returns, so a refused connection is
reported rather than retried. -/
private def startClientAt (peer : ServicePeer) : IO Client := do
  match ← Nats.Transport.TCP.start
      { host := peer.host, port := peer.port, inboxId := "contracts" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the client did not start: {error}")

/-- The slow handler: it signals that it was entered, then holds its answer
until the check releases it. -/
private def slowHandler (entered release : IO.Promise Unit) : Nats.Service.Handler where
  subject := slowSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => do
    IO.Promise.resolve () entered
    waitForRelease release ((← IO.monoMsNow) + releaseDeadlineMs)
    pure ⟨{ headers := none, bytes := slowAnswer }, trivial⟩

/-- The fast handler: it takes every payload and answers at once. -/
private def fastHandler : Nats.Service.Handler where
  subject := fastSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => pure ⟨{ headers := none, bytes := fastAnswer }, trivial⟩

/-- The service routing each subject to its own handler. -/
private def service (entered release : IO.Promise Unit) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = slowSubject then some (slowHandler entered release)
    else if key = fastSubject then some fastHandler
    else none
  handlerFor_is_keyed := by
    intro key handler found
    by_cases hs : key = slowSubject
    · simp [hs] at found
      cases found
      rw [hs]
      rfl
    · by_cases hf : key = fastSubject
      · simp [hf] at found
        cases found
        rw [hf]
        rfl
      · simp [hs, hf] at found

/-- The request the peer parsed on `subject`, or `none` when none reached it. -/
private def parsedRequest (peer : ServicePeer) (subject : String) :
    IO (Option (String × String × ByteArray)) := do
  let requests ← peer.requests.get
  return requests.find? (fun entry => entry.1 == subject)

/-- The reply field the peer parsed from the caller's request on `subject`.

Also binds the parsed request's payload to the bytes the caller sent, so the
reply field is that of the request this check issued rather than of another
request on the same subject: the peer records each request's own payload, and
the two requests here carry different ones. -/
private def parsedReply (peer : ServicePeer) (subject : String) (sent : ByteArray) :
    IO String := do
  match ← parsedRequest peer subject with
  | some (_, reply, carried) =>
    if carried != sent then
      throw (IO.userError
        s!"the request the peer parsed on {repr subject} carried {repr (String.fromUTF8? carried)}, not the caller's payload {repr (String.fromUTF8? sent)}")
    return reply
  | none =>
    throw (IO.userError
      s!"the peer parsed no request on {repr subject}; the request never reached the wire")

/-- The request on `subject` received `expected`, and every publication the peer
parsed on that request's own parsed reply field carries `expected`.

The relation is per request: its own parsed reply field (taken from the request
`PUB` that carried `sent`) is the subject every one of its response `PUB`s must
name, and each such publication's payload must be that request's own expected
bytes.  The two requests' expected payloads differ, so an answer emitted for the
other request fails this relation even when it appears on the right subject. -/
private def checkAnswer (peer : ServicePeer) (subject : String) (sent : ByteArray)
    (message : Nats.Msg) (expected : ByteArray) : IO Unit := do
  let reply ← parsedReply peer subject sent
  let answeredOn := (Nats.Wire.viewText? message.subject).getD ""
  if answeredOn != reply then
    throw (IO.userError
      s!"the answer to {repr subject} arrived on {repr answeredOn}, not the reply field the peer parsed from that request: {repr reply}")
  if message.payload.toByteArray != expected then
    throw (IO.userError
      s!"the answer to {repr subject} was {repr (payloadText message)}, not that request's expected payload {repr (String.fromUTF8? expected)}")
  let responses := (← peer.publications.get).filter (fun entry => entry.1 == reply)
  match responses with
  | [] =>
    throw (IO.userError
      s!"the peer parsed no response PUB whose subject is the reply field {repr reply} it parsed from the request on {repr subject}")
  | _ =>
    for (_, _, payload) in responses do
      if payload != expected then
        throw (IO.userError
          s!"a response PUB on {repr reply}, the request on {repr subject}'s parsed reply field, carried {repr (String.fromUTF8? payload)}, not that request's expected payload {repr (String.fromUTF8? expected)}")

/-- Establish the check's given, and return the slow request's task.

The slow request is issued and left pending; its handler has signalled entry and
is waiting on the unresolved latch; and the peer has parsed that request, so it
is in flight across the wire rather than merely begun.  This is setup for the
`When`: the only boundary action the scenario takes is the fast request the
caller issues afterwards. -/
private def establishSlowInFlight (peer : ServicePeer) (caller : Client)
    (entered release : IO.Promise Unit) :
    IO (Task (Except IO.Error (Except ClientError Nats.RequestResult))) := do
  let slowTask ← IO.asTask (caller.request slowSubject slowPayload slowTimeoutMs)
  if !(← awaitPromiseWithin entered entryDeadlineMs) then
    throw (IO.userError
      s!"the handler on {repr slowSubject} was not entered within {entryDeadlineMs} ms; the slow request never reached it")
  if !(← pollUntil ((← IO.monoMsNow) + entryDeadlineMs) (do
        let parsed ← parsedRequest peer slowSubject
        return parsed.isSome)) then
    throw (IO.userError
      s!"the peer parsed no request on {repr slowSubject} within {entryDeadlineMs} ms; the slow request is not in flight on the wire")
  if ← IO.Promise.isResolved release then
    throw (IO.userError
      "setup: the slow handler's latch was already released before the fast request was issued")
  return slowTask

/-- Drive the caller's side and state the properties.

The given is established first: the slow request is in flight, its handler is
held on the unreleased latch, and the peer has parsed the request.  The `When`
is one action, the caller's fast request, issued while that latch is
unresolved.  The check then records whether the fast answer arrived before the
release and releases the slow handler before evaluating any later wait, so a
failing observation tears down cleanly rather than running into the caller's
deadline. -/
private def exercise (peer : ServicePeer) (serviceClient caller : Client)
    (entered release : IO.Promise Unit) : IO Unit := do
  match ← Nats.Transport.TCP.Service.start serviceClient (service entered release)
      [slowSubject, fastSubject] with
  | .error error =>
    throw (IO.userError s!"the responder could not serve: {error}")
  | .ok _responder => do
    -- Given: the slow request is in flight, its handler holds the latch, and
    -- the peer has parsed the request.
    let slowTask ← establishSlowInFlight peer caller entered release
    -- When: the caller issues the fast request while the latch is unresolved.
    let fastResult ← caller.request fastSubject fastPayload fastTimeoutMs
    let latchResolved ← IO.Promise.isResolved release
    let latchClosed := !latchResolved
    -- Release before any further waiting, so a failing observation cannot turn
    -- into a wait on the caller's own deadline.
    IO.Promise.resolve () release
    match fastResult with
    | .error error =>
      throw (IO.userError s!"the fast request was refused: {error}")
    | .ok (.error error) =>
      throw (IO.userError
        s!"the fast request on {repr fastSubject} was not answered while the slow handler's latch was closed: it settled as {repr error}, so a slow handler on {repr slowSubject} blocked an unrelated caller's request")
    | .ok (.ok message) => do
      if !latchClosed then
        throw (IO.userError
          "setup: the slow handler's latch was already released when the fast answer arrived, so the answer does not show that the two requests were in flight together")
      -- The fast request's own relation, through the peer's parsed fields.
      checkAnswer peer fastSubject fastPayload message fastAnswer
      let fastReply ← parsedReply peer fastSubject fastPayload
      let slowReply ← parsedReply peer slowSubject slowPayload
      if fastReply == slowReply then
        throw (IO.userError
          "setup: the slow and fast requests carried the same reply field, so an answer could not be told apart from the other's")
      -- After the release the slow request must receive its own answer.
      if !(← awaitTaskBounded slowTask slowDeadlineMs) then
        throw (IO.userError
          s!"the slow request on {repr slowSubject} did not settle within {slowDeadlineMs} ms after its handler was released")
      match ← IO.wait slowTask with
      | .error failure =>
        throw (IO.userError s!"the slow request task failed: {failure}")
      | .ok (.error error) =>
        throw (IO.userError s!"the slow request was refused: {error}")
      | .ok (.ok (.error error)) =>
        throw (IO.userError
          s!"the slow request settled as {repr error} after the release, not an answer")
      | .ok (.ok (.ok slowMessage)) =>
        checkAnswer peer slowSubject slowPayload slowMessage slowAnswer

/-- Report one check's outcome: its own name, and the detail its assertion
observed when it did not hold.  The status is the process's status. -/
private def report (name : String) (detail : Option String) : IO UInt32 := do
  match detail with
  | none =>
    IO.println s!"PASS  {name}"
    (← IO.getStdout).flush
    return 0
  | some text =>
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return 1

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let entered ← IO.Promise.new
  let release ← IO.Promise.new
  let peer ← ServicePeer.start
  let outcome ← try
      Nats.Transport.TCP.Test.tryIO do
        let serviceClient ← startClientAt peer
        let caller ← startClientAt peer
        try
          exercise peer serviceClient caller entered release
        finally
          -- Release the latch before teardown: the handler's task must not
          -- outlive the run, and a failing observation must not become a wait.
          IO.Promise.resolve () release
          let _ ← caller.close
          let _ ← serviceClient.close
    finally
      peer.shutdown
  report checkName (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
