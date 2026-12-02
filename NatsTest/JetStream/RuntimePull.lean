/-
  Scripted checks for `Nats.JetStream.Runtime.Pull`: the completion-paced pull
  loop over a fake transport.

  Every check drives the public `Pull.run` through a scripted `Ops` and asserts
  on the ordered effects a caller and a transport would carry out: the batches
  it requested, the settlements it published, and the handler entries and
  completions it observed.  The fake's `fetch` blocks until the check supplies
  a batch, its `settle` blocks until the check releases it, and a handler's
  entry and completion are recorded in one ordered event list, so the checks
  can compare when a settlement happened against when its handler completed
  rather than only that both happened.  Time is a check-supplied clock, so the
  deadline scenario is deterministic and needs no sleep-based timing.

  The window check holds both slots behind gated handlers and asserts that no
  fetch is requested; releasing one handler then produces exactly one fetch for
  the one free slot.  The settlement check holds the settlement attempt behind
  its own gate and asserts no fetch is requested while the attempt is still on
  the wire, which is the local evidence that the window slot is held through
  the settlement and not only through the handler.  The deadline and close
  checks assert the typed end, that accepted handlers and settlements were
  drained before the loop returned, and that no fetch was requested after the
  end was observed.  The failure check raises from a handler and asserts the
  `nak` attempt on the delivered acknowledgement subject before the typed
  handler failure.  The redelivery check returns `nak` for the first delivery
  and shows that a later delivery of the same stream sequence starts a fresh
  handler rather than being suppressed by the engine's pending record.  The
  in-flight redelivery check holds the first settlement on the wire, accepts a
  redelivery of the same stream sequence on a distinct acknowledgement subject,
  and asserts the completion is republished on that refreshed subject while
  exactly one handler ran and its refreshed settlement still held a window
  slot.  The active-handler
  redelivery check holds the first handler instead: a redelivery of the same
  stream sequence while that handler runs refreshes only its settlement subject,
  starts no second handler, and its single completion is held so the run is
  shown unfinished after admission has stopped and the fetch has drained.  The
  partial-batch checks return a delivery together with a terminal status and
  assert that the delivery reaches its handler and settles before the status is
  interpreted: a 408 ends only that fetch and the loop continues, while a 409
  or an unrecognized status reports its typed failure after the settlement.  The
  raised-operation checks make the settlement call throw while a clean end is
  already recorded, and assert that raise replaces that clean end with a typed
  failure; a settlement the transport returns as an error instead of raising
  replaces that recorded end with a transport failure once its callback has
  returned and drained.  The raised-clock check arms one clock raise and shows
  that only the outcomes carrying a time read it: an `ack` and a `term` settle
  while the raise stays armed, and the `working` delivery that needs a timestamp
  reports a typed failure instead of settling on a guessed observation time.
  The admission-callback checks make `ended`, the read that follows a fetch
  returning, or `fetch` itself throw while an earlier delivery is still in
  flight: each asserts that the run reports the raise with that callback's name
  instead of returning a clean end, and that the earlier delivery still
  finishes and settles before the run returns.  Only the read that follows a
  fetch returning has a batch returned before the clock raised; that check also
  asserts the batch is not admitted on a guessed timestamp, while the `ended`
  and `fetch` checks instead drain the delivery they had already accepted.
-/
import Nats.JetStream.Runtime.Pull
import NatsTest.Harness
import Std.Sync.Channel

namespace NatsTest.JetStream.RuntimePull

open NatsTest
open Nats
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Ack
open Nats.JetStream.Runtime.Pull

/-- One observation the scripted transport records, in call order. -/
inductive Event where
  /-- A handler task started for a delivery. -/
  | handlerEntered (streamSeq delivery : Nat)
  /-- A handler returned for a delivery. -/
  | handlerCompleted (streamSeq delivery : Nat)
  /-- A settlement was published on a raw acknowledgement subject. -/
  | settled (subject : String) (settlement : Delivery.Settlement)
  deriving Repr, BEq

/-- The scripted transport's state and its check-side gates. -/
private structure Script where
  /-- Handler and settlement observations, in the order they happened. -/
  events : IO.Ref (List Event)
  /-- The fetch requests the loop made, in order, with their local timeout. -/
  fetches : IO.Ref (List (Fetch.FetchRequest × Nat))
  /-- How many fetch requests the check has consumed from `fetches`. -/
  fetchCursor : IO.Ref Nat
  /-- The batches the check supplies to the loop's current fetch. -/
  replied : Std.CloseableChannel.Sync (Except String Fetch.Batch)
  /-- How many settlements the loop announced and the check has not consumed. -/
  settlementCount : IO.Ref Nat
  /-- The settlements the loop announced, in order. -/
  settlements : Std.CloseableChannel.Sync (String × Delivery.Settlement)
  /-- One release per settlement the check lets complete. -/
  settleRelease : Std.CloseableChannel.Sync Unit
  /-- One gate per handler the check holds, keyed by stream sequence and
  delivery count. -/
  gates : IO.Ref (List ((Nat × Nat) × IO.Promise Unit))
  /-- The check-supplied monotonic millisecond clock. -/
  clock : IO.Ref Nat
  /-- Whether the next clock read raises instead of returning; a raise clears
  it, so a check arms exactly one read. -/
  clockRaises : IO.Ref Bool
  /-- How many clock reads the loop has made, so a check can wait for the read
  it armed rather than racing the delivery it holds. -/
  clockCalls : IO.Ref Nat
  /-- Whether the settlement operation raises instead of returning. -/
  settleRaises : IO.Ref Bool
  /-- A one-shot settlement refusal: the message the next settlement call returns
  as `Except.error`, cleared when it is consumed. -/
  settleErrors : IO.Ref (Option String)
  /-- Whether the next `ended` call raises instead of returning; a raise clears
  it, so a check arms exactly one call. -/
  endedRaises : IO.Ref Bool
  /-- How many `ended` calls the loop has made, so a check can wait for the
  observation it armed rather than racing the delivery it holds. -/
  endedCalls : IO.Ref Nat
  /-- Whether the next `fetch` call raises instead of returning; a raise clears
  it, so a check arms exactly one call. -/
  fetchRaises : IO.Ref Bool
  /-- The transport's end, when the check has ended it. -/
  ending : IO.Ref (Option (Option String))

/-- A fresh scripted transport: nothing fetched, nothing settled, the clock at
zero, and the transport open. -/
private def fresh : IO Script := do
  let events ← IO.mkRef ([] : List Event)
  let fetches ← IO.mkRef ([] : List (Fetch.FetchRequest × Nat))
  let fetchCursor ← IO.mkRef 0
  let replied ← Std.CloseableChannel.Sync.new (α := Except String Fetch.Batch)
  let settlementCount ← IO.mkRef 0
  let settlements ←
    Std.CloseableChannel.Sync.new (α := String × Delivery.Settlement)
  let settleRelease ← Std.CloseableChannel.Sync.new (α := Unit)
  let gates ← IO.mkRef ([] : List ((Nat × Nat) × IO.Promise Unit))
  let clock ← IO.mkRef 0
  let clockRaises ← IO.mkRef false
  let clockCalls ← IO.mkRef 0
  let settleRaises ← IO.mkRef false
  let settleErrors ← IO.mkRef (none : Option String)
  let endedRaises ← IO.mkRef false
  let endedCalls ← IO.mkRef 0
  let fetchRaises ← IO.mkRef false
  let ending ← IO.mkRef (none : Option (Option String))
  let script : Script :=
    { events := events
      fetches := fetches
      fetchCursor := fetchCursor
      replied := replied
      settlementCount := settlementCount
      settlements := settlements
      settleRelease := settleRelease
      gates := gates
      clock := clock
      clockRaises := clockRaises
      clockCalls := clockCalls
      settleRaises := settleRaises
      settleErrors := settleErrors
      endedRaises := endedRaises
      endedCalls := endedCalls
      fetchRaises := fetchRaises
      ending := ending }
  return script

/-- The scripted transport's operations.

`fetch` records the request and waits for the check's batch, or raises in place
of the batch when the check arms it; `settle` records the call and waits for the
check's release, then raises or returns a refusal when the check asks it to;
`nowMs` is the check's
clock and raises once when the check arms it; and `ended` is the check's ending
state and raises once when the check arms it, so both ends of the loop and every
admission callback are deterministic. -/
private def opsOf (script : Script) : Ops Unit String where
  fetch := fun _ request timeoutMs => do
    script.fetches.modify (fun fetches => fetches ++ [(request, timeoutMs)])
    if ← script.fetchRaises.get then
      script.fetchRaises.set false
      throw (IO.userError "the fetch operation raised")
    else
      let answer ← script.replied.recv
      match answer with
      | some (.ok batch) => pure (.ok batch)
      | some (.error message) => pure (.error message)
      | none => pure (.error "the check closed the fetch reply channel")
  settle := fun _ subject settlement => do
    script.events.modify (fun events => events ++ [.settled subject settlement])
    script.settlementCount.modify (fun count => count + 1)
    let _ ← script.settlements.send (subject, settlement)
    let _ ← script.settleRelease.recv
    if ← script.settleRaises.get then
      throw (IO.userError "the settlement operation raised")
    else
      match ← script.settleErrors.get with
      | some message =>
        script.settleErrors.set none
        pure (.error message)
      | none => pure (.ok ())
  nowMs := do
    if ← script.clockRaises.get then
      script.clockRaises.set false
      script.clockCalls.modify (fun calls => calls + 1)
      throw (IO.userError "the clock operation raised")
    else
      script.clockCalls.modify (fun calls => calls + 1)
      script.clock.get
  ended := fun _ => do
    script.endedCalls.modify (fun calls => calls + 1)
    if ← script.endedRaises.get then
      script.endedRaises.set false
      throw (IO.userError "the ended operation raised")
    else
      script.ending.get

/-- The gate key a delivered message's parsed address names. -/
private def gateKey (address : AckAddress) : Nat × Nat :=
  (address.streamSeq, address.delivery)

/-- A handler that records its entry, waits for the check's gate for that
delivery, records its completion, and returns `outcomeOf`'s decision. -/
private def gatedHandler (script : Script) (outcomeOf : AckAddress → Outcome)
    (address : AckAddress) (_message : Nats.Msg) : IO Outcome := do
  let key := gateKey address
  script.events.modify (fun events => events ++ [.handlerEntered key.1 key.2])
  match (← script.gates.get).find? (fun entry => entry.1 == key) with
  | some (_, gate) => IO.wait gate.result!
  | none => throw (IO.userError s!"no handler gate for {repr key}")
  script.events.modify (fun events => events ++ [.handlerCompleted key.1 key.2])
  return outcomeOf address

/-- A handler that raises for one delivery and behaves as a gated acknowledging
handler for every other. -/
private def failingHandler (script : Script) (failKey : Nat × Nat)
    (address : AckAddress) (message : Nats.Msg) : IO Outcome := do
  if gateKey address == failKey then
    throw (IO.userError "the handler refused the delivery")
  else
    gatedHandler script (fun _ => .ack) address message

/-- The raw acknowledgement subject of a delivered message, as the check spells
it in its messages and its expectations. -/
private def ackSubject (streamSeq delivery : Nat) : String :=
  "$JS.ACK.ORDERS.W." ++ toString delivery ++ "." ++ toString streamSeq ++ "." ++
    toString streamSeq ++ ".0.0"

/-- One delivered message at stream sequence `streamSeq`, delivered `delivery`
times, carrying its acknowledgement subject as its reply. -/
private def messageOf (streamSeq delivery : Nat) : Nats.Msg :=
  { subject := viewOfString "deliver.ORDERS.W"
    reply := some (viewOfString (ackSubject streamSeq delivery)) }

/-- The delivery engine's configuration for these checks: explicit
acknowledgements, an acknowledgement wait of 100 ms, at most 3 deliveries, and
a pending bound wide enough for every window here. -/
private def deliveryConfig : Delivery.Config :=
  { ackPolicy := .explicit
    ackWait := 100
    maxDeliver := some 3
    maxAckPending := some 8 }

/-- Poll a predicate until it holds or a monotonic deadline passes. -/
private partial def pollUntil (deadlineMs : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  let nowMs ← IO.monoMsNow
  if nowMs ≥ deadlineMs then return false
  IO.sleep 1
  pollUntil deadlineMs ready

/-- Whether a task finished within a millisecond bound. -/
private def awaitTask (task : Task α) (milliseconds : Nat) : IO Bool := do
  let nowMs ← IO.monoMsNow
  pollUntil (nowMs + milliseconds) (do return ← IO.hasFinished task)

/-- Wait for the loop's next fetch request and consume it. -/
private def expectFetch (script : Script) (milliseconds : Nat) :
    IO (Fetch.FetchRequest × Nat) := do
  let ready := do
    let fetches ← script.fetches.get
    let cursor ← script.fetchCursor.get
    return fetches.length > cursor
  let nowMs ← IO.monoMsNow
  if !(← pollUntil (nowMs + milliseconds) ready) then
    throw (IO.userError "the pull loop did not request a fetch")
  let fetches ← script.fetches.get
  let cursor ← script.fetchCursor.get
  match (fetches.drop cursor).head? with
  | some request =>
    script.fetchCursor.set (cursor + 1)
    pure request
  | none => throw (IO.userError "the pull loop did not request a fetch")

/-- Whether no fetch request was made for `milliseconds`.  This observes only the
absence of a new fetch during that window; every call site has an earlier
affirmative `expectFetch` in the same scenario and asserts this result there, so
the helper never leans on another scenario or on the run's end for its control. -/
private def noFetchFor (script : Script) (milliseconds : Nat) : IO Bool := do
  let ready := do
    let fetches ← script.fetches.get
    let cursor ← script.fetchCursor.get
    return fetches.length > cursor
  let nowMs ← IO.monoMsNow
  return !(← pollUntil (nowMs + milliseconds) ready)

/-- Supply the batch the loop's current fetch is waiting for. -/
private def respond (script : Script) (batch : Fetch.Batch) : IO Unit := do
  let _ ← script.replied.send (.ok batch)

/-- Wait for the loop's next settlement call and consume it, without letting it
complete. -/
private def settleRequest (script : Script) (milliseconds : Nat) :
    IO (String × Delivery.Settlement) := do
  let ready := do return (← script.settlementCount.get) > 0
  let nowMs ← IO.monoMsNow
  if !(← pollUntil (nowMs + milliseconds) ready) then
    throw (IO.userError "the pull loop did not attempt a settlement")
  let call ← script.settlements.recv
  script.settlementCount.modify (fun count => count - 1)
  match call with
  | some call => pure call
  | none => throw (IO.userError "the settlement channel closed")

/-- Let the loop's current settlement call complete. -/
private def releaseSettlement (script : Script) : IO Unit := do
  let _ ← script.settleRelease.send ()

/-- Consume the loop's next settlement call and let it complete. -/
private def settleOne (script : Script) (milliseconds : Nat) :
    IO (String × Delivery.Settlement) := do
  let call ← settleRequest script milliseconds
  releaseSettlement script
  return call

/-- Register a gate for one handler, before its delivery is fetched. -/
private def addGate (script : Script) (streamSeq delivery : Nat) :
    IO (IO.Promise Unit) := do
  let gate : IO.Promise Unit ← IO.Promise.new
  script.gates.modify (fun gates => gates ++ [((streamSeq, delivery), gate)])
  return gate

/-- Release the handler waiting on one delivery's gate. -/
private def releaseHandler (script : Script) (streamSeq delivery : Nat) : IO Unit := do
  match (← script.gates.get).find? (fun entry => entry.1 == (streamSeq, delivery)) with
  | some (_, gate) => IO.Promise.resolve () gate
  | none => throw (IO.userError s!"no handler gate for ({streamSeq}, {delivery})")

/-- Wait until a handler for one delivery entered. -/
private def waitEntered (script : Script) (streamSeq delivery : Nat)
    (milliseconds : Nat) : IO Unit := do
  let ready := do
    return (← script.events.get).contains (.handlerEntered streamSeq delivery)
  let nowMs ← IO.monoMsNow
  if !(← pollUntil (nowMs + milliseconds) ready) then
    throw (IO.userError s!"handler ({streamSeq}, {delivery}) did not enter")

/-- The first index of `needle` in an event list. -/
private def eventIndex (events : List Event) (needle : Event) : Option Nat :=
  go events 0
where
  go : List Event → Nat → Option Nat
    | [], _ => none
    | event :: rest, index =>
      if event == needle then some index else go rest (index + 1)

/-- How many settlements the event list records. -/
private def settlementCount (events : List Event) : Nat :=
  events.foldl (fun count event =>
    match event with
    | .settled _ _ => count + 1
    | _ => count) 0

/-- The loop's own result. -/
private abbrev RunResult := Except (Failure String) End

/-- A task that ran the loop.  `IO.asTask` reports a raised exception beside the
loop's own result, so the wrapper is unwrapped before the result is read. -/
private abbrev RunTask := Task (Except IO.Error RunResult)

/-- Wait for the pull loop to finish and hand back its result.  An exception
that escaped the loop is re-raised rather than read as one of its ends. -/
private def awaitResult (task : RunTask) (milliseconds : Nat) : IO RunResult := do
  if !(← awaitTask task milliseconds) then
    throw (IO.userError "the pull loop did not finish within its bound")
  match ← IO.wait task with
  | .ok result => pure result
  | .error error => throw error

/-- Whether two loop results are the same end or the same failure, compared by
their own components rather than relying on `Except`'s derived instances. -/
private def sameEnd (left right : RunResult) : Bool :=
  match left, right with
  | .ok leftEnd, .ok rightEnd => leftEnd == rightEnd
  | .error leftFailure, .error rightFailure => leftFailure == rightFailure
  | _, _ => false

/-- A loop result in words, for a failed check's detail. -/
private def endText : RunResult → String
  | .ok .deadline => "deadline"
  | .ok (.closed none) => "closed with no cause"
  | .ok (.closed (some cause)) => "closed: " ++ cause
  | .error (.transport error) => "transport failure: " ++ error
  | .error (.handler message) => "handler failure: " ++ message
  | .error (.protocol message) => "protocol failure: " ++ message
  | .error (.raised operation message) =>
    "raised failure in " ++ operation ++ ": " ++ message
  | .error (.unexpectedStatus _) => "unexpected terminal status"

/-- Wait for the pull loop to finish and require the exact result it returns. -/
private def awaitEnd (task : RunTask) (expected : RunResult) : IO Unit := do
  let actual ← awaitResult task 4000
  if !sameEnd actual expected then
    throw (IO.userError s!"expected {endText expected}, got {endText actual}")

/-- Unblock every gate and transport call so a failed check cannot leave the
loop running. -/
private def teardown (script : Script) : IO Unit := do
  let gates ← script.gates.get
  for (_, gate) in gates do
    IO.Promise.resolve () gate
  let _ ← script.replied.close
  let _ ← script.settleRelease.close
  pure ()

/-- Run one scenario: start the public loop on the scripted transport, let the
body drive it, and report the body's assertion or its first failure. -/
private def scenario (name : String) (config : Config)
    (handler : Script → AckAddress → Nats.Msg → IO Outcome)
    (body : Script → RunTask → IO Unit) : IO Result := do
  let script ← fresh
  let task ← IO.asTask (Nats.JetStream.Runtime.Pull.run (opsOf script) () config (handler script))
  let failure ←
    try
      body script task
      pure (none : Option String)
    catch error => do
      teardown script
      let _ ← awaitTask task 2000
      pure (some (toString error))
  match failure with
  | some detail => check name false detail
  | none =>
    teardown script
    check name true

/-- A full window requests no fetch, and a completion produces exactly one fetch
for the newly free slot. -/
private def checkWindow : IO Result := do
  scenario
    "the pull loop fetches only free window capacity and not while the window is full"
    { delivery := deliveryConfig, window := 2, deadlineMs := 1000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, firstTimeout) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      if first.expires != some 1_000_000_000 then
        throw (IO.userError s!"the first fetch's expires was {repr first.expires}, not 1000 ms in ns")
      if firstTimeout != 1000 then
        throw (IO.userError s!"the first fetch's timeout was {firstTimeout}, not the remaining 1000 ms")
      let _ ← addGate script 1 1
      let _ ← addGate script 2 1
      respond script { messages := [messageOf 1 1, messageOf 2 1] }
      waitEntered script 1 1 2000
      waitEntered script 2 1 2000
      if !(← noFetchFor script 200) then
        throw (IO.userError "a fetch was requested while both window slots were held")
      releaseHandler script 1 1
      let (firstSubject, firstSettlement) ← settleOne script 2000
      if firstSubject != ackSubject 1 1 then
        throw (IO.userError s!"the settlement went to {repr firstSubject}, not the delivered subject")
      if firstSettlement != .ack then
        throw (IO.userError s!"the first delivery settled as {repr firstSettlement}, not ack")
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError s!"the fetch after one completion asked for {second.batch}, not the freed 1")
      let _ ← addGate script 3 1
      respond script { messages := [messageOf 3 1] }
      waitEntered script 3 1 2000
      if !(← noFetchFor script 200) then
        throw (IO.userError "a fetch was requested while the refilled window was full")
      script.clock.set 1000
      releaseHandler script 2 1
      let (_, secondSettlement) ← settleOne script 2000
      if secondSettlement != .ack then
        throw (IO.userError s!"the second delivery settled as {repr secondSettlement}, not ack")
      releaseHandler script 3 1
      let (thirdSubject, thirdSettlement) ← settleOne script 3000
      if thirdSubject != ackSubject 3 1 then
        throw (IO.userError s!"the third settlement went to {repr thirdSubject}, not the delivered subject")
      if thirdSettlement != .ack then
        throw (IO.userError s!"the third delivery settled as {repr thirdSettlement}, not ack")
      awaitEnd task (.ok .deadline))

/-- No settlement is published while its handler runs, and the slot stays held
until the settlement attempt returns. -/
private def checkSettlementTiming : IO Result := do
  scenario
    "a delivery settles only after its handler completes and its slot is held through the settlement attempt"
    { delivery := deliveryConfig, window := 1, deadlineMs := 1000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 1 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 1")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1] }
      waitEntered script 1 1 2000
      let observed ← script.events.get
      if settlementCount observed != 0 then
        throw (IO.userError "a settlement was published while its handler was still running")
      releaseHandler script 1 1
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError s!"the settlement went to {repr subject}, not the delivered subject")
      if settlement != .ack then
        throw (IO.userError s!"the delivery settled as {repr settlement}, not ack")
      if !(← noFetchFor script 200) then
        throw (IO.userError "a fetch was requested while the settlement attempt was still on the wire")
      releaseSettlement script
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError s!"the fetch after the settled slot asked for {second.batch}, not 1")
      let events ← script.events.get
      match eventIndex events (.handlerCompleted 1 1),
          eventIndex events (.settled subject settlement) with
      | some completed, some settled =>
        if !(completed < settled) then
          throw (IO.userError
            s!"the settlement entered the log at {settled}, before its handler completed at {completed}")
      | _, _ =>
        throw (IO.userError "the handler completion or its settlement was not recorded")
      script.clock.set 1000
      respond script { messages := [] }
      awaitEnd task (.ok .deadline))

/-- A deadline stops admission, returns `.deadline` only after the accepted
handlers and settlements drain, and leaves no local delivery unsettled. -/
private def checkDeadline : IO Result := do
  scenario
    "a deadline returns typed .deadline after draining accepted work with no unsettled local delivery"
    { delivery := deliveryConfig, window := 2, deadlineMs := 500 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      let _ ← addGate script 2 1
      respond script { messages := [messageOf 1 1, messageOf 2 1] }
      waitEntered script 1 1 2000
      waitEntered script 2 1 2000
      script.clock.set 500
      releaseHandler script 1 1
      let (_, firstSettlement) ← settleOne script 2000
      if firstSettlement != .ack then
        throw (IO.userError s!"the first delivery settled as {repr firstSettlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError "the loop returned while an accepted handler was still active")
      if !(← noFetchFor script 200) then
        throw (IO.userError "a fetch was requested after the deadline was reached")
      releaseHandler script 2 1
      let (secondSubject, secondSettlement) ← settleOne script 3000
      if secondSubject != ackSubject 2 1 then
        throw (IO.userError s!"the second settlement went to {repr secondSubject}, not the delivered subject")
      if secondSettlement != .ack then
        throw (IO.userError s!"the second delivery settled as {repr secondSettlement}, not ack")
      awaitEnd task (.ok .deadline)
      let events ← script.events.get
      for (streamSeq, delivery) in [(1, 1), (2, 1)] do
        if !events.contains (.handlerCompleted streamSeq delivery) then
          throw (IO.userError s!"handler ({streamSeq}, {delivery}) did not complete before the end")
        if !events.contains (.settled (ackSubject streamSeq delivery) .ack) then
          throw (IO.userError s!"delivery ({streamSeq}, {delivery}) was not settled before the end"))

/-- A close stops admission, returns `.closed` with the exact optional cause,
and drains the accepted work before returning. -/
private def closeScenario (name : String) (cause : Option String) : IO Result := do
  scenario name
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      let _ ← addGate script 2 1
      respond script { messages := [messageOf 1 1, messageOf 2 1] }
      waitEntered script 1 1 2000
      waitEntered script 2 1 2000
      script.ending.set (some cause)
      releaseHandler script 1 1
      let (_, firstSettlement) ← settleOne script 2000
      if firstSettlement != .ack then
        throw (IO.userError s!"the first delivery settled as {repr firstSettlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError "the loop returned while an accepted handler was still active")
      if !(← noFetchFor script 200) then
        throw (IO.userError "a fetch was requested after the transport ended")
      releaseHandler script 2 1
      let (_, secondSettlement) ← settleOne script 3000
      if secondSettlement != .ack then
        throw (IO.userError s!"the second delivery settled as {repr secondSettlement}, not ack")
      awaitEnd task (.ok (.closed cause)))

/-- Both the explained close and the clean close carry their exact cause.  Both
results are returned so the summary counts every assertion that printed. -/
private def checkClose : IO (List Result) := do
  let explained ← closeScenario
    "a close returns typed .closed with its exact cause after draining accepted work"
    (some "the peer closed the connection")
  let clean ← closeScenario
    "a clean close returns typed .closed none after draining accepted work" none
  return [explained, clean]

/-- A 408 status, as a partial timed-out batch carries it. -/
private def timeoutStatus : Fetch.Status :=
  .requestTimeout (viewOfString "Request Timeout")

/-- A 409 status, as a batch carries it when the consumer was deleted. -/
private def deletedStatus : Fetch.Status :=
  .consumerDeleted (viewOfString "Consumer Deleted")

/-- A 599 status, as a batch carries it when its code is outside the model's
vocabulary. -/
private def unrecognizedStatus : Fetch.Status :=
  .unknown 599 (viewOfString "Unknown Status")

/-- A batch that returns a delivery together with a 408 request-timeout status is
processed: the delivery is handled and settled, and the status ends only that
fetch, after which the loop requests the freed capacity again. -/
private def checkPartialTimeout : IO Result := do
  scenario
    "a partial 408 batch delivers and settles its message before the loop continues"
    { delivery := deliveryConfig, window := 1, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 1 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 1")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1], status := some timeoutStatus }
      waitEntered script 1 1 2000
      releaseHandler script 1 1
      let (subject, settlement) ← settleOne script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError
          s!"the partial batch's delivery settled on {repr subject}, not the delivered subject")
      if settlement != .ack then
        throw (IO.userError s!"the partial batch's delivery settled as {repr settlement}, not ack")
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError s!"the fetch after a partial 408 asked for {second.batch}, not 1")
      if ← IO.hasFinished task then
        throw (IO.userError "the loop ended on a partial 408 batch instead of continuing")
      let events ← script.events.get
      if !events.contains (.handlerCompleted 1 1) then
        throw (IO.userError "handler (1, 1) did not complete on the partial 408 batch")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "delivery (1, 1) was not settled on the partial 408 batch")
      script.ending.set (some "the check closed the transport")
      respond script { messages := [] }
      awaitEnd task (.ok (.closed (some "the check closed the transport"))))

/-- A batch that returns a delivery together with a 409 consumer-deleted status
runs the delivery to settlement before the terminal status failure is reported. -/
private def checkPartialDeleted : IO Result := do
  scenario
    "a partial 409 batch settles its delivery before the terminal status is reported"
    { delivery := deliveryConfig, window := 1, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 1 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 1")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1], status := some deletedStatus }
      waitEntered script 1 1 2000
      releaseHandler script 1 1
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError
          s!"the partial batch's delivery settled on {repr subject}, not the delivered subject")
      if settlement != .ack then
        throw (IO.userError s!"the partial batch's delivery settled as {repr settlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError
          "the terminal status was reported before the partial batch's settlement completed")
      releaseSettlement script
      awaitEnd task (.error (.unexpectedStatus deletedStatus))
      let events ← script.events.get
      if !events.contains (.handlerCompleted 1 1) then
        throw (IO.userError "handler (1, 1) did not complete on the partial 409 batch")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "delivery (1, 1) was not settled on the partial 409 batch"))

/-- A batch that returns a delivery together with an unrecognized status runs
the delivery to settlement before the typed status failure is reported. -/
private def checkPartialUnknown : IO Result := do
  scenario
    "a partial unrecognized-status batch settles its delivery before the terminal status is reported"
    { delivery := deliveryConfig, window := 1, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 1 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 1")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1], status := some unrecognizedStatus }
      waitEntered script 1 1 2000
      releaseHandler script 1 1
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError
          s!"the partial batch's delivery settled on {repr subject}, not the delivered subject")
      if settlement != .ack then
        throw (IO.userError s!"the partial batch's delivery settled as {repr settlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError
          "the terminal status was reported before the partial batch's settlement completed")
      releaseSettlement script
      awaitEnd task (.error (.unexpectedStatus unrecognizedStatus))
      let events ← script.events.get
      if !events.contains (.handlerCompleted 1 1) then
        throw (IO.userError
          "handler (1, 1) did not complete on the partial unrecognized-status batch")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError
          "delivery (1, 1) was not settled on the partial unrecognized-status batch"))

/-- One raised-settlement scenario: two deliveries are active, a clean end is
recorded once the first slot frees, and the second delivery's settlement then
raises.  A raise lost in its task would leave the recorded clean end in place. -/
private def raisedSettleScenario (name : String) (config : Config)
    (recordEnd : Script → IO Unit) : IO Result := do
  scenario name config
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      let _ ← addGate script 2 1
      respond script { messages := [messageOf 1 1, messageOf 2 1] }
      waitEntered script 1 1 2000
      waitEntered script 2 1 2000
      recordEnd script
      releaseHandler script 1 1
      let (_, firstSettlement) ← settleOne script 2000
      if firstSettlement != .ack then
        throw (IO.userError s!"the first delivery settled as {repr firstSettlement}, not ack")
      if !(← noFetchFor script 300) then
        throw (IO.userError "the loop fetched after its end was recorded")
      releaseHandler script 2 1
      let (secondSubject, secondSettlement) ← settleRequest script 2000
      if secondSubject != ackSubject 2 1 then
        throw (IO.userError
          s!"the second settlement went to {repr secondSubject}, not the delivered subject")
      if secondSettlement != .ack then
        throw (IO.userError s!"the second delivery settled as {repr secondSettlement}, not ack")
      script.settleRaises.set true
      releaseSettlement script
      let result ← awaitResult task 4000
      match result with
      | .error (.raised operation message) =>
        if operation != "settle" then
          throw (IO.userError s!"the raised failure named {repr operation}, not settle")
        if message.isEmpty then
          throw (IO.userError "the raised settlement failure carried no message")
      | other =>
        throw (IO.userError
          s!"a raised settlement returned {endText other} instead of a failure"))

/-- A raised settlement replaces both clean ends rather than being lost in its
delivery's task. -/
private def checkRaisedSettlement : IO (List Result) := do
  let closed ← raisedSettleScenario
    "a raised settlement replaces a clean closed end and is reported as a failure"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => script.ending.set (some "the peer closed the connection"))
  let deadline ← raisedSettleScenario
    "a raised settlement replaces a clean deadline end and is reported as a failure"
    { delivery := deliveryConfig, window := 2, deadlineMs := 500 }
    (fun script => script.clock.set 500)
  return [closed, deadline]

/-- The exact message the check's transport returns when it refuses a
settlement. -/
private def refusalMessage : String :=
  "the check refused the settlement"

/-- A settlement the transport returns as an error replaces an already-recorded
clean close: one delivery settles cleanly, the close stops admission, and the
second delivery's settlement callback returns `Except.error`; the loop reports
the transport failure only after that callback has returned and drained. -/
private def checkReturnedSettlementFailure : IO Result := do
  scenario
    "a refused settlement replaces a clean closed end with its transport failure after draining"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      let _ ← addGate script 2 1
      respond script { messages := [messageOf 1 1, messageOf 2 1] }
      waitEntered script 1 1 2000
      waitEntered script 2 1 2000
      script.ending.set (some "the check closed the transport")
      releaseHandler script 1 1
      let (controlSubject, controlSettlement) ← settleOne script 2000
      if controlSubject != ackSubject 1 1 then
        throw (IO.userError
          s!"the control settlement went to {repr controlSubject}, not the delivered subject")
      if controlSettlement != .ack then
        throw (IO.userError
          s!"the control delivery settled as {repr controlSettlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError "the loop returned while an accepted handler was still active")
      if !(← noFetchFor script 300) then
        throw (IO.userError "a fetch was requested after the transport ended")
      script.settleErrors.set (some refusalMessage)
      releaseHandler script 2 1
      let (refusedSubject, refusedSettlement) ← settleRequest script 2000
      if refusedSubject != ackSubject 2 1 then
        throw (IO.userError
          s!"the refused settlement went to {repr refusedSubject}, not the delivered subject")
      if refusedSettlement != .ack then
        throw (IO.userError
          s!"the refused delivery settled as {repr refusedSettlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError
          "the loop returned before the refused settlement's callback returned")
      releaseSettlement script
      let result ← awaitResult task 4000
      match result with
      | .error (.transport message) =>
        if message != refusalMessage then
          throw (IO.userError
            s!"the transport failure carried {repr message}, not {repr refusalMessage}")
      | other =>
        throw (IO.userError
          s!"a refused settlement returned {endText other} instead of a transport failure")
      let events ← script.events.get
      if !events.contains (.handlerCompleted 1 1) then
        throw (IO.userError "the control handler (1, 1) did not complete")
      if !events.contains (.handlerCompleted 2 1) then
        throw (IO.userError "the refused handler (2, 1) did not complete")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "the control settlement was not attempted")
      if !events.contains (.settled (ackSubject 2 1) .ack) then
        throw (IO.userError "the refused settlement was not attempted"))

/-- A clock raise is read only by the outcomes that carry a time.

The window is 3 and one batch delivers an `ack`, a `term` and a `working`
delivery.  All three handlers are held, the transport is closed cleanly and one
clock raise is armed, then the handlers are released in turn.  The `ack` and
`term` outcomes settle while the raise stays armed, which the `working`
delivery's typed `raised "nowMs"` failure proves: had either timestamp-free
outcome read the clock, the raise would already have been consumed and `working`
would not have failed.  `working` needs a timestamp and therefore publishes no
settlement; the raise replaces the clean close the admission point had already
recorded. -/
private def checkRaisedClock : IO Result := do
  scenario
    "only time-bearing outcomes read the clock, so ack and term settle while a raised clock fails working"
    { delivery := deliveryConfig, window := 3, deadlineMs := 5000 }
    (fun script => gatedHandler script (fun address =>
      match address.streamSeq with
      | 1 => .ack
      | 2 => .term
      | _ => .working))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 3 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 3")
      let _ ← addGate script 1 1
      let _ ← addGate script 2 1
      let _ ← addGate script 3 1
      respond script { messages := [messageOf 1 1, messageOf 2 1, messageOf 3 1] }
      waitEntered script 1 1 2000
      waitEntered script 2 1 2000
      waitEntered script 3 1 2000
      script.ending.set (some none)
      let callsBefore ← script.endedCalls.get
      script.clockRaises.set true
      releaseHandler script 1 1
      let (ackSettledOn, ackSettlement) ← settleOne script 2000
      if ackSettledOn != ackSubject 1 1 then
        throw (IO.userError
          s!"the ack settlement went to {repr ackSettledOn}, not the delivered subject")
      if ackSettlement != .ack then
        throw (IO.userError s!"the ack delivery settled as {repr ackSettlement}, not ack")
      if !(← script.clockRaises.get) then
        throw (IO.userError "the ack delivery consumed the armed clock raise")
      let sawEnd := do return (← script.endedCalls.get) > callsBefore
      let nowMs ← IO.monoMsNow
      if !(← pollUntil (nowMs + 2000) sawEnd) then
        throw (IO.userError
          "the loop did not observe the transport's close after the ack settlement")
      releaseHandler script 2 1
      let (termSettledOn, termSettlement) ← settleOne script 2000
      if termSettledOn != ackSubject 2 1 then
        throw (IO.userError
          s!"the term settlement went to {repr termSettledOn}, not the delivered subject")
      if termSettlement != .term then
        throw (IO.userError s!"the term delivery settled as {repr termSettlement}, not term")
      if !(← script.clockRaises.get) then
        throw (IO.userError "the term delivery consumed the armed clock raise")
      releaseHandler script 3 1
      let result ← awaitResult task 4000
      match result with
      | .error (.raised operation message) =>
        if operation != "nowMs" then
          throw (IO.userError s!"the raised failure named {repr operation}, not nowMs")
        if message.isEmpty then
          throw (IO.userError "the raised clock failure carried no message")
      | other =>
        throw (IO.userError
          s!"a raised clock returned {endText other} instead of a failure")
      let events ← script.events.get
      for (streamSeq, delivery) in [(1, 1), (2, 1), (3, 1)] do
        if !events.contains (.handlerCompleted streamSeq delivery) then
          throw (IO.userError
            s!"handler ({streamSeq}, {delivery}) did not complete before the end")
      if settlementCount events != 2 then
        throw (IO.userError
          s!"{settlementCount events} settlements were recorded, not the ack and term")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "the ack delivery's settlement was not recorded")
      if !events.contains (.settled (ackSubject 2 1) .term) then
        throw (IO.userError "the term delivery's settlement was not recorded"))

/-- A clock raise on the read after a fetch returns is a typed failure, not an
escape: the batch that fetch returned is not admitted, and the delivery accepted
before it still finishes, settles and drains before `run` reports the raise. -/
private def checkAdmissionClockRaise : IO Result := do
  scenario
    "a raised admission clock is reported after the accepted delivery drains and admits no batch"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1] }
      waitEntered script 1 1 2000
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError s!"the second fetch asked for {second.batch}, not the freed 1")
      let callsBefore ← script.clockCalls.get
      script.clockRaises.set true
      respond script { messages := [messageOf 2 1] }
      let armedRead := do return (← script.clockCalls.get) > callsBefore
      let nowMs ← IO.monoMsNow
      if !(← pollUntil (nowMs + 2000) armedRead) then
        throw (IO.userError "the loop did not read the clock after the fetch returned")
      releaseHandler script 1 1
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError
          s!"the accepted delivery settled on {repr subject}, not the delivered subject")
      if settlement != .ack then
        throw (IO.userError s!"the accepted delivery settled as {repr settlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError
          "the loop returned before the accepted delivery's settlement completed")
      releaseSettlement script
      let result ← awaitResult task 4000
      match result with
      | .error (.raised operation message) =>
        if operation != "nowMs" then
          throw (IO.userError s!"the raised failure named {repr operation}, not nowMs")
        if message.isEmpty then
          throw (IO.userError "the raised admission clock failure carried no message")
      | other =>
        throw (IO.userError
          s!"a raised admission clock returned {endText other} instead of a failure")
      let events ← script.events.get
      if !events.contains (.handlerEntered 1 1) then
        throw (IO.userError "the accepted delivery's handler did not enter")
      if !events.contains (.handlerCompleted 1 1) then
        throw (IO.userError "the accepted delivery's handler did not complete before the end")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "the accepted delivery was not settled before the end")
      if events.contains (.handlerEntered 2 1) then
        throw (IO.userError "the batch whose admission clock raised was admitted anyway"))

/-- One admission-callback raise: the first batch's delivery is admitted and
held, the callback the check armed then raises at the next admission point, and
the run reports the typed failure only after that delivery finishes and settles.

`expectedFetches` is the number of fetch requests the loop should have recorded:
the raise happens before the next request when `ended` raises, and on that
request when `fetch` itself raises. -/
private def raisedAdmissionScenario (name : String) (config : Config)
    (arm : Script → IO Unit) (operation : String) (expectedFetches : Nat) :
    IO Result := do
  scenario name config
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      arm script
      respond script { messages := [messageOf 1 1] }
      waitEntered script 1 1 2000
      releaseHandler script 1 1
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError
          s!"the accepted delivery settled on {repr subject}, not the delivered subject")
      if settlement != .ack then
        throw (IO.userError s!"the accepted delivery settled as {repr settlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError
          "the loop returned before the accepted delivery's settlement completed")
      releaseSettlement script
      let result ← awaitResult task 4000
      match result with
      | .error (.raised raisedOperation message) =>
        if raisedOperation != operation then
          throw (IO.userError
            s!"the raised failure named {repr raisedOperation}, not {operation}")
        if message.isEmpty then
          throw (IO.userError "the raised admission failure carried no message")
      | other =>
        throw (IO.userError
          s!"a raised admission callback returned {endText other} instead of a failure")
      let fetches ← script.fetches.get
      if fetches.length != expectedFetches then
        throw (IO.userError
          s!"the loop made {fetches.length} fetches, not {expectedFetches}")
      let events ← script.events.get
      if !events.contains (.handlerCompleted 1 1) then
        throw (IO.userError "the accepted delivery's handler did not complete before the end")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "the accepted delivery was not settled before the end"))

/-- A raised `ended` and a raised `fetch` at an admission point are each a typed
failure reported after the delivery accepted before them drains. -/
private def checkRaisedAdmissionCallbacks : IO (List Result) := do
  let ended ← raisedAdmissionScenario
    "a raised ended at an admission point is reported after the accepted delivery drains"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => script.endedRaises.set true) "ended" 1
  let fetched ← raisedAdmissionScenario
    "a raised fetch at an admission point is reported after the accepted delivery drains"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => script.fetchRaises.set true) "fetch" 2
  return [ended, fetched]

/-- A raised handler attempts a nak on the delivered subject and then reports a
typed handler failure once the accepted work has drained. -/
private def checkHandlerFailure : IO Result := do
  scenario
    "a raised handler is negatively acknowledged and reported as a handler failure after draining"
    { delivery := deliveryConfig, window := 1, deadlineMs := 5000 }
    (fun script => failingHandler script (1, 1))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 1 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 1")
      respond script { messages := [messageOf 1 1] }
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 1 then
        throw (IO.userError s!"the redelivery request went to {repr subject}, not the delivered subject")
      match settlement with
      | .nak now =>
        if now != 0 then
          throw (IO.userError s!"the nak carried time {now}, not the observed 0")
      | _ =>
        throw (IO.userError s!"a raised handler settled as {repr settlement}, not nak")
      releaseSettlement script
      let result ← awaitResult task 4000
      match result with
      | .error (.handler message) =>
        if message.isEmpty then
          throw (IO.userError "the handler failure carried no message")
      | other =>
        throw (IO.userError s!"expected a typed handler failure, got {repr other}"))

/-- A redelivery after a nak is not suppressed by the engine's pending record:
it starts a fresh handler and settles on its own subject. -/
private def checkRedelivery : IO Result := do
  scenario
    "a redelivery after a nak starts a fresh handler and settles on its own subject"
    { delivery := deliveryConfig, window := 1, deadlineMs := 500 }
    (fun script => gatedHandler script
      (fun address => if address.delivery == 1 then .nak else .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 1 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 1")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1] }
      waitEntered script 1 1 2000
      releaseHandler script 1 1
      let (_, firstSettlement) ← settleOne script 2000
      if firstSettlement != .nak 0 then
        throw (IO.userError s!"the first delivery settled as {repr firstSettlement}, not nak 0")
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError s!"the fetch after the nak asked for {second.batch}, not the freed 1")
      let _ ← addGate script 1 2
      respond script { messages := [messageOf 1 2] }
      waitEntered script 1 2 2000
      script.clock.set 500
      releaseHandler script 1 2
      let (subject, secondSettlement) ← settleOne script 3000
      if subject != ackSubject 1 2 then
        throw (IO.userError
          s!"the redelivered completion settled on {repr subject}, not its own subject")
      if secondSettlement != .ack then
        throw (IO.userError s!"the redelivered completion settled as {repr secondSettlement}, not ack")
      awaitEnd task (.ok .deadline))

/-- A settlement that is on the wire when a same-stream redelivery arrives
settles on the refreshed subject instead of dropping the redelivery.

The window is 2 and only one delivery is admitted: its handler completes, and
the first settlement is held.  A redelivery of the same stream sequence with a
distinct acknowledgement subject is then accepted while that publication is
still on the wire, and the completion must be published again on the refreshed
subject.  The check then completes the third fetch, the one the loop issued
after the redelivery, with an empty batch and observes the loop's next request
asking for one slot again while the refreshed settlement is still held: that
request is the evidence the settlement continues to occupy its slot.  Only one
handler ran, and the handler completed before either publication. -/
private def checkSettlementRedelivery : IO Result := do
  scenario
    "a redelivery accepted while its settlement is on the wire settles on its refreshed subject"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1] }
      waitEntered script 1 1 2000
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError
          s!"the fetch after the first admission asked for {second.batch}, not the free 1")
      releaseHandler script 1 1
      let (firstSubject, firstSettlement) ← settleRequest script 2000
      if firstSubject != ackSubject 1 1 then
        throw (IO.userError
          s!"the first settlement went to {repr firstSubject}, not the original subject")
      if firstSettlement != .ack then
        throw (IO.userError s!"the first settlement was {repr firstSettlement}, not ack")
      respond script { messages := [messageOf 1 2] }
      let (third, _) ← expectFetch script 2000
      if third.batch != 1 then
        throw (IO.userError
          s!"the fetch after the redelivery asked for {third.batch}, not the free 1")
      releaseSettlement script
      let (secondSubject, secondSettlement) ← settleRequest script 3000
      if secondSubject != ackSubject 1 2 then
        throw (IO.userError
          s!"the completion was not republished on the refreshed subject: {repr secondSubject}")
      if secondSettlement != .ack then
        throw (IO.userError s!"the refreshed settlement was {repr secondSettlement}, not ack")
      respond script { messages := [] }
      let (fourth, _) ← expectFetch script 2000
      if fourth.batch != 1 then
        throw (IO.userError
          s!"the fetch after the empty batch asked for {fourth.batch}, not the 1 the still-held settlement occupies")
      script.ending.set (some "the check closed the transport")
      releaseSettlement script
      respond script { messages := [] }
      awaitEnd task (.ok (.closed (some "the check closed the transport")))
      let events ← script.events.get
      let entered := events.foldl (fun count event =>
        match event with
        | .handlerEntered 1 1 => count + 1
        | _ => count) 0
      if entered != 1 then
        throw (IO.userError s!"the delivery started {entered} handlers, not exactly one")
      if events.contains (.handlerEntered 1 2) then
        throw (IO.userError
          "the redelivery started a handler of its own instead of refreshing the active record")
      if settlementCount events != 2 then
        throw (IO.userError
          s!"{settlementCount events} settlements were recorded, not the original and its refresh")
      if !events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "the original acknowledgement was not published")
      if !events.contains (.settled (ackSubject 1 2) .ack) then
        throw (IO.userError "the refreshed acknowledgement was not published")
      match eventIndex events (.handlerCompleted 1 1) with
      | none =>
        throw (IO.userError "the handler completion was not recorded")
      | some completed =>
        for subject in [ackSubject 1 1, ackSubject 1 2] do
          match eventIndex events (.settled subject .ack) with
          | some settled =>
            if !(completed < settled) then
              throw (IO.userError
                s!"settlement {settled} entered the log, before its handler completed at {completed}")
          | none =>
            throw (IO.userError s!"settlement on {repr subject} was not recorded"))

/-- A redelivery that arrives while its stream sequence's handler task is still
active refreshes the active record instead of starting a second handler.

The window is 2 and only one delivery is admitted, so its held handler leaves
one slot free and the loop asks for a batch of one.  That fetch is answered with
a redelivery of the same stream sequence on a distinct acknowledgement subject,
and the check waits for the loop's next request, which asks for one slot rather
than none: a second active slot would have filled the window and requested
nothing, so that request is the local evidence the duplicate was admitted
without one.  No handler entry for the redelivery is recorded.  The transport is
then ended and the outstanding fetch answered empty, so admission stops while
the first handler is still held.  Releasing the handler publishes exactly one
acknowledgement on the refreshed subject — not the original one — and holding
that publication shows the run is unfinished after the fetch has drained;
releasing it returns the typed close. -/
private def checkRedeliveryDuringHandler : IO Result := do
  scenario
    "a redelivery during an active handler refreshes its settlement subject instead of starting a handler"
    { delivery := deliveryConfig, window := 2, deadlineMs := 10_000 }
    (fun script => gatedHandler script (fun _ => .ack))
    (fun script task => do
      let (first, _) ← expectFetch script 2000
      if first.batch != 2 then
        throw (IO.userError s!"the first fetch asked for {first.batch}, not the window's 2")
      let _ ← addGate script 1 1
      respond script { messages := [messageOf 1 1] }
      waitEntered script 1 1 2000
      let (second, _) ← expectFetch script 2000
      if second.batch != 1 then
        throw (IO.userError
          s!"the fetch after the first admission asked for {second.batch}, not the free 1")
      respond script { messages := [messageOf 1 2] }
      let (third, _) ← expectFetch script 2000
      if third.batch != 1 then
        throw (IO.userError
          s!"the fetch after the redelivery asked for {third.batch}, not the free 1")
      if (← script.events.get).contains (.handlerEntered 1 2) then
        throw (IO.userError
          "the redelivery started a handler while the first handler was still active")
      script.ending.set (some "the check closed the transport")
      respond script { messages := [] }
      releaseHandler script 1 1
      let (subject, settlement) ← settleRequest script 2000
      if subject != ackSubject 1 2 then
        throw (IO.userError
          s!"the completion settled on {repr subject}, not the refreshed subject")
      if settlement != .ack then
        throw (IO.userError s!"the completion settled as {repr settlement}, not ack")
      if ← IO.hasFinished task then
        throw (IO.userError
          "the loop finished while the refreshed settlement was still held")
      releaseSettlement script
      awaitEnd task (.ok (.closed (some "the check closed the transport")))
      let events ← script.events.get
      let entered := events.foldl (fun count event =>
        match event with
        | .handlerEntered 1 1 => count + 1
        | _ => count) 0
      if entered != 1 then
        throw (IO.userError s!"the delivery started {entered} handlers, not exactly one")
      if events.contains (.handlerEntered 1 2) then
        throw (IO.userError "the redelivery recorded a handler entry")
      if settlementCount events != 1 then
        throw (IO.userError
          s!"{settlementCount events} settlements were recorded, not exactly one")
      if events.contains (.settled (ackSubject 1 1) .ack) then
        throw (IO.userError "the completion was also settled on the original subject")
      if !events.contains (.settled (ackSubject 1 2) .ack) then
        throw (IO.userError "the refreshed acknowledgement was not recorded")
      match eventIndex events (.handlerCompleted 1 1),
          eventIndex events (.settled (ackSubject 1 2) .ack) with
      | some completed, some settled =>
        if !(completed < settled) then
          throw (IO.userError
            s!"settlement {settled} entered the log, before its handler completed at {completed}")
      | _, _ =>
        throw (IO.userError
          "the handler completion or its refreshed settlement was not recorded"))

/-- Every pull-runtime check. -/
def run : IO (List Result) := do
  let window ← checkWindow
  let settlement ← checkSettlementTiming
  let deadline ← checkDeadline
  let closes ← checkClose
  let partialTimeout ← checkPartialTimeout
  let partialDeleted ← checkPartialDeleted
  let partialUnknown ← checkPartialUnknown
  let raisedSettlement ← checkRaisedSettlement
  let returnedSettlement ← checkReturnedSettlementFailure
  let raisedClock ← checkRaisedClock
  let admissionClock ← checkAdmissionClockRaise
  let raisedAdmission ← checkRaisedAdmissionCallbacks
  let handlerFailure ← checkHandlerFailure
  let redelivery ← checkRedelivery
  let redeliveryDuringHandler ← checkRedeliveryDuringHandler
  let settlementRedelivery ← checkSettlementRedelivery
  return [window, settlement, deadline] ++ closes ++
    [partialTimeout, partialDeleted, partialUnknown] ++ raisedSettlement ++
    [returnedSettlement, raisedClock, admissionClock] ++ raisedAdmission ++
    [handlerFailure, redelivery, redeliveryDuringHandler, settlementRedelivery]

end NatsTest.JetStream.RuntimePull
