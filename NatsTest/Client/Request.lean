/-
  Checks for the request tracker in `Nats.Client.Request`.

  Each check drives the public transitions with literal inbox ids, subjects,
  payloads and answer bytes, and asserts the exact structured effects, the
  exact settlements, and which instances stay pending.  The tracker a check
  starts from has already allocated seven handles, so the first two calls
  return handles `7` and `8` while the inbox counter starts at `0`.
-/
import Nats.Client.Request
import NatsTest.Harness

namespace NatsTest.Client.Request

open NatsTest
open Nats
open Nats.Wire
open Nats.Client.Request

/-- The tracker the checks begin from: seven handles already allocated, so the
two calls below return `7` and `8`, with inboxes `INBOX.session42.0` and `.1`. -/
private def start : State := { nextHandle := 7 }

/-- Begin one request on `jobs.run` with payload `work`. -/
private def beginOne (state : State) : Started :=
  request state "session42" "jobs.run" "work".toUTF8

/-- Begin two requests, in order, on the same subject. -/
private def beginTwo : State × Nat × Nat :=
  let first := beginOne start
  let second := beginOne first.state
  (second.state, first.handle, second.handle)

/-- The pending instance with handle `7` on `INBOX.session42.0`. -/
private def pending7 : Pending :=
  { handle := 7, inbox := "INBOX.session42.0", sid := "1" }

/-- The pending instance with handle `8` on `INBOX.session42.1`. -/
private def pending8 : Pending :=
  { handle := 8, inbox := "INBOX.session42.1", sid := "2" }

/-- The answer a responder sends on `INBOX.session42.0`. -/
private def answered : Nats.Msg :=
  { subject := viewOfString "INBOX.session42.0", payload := viewOfString "done" }

/-- A request begins by subscribing to its reply inbox and publishing the
request itself with that inbox as the reply subject: the returned handle is
`7`, the inbox is `INBOX.session42.0`, the commands are ordered `SUB` then a
header-less publish whose headers are exactly `none`, and the payload is the
four-byte `work`. -/
def beginsWithExactSubscribePublishEffects : IO Result :=
  let name := "a request begins with an ordered SUB and PUB and returns handle 7"
  let started := beginOne start
  let expected : List Effect :=
    [.subscribe "INBOX.session42.0" "1",
     .publish "jobs.run" "INBOX.session42.0" "work".toUTF8 none]
  let observed :=
    match started.effects with
    | [.subscribe _ _, .publish _ reply payload headers] =>
      payload.size == 4 && headers == none && reply == "INBOX.session42.0"
    | _ => false
  check name
    (started.handle == 7
      && started.effects == expected
      && observed
      && started.state.pending == [pending7]
      && started.state.nextHandle == 8
      && started.state.nextInbox == 1
      && started.state.nextSid == 2)
    s!"handle {started.handle}, effects {repr started.effects}, \
pending {repr started.state.pending}"

/-- A request begun with a header block keeps its `SUB` first and carries that
exact block in the structured publish, whose reply is still the inbox the
tracker generated for this instance. -/
def beginsWithHeadersKeepsSubscribeFirst : IO Result :=
  let name := "a header-bearing request subscribes first and carries its block"
  let block : Nats.Headers.HeaderBlock :=
    { fields := [(viewOfString "X-Test", viewOfString "yes")] }
  let begun := step start (.requestWithHeaders "session42" "jobs.run" "work".toUTF8 block)
  let expected : List Effect :=
    [.subscribe "INBOX.session42.0" "1",
     .publish "jobs.run" "INBOX.session42.0" "work".toUTF8 (some block)]
  let carried :=
    match begun.2 with
    | [.subscribe subject sid, .publish published reply payload (some passed)] =>
      subject == "INBOX.session42.0" && sid == "1" && reply == "INBOX.session42.0"
        && payload == "work".toUTF8 && passed == block
    | _ => false
  check name
    (begun.2 == expected && carried && begun.1.pending == [pending7])
    s!"effects {repr begun.2}, pending {repr begun.1.pending}"

/-- An answer on one instance's inbox settles exactly that handle: `7` gets the
answer, its inbox is unsubscribed once, and `8` stays pending. -/
def responseSettlesOnlyMatchingRequest : IO Result :=
  let name := "an answer settles only the request whose inbox it names"
  let (state, handle7, handle8) := beginTwo
  let result := respond state answered
  let expected : List Settlement :=
    [{ handle := handle7, sid := "1", result := .ok answered }]
  let answeredOther : Nats.Msg :=
    { subject := viewOfString "INBOX.session42.1", payload := viewOfString "done" }
  let other := respond state answeredOther
  let otherExpected : List Settlement :=
    [{ handle := handle8, sid := "2", result := .ok answeredOther }]
  check name
    (handle7 == 7 && handle8 == 8
      && state.pending.map (fun pending => (pending.handle, pending.inbox))
          == [(handle7, "INBOX.session42.0"), (handle8, "INBOX.session42.1")]
      && settlementsOf result.2 == expected
      && unsubscribesOf result.2 == ["1"]
      && result.1.pending == [pending8]
      && settlementsOf other.2 == otherExpected
      && unsubscribesOf other.2 == ["2"]
      && other.1.pending == [pending7])
    s!"settlements {repr (settlementsOf result.2)}, \
unsubscribes {repr (unsubscribesOf result.2)}, pending {repr result.1.pending}, \
other settlements {repr (settlementsOf other.2)}, other pending {repr other.1.pending}"

/-- A deadline settles exactly the handle it names: `7` times out, its inbox is
unsubscribed once, and `8` stays pending. -/
def timeoutSettlesOnlySelectedRequest : IO Result :=
  let name := "a deadline settles only the handle it names"
  let (state, handle7, handle8) := beginTwo
  let result := timeout state 7
  let expected : List Settlement :=
    [{ handle := 7, sid := "1", result := .error .timeout }]
  check name
    (handle7 == 7 && handle8 == 8
      && settlementsOf result.2 == expected
      && unsubscribesOf result.2 == ["1"]
      && result.1.pending == [pending8])
    s!"settlements {repr (settlementsOf result.2)}, \
unsubscribes {repr (unsubscribesOf result.2)}, pending {repr result.1.pending}"

/-- After `7` is answered, a second answer on its inbox settles nothing,
delivers nothing and unsubscribes nothing, and `8` stays pending.  The first
answer in the same check is the control that the settlement detector is
sensitive. -/
def lateResponseIsDiscarded : IO Result :=
  let name := "an answer on a settled inbox settles nothing"
  let (state, _, _) := beginTwo
  let first := respond state answered
  let late := respond first.1 answered
  check name
    (settlementsOf first.2 == [{ handle := 7, sid := "1", result := .ok answered }]
      && late == (first.1, [])
      && late.1.pending == [pending8])
    s!"first {repr first.2}, late effects {repr late.2}, pending {repr late.1.pending}"

/-- After `7` is answered, a second deadline for handle `7` leaves the state and
the effects unchanged.  The deadline before settlement in the same check is the
control that the no-op is not vacuous. -/
def lateTimeoutIsNoop : IO Result :=
  let name := "a deadline for a settled handle is a no-op"
  let (state, _, _) := beginTwo
  let first := respond state answered
  let control := timeout state 7
  let late := timeout first.1 7
  check name
    (settlementsOf control.2 == [{ handle := 7, sid := "1", result := .error .timeout }]
      && late == (first.1, []))
    s!"control {repr control.2}, late effects {repr late.2}"

/-- The answer frame `HMSG INBOX.session42.0 1 30 30` carries the exact
status-503 header block `NATS/1.0 503 No Responders\r\n\r\n` and no payload;
decoded and parsed, it settles only handle `7` as `noResponders` and leaves
`8` pending. -/
def status503SettlesNoResponders : IO Result :=
  let name := "a status-503 answer settles its request as noResponders"
  let (state, handle7, handle8) := beginTwo
  let inbox : String := "INBOX.session42.0"
  let frame : ByteArray :=
    ("HMSG INBOX.session42.0 1 30 30\r\n" ++ "NATS/1.0 503 No Responders\r\n\r\n" ++ "\r\n").toUTF8
  match Nats.Wire.decode frame with
  | .error message => check name false s!"the literal frame did not decode: {message}"
  | .ok none => check name false "the literal frame was incomplete"
  | .ok (some (frame, _)) =>
    match frame with
    | .hmsg message =>
      match Headers.parseHeaders message.header with
      | .error error => check name false s!"the header block did not parse: {repr error}"
      | .ok block =>
        let answer : Nats.Msg :=
          { subject := message.subject, reply := message.replyTo,
            headers := some block, payload := message.payload }
        let result := respond state answer
        let expected : List Settlement :=
          [{ handle := handle7, sid := "1", result := .error .noResponders }]
        check name
          (message.header.size == 30 && message.payload.size == 0
            && message.subject == viewOfString inbox
            && block.status.map Headers.HeaderStatus.code == some 503
            && Headers.isNoResponders block == true
            && state.pending.map (fun pending => (pending.handle, pending.inbox))
                == [(handle7, inbox), (handle8, "INBOX.session42.1")]
            && settlementsOf result.2 == expected
            && unsubscribesOf result.2 == ["1"]
            && result.1.pending == [pending8])
          s!"header size {message.header.size}, payload {message.payload.size}, \
settlements {repr (settlementsOf result.2)}, pending {repr result.1.pending}"
    | _ => check name false s!"the literal frame decoded as {repr frame}"

/-- Closing with handles `7` and `8` pending settles each with the supplied
cause and unsubscribes each inbox once, leaving nothing pending; a clean close
settles each with `none` instead, which is what a drain completion reports. -/
def closeSettlesAllAndUnsubscribesOnce : IO Result :=
  let name := "closing settles every pending request with the close outcome and unsubscribes each inbox once"
  let (state, handle7, handle8) := beginTwo
  let result := close state (some "server EOF")
  let expected : List Settlement :=
    [{ handle := handle7, sid := "1", result := .error (.closed (some "server EOF")) },
     { handle := handle8, sid := "2", result := .error (.closed (some "server EOF")) }]
  let clean := close state none
  let cleanExpected : List Settlement :=
    [{ handle := handle7, sid := "1", result := .error (.closed none) },
     { handle := handle8, sid := "2", result := .error (.closed none) }]
  check name
    (state.pending.map (fun pending => (pending.handle, pending.inbox))
        == [(handle7, "INBOX.session42.0"), (handle8, "INBOX.session42.1")]
      && settlementsOf result.2 == expected
      && unsubscribesOf result.2 == ["1", "2"]
      && result.1.pending == []
      && settlementsOf clean.2 == cleanExpected
      && unsubscribesOf clean.2 == ["1", "2"]
      && clean.1.pending == [])
    s!"settlements {repr (settlementsOf result.2)}, \
clean settlements {repr (settlementsOf clean.2)}, \
unsubscribes {repr (unsubscribesOf result.2)}, pending {repr result.1.pending}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ beginsWithExactSubscribePublishEffects
  , beginsWithHeadersKeepsSubscribeFirst
  , responseSettlesOnlyMatchingRequest
  , timeoutSettlesOnlySelectedRequest
  , lateResponseIsDiscarded
  , lateTimeoutIsNoop
  , status503SettlesNoResponders
  , closeSettlesAllAndUnsubscribesOnce
  ].mapM id

end NatsTest.Client.Request
