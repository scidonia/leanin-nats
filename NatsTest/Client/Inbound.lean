/-
  Checks for `Nats.Client.Inbound`: the payload limit a connection carries is
  enforced on the deliveries it accepts.

  Nothing here opens a socket.  The machine is driven by scripted server bytes,
  and each check reads the ordered effects a transport and a caller's
  subscribers would carry out.
-/
import Nats.Client.Inbound
import NatsTest.Harness

namespace NatsTest.Client.Inbound

open NatsTest
open Nats.Connection
open Nats.Client.Inbound
open Nats.Wire

/-- A string's bytes, spelled the way a check reads its input. -/
def bytes (text : String) : Bytes := text.toUTF8

/-- The bytes the client asked a transport to send, in order. -/
def sends (outcome : Nats.Connection.Outcome) : List Bytes :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .send frame => some frame
    | _ => none)

/-- The messages the client delivered, in order. -/
def deliveries (outcome : Nats.Connection.Outcome) : List Delivery :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .deliver message => some message
    | _ => none)

/-- The causes of the client's endings, in order. -/
def closes (outcome : Nats.Connection.Outcome) : List (Option String) :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .closed cause => some cause
    | _ => none)

/-- A connected client whose greeting carried `maxPayload`, subscribed to
`news` under sid `1`, ready to receive. -/
def subscribed (maxPayload : Nat) : Except String State :=
  match Nats.Client.Inbound.feed (start none noSigner)
      (bytes ("INFO {\"proto\":1,\"max_payload\":" ++ toString maxPayload ++ "}\r\n")) with
  | .error message => .error message
  | .ok greeting =>
    match Nats.Connection.subscribe greeting.state "news" none "1" with
    | .error message => .error message
    | .ok subscription => .ok subscription.state

/-- A message of `payload` bytes on `news` for sid `1`. -/
def msgFrame (size : Nat) (payload : String) : String :=
  s!"MSG news 1 {size}\r\n{payload}\r\n"

/-- A payload exactly at the carried limit is delivered: five bytes under a
five-byte limit for a plain `MSG`, and the same five payload bytes under a
header that pushes the frame's total past the limit for an `HMSG`, whose
payload alone is what `max_payload` bounds. -/
def acceptsPayloadExactlyAtTheCarriedLimit : IO Result :=
  let name := "a payload exactly at the carried max_payload is delivered, and an HMSG counts only its payload"
  match subscribed 5 with
  | .error message => check name false message
  | .ok state =>
    match Nats.Client.Inbound.feed state (bytes (msgFrame 5 "AAAAA")) with
    | .error message => check name false message
    | .ok plain =>
      match Nats.Client.Inbound.feed state (bytes "HMSG news 1 12 17\r\nNATS/1.0\r\n\r\nAAAAA\r\n") with
      | .error message => check name false message
      | .ok header =>
        let expectedPlain : List Delivery :=
          [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "AAAAA" }]
        let expectedHeader : List Delivery :=
          [{ subject := viewOfString "news", sid := viewOfString "1",
             header := some (viewOfString "NATS/1.0\r\n\r\n"), payload := viewOfString "AAAAA" }]
        check name
          (deliveries plain == expectedPlain && sends plain == []
            && plain.state.phase == .connected
            && deliveries header == expectedHeader && sends header == []
            && header.state.phase == .connected)
          s!"MSG deliveries {repr (deliveries plain)}, sends {repr (sends plain)}; \
HMSG deliveries {repr (deliveries header)}, sends {repr (sends header)}"

/-- A payload one byte over the carried limit ends the client with one fatal
close and nothing after it.

The same function feeds the same read without the oversized frame as the
affirmative control: the first `PING` is answered, the message is delivered a
second time, and the trailing `PING` is answered too, so the absent second
`PONG` in the over-limit read is the fatal close's truncation rather than a
check that cannot see a `PONG` at all.  The over-limit read keeps the first
`PONG` and the earlier delivery in order, then the one close. -/
def refusesOversizedPayloadWithOneClose : IO Result :=
  let name := "a payload over the carried max_payload ends the client with one fatal close and no later PONG"
  match subscribed 4 with
  | .error message => check name false message
  | .ok state =>
    match Nats.Client.Inbound.feed state
        (bytes ("PING\r\n" ++ msgFrame 2 "hi" ++ "PING\r\n")) with
    | .error message => check name false s!"the control read failed: {message}"
    | .ok control =>
      let controlOk :=
        sends control == [bytes "PONG\r\n", bytes "PONG\r\n"]
          && deliveries control == [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "hi" }]
          && control.state.phase == .connected
      match Nats.Client.Inbound.feed state
          (bytes ("PING\r\n" ++ msgFrame 2 "hi" ++ msgFrame 5 "AAAAA" ++ "PING\r\n")) with
      | .error message => check name false message
      | .ok outcome =>
        let cause := oversizedCause 4 (viewOfString "AAAAA")
        let expected : List Effect :=
          [.send (bytes "PONG\r\n"),
           .deliver { subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "hi" },
           .closed (some cause)]
        check name
          (outcome.effects == expected && outcome.state.phase == .failed cause
            && closes outcome == [some cause] && controlOk)
          s!"effects {repr outcome.effects}, phase failed {repr outcome.state.phase}, \
control sends {repr (sends control)}, control deliveries {repr (deliveries control)}"

/-- A later `INFO` replaces the carried limit, so the same payload that was
over the old limit is delivered under the new one: six bytes are refused under
the greeting's four, and accepted after `INFO` raises the limit to eight. -/
def laterInfoMovesTheNextFramesBoundary : IO Result :=
  let name := "a later INFO's max_payload moves the boundary of the next frame"
  match subscribed 4 with
  | .error message => check name false message
  | .ok state =>
    match Nats.Client.Inbound.feed state (bytes (msgFrame 6 "AAAAAA")) with
    | .error message => check name false message
    | .ok before =>
      match Nats.Client.Inbound.feed state (bytes ("INFO {\"max_payload\":8}\r\n" ++ msgFrame 6 "AAAAAA")) with
      | .error message => check name false message
      | .ok after =>
        let cause := oversizedCause 4 (viewOfString "AAAAAA")
        check name
          (before.effects == [.closed (some cause)]
            && before.state.phase == .failed cause
            && deliveries after == [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "AAAAAA" }]
            && sends after == []
            && after.state.phase == .connected)
          s!"before the INFO {repr before.effects}, after it {repr after.effects}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ acceptsPayloadExactlyAtTheCarriedLimit
  , refusesOversizedPayloadWithOneClose
  , laterInfoMovesTheNextFramesBoundary
  ].mapM id

end NatsTest.Client.Inbound
