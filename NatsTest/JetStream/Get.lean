/-
  Checks for `Nats.JetStream.Get`: the stream-message get subject, the request
  selectors and bodies, and the typed response.

  Each subject and body fixture uses a different stream name, so a constructor
  wired to another operation or to a fixed name cannot pass.  The subject and
  selector refusals are paired with the same constructors accepting a valid
  name or member combination in the same run.

  The request fixtures assert the exact compressed body for each supported
  selector combination, including the key-sorted spelling of `seq` with
  `next_by_subj`, so an omitted member cannot be written as `null`, a present
  member cannot be dropped, and `seq` cannot be encoded as a string.

  The response decodes are driven by literal server-shaped JSON whose members
  all carry distinct values, including the payload and header bytes in their
  base64 spelling and members this layer does not model.  A success response of
  another operation's type is refused while the correct type is accepted in the
  same run.  The three terminal statuses keep their own error objects, a
  generic `system_response` and a status code that is not one of the terminal
  pairs stay `apiError`, and the same decoder accepts a success beside them.  A
  malformed base64 payload or header block is refused while a valid one decodes.
-/
import Nats.JetStream.Get
import NatsTest.Harness

namespace NatsTest.JetStream.Get

open NatsTest
open Lean
open Nats.JetStream
open Nats.JetStream.Get

/-- Describe a decode result without requiring the decoded value to be
printable: whether it decoded, or why it was refused. -/
private def describe {α : Type} (result : Except String α) : String :=
  match result with
  | .ok _ => "decoded"
  | .error message => s!"refused: {message}"

/-! ## Subjects -/

/-- The get subject appends the requested stream name as its final token; a
name that is not one subject token is refused, and the same constructor accepts
plain names in the same run. -/
def subject : IO Result :=
  let name := "a get subject appends the requested stream name as its final token"
  let orders := (GetSubject.get? "ORDERS").toOption
  let payments := (GetSubject.get? "PAYMENTS").toOption
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream => (GetSubject.get? stream).isOk == false
  let accepted := (GetSubject.get? "ORDERS").isOk && (GetSubject.get? "PAYMENTS").isOk
  check name
    (orders == some "$JS.API.STREAM.MSG.GET.ORDERS" &&
      payments == some "$JS.API.STREAM.MSG.GET.PAYMENTS" &&
      refused && accepted)
    s!"ORDERS {repr orders}, PAYMENTS {repr payments}, \
      refused {refused}, accepted {accepted}"

/-! ## Request bodies -/

/-- The four selector combinations the server accepts; every fixture uses its
own stream name. -/
private def seqOnly : GetSelector := { seq := some 7 }

/-- Read the last message stored on this subject. -/
private def lastOnly : GetSelector := { last_by_subj := some "payments.settled" }

/-- Read the first message stored on this subject. -/
private def nextOnly : GetSelector := { next_by_subj := some "shipments.next" }

/-- Read the first message after sequence 7 on this subject. -/
private def seqNext : GetSelector := { seq := some 7, next_by_subj := some "shipments.next" }

/-- The request subject and the exact compressed body a request carries. -/
private def encode? (stream : String) (selector : GetSelector) :
    Option (String × String) :=
  match GetRequest.make? stream selector with
  | .error _ => none
  | .ok request =>
    match GetRequest.body? request with
    | .error _ => none
    | .ok body => some (request.subject, body.compress)

/-- Each supported selector combination encodes its own members and names its
own stream in the request subject.  The paired `seq` with `next_by_subj` body is
the key-sorted object with `seq` as a JSON number. -/
def requestBodies : IO Result :=
  let name := "a get request body encodes its own selector and names its own stream"
  let bySeq := encode? "ORDERS" seqOnly
  let byLast := encode? "PAYMENTS" lastOnly
  let byNext := encode? "SHIPMENTS" nextOnly
  let bySeqNext := encode? "INVOICES" seqNext
  check name
    (bySeq == some ("$JS.API.STREAM.MSG.GET.ORDERS", "{\"seq\":7}") &&
      byLast == some ("$JS.API.STREAM.MSG.GET.PAYMENTS",
        "{\"last_by_subj\":\"payments.settled\"}") &&
      byNext == some ("$JS.API.STREAM.MSG.GET.SHIPMENTS",
        "{\"next_by_subj\":\"shipments.next\"}") &&
      bySeqNext == some ("$JS.API.STREAM.MSG.GET.INVOICES",
        "{\"next_by_subj\":\"shipments.next\",\"seq\":7}"))
    s!"seq {repr bySeq}, last_by_subj {repr byLast}, \
      next_by_subj {repr byNext}, seq with next_by_subj {repr bySeqNext}"

/-! ## Request selector refusals -/

/-- A selector naming no member. -/
private def noSelector : GetSelector := {}

/-- A selector combining `seq` with `last_by_subj`. -/
private def seqAndLast : GetSelector := { seq := some 7, last_by_subj := some "orders.created" }

/-- A selector combining `last_by_subj` with `next_by_subj`. -/
private def lastAndNext : GetSelector :=
  { last_by_subj := some "orders.created", next_by_subj := some "shipments.next" }

/-- A request assembled from its own fields, bypassing `GetRequest.make?`, so
`GetRequest.body?` is exercised as the public encoding boundary. -/
private def directRequest (selector : GetSelector) : GetRequest :=
  { subject := "$JS.API.STREAM.MSG.GET.ORDERS", selector }

/-- The request-construction and encoding boundaries refuse the three
combinations the server refuses, while `seq` with `next_by_subj` is accepted
and encodes the key-sorted body in the same run.  The inner
`GetSelector.validate?` keeps its own assertions. -/
def selectorRefusals : IO Result :=
  let name :=
    "a get request refuses an absent or conflicting selector and encodes the accepted one"
  let absent := (GetSelector.validate? noSelector).isOk == false
  let seqLast := (GetSelector.validate? seqAndLast).isOk == false
  let lastNext := (GetSelector.validate? lastAndNext).isOk == false
  let absentRequest := (GetRequest.make? "ORDERS" noSelector).isOk == false
  let seqLastRequest := (GetRequest.make? "ORDERS" seqAndLast).isOk == false
  let lastNextRequest := (GetRequest.make? "ORDERS" lastAndNext).isOk == false
  let control :=
    (GetSelector.validate? seqNext).isOk && (GetRequest.make? "ORDERS" seqNext).isOk
  let absentDirect := (GetRequest.body? (directRequest noSelector)).isOk == false
  let seqLastDirect := (GetRequest.body? (directRequest seqAndLast)).isOk == false
  let lastNextDirect := (GetRequest.body? (directRequest lastAndNext)).isOk == false
  let directControl :=
    match GetRequest.body? (directRequest seqNext) with
    | .ok body => body.compress == "{\"next_by_subj\":\"shipments.next\",\"seq\":7}"
    | .error _ => false
  check name
    (absent && seqLast && lastNext && absentRequest && seqLastRequest &&
      lastNextRequest && control && absentDirect && seqLastDirect &&
      lastNextDirect && directControl)
    s!"absent {absent}, seq with last_by_subj {seqLast}, \
      last_by_subj with next_by_subj {lastNext}, \
      absent request {absentRequest}, seq with last_by_subj request {seqLastRequest}, \
      last_by_subj with next_by_subj request {lastNextRequest}, control {control}, \
      absent direct body {absentDirect}, seq with last_by_subj direct body {seqLastDirect}, \
      last_by_subj with next_by_subj direct body {lastNextDirect}, \
      direct control {directControl}"

/-! ## Stored messages -/

/-- The success `type` value this operation's responses carry. -/
private def successType : String := "io.nats.jetstream.api.v1.stream_msg_get_response"

/-- A stored message as the server sends it: every modeled member carries a
distinct value, and the payload and header block are base64 texts. -/
private def storedJson : String :=
  "{\"subject\":\"orders.created\",\"seq\":42,\"data\":\"aGVsbG8=\"," ++
    "\"hdrs\":\"TkFUUy8xLjANCg0K\",\"time\":\"2026-11-29T10:00:00.000000001Z\"}"

/-- The message `storedJson` decodes to, with distinct values in every field so
a decoder that reads one member into another's field cannot pass. -/
private def storedExpected : StoredMessage :=
  { subject := "orders.created"
    seq := 42
    data := "hello".toUTF8
    hdrs := some "NATS/1.0\r\n\r\n".toUTF8
    time := "2026-11-29T10:00:00.000000001Z" }

/-- A message with no `data` and no `hdrs` member. -/
private def bareJson : String :=
  "{\"subject\":\"shipments.next\",\"seq\":9,\"time\":\"2026-11-29T10:00:02Z\"}"

/-- The message `bareJson` decodes to: an absent `data` is the empty payload and
an absent `hdrs` is no headers. -/
private def bareExpected : StoredMessage :=
  { subject := "shipments.next"
    seq := 9
    data := ByteArray.empty
    hdrs := none
    time := "2026-11-29T10:00:02Z" }

/-- A server-shaped success response, with `domain` and `cluster` members this
layer does not model. -/
private def successJson : String :=
  "{\"type\":\"" ++ successType ++ "\",\"message\":" ++ storedJson ++
    ",\"domain\":\"acc-eu\",\"cluster\":\"c1\"}"

/-- A success response of another operation's type, carrying the same members. -/
private def wrongTypeJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\",\"message\":" ++
    storedJson ++ "}"

/-- A stored message binds its subject, sequence, payload, headers and time to
their own members; omitted optional members decode as the empty payload and no
headers.  The same decoder's success type is accepted on the operation's own
type and refused on another operation's type in the same run. -/
def storedMessage : IO Result :=
  let name := "a stored message binds its subject, sequence, payload, headers and time"
  let decoded := (StoredMessage.ofJsonString? storedJson).toOption
  let omitted := (StoredMessage.ofJsonString? bareJson).toOption
  let success := (GetResponse.ofJsonString? successJson).toOption
  let wrongType := (GetResponse.ofJsonString? wrongTypeJson).toOption
  check name
    (decoded == some storedExpected &&
      omitted == some bareExpected &&
      success == some (.success storedExpected) &&
      wrongType.isNone)
    s!"stored message {describe (StoredMessage.ofJsonString? storedJson)}, \
      omitted members {describe (StoredMessage.ofJsonString? bareJson)}, \
      successful response {describe (GetResponse.ofJsonString? successJson)}, \
      wrong type refused {wrongType.isNone}"

/-! ## Response errors -/

/-- The error a missing message reports: `(404, 10037)`. -/
private def noMessageError : ApiError :=
  { code := 404, err_code := some 10037, description := some "no message found" }

/-- The error a missing stream reports: `(404, 10059)`. -/
private def streamMissingError : ApiError :=
  { code := 404, err_code := some 10059, description := some "stream not found" }

/-- The error a malformed request reports: `(400, 10003)`. -/
private def badRequestError : ApiError :=
  { code := 400, err_code := some 10003, description := some "bad request" }

/-- A generic `system_response` failure: no responders. -/
private def genericError : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- A status code that matches a terminal status but not its `err_code`. -/
private def mispairedError : ApiError :=
  { code := 404, err_code := some 10039, description := some "no message found" }

/-- An error envelope carrying `type` and the error object. -/
private def errorResponseJson (type : String) (error : ApiError) : String :=
  "{\"type\":\"" ++ type ++ "\",\"error\":" ++ Json.compress (Lean.toJson error) ++ "}"

/-- The generic `system_response` type a pre-dispatch failure carries. -/
private def systemType : String := "io.nats.jetstream.api.v1.system_response"

/-- Each of the three terminal status pairs selects its own variant and keeps
the full error object; a generic `system_response` and a `(404, 10039)` pair
stay `apiError`.  The same decoder accepts a success response in the same run. -/
def errorResponses : IO Result :=
  let name :=
    "a get response classifies the terminal statuses and keeps other API failures generic"
  let noMessage := (GetResponse.ofJsonString? (errorResponseJson successType noMessageError)).toOption
  let streamMissing :=
    (GetResponse.ofJsonString? (errorResponseJson successType streamMissingError)).toOption
  let badRequest :=
    (GetResponse.ofJsonString? (errorResponseJson successType badRequestError)).toOption
  let generic := (GetResponse.ofJsonString? (errorResponseJson systemType genericError)).toOption
  let mispaired := (GetResponse.ofJsonString? (errorResponseJson successType mispairedError)).toOption
  let control := (GetResponse.ofJsonString? successJson).toOption
  check name
    (noMessage == some (.noMessageFound noMessageError) &&
      streamMissing == some (.streamNotFound streamMissingError) &&
      badRequest == some (.badRequest badRequestError) &&
      generic == some (.apiError genericError) &&
      mispaired == some (.apiError mispairedError) &&
      control == some (.success storedExpected))
    s!"no message {describe (GetResponse.ofJsonString? (errorResponseJson successType noMessageError))}, \
      stream missing {describe (GetResponse.ofJsonString? (errorResponseJson successType streamMissingError))}, \
      bad request {describe (GetResponse.ofJsonString? (errorResponseJson successType badRequestError))}, \
      generic {describe (GetResponse.ofJsonString? (errorResponseJson systemType genericError))}, \
      mispaired {describe (GetResponse.ofJsonString? (errorResponseJson successType mispairedError))}, \
      control {describe (GetResponse.ofJsonString? successJson)}"

/-! ## Base64 members -/

/-- A success response whose message carries `data` and no headers. -/
private def dataResponse (data : String) : String :=
  "{\"type\":\"" ++ successType ++ "\",\"message\":{\"subject\":\"orders.created\"," ++
    "\"seq\":42,\"data\":\"" ++ data ++ "\"," ++
    "\"time\":\"2026-11-29T10:00:00.000000001Z\"}}"

/-- A success response whose message carries `hdrs` and no payload. -/
private def hdrsResponse (hdrs : String) : String :=
  "{\"type\":\"" ++ successType ++ "\",\"message\":{\"subject\":\"orders.created\"," ++
    "\"seq\":42,\"hdrs\":\"" ++ hdrs ++ "\"," ++
    "\"time\":\"2026-11-29T10:00:00.000000001Z\"}}"

/-- The message `dataResponse "aGVsbG8="` decodes to. -/
private def dataExpected : StoredMessage :=
  { subject := "orders.created"
    seq := 42
    data := "hello".toUTF8
    hdrs := none
    time := "2026-11-29T10:00:00.000000001Z" }

/-- A payload whose text length is not a multiple of four, one with a character
outside the base64 alphabet, one with misplaced padding, and a header block
with a character outside the alphabet are refused; the same decoder accepts the
canonical spelling of `hello` in the same run. -/
def base64Payloads : IO Result :=
  let name := "a get response refuses a malformed base64 payload or header block"
  let badLength := (GetResponse.ofJsonString? (dataResponse "aGVsbG8")).toOption.isNone
  let badAlphabet := (GetResponse.ofJsonString? (dataResponse "aGVsbG8*")).toOption.isNone
  let misplaced := (GetResponse.ofJsonString? (dataResponse "aG=sbG8=")).toOption.isNone
  let badHeader := (GetResponse.ofJsonString? (hdrsResponse "TkF!")).toOption.isNone
  let control :=
    (GetResponse.ofJsonString? (dataResponse "aGVsbG8=")).toOption ==
      some (.success dataExpected)
  check name (badLength && badAlphabet && misplaced && badHeader && control)
    s!"bad length {badLength}, bad alphabet {badAlphabet}, \
      misplaced padding {misplaced}, bad header {badHeader}, control {control}"

/-- Every stream-message get check. -/
def run : IO (List Result) := do
  let getSubject ← subject
  let bodies ← requestBodies
  let selectors ← selectorRefusals
  let stored ← storedMessage
  let errors ← errorResponses
  let payloads ← base64Payloads
  return [getSubject, bodies, selectors, stored, errors, payloads]

end NatsTest.JetStream.Get
