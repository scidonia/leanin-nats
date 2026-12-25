/-
  Checks for `Nats.JetStream.Api.Direct`: the direct-get subject, the request
  selectors and bodies, the success message decode and the status outcomes.

  Each request fixture uses a different stream name, so a constructor wired to
  another operation or to a fixed name cannot pass.  The request fixtures assert
  the exact compressed body for each supported selector, including the
  key-sorted spelling of `seq` with `next_by_subj` and `batch` with `seq`, and
  the selector refusals are paired with accepted selectors in the same run.

  Response decodes are driven by literal `Nats.Msg` values built from a literal
  header block and headers constructed directly: a success with every required
  and optional metadata header, a success with the optional headers absent,
  stored user headers retained in the full header block, and the payload bound
  to `data`.  A stored header that repeats a metadata key before the server's
  header resolves to the server's last occurrence, beside a valid control.
  Missing required metadata, non-UTF8 metadata text, non-decimal and
  out-of-range sequence numbers, a malformed optional sequence, and a message
  with no header block are refused while the valid message decodes in the same
  run.  Each status outcome is classified with its own status value, and a
  success control is checked beside them.
-/
import Nats.JetStream.Api.Direct
import NatsTest.Harness

namespace NatsTest.JetStream.Direct

open NatsTest
open Nats
open Nats.Headers
open Nats.Wire
open Nats.JetStream.Api.Direct

/-- Describe a decode result without requiring the decoded value to be
printable: whether it decoded, or why it was refused. -/
private def describe {α : Type} (result : Except String α) : String :=
  match result with
  | .ok _ => "decoded"
  | .error message => s!"refused: {message}"

/-! ## Subjects -/

/-- The direct-get subject appends the requested stream name as its final
token; a name that is not one subject token is refused, and the same
constructor accepts plain names in the same run. -/
def subject : IO Result :=
  let name := "a direct get subject appends the requested stream name as its final token"
  let orders := (DirectSubject.get? "ORDERS").toOption
  let payments := (DirectSubject.get? "PAYMENTS").toOption
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream => (DirectSubject.get? stream).isOk == false
  let accepted := (DirectSubject.get? "ORDERS").isOk && (DirectSubject.get? "PAYMENTS").isOk
  check name
    (orders == some "$JS.API.DIRECT.GET.ORDERS" &&
      payments == some "$JS.API.DIRECT.GET.PAYMENTS" && refused && accepted)
    s!"ORDERS {repr orders}, PAYMENTS {repr payments}, refused {refused}, accepted {accepted}"

/-! ## Request bodies -/

/-- Read the message at one sequence. -/
private def seqOnly : DirectGetSelector := { seq := some 7 }

/-- Read the last message stored on one subject. -/
private def lastOnly : DirectGetSelector := { last_by_subj := some "payments.settled" }

/-- Read the first message stored on one subject. -/
private def nextOnly : DirectGetSelector := { next_by_subj := some "shipments.next" }

/-- Read the first message after a sequence on one subject. -/
private def seqNext : DirectGetSelector :=
  { seq := some 7, next_by_subj := some "shipments.next" }

/-- Read a batch from one sequence. -/
private def seqBatch : DirectGetSelector := { seq := some 2, batch := some 3 }

/-- The request subject and the exact compressed body a request carries. -/
private def encode? (stream : String) (selector : DirectGetSelector) :
    Option (String × String) :=
  match DirectGetRequest.make? stream selector with
  | .error _ => none
  | .ok request =>
    match DirectGetRequest.body? request with
    | .error _ => none
    | .ok body => some (request.subject, body.compress)

/-- Each supported selector encodes its own members and names its own stream
in the subject; `seq` with `next_by_subj` and `seq` with `batch` are the
key-sorted bodies with `seq` and `batch` as JSON numbers. -/
def requestBodies : IO Result :=
  let name := "a direct get request body encodes its own selector and names its own stream"
  let bySeq := encode? "ORDERS" seqOnly
  let byLast := encode? "PAYMENTS" lastOnly
  let byNext := encode? "SHIPMENTS" nextOnly
  let bySeqNext := encode? "INVOICES" seqNext
  let byBatch := encode? "EVENTS" seqBatch
  check name
    (bySeq == some ("$JS.API.DIRECT.GET.ORDERS", "{\"seq\":7}") &&
      byLast == some ("$JS.API.DIRECT.GET.PAYMENTS",
        "{\"last_by_subj\":\"payments.settled\"}") &&
      byNext == some ("$JS.API.DIRECT.GET.SHIPMENTS",
        "{\"next_by_subj\":\"shipments.next\"}") &&
      bySeqNext == some ("$JS.API.DIRECT.GET.INVOICES",
        "{\"next_by_subj\":\"shipments.next\",\"seq\":7}") &&
      byBatch == some ("$JS.API.DIRECT.GET.EVENTS", "{\"batch\":3,\"seq\":2}"))
    s!"seq {repr bySeq}, last_by_subj {repr byLast}, next_by_subj {repr byNext}, \
      seq with next_by_subj {repr bySeqNext}, batch {repr byBatch}"

/-! ## Request selector refusals -/

/-- A selector naming no message. -/
private def noSelector : DirectGetSelector := {}

/-- A selector combining `seq` with `last_by_subj`. -/
private def seqAndLast : DirectGetSelector :=
  { seq := some 7, last_by_subj := some "orders.created" }

/-- A selector combining `last_by_subj` with `next_by_subj`. -/
private def lastAndNext : DirectGetSelector :=
  { last_by_subj := some "orders.created", next_by_subj := some "shipments.next" }

/-- A selector combining `last_by_subj` with a batch. -/
private def lastAndBatch : DirectGetSelector :=
  { last_by_subj := some "orders.created", batch := some 2 }

/-- A selector with a batch below 1. -/
private def batchZero : DirectGetSelector := { seq := some 7, batch := some 0 }

/-- The smallest accepted batch, paired with `batchZero`. -/
private def batchOne : DirectGetSelector := { seq := some 7, batch := some 1 }

/-- A request assembled from its own fields, bypassing `DirectGetRequest.make?`,
so `DirectGetRequest.body?` is exercised as the public encoding boundary. -/
private def directRequest (selector : DirectGetSelector) : DirectGetRequest :=
  { subject := "$JS.API.DIRECT.GET.ORDERS", selector }

/-- The selector, construction and encoding boundaries refuse the combinations
the server refuses, while `seq` with batch 1 is accepted and encodes its
key-sorted body in the same run. -/
def selectorRefusals : IO Result :=
  let name :=
    "a direct get request refuses an absent, conflicting or zero-batch selector and encodes the accepted one"
  let absent := (DirectGetSelector.validate? noSelector).isOk == false
  let seqLast := (DirectGetSelector.validate? seqAndLast).isOk == false
  let lastNext := (DirectGetSelector.validate? lastAndNext).isOk == false
  let lastBatch := (DirectGetSelector.validate? lastAndBatch).isOk == false
  let zero := (DirectGetSelector.validate? batchZero).isOk == false
  let absentRequest := (DirectGetRequest.make? "ORDERS" noSelector).isOk == false
  let seqLastRequest := (DirectGetRequest.make? "ORDERS" seqAndLast).isOk == false
  let lastNextRequest := (DirectGetRequest.make? "ORDERS" lastAndNext).isOk == false
  let lastBatchRequest := (DirectGetRequest.make? "ORDERS" lastAndBatch).isOk == false
  let zeroRequest := (DirectGetRequest.make? "ORDERS" batchZero).isOk == false
  let absentDirect := (DirectGetRequest.body? (directRequest noSelector)).isOk == false
  let seqLastDirect := (DirectGetRequest.body? (directRequest seqAndLast)).isOk == false
  let lastNextDirect := (DirectGetRequest.body? (directRequest lastAndNext)).isOk == false
  let lastBatchDirect := (DirectGetRequest.body? (directRequest lastAndBatch)).isOk == false
  let zeroDirect := (DirectGetRequest.body? (directRequest batchZero)).isOk == false
  let control :=
    (DirectGetSelector.validate? batchOne).isOk &&
      (DirectGetRequest.make? "ORDERS" batchOne).isOk
  let controlBody :=
    match DirectGetRequest.body? (directRequest batchOne) with
    | .ok body => body.compress == "{\"batch\":1,\"seq\":7}"
    | .error _ => false
  check name
    (absent && seqLast && lastNext && lastBatch && zero &&
      absentRequest && seqLastRequest && lastNextRequest && lastBatchRequest &&
      zeroRequest && absentDirect && seqLastDirect && lastNextDirect &&
      lastBatchDirect && zeroDirect && control && controlBody)
    s!"absent {absent}, seq with last_by_subj {seqLast}, \
      last_by_subj with next_by_subj {lastNext}, last_by_subj with batch {lastBatch}, \
      batch 0 {zero}, absent request {absentRequest}, seq with last_by_subj request {seqLastRequest}, \
      last_by_subj with next_by_subj request {lastNextRequest}, \
      last_by_subj with batch request {lastBatchRequest}, batch 0 request {zeroRequest}, \
      absent direct body {absentDirect}, seq with last_by_subj direct body {seqLastDirect}, \
      last_by_subj with next_by_subj direct body {lastNextDirect}, \
      last_by_subj with batch direct body {lastBatchDirect}, batch 0 direct body {zeroDirect}, \
      control {control}, control body {controlBody}"

/-! ## Response messages -/

/-- One header field with text key and value. -/
private def field (key value : String) : View × View :=
  (viewOfString key, viewOfString value)

/-- A status line with a text description. -/
private def statusOf (code : Nat) (description : String) : HeaderStatus :=
  { code := code, description := viewOfString description }

/-- A delivered reply message carrying a header block and payload. -/
private def messageWith (headers : Option HeaderBlock) (payload : ByteArray) : Nats.Msg :=
  { subject := viewOfString "_INBOX.direct.get"
    headers := headers
    payload := viewOfBytes payload }

/-- The full success header block: every required metadata header, both
optional metadata headers with distinct values, and a stored user header. -/
private def fullBlock : HeaderBlock :=
  { fields :=
      [ field "Nats-Stream" "ORDERS",
        field "Nats-Subject" "orders.created",
        field "Nats-Sequence" "42",
        field "Nats-Time-Stamp" "2026-11-29T10:00:00.000000001Z",
        field "Nats-Num-Pending" "3",
        field "Nats-Last-Sequence" "41",
        field "X-User" "kept" ] }

/-- The literal header block text `fullBlock` spells. -/
private def fullHeaderText : String :=
  "NATS/1.0\r\n" ++
    "Nats-Stream: ORDERS\r\n" ++
    "Nats-Subject: orders.created\r\n" ++
    "Nats-Sequence: 42\r\n" ++
    "Nats-Time-Stamp: 2026-11-29T10:00:00.000000001Z\r\n" ++
    "Nats-Num-Pending: 3\r\n" ++
    "Nats-Last-Sequence: 41\r\n" ++
    "X-User: kept\r\n" ++
    "\r\n"

/-- The message `fullBlock` decodes to, with distinct value in every field. -/
private def fullMessage : DirectMessage :=
  { stream := "ORDERS"
    subject := "orders.created"
    seq := 42
    time := "2026-11-29T10:00:00.000000001Z"
    num_pending := some 3
    last_sequence := some 41
    data := "hello".toUTF8
    headers := some fullBlock }

/-- A header block with only the four required metadata headers. -/
private def minimalBlock : HeaderBlock :=
  { fields :=
      [ field "Nats-Stream" "PAYMENTS",
        field "Nats-Subject" "payments.settled",
        field "Nats-Sequence" "9",
        field "Nats-Time-Stamp" "2026-11-29T10:00:02Z" ] }

/-- The message `minimalBlock` decodes to: both optional headers are `none`. -/
private def minimalMessage : DirectMessage :=
  { stream := "PAYMENTS"
    subject := "payments.settled"
    seq := 9
    time := "2026-11-29T10:00:02Z"
    data := "bye".toUTF8
    headers := some minimalBlock }

/-- Decode a success message from a delivered message, if it decodes. -/
private def decodeMessage? (message : Nats.Msg) : Option DirectMessage :=
  (DirectMessage.ofMessage? message).toOption

/-- A success message binds its metadata, payload, optional headers and full
header block.  The literal header block parses to `fullBlock`, a block with
only the required headers decodes both optional members as `none`, and the
stored user header is preserved in `headers`. -/
def responseMessage : IO Result :=
  let name :=
    "a direct get success message binds its metadata, payload and full header block"
  let parsed := (Headers.parseHeaders (viewOfString fullHeaderText)).toOption
  let full := decodeMessage? (messageWith (some fullBlock) "hello".toUTF8)
  let minimal := decodeMessage? (messageWith (some minimalBlock) "bye".toUTF8)
  let userRetained :=
    match full with
    | some message => message.headers == some fullBlock
    | none => false
  check name
    (parsed == some fullBlock &&
      full == some fullMessage &&
      minimal == some minimalMessage &&
      userRetained)
    s!"literal block {repr parsed}, \
      full {describe (DirectMessage.ofMessage? (messageWith (some fullBlock) "hello".toUTF8))}, \
      minimal {describe (DirectMessage.ofMessage? (messageWith (some minimalBlock) "bye".toUTF8))}, \
      user header retained {userRetained}"

/-- A header block where a stored `Nats-Stream: FAKE` precedes the server's
`Nats-Stream: ORDERS` metadata, as the server appends its metadata after the
stored message's own headers. -/
private def shadowedStreamBlock : HeaderBlock :=
  { fields :=
      [ field "Nats-Stream" "FAKE",
        field "Nats-Stream" "ORDERS",
        field "Nats-Subject" "orders.created",
        field "Nats-Sequence" "42",
        field "Nats-Time-Stamp" "2026-11-29T10:00:00.000000001Z" ] }

/-- The message `shadowedStreamBlock` decodes to: the server's later
`Nats-Stream: ORDERS` wins over the stored `Nats-Stream: FAKE`. -/
private def shadowedStreamMessage : DirectMessage :=
  { stream := "ORDERS"
    subject := "orders.created"
    seq := 42
    time := "2026-11-29T10:00:00.000000001Z"
    data := "hello".toUTF8
    headers := some shadowedStreamBlock }

/-- A duplicate metadata key resolves to its last occurrence in wire order, so
a stored `Nats-Stream: FAKE` before the server's `Nats-Stream: ORDERS` binds
`ORDERS` and keeps the full block; the valid `fullBlock` message is the control
in the same run. -/
def duplicateMetadata : IO Result :=
  let name := "a duplicated metadata header resolves to the last occurrence"
  let shadowed := decodeMessage? (messageWith (some shadowedStreamBlock) "hello".toUTF8)
  let control := decodeMessage? (messageWith (some fullBlock) "hello".toUTF8)
  check name
    (shadowed == some shadowedStreamMessage && control == some fullMessage)
    s!"shadowed {describe (DirectMessage.ofMessage?
        (messageWith (some shadowedStreamBlock) "hello".toUTF8))}, \
      control {describe (DirectMessage.ofMessage?
        (messageWith (some fullBlock) "hello".toUTF8))}"

/-- The header block with the field `name` removed. -/
private def withoutField (name : String) (block : HeaderBlock) : HeaderBlock :=
  { block with fields := block.fields.filter fun pair => !(viewEqString pair.1 name) }

/-- The header block with the field `name` replaced by a text value. -/
private def withField (name value : String) (block : HeaderBlock) : HeaderBlock :=
  { block with
    fields := block.fields.map fun pair =>
      if viewEqString pair.1 name then (pair.1, viewOfString value) else pair }

/-- The header block with the field `name` replaced by arbitrary bytes. -/
private def withFieldBytes (name : String) (value : View) (block : HeaderBlock) :
    HeaderBlock :=
  { block with
    fields := block.fields.map fun pair =>
      if viewEqString pair.1 name then (pair.1, value) else pair }

/-- A header block with only `Nats-Sequence: abc`. -/
private def badSequenceBlock : HeaderBlock := withField "Nats-Sequence" "abc" fullBlock

/-- A header block with `Nats-Sequence` above the uint64 range. -/
private def overflowSequenceBlock : HeaderBlock :=
  withField "Nats-Sequence" "18446744073709551616" fullBlock

/-- A header block with a non-UTF8 `Nats-Stream` value. -/
private def nonUtf8StreamBlock : HeaderBlock :=
  withFieldBytes "Nats-Stream" (viewOfBytes (ByteArray.empty.push 0xFF)) fullBlock

/-- A header block with a malformed optional pending count. -/
private def badPendingBlock : HeaderBlock := withField "Nats-Num-Pending" "x" fullBlock

/-- A header block with an out-of-range optional last sequence. -/
private def overflowLastBlock : HeaderBlock :=
  withField "Nats-Last-Sequence" "18446744073709551616" fullBlock

/-- Every malformed success message is refused: no header block, each missing
required metadata header, a non-decimal and an out-of-range sequence, a non-UTF8
stream, and malformed optional metadata.  The valid message decodes as both a
`DirectMessage` and a `.success` response in the same run. -/
def malformedMessages : IO Result :=
  let name := "a direct get success message refuses missing or malformed metadata"
  let noHeaders := (DirectMessage.ofMessage? (messageWith none "hello".toUTF8)).isOk == false
  let missingStream := (DirectMessage.ofMessage?
    (messageWith (some (withoutField "Nats-Stream" fullBlock)) "hello".toUTF8)).isOk == false
  let missingSubject := (DirectMessage.ofMessage?
    (messageWith (some (withoutField "Nats-Subject" fullBlock)) "hello".toUTF8)).isOk == false
  let missingSeq := (DirectMessage.ofMessage?
    (messageWith (some (withoutField "Nats-Sequence" fullBlock)) "hello".toUTF8)).isOk == false
  let missingTime := (DirectMessage.ofMessage?
    (messageWith (some (withoutField "Nats-Time-Stamp" fullBlock)) "hello".toUTF8)).isOk == false
  let badSeq := (DirectMessage.ofMessage?
    (messageWith (some badSequenceBlock) "hello".toUTF8)).isOk == false
  let overflowSeq := (DirectMessage.ofMessage?
    (messageWith (some overflowSequenceBlock) "hello".toUTF8)).isOk == false
  let badStream := (DirectMessage.ofMessage?
    (messageWith (some nonUtf8StreamBlock) "hello".toUTF8)).isOk == false
  let badPending := (DirectMessage.ofMessage?
    (messageWith (some badPendingBlock) "hello".toUTF8)).isOk == false
  let overflowLast := (DirectMessage.ofMessage?
    (messageWith (some overflowLastBlock) "hello".toUTF8)).isOk == false
  let responseRefused := (DirectGetResponse.ofMessage?
    (messageWith (some badSequenceBlock) "hello".toUTF8)).isOk == false
  let controlMessage :=
    (DirectMessage.ofMessage? (messageWith (some fullBlock) "hello".toUTF8)).toOption ==
      some fullMessage
  let controlResponse :=
    (DirectGetResponse.ofMessage? (messageWith (some fullBlock) "hello".toUTF8)).toOption ==
      some (.success fullMessage)
  let control := controlMessage && controlResponse
  check name
    (noHeaders && missingStream && missingSubject && missingSeq && missingTime &&
      badSeq && overflowSeq && badStream && badPending && overflowLast &&
      responseRefused && control)
    s!"no headers {noHeaders}, missing stream {missingStream}, \
      missing subject {missingSubject}, missing seq {missingSeq}, \
      missing time {missingTime}, bad seq {badSeq}, overflow seq {overflowSeq}, \
      non-UTF8 stream {badStream}, bad pending {badPending}, \
      overflow last {overflowLast}, response refused {responseRefused}, control {control}"

/-! ## Response statuses -/

/-- A status reply message carrying only a status line. -/
private def statusMessage (code : Nat) (description : String) : Nats.Msg :=
  messageWith (some { status := some (statusOf code description) }) ByteArray.empty

/-- Decode one response message, if it decodes. -/
private def decodeResponse? (message : Nats.Msg) : Option DirectGetResponse :=
  (DirectGetResponse.ofMessage? message).toOption

/-- Each status classifies from its own code and description, preserving the
status value: 404 `Message Not Found` is `.noMessageFound`, the three 408
validation descriptions are `.badRequest`, 204 is `.endOfBatch`, another 404
description and a 503 are `.status`, and a success message decodes beside them.
A 408 with an unmodeled description stays `.status`. -/
def statusOutcomes : IO Result :=
  let name :=
    "a direct get response classifies its statuses and keeps other statuses beside a success control"
  let notFoundStatus := statusOf 404 "Message Not Found"
  let notFound := decodeResponse? (statusMessage 404 "Message Not Found")
  let badStatus := statusOf 408 "Bad Request"
  let bad := decodeResponse? (statusMessage 408 "Bad Request")
  let emptyStatus := statusOf 408 "Empty Request"
  let empty := decodeResponse? (statusMessage 408 "Empty Request")
  let malformedStatus := statusOf 408 "Malformed Request"
  let malformed := decodeResponse? (statusMessage 408 "Malformed Request")
  let other408Status := statusOf 408 "Other Request"
  let other408 := decodeResponse? (statusMessage 408 "Other Request")
  let eobStatus := statusOf 204 "End of Batch"
  let eob := decodeResponse? (statusMessage 204 "End of Batch")
  let other404Status := statusOf 404 "Not Found"
  let other404 := decodeResponse? (statusMessage 404 "Not Found")
  let noRespondersStatus := statusOf 503 "No Responders"
  let noResponders := decodeResponse? (statusMessage 503 "No Responders")
  let control := decodeResponse? (messageWith (some fullBlock) "hello".toUTF8)
  check name
    (notFound == some (.noMessageFound notFoundStatus) &&
      bad == some (.badRequest badStatus) &&
      empty == some (.badRequest emptyStatus) &&
      malformed == some (.badRequest malformedStatus) &&
      other408 == some (.status other408Status) &&
      eob == some (.endOfBatch eobStatus) &&
      other404 == some (.status other404Status) &&
      noResponders == some (.status noRespondersStatus) &&
      control == some (.success fullMessage))
    s!"404 message not found {repr notFound}, 408 bad request {repr bad}, \
      408 empty request {repr empty}, 408 malformed request {repr malformed}, \
      408 other {repr other408}, 204 {repr eob}, 404 other {repr other404}, \
      503 {repr noResponders}, success control {repr control}"

/-- Every direct-get check. -/
def run : IO (List Result) := do
  let getSubject ← subject
  let bodies ← requestBodies
  let selectors ← selectorRefusals
  let response ← responseMessage
  let duplicate ← duplicateMetadata
  let malformed ← malformedMessages
  let statuses ← statusOutcomes
  return [getSubject, bodies, selectors, response, duplicate, malformed, statuses]

end NatsTest.JetStream.Direct
