/-
  Checks for `Nats.JetStream.Fetch`: the pull request's options, its JSON
  body, and the typed outcomes a reply's status classifies to.

  The encode checks read the encoded object back by its member names and
  values, so a request that wrote the right count of keys with a value under the
  wrong one could not pass.  The request decoder is driven by a literal
  server-shaped body whose members carry distinct values, so a decoder that
  bound a member to the wrong field could not pass either.  Every refusal is
  paired with a minimal well-formed change of the same input accepted by the
  same decoder in the same run, and the batch floor's refusal is read for the
  reason it states.

  The status checks classify literal header statuses and compare the typed
  outcome and its exact description bytes.  The unknown-status check keeps the
  same classifier's known outcome beside it as a control, and the statusless
  message check is the negative control: the same classifier must return a
  delivery, reply subject included, when the header block has no status.
-/
import Nats.JetStream.Fetch
import Nats.JetStream.Fetch.Json
import NatsTest.Harness

namespace NatsTest.JetStream.Fetch

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Fetch

/-- A JSON object's member names, when `json` is an object. -/
private def memberKeys (json : Json) : Option (List String) :=
  (json.getObj?).toOption.map fun members => members.keys

/-- A JSON object's member, when it is present. -/
private def member? (json : Json) (key : String) : Option Json :=
  (json.getObjVal? key).toOption

/-- A JSON value for a failure message; `Json` has no `Repr` this suite can
print, so it prints its compressed text. -/
private def renderJson : Option Json → String
  | none => "none"
  | some json => json.compress

/-- An encoder result for a failure message. -/
private def renderEncoded : Except String Json → String
  | .ok json => json.compress
  | .error message => "error: " ++ message

/-- A request with every member set to a distinct value. -/
private def allFields : FetchRequest :=
  { batch := 7
    expires := some 4000000000
    no_wait := true
    max_bytes := some 4096
    idle_heartbeat := some 1500000000 }

/-! ## Request encoding -/

/-- A request with every member set encodes exactly the five protocol keys,
each carrying its own value, and decodes back to the same record. -/
def allFieldsEncode : IO Result :=
  let name :=
    "a fetch request with every member encodes exactly its five protocol keys and decodes back"
  match FetchRequest.toJson? allFields with
  | .error message => check name false s!"encode failed: {message}"
  | .ok encoded =>
    let keys := memberKeys encoded
    let batch := member? encoded "batch"
    let expires := member? encoded "expires"
    let noWait := member? encoded "no_wait"
    let maxBytes := member? encoded "max_bytes"
    let idleHeartbeat := member? encoded "idle_heartbeat"
    let decodes := (FetchRequest.ofJson? encoded).toOption == some allFields
    check name
      (keys == some ["batch", "expires", "idle_heartbeat", "max_bytes", "no_wait"] &&
        batch == some (Lean.toJson (7 : Nat)) &&
        expires == some (Lean.toJson (4000000000 : Nat)) &&
        noWait == some (Lean.toJson true) &&
        maxBytes == some (Lean.toJson (4096 : Nat)) &&
        idleHeartbeat == some (Lean.toJson (1500000000 : Nat)) &&
        decodes)
      s!"keys {repr keys}, batch {renderJson batch}, \
        expires {renderJson expires}, no_wait {renderJson noWait}, \
        max_bytes {renderJson maxBytes}, \
        idle_heartbeat {renderJson idleHeartbeat}, decodes {decodes}"

/-- A request with no optional values encodes only `batch`: every absent
optional is omitted rather than written as zero or null. -/
def omittedOptionals : IO Result :=
  let name := "a fetch request with no optional values encodes only batch"
  match FetchRequest.toJson? { batch := 1 } with
  | .error message => check name false s!"encode failed: {message}"
  | .ok encoded =>
    let keys := memberKeys encoded
    let batch := member? encoded "batch"
    check name
      (keys == some ["batch"] && batch == some (Lean.toJson (1 : Nat)))
      s!"keys {repr keys}, batch {renderJson batch}"

/-- `no_wait` is written only when it is true; a false value is omitted, since
false is the server's default. -/
def noWaitSpelling : IO Result :=
  let name := "no_wait is written when true and omitted when false"
  match FetchRequest.toJson? { batch := 3, no_wait := true },
        FetchRequest.toJson? { batch := 3, no_wait := false } with
  | .ok waiting, .ok immediate =>
    let waitingKeys := memberKeys waiting
    let immediateKeys := memberKeys immediate
    let waitingValue := member? waiting "no_wait"
    let immediateValue := member? immediate "no_wait"
    check name
      (waitingKeys == some ["batch", "no_wait"] &&
        waitingValue == some (Lean.toJson true) &&
        immediateKeys == some ["batch"] &&
        immediateValue == none)
      s!"true keys {repr waitingKeys}, value {renderJson waitingValue}; \
        false keys {repr immediateKeys}, value {renderJson immediateValue}"
  | .error message, _ => check name false s!"true request refused: {message}"
  | _, .error message => check name false s!"false request refused: {message}"

/-! ## Request decoding -/

/-- A request body shaped as the server reads one, with every member's value
distinct. -/
private def serverShaped : String :=
  "{\"batch\":10,\"expires\":6000000000,\"no_wait\":true," ++
  "\"max_bytes\":8192,\"idle_heartbeat\":1000000000}"

/-- The record `serverShaped` decodes to. -/
private def expectedLiteral : FetchRequest :=
  { batch := 10
    expires := some 6000000000
    no_wait := true
    max_bytes := some 8192
    idle_heartbeat := some 1000000000 }

/-- The literal request body decodes with every member bound to its own field. -/
def literalDecode : IO Result :=
  let name :=
    "a server-shaped fetch request decodes with every member bound to its own field"
  match FetchRequest.ofJsonString? serverShaped with
  | .error message => check name false s!"decode failed: {message}"
  | .ok request => checkEq name expectedLiteral request

/-- Members this record does not model are ignored: the request decodes as if
only its modeled members were present. -/
def unknownMembers : IO Result :=
  let name := "a fetch request tolerates members this model does not know"
  let text :=
    "{\"batch\":2,\"deliver_policy\":\"all\",\"description\":\"ignored\"," ++
    "\"no_ack\":true,\"filter_subject\":\"orders.*\"}"
  match FetchRequest.ofJsonString? text with
  | .error message => check name false s!"decode failed: {message}"
  | .ok request => checkEq name ({ batch := 2 } : FetchRequest) request

/-- Wrong-typed members, a missing `batch`, a present `null`, a non-object
document and truncated text are refused, while a minimal well-formed change of
each input is accepted by the same decoder in the same run. -/
def refusals : IO Result :=
  let name :=
    "wrong-typed members and malformed text are refused while the same decoder accepts valid input"
  let cases : List (String × String) :=
    [ ("[]", "{\"batch\":1}")
    , ("{\"batch\":1", "{\"batch\":1}")
    , ("{}", "{\"batch\":1}")
    , ("{\"batch\":\"5\"}", "{\"batch\":5}")
    , ("{\"batch\":1,\"expires\":\"3s\"}", "{\"batch\":1,\"expires\":3000000000}")
    , ("{\"batch\":1,\"no_wait\":1}", "{\"batch\":1,\"no_wait\":true}")
    , ("{\"batch\":1,\"max_bytes\":-1}", "{\"batch\":1,\"max_bytes\":1024}")
    , ("{\"batch\":1,\"idle_heartbeat\":1.5}",
       "{\"batch\":1,\"idle_heartbeat\":1000000}")
    , ("{\"batch\":1,\"expires\":null}", "{\"batch\":1,\"expires\":1}") ]
  let refused := cases.all fun (text, _) =>
    (FetchRequest.ofJsonString? text).toOption.isNone
  let accepted := cases.all fun (_, text) =>
    (FetchRequest.ofJsonString? text).toOption.isSome
  let messages := cases.filterMap fun (text, _) =>
    match FetchRequest.ofJsonString? text with
    | .error message => some s!"{text}: {message}"
    | .ok _ => none
  check name (refused && accepted)
    s!"refused {refused}, accepted {accepted}; messages {repr messages}"

/-- A batch below one is refused with a stated reason, while batch one is
accepted by the same decoder in the same run. -/
def batchFloor : IO Result :=
  let name :=
    "a batch below 1 is refused with a stated reason while batch 1 is accepted"
  let zero := FetchRequest.ofJsonString? "{\"batch\":0}"
  let negative := FetchRequest.ofJsonString? "{\"batch\":-1}"
  let control := FetchRequest.ofJsonString? "{\"batch\":1}"
  let stated :=
    match zero with
    | .error message => message.contains "at least 1" && message.contains "batch"
    | .ok _ => false
  check name
    (zero.toOption.isNone && negative.toOption.isNone && stated &&
      control.toOption.isSome)
    s!"zero {repr zero}, negative {repr negative}, control {repr control}"

/-- The encoder refuses a zero batch with a stated reason and no JSON, while
batch one encodes and the same decoder accepts that document. -/
def batchFloorEncode : IO Result :=
  let name :=
    "a zero batch is refused by the encoder while batch 1 encodes and decodes"
  let zero := FetchRequest.toJson? { batch := 0 }
  let control := FetchRequest.toJson? { batch := 1 }
  let stated :=
    match zero with
    | .error message => message.contains "batch" && message.contains "at least 1"
    | .ok _ => false
  let decodes :=
    match control with
    | .ok encoded =>
      (FetchRequest.ofJson? encoded).toOption == some ({ batch := 1 } : FetchRequest)
    | .error _ => false
  check name
    (zero.toOption.isNone && stated && decodes)
    s!"zero {renderEncoded zero}, control {renderEncoded control}, \
      decodes {decodes}"

/-! ## Reply classification -/

/-- A delivered message whose header block carries only a status. -/
private def statusMessage (code : Nat) (description : String) : Nats.Msg :=
  { subject := viewOfString "deliver.ORDERS.worker"
    headers := some
      { status := some { code, description := viewOfString description } }
    payload := default }

/-- A delivered message whose header block has no status: it carries a reply
subject and ordered fields, so a delivery classifies with both intact. -/
private def deliveryMessage (payload : String) : Nats.Msg :=
  { subject := viewOfString "deliver.ORDERS.worker"
    reply := some
      (viewOfString "$JS.ACK.ORDERS.worker.3.11.21.1499999999999999999.7")
    headers := some
      { status := none
        fields := [(viewOfString "Nats-Sequence", viewOfString "11")] }
    payload := viewOfString payload }

/-- Statuses 404, 408, 409 and 100 classify to their own typed outcome with
the exact description bytes the header carried. -/
def statusClassification : IO Result :=
  let name := "statuses 404, 408, 409 and 100 classify to their typed outcome"
  let noMessages := classify (statusMessage 404 "No Messages")
  let timeout := classify (statusMessage 408 "Request Timeout")
  let deleted := classify (statusMessage 409 "Consumer Deleted")
  let heartbeat := classify (statusMessage 100 "Idle Heartbeat")
  check name
    (noMessages == .status (.noMessages (viewOfString "No Messages")) &&
      timeout == .status (.requestTimeout (viewOfString "Request Timeout")) &&
      deleted == .status (.consumerDeleted (viewOfString "Consumer Deleted")) &&
      heartbeat == .status (.idleHeartbeat (viewOfString "Idle Heartbeat")))
    s!"404 {repr noMessages}, 408 {repr timeout}, 409 {repr deleted}, \
      100 {repr heartbeat}"

/-- An idle heartbeat is nonterminal and does not end the batch, while the
three terminal statuses do. -/
def heartbeatNonterminal : IO Result :=
  let name :=
    "an idle heartbeat does not end a batch while the other statuses do"
  let heartbeat := Status.endsBatch (.idleHeartbeat (viewOfString "Idle Heartbeat"))
  let noMessages := Status.endsBatch (.noMessages (viewOfString "No Messages"))
  let timeout := Status.endsBatch (.requestTimeout (viewOfString "Request Timeout"))
  let deleted := Status.endsBatch (.consumerDeleted (viewOfString "Consumer Deleted"))
  check name
    (heartbeat == false && noMessages && timeout && deleted)
    s!"heartbeat {heartbeat}, noMessages {noMessages}, timeout {timeout}, \
      deleted {deleted}"

/-- A status this model does not know keeps its code and exact description, and
the same classifier still maps a known code to its outcome. -/
def unknownStatus : IO Result :=
  let name :=
    "an unknown status keeps its code and description while a known code still classifies"
  let unknown := classify (statusMessage 599 "Unrecognised")
  let noResponders := classify (statusMessage 503 "No Responders")
  let known := classify (statusMessage 404 "No Messages")
  check name
    (unknown == .status (.unknown 599 (viewOfString "Unrecognised")) &&
      noResponders == .status (.unknown 503 (viewOfString "No Responders")) &&
      known == .status (.noMessages (viewOfString "No Messages")))
    s!"599 {repr unknown}, 503 {repr noResponders}, 404 control {repr known}"

/-- A message whose header block has no status is a delivery, reply subject
intact, and so is a message with no header block at all. -/
def statuslessDelivery : IO Result :=
  let name :=
    "a message whose header block has no status classifies as a delivery"
  let withBlock := deliveryMessage "work"
  let plain : Nats.Msg :=
    { subject := viewOfString "deliver.ORDERS.worker"
      payload := viewOfString "plain" }
  let classified := classify withBlock
  let plainClassified := classify plain
  check name
    (classified == .delivery withBlock && plainClassified == .delivery plain)
    s!"with block {repr classified}, without headers {repr plainClassified}"

/-! ## Batch result -/

/-- A batch keeps its deliveries in arrival order and records the status that
ended it; an unfilled batch has no status. -/
def batchShape : IO Result :=
  let name :=
    "a batch keeps deliveries in order and records the status that ended it"
  let first := deliveryMessage "one"
  let second := deliveryMessage "two"
  let empty : Batch := {}
  let filled : Batch :=
    { messages := [first, second]
      status := some (.consumerDeleted (viewOfString "Consumer Deleted")) }
  check name
    (empty.messages == [] && empty.status == none &&
      filled.messages == [first, second] &&
      filled.status == some (.consumerDeleted (viewOfString "Consumer Deleted")))
    s!"empty {repr empty}, filled messages {repr filled.messages}, \
      status {repr filled.status}"

/-- Every fetch check. -/
def run : IO (List Result) := do
  let allFieldsCheck ← allFieldsEncode
  let omitted ← omittedOptionals
  let noWait ← noWaitSpelling
  let literal ← literalDecode
  let unknownMembersCheck ← unknownMembers
  let refused ← refusals
  let floor ← batchFloor
  let floorEncode ← batchFloorEncode
  let statuses ← statusClassification
  let heartbeat ← heartbeatNonterminal
  let unknown ← unknownStatus
  let statusless ← statuslessDelivery
  let batch ← batchShape
  return [allFieldsCheck, omitted, noWait, literal, unknownMembersCheck, refused,
    floor, floorEncode, statuses, heartbeat, unknown, statusless, batch]

end NatsTest.JetStream.Fetch
