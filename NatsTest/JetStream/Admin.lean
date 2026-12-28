/-
  Checks for `Nats.JetStream.Admin.Client`'s message-access, stream-purge and
  account operations: `getMessage` over `$JS.API.STREAM.MSG.GET`,
  `deleteMessage` over `$JS.API.STREAM.MSG.DELETE`, `purgeStream` over
  `$JS.API.STREAM.PURGE`, and `accountInfo`/`accountLimits` over
  `$JS.API.INFO`.

  Every check drives the client over a deterministic fake `Client.Host String`
  that records each exchange and answers a canned `Nats.RequestResult` or fails
  at the transport.  The exchange record binds each operation's exact subject,
  request body and client deadline, so a request routed to another subject,
  carrying another body or more than one exchange cannot pass.  The canned
  replies are literal server-shaped JSON: the get success retains the stored
  message with its raw `hdrs` bytes, the missing-message `(404, 10037)`,
  missing-stream `(404, 10059)`, bad-request `(400, 10003)` and generic
  failures map to `.apiError` with the whole `ApiError`, the delete success
  returns its response, `success: false` without an error is `.notDeleted`
  naming the stream and sequence, and server refusals are `.apiError` with the
  whole `ApiError`.  Refused inputs make zero exchanges while a valid control
  makes one in the same run; non-UTF-8, non-JSON and wrongly typed replies are
  `.malformed`; a settled request without an answer and a transport failure
  stay `.request` and `.transport`.  The purge checks bind each optional bound
  and filter to its own subject, body and deadline, return the server's purged
  message count, map `success: false` without an error to `.notDeleted` naming
  the stream and server refusals to `.apiError` with the whole `ApiError`, and
  refuse a `seq` with a `keep` and a non-token stream name before the host sees
  any exchange while a valid call makes one.  The account checks bind both
  operations to one exchange each on `$JS.API.INFO` with the empty object body
  and the client deadline, return the decoded statistics or the response's
  `limits` projection equal to the decoded limits, map server refusals to
  `.apiError` with the whole `ApiError`, report malformed replies as
  `.malformed`, and keep request and transport failures distinct.  The
  consumer pause checks bind `pauseConsumer` to one exchange carrying
  `pause_until` and `resumeConsumer` to one exchange carrying the empty object
  on the exact pause subject with the client deadline, return the typed pause
  response with its `paused`, `pause_until` and optional `pause_remaining`
  members, map server refusals to `.apiError` with the whole `ApiError`, report
  malformed replies as `.malformed`, keep request and transport failures
  distinct, and refuse invalid names before any exchange while valid controls
  make one.  `infoConsumer` is checked to return the extended structured view
  with present and absent pause members.
-/
import Nats.JetStream.Admin.Client
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.JetStream.Admin

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Admin

/-! ## Fake hosts -/

/-- A reply message carrying `text` as its payload. -/
private def replyText (text : String) : Nats.Msg :=
  { subject := viewOfString "reply", payload := viewOfString text }

/-- A reply message carrying raw bytes as its payload. -/
private def replyBytes (bytes : ByteArray) : Nats.Msg :=
  { subject := viewOfString "reply", payload := viewOfBytes bytes }

/-- A fake host that records each exchange and answers a fixed request result. -/
private def scriptedHost (exchanges : IO.Ref (List Client.Exchange))
    (answer : Nats.RequestResult) : Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .ok answer }

/-- A fake host that records each exchange and fails it at the transport. -/
private def transportHost (exchanges : IO.Ref (List Client.Exchange))
    (error : String) : Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .error error }

/-- The outcome of one `Client.getMessage` in words, for a failure detail. -/
private def describeGetResult :
    Except (Client.Error String) Get.StoredMessage → String
  | .ok message =>
    s!"ok subject={message.subject} seq={message.seq} \
       hdrs={repr message.hdrs} time={message.time}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- The outcome of one `Client.deleteMessage` in words, for a failure detail. -/
private def describeDeleteResult :
    Except (Client.Error String) Api.Msg.MsgDeleteResponse → String
  | .ok response => s!"ok success={response.success}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- The outcome of one `Client.purgeStream` in words, for a failure detail. -/
private def describePurgeResult :
    Except (Client.Error String) Api.Stream.StreamPurgeResponse → String
  | .ok response => s!"ok success={response.success} purged={response.purged}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- Run one `Client.getMessage` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runGetMessage (answer : Nats.RequestResult) :
    IO (Except (Client.Error String) Get.StoredMessage × List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.getMessage client "ORDERS" { seq := some 7 }
  let recorded ← exchanges.get
  pure (result, recorded)

/-- Run one `Client.deleteMessage` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runDeleteMessage (answer : Nats.RequestResult)
    (stream : String := "ORDERS") (seq : UInt64 := 42) (noErase : Bool := false) :
    IO (Except (Client.Error String) Api.Msg.MsgDeleteResponse × List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.deleteMessage client stream seq noErase
  let recorded ← exchanges.get
  pure (result, recorded)

/-! ## Stream-message get -/

/-- The success `type` for `STREAM.MSG.GET`. -/
private def getType : String := "io.nats.jetstream.api.v1.stream_msg_get_response"

/-- The success `type` for `STREAM.MSG.DELETE`. -/
private def deleteType : String := "io.nats.jetstream.api.v1.stream_msg_delete_response"

/-- A server-shaped get success carrying a stored message with payload, raw
header block, store time and members this layer does not model. -/
private def getSuccessJson : String :=
  "{\"type\":\"" ++ getType ++ "\",\"message\":{\"subject\":\"orders.created\"," ++
    "\"seq\":42,\"data\":\"aGVsbG8=\",\"hdrs\":\"TkFUUy8xLjANCg0K\"," ++
    "\"time\":\"2026-11-29T10:00:00.000000001Z\"},\"domain\":\"acc-eu\"}"

/-- `getMessage` sends one exchange on the exact get subject with the selector
body and the client's deadline, and returns the stored message with its raw
`hdrs` header bytes and every modeled member. -/
def getMessageSuccess : IO Result := do
  let name :=
    "getMessage sends one stream message get exchange and returns the stored message with its raw headers"
  let (result, recorded) ←
    runGetMessage (.ok (replyText getSuccessJson))
  let outcomeOk :=
    match result with
    | .ok message =>
      message.subject == "orders.created" &&
        message.seq == 42 &&
        message.data == "hello".toUTF8 &&
        message.hdrs == some "NATS/1.0\r\n\r\n".toUTF8 &&
        message.time == "2026-11-29T10:00:00.000000001Z"
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$JS.API.STREAM.MSG.GET.ORDERS" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload == some "{\"seq\":7}"
    | _ => false
  check name (outcomeOk && exchangeOk)
    s!"outcome {describeGetResult result}, exchange ok {exchangeOk}, \
      recorded {recorded.length}"

/-- Two different selectors are encoded by the reused `Nats.JetStream.Get`
request builders and travel on their own streams' get subjects in one exchange
each. -/
def getMessageSelectorBodies : IO Result := do
  let name := "getMessage encodes each selector body through the get request leaf on its own stream"
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges (.ok (replyText getSuccessJson)) }
  let first ← Client.getMessage client "ORDERS" { seq := some 7 }
  let second ← Client.getMessage client "PAYMENTS" { last_by_subj := some "payments.settled" }
  let recorded ← exchanges.get
  let outcomesOk :=
    (match first with | .ok message => message.seq == 42 | _ => false) &&
      (match second with | .ok message => message.seq == 42 | _ => false)
  let exchangesOk :=
    match recorded with
    | [firstExchange, secondExchange] =>
      firstExchange.subject == "$JS.API.STREAM.MSG.GET.ORDERS" &&
        String.fromUTF8? firstExchange.payload == some "{\"seq\":7}" &&
        secondExchange.subject == "$JS.API.STREAM.MSG.GET.PAYMENTS" &&
        String.fromUTF8? secondExchange.payload ==
          some "{\"last_by_subj\":\"payments.settled\"}"
    | _ => false
  check name (outcomesOk && exchangesOk)
    s!"outcomes ok {outcomesOk}, exchanges ok {exchangesOk}, \
      recorded {recorded.length}"

/-- An absent selector and a stream name that is not one subject token are
refused with `.invalidRequest` before any exchange, while a valid request on the
same counting host makes exactly one exchange in the same run. -/
def getMessageInvalidSelector : IO Result := do
  let name :=
    "getMessage refuses an invalid selector or stream before any exchange while a valid call makes one"
  let requests ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun _ => do
        requests.modify (fun count => count + 1)
        return .ok (.ok (replyText getSuccessJson)) }
  let client : Client String := { host := host }
  let absent ← Client.getMessage client "ORDERS" {}
  let badStream ← Client.getMessage client "OR.DERS" { seq := some 7 }
  let countAfterInvalid ← requests.get
  let control ← Client.getMessage client "ORDERS" { seq := some 7 }
  let countAfterControl ← requests.get
  let invalidOk :=
    (match absent with | .error (.invalidRequest _) => true | _ => false) &&
      (match badStream with | .error (.invalidRequest _) => true | _ => false)
  let controlOk :=
    match control with
    | .ok message => message.seq == 42
    | _ => false
  check name
    (invalidOk && countAfterInvalid == 0 && controlOk && countAfterControl == 1)
    s!"absent {describeGetResult absent}, bad stream {describeGetResult badStream}, \
      invalid exchanges {countAfterInvalid}, control {describeGetResult control}, \
      control exchanges {countAfterControl}"

/-- The API error a missing message reports: `(404, 10037)`. -/
private def noMessageError : ApiError :=
  { code := 404, err_code := some 10037, description := some "no message found" }

/-- The API error a missing stream reports: `(404, 10059)`. -/
private def streamNotFoundError : ApiError :=
  { code := 404, err_code := some 10059, description := some "stream not found" }

/-- The API error a malformed request reports: `(400, 10003)`. -/
private def badRequestError : ApiError :=
  { code := 400, err_code := some 10003, description := some "bad request" }

/-- A generic `system_response` failure: no responders. -/
private def noRespondersError : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- An error envelope carrying `type` and the error object. -/
private def errorResponseJson (type : String) (error : ApiError) : String :=
  "{\"type\":\"" ++ type ++ "\",\"error\":" ++ Json.compress (Lean.toJson error) ++ "}"

/-- The generic `system_response` type a pre-dispatch failure carries. -/
private def systemType : String := "io.nats.jetstream.api.v1.system_response"

/-- Run one canned error response through `getMessage` and check it maps to
`.apiError` with the whole expected error in exactly one exchange. -/
private def checkGetApiError (json : String) (expected : ApiError) : IO Bool := do
  let (result, recorded) ← runGetMessage (.ok (replyText json))
  pure <|
    (match result with
     | .error (.apiError error) => error == expected
     | _ => false) &&
      recorded.length == 1

/-- A missing message `(404, 10037)`, a missing stream `(404, 10059)`, a
malformed request `(400, 10003)` and a generic `system_response` failure each
map to `.apiError` carrying the whole `ApiError` in one exchange, while a
success response is returned in the same run. -/
def getMessageApiErrors : IO Result := do
  let name :=
    "getMessage maps every get failure to apiError with the whole ApiError in one exchange"
  let missingMessage ←
    checkGetApiError (errorResponseJson getType noMessageError) noMessageError
  let missingStream ←
    checkGetApiError (errorResponseJson getType streamNotFoundError) streamNotFoundError
  let badRequest ←
    checkGetApiError (errorResponseJson systemType badRequestError) badRequestError
  let generic ←
    checkGetApiError (errorResponseJson systemType noRespondersError) noRespondersError
  let (control, controlExchanges) ←
    runGetMessage (.ok (replyText getSuccessJson))
  let controlOk :=
    (match control with | .ok message => message.seq == 42 | _ => false) &&
      controlExchanges.length == 1
  check name
    (missingMessage && missingStream && badRequest && generic && controlOk)
    s!"missing message {missingMessage}, missing stream {missingStream}, \
      bad request {badRequest}, generic {generic}, control {controlOk} \
      ({describeGetResult control})"

/-- A non-JSON reply, a wrong success type, a missing message member and a
non-UTF-8 reply are `.malformed`, while the same client returns a stored
message from a valid reply in the same run. -/
def getMessageMalformed : IO Result := do
  let name :=
    "getMessage reports non-JSON, wrongly typed and non-UTF-8 replies as malformed"
  let (notJson, notJsonExchanges) ←
    runGetMessage (.ok (replyText "not json"))
  let (wrongType, wrongTypeExchanges) ←
    runGetMessage (.ok (replyText
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
        "\"message\":{\"subject\":\"orders.created\",\"seq\":42," ++
        "\"time\":\"2026-11-29T10:00:00Z\"}}")))
  let (missingMessage, missingExchanges) ←
    runGetMessage (.ok (replyText
      ("{\"type\":\"" ++ getType ++ "\"}")))
  let (notUtf8, notUtf8Exchanges) ←
    runGetMessage (.ok (replyBytes (ByteArray.mk #[0xFF, 0xFE])))
  let (control, controlExchanges) ←
    runGetMessage (.ok (replyText getSuccessJson))
  let malformedOk :=
    (match notJson with | .error (.malformed _) => true | _ => false) &&
      notJsonExchanges.length == 1 &&
      (match wrongType with | .error (.malformed _) => true | _ => false) &&
      wrongTypeExchanges.length == 1 &&
      (match missingMessage with | .error (.malformed _) => true | _ => false) &&
      missingExchanges.length == 1 &&
      (match notUtf8 with | .error (.malformed _) => true | _ => false) &&
      notUtf8Exchanges.length == 1
  let controlOk :=
    (match control with | .ok message => message.seq == 42 | _ => false) &&
      controlExchanges.length == 1
  check name (malformedOk && controlOk)
    s!"not json {describeGetResult notJson}, wrong type {describeGetResult wrongType}, \
      missing message {describeGetResult missingMessage}, \
      not UTF-8 {describeGetResult notUtf8}, control {describeGetResult control}"

/-- A settled request without an answer is `.request` and a transport failure
is `.transport`, each in exactly one exchange, distinct from `.apiError`. -/
def getMessageRequestAndTransport : IO Result := do
  let name := "getMessage keeps a settled request error and a transport failure distinct"
  let (requestResult, requestExchanges) ← runGetMessage (.error .timeout)
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := transportHost transportExchanges "socket closed" }
  let transportResult ←
    Client.getMessage transportClient "ORDERS" { seq := some 7 }
  let transportRecorded ← transportExchanges.get
  let requestOk :=
    (match requestResult with
     | .error (.request .timeout) => true
     | _ => false) &&
      requestExchanges.length == 1
  let transportOk :=
    (match transportResult with
     | .error (.transport "socket closed") => true
     | _ => false) &&
      transportRecorded.length == 1
  check name (requestOk && transportOk)
    s!"request {describeGetResult requestResult}, \
      transport {describeGetResult transportResult}"

/-! ## Stream-message delete -/

/-- A server-shaped delete success. -/
private def deleteSuccessJson : String :=
  "{\"type\":\"" ++ deleteType ++ "\",\"success\":true,\"domain\":\"acc-eu\"}"

/-- A server-shaped delete response reporting `success: false`. -/
private def deleteFailedJson : String :=
  "{\"type\":\"" ++ deleteType ++ "\",\"success\":false}"

/-- `deleteMessage` sends one exchange on the exact delete subject with `seq`
and `no_erase` only when it is true, and returns the response success. -/
def deleteMessageSuccess : IO Result := do
  let name :=
    "deleteMessage sends one stream message delete exchange with seq and no_erase only when true"
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges (.ok (replyText deleteSuccessJson))
      timeoutMs := 4321 }
  let first ← Client.deleteMessage client "ORDERS" 42
  let second ← Client.deleteMessage client "PAYMENTS" 9 true
  let recorded ← exchanges.get
  let outcomesOk :=
    (match first with | .ok response => response.success | _ => false) &&
      (match second with | .ok response => response.success | _ => false)
  let exchangesOk :=
    match recorded with
    | [firstExchange, secondExchange] =>
      firstExchange.subject == "$JS.API.STREAM.MSG.DELETE.ORDERS" &&
        firstExchange.timeoutMs == 4321 &&
        String.fromUTF8? firstExchange.payload == some "{\"seq\":42}" &&
        secondExchange.subject == "$JS.API.STREAM.MSG.DELETE.PAYMENTS" &&
        secondExchange.timeoutMs == 4321 &&
        String.fromUTF8? secondExchange.payload ==
          some "{\"no_erase\":true,\"seq\":9}"
    | _ => false
  check name (outcomesOk && exchangesOk)
    s!"outcomes ok {outcomesOk} ({describeDeleteResult first}, \
      {describeDeleteResult second}), exchanges ok {exchangesOk}, \
      recorded {recorded.length}"

/-- A stream name that is not one subject token is refused with
`.invalidRequest` before any exchange, while a valid delete on the same
counting host makes exactly one exchange in the same run. -/
def deleteMessageInvalidRequest : IO Result := do
  let name :=
    "deleteMessage refuses a stream name that is not one subject token before any exchange"
  let requests ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun _ => do
        requests.modify (fun count => count + 1)
        return .ok (.ok (replyText deleteSuccessJson)) }
  let client : Client String := { host := host }
  let badStream ← Client.deleteMessage client "OR.DERS" 42
  let badWildcard ← Client.deleteMessage client "*" 7 true
  let countAfterInvalid ← requests.get
  let control ← Client.deleteMessage client "ORDERS" 42
  let countAfterControl ← requests.get
  let invalidOk :=
    (match badStream with | .error (.invalidRequest _) => true | _ => false) &&
      (match badWildcard with | .error (.invalidRequest _) => true | _ => false)
  let controlOk :=
    match control with
    | .ok response => response.success
    | _ => false
  check name
    (invalidOk && countAfterInvalid == 0 && controlOk && countAfterControl == 1)
    s!"bad stream {describeDeleteResult badStream}, \
      bad wildcard {describeDeleteResult badWildcard}, \
      invalid exchanges {countAfterInvalid}, control {describeDeleteResult control}, \
      control exchanges {countAfterControl}"

/-- A delete response carrying `success: false` without an `error` member is
`.notDeleted` naming the stream and sequence, never a successful deletion. -/
def deleteMessageNotDeleted : IO Result := do
  let name := "deleteMessage reports success false without an error as notDeleted naming stream and sequence"
  let (result, recorded) ← runDeleteMessage (.ok (replyText deleteFailedJson)) "ORDERS" 42
  let outcomeOk :=
    match result with
    | .error (.notDeleted message) =>
      message.contains "success=false" &&
        message.contains "ORDERS" &&
        message.contains "42"
    | _ => false
  check name (outcomeOk && recorded.length == 1)
    s!"outcome {describeDeleteResult result}, recorded {recorded.length}"

/-- A missing sequence `(400, 10043)` naming the sequence, a missing stream
`(404, 10059)`, a sealed stream `(400, 10109)` and a generic `system_response`
failure each map to `.apiError` carrying the whole `ApiError` in one exchange,
while a success response is returned in the same run. -/
def deleteMessageApiErrors : IO Result := do
  let name :=
    "deleteMessage maps server refusals to apiError with the whole ApiError in one exchange"
  let sequenceMissing : ApiError :=
    { code := 400, err_code := some 10043, description := some "sequence 42 not found" }
  let sealed : ApiError :=
    { code := 400, err_code := some 10109, description := some "stream is sealed" }
  let checkError (json : String) (expected : ApiError) : IO Bool := do
    let (result, recorded) ← runDeleteMessage (.ok (replyText json)) "ORDERS" 42
    pure <|
      (match result with
       | .error (.apiError error) => error == expected
       | _ => false) &&
        recorded.length == 1
  let sequenceOk ← checkError (errorResponseJson deleteType sequenceMissing) sequenceMissing
  let streamMissingOk ←
    checkError (errorResponseJson deleteType streamNotFoundError) streamNotFoundError
  let sealedOk ← checkError (errorResponseJson systemType sealed) sealed
  let genericOk ← checkError (errorResponseJson systemType noRespondersError) noRespondersError
  let (control, controlExchanges) ←
    runDeleteMessage (.ok (replyText deleteSuccessJson))
  let controlOk :=
    (match control with | .ok response => response.success | _ => false) &&
      controlExchanges.length == 1
  check name
    (sequenceOk && streamMissingOk && sealedOk && genericOk && controlOk)
    s!"sequence missing {sequenceOk}, stream missing {streamMissingOk}, \
      sealed {sealedOk}, generic {genericOk}, control {controlOk} \
      ({describeDeleteResult control})"

/-- A non-JSON reply, a wrong success type, a missing or non-boolean `success`
and a non-UTF-8 reply are `.malformed`, while the same client returns a
response from a valid reply in the same run. -/
def deleteMessageMalformed : IO Result := do
  let name :=
    "deleteMessage reports non-JSON, wrongly typed and non-UTF-8 replies as malformed"
  let (notJson, notJsonExchanges) ←
    runDeleteMessage (.ok (replyText "not json"))
  let (wrongType, wrongTypeExchanges) ←
    runDeleteMessage (.ok (replyText
      "{\"type\":\"io.nats.jetstream.api.v1.stream_msg_get_response\",\"success\":true}"))
  let (missingSuccess, missingExchanges) ←
    runDeleteMessage (.ok (replyText ("{\"type\":\"" ++ deleteType ++ "\"}")))
  let (stringSuccess, stringExchanges) ←
    runDeleteMessage (.ok (replyText
      ("{\"type\":\"" ++ deleteType ++ "\",\"success\":\"yes\"}")))
  let (notUtf8, notUtf8Exchanges) ←
    runDeleteMessage (.ok (replyBytes (ByteArray.mk #[0xFF, 0xFE])))
  let (control, controlExchanges) ←
    runDeleteMessage (.ok (replyText deleteSuccessJson))
  let malformedOk :=
    (match notJson with | .error (.malformed _) => true | _ => false) &&
      notJsonExchanges.length == 1 &&
      (match wrongType with | .error (.malformed _) => true | _ => false) &&
      wrongTypeExchanges.length == 1 &&
      (match missingSuccess with | .error (.malformed _) => true | _ => false) &&
      missingExchanges.length == 1 &&
      (match stringSuccess with | .error (.malformed _) => true | _ => false) &&
      stringExchanges.length == 1 &&
      (match notUtf8 with | .error (.malformed _) => true | _ => false) &&
      notUtf8Exchanges.length == 1
  let controlOk :=
    (match control with | .ok response => response.success | _ => false) &&
      controlExchanges.length == 1
  check name (malformedOk && controlOk)
    s!"not json {describeDeleteResult notJson}, wrong type {describeDeleteResult wrongType}, \
      missing success {describeDeleteResult missingSuccess}, \
      string success {describeDeleteResult stringSuccess}, \
      not UTF-8 {describeDeleteResult notUtf8}, control {describeDeleteResult control}"

/-- A settled request without an answer is `.request` and a transport failure
is `.transport`, each in exactly one exchange, distinct from `.apiError`. -/
def deleteMessageRequestAndTransport : IO Result := do
  let name := "deleteMessage keeps a settled request error and a transport failure distinct"
  let (requestResult, requestExchanges) ← runDeleteMessage (.error .timeout)
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := transportHost transportExchanges "socket closed" }
  let transportResult ← Client.deleteMessage transportClient "ORDERS" 42
  let transportRecorded ← transportExchanges.get
  let requestOk :=
    (match requestResult with
     | .error (.request .timeout) => true
     | _ => false) &&
      requestExchanges.length == 1
  let transportOk :=
    (match transportResult with
     | .error (.transport "socket closed") => true
     | _ => false) &&
      transportRecorded.length == 1
  check name (requestOk && transportOk)
    s!"request {describeDeleteResult requestResult}, \
      transport {describeDeleteResult transportResult}"

/-! ## Stream purge -/

/-- The success `type` for `STREAM.PURGE`. -/
private def purgeType : String :=
  "io.nats.jetstream.api.v1.stream_purge_response"

/-- A server-shaped purge success carrying the removed message count and a
member this layer does not model. -/
private def purgeSuccessJson : String :=
  "{\"type\":\"" ++ purgeType ++ "\",\"success\":true,\"purged\":7," ++
  "\"domain\":\"acc-eu\"}"

/-- A server-shaped purge response reporting `success: false`. -/
private def purgeFailedJson : String :=
  "{\"type\":\"" ++ purgeType ++ "\",\"success\":false,\"purged\":2}"

/-- Run one `Client.purgeStream` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runPurgeStream (answer : Nats.RequestResult)
    (stream : String := "ORDERS") (seq : Option UInt64 := none)
    (filter : Option String := none) (keep : Option UInt64 := none) :
    IO (Except (Client.Error String) Api.Stream.StreamPurgeResponse ×
      List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.purgeStream client stream seq filter keep
  let recorded ← exchanges.get
  pure (result, recorded)

/-- `purgeStream` sends one exchange per call on the exact purge subject with
the caller's present bounds and filter and the client's deadline, and returns
the server's `success` flag and purged message count. -/
def purgeStreamSuccess : IO Result := do
  let name :=
    "purgeStream sends one purge exchange with the caller's bounds and returns the purged report"
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges (.ok (replyText purgeSuccessJson))
      timeoutMs := 4321 }
  let full ← Client.purgeStream client "ORDERS"
  let seqOnly ← Client.purgeStream client "PAYMENTS" (seq := some 3)
  let filterOnly ← Client.purgeStream client "INVOICES" (filter := some "orders.>")
  let filterKeep ←
    Client.purgeStream client "ORDERS" (filter := some "orders.>") (keep := some 1)
  let recorded ← exchanges.get
  let outcomeOk (result : Except (Client.Error String) Api.Stream.StreamPurgeResponse) :
      Bool :=
    match result with
    | .ok response => response.success && response.purged == 7
    | _ => false
  let outcomesOk :=
    outcomeOk full && outcomeOk seqOnly && outcomeOk filterOnly && outcomeOk filterKeep
  let exchangesOk :=
    match recorded with
    | [fullExchange, seqExchange, filterExchange, filterKeepExchange] =>
      fullExchange.subject == "$JS.API.STREAM.PURGE.ORDERS" &&
        fullExchange.timeoutMs == 4321 &&
        String.fromUTF8? fullExchange.payload == some "{}" &&
        seqExchange.subject == "$JS.API.STREAM.PURGE.PAYMENTS" &&
        seqExchange.timeoutMs == 4321 &&
        String.fromUTF8? seqExchange.payload == some "{\"seq\":3}" &&
        filterExchange.subject == "$JS.API.STREAM.PURGE.INVOICES" &&
        filterExchange.timeoutMs == 4321 &&
        String.fromUTF8? filterExchange.payload == some "{\"filter\":\"orders.>\"}" &&
        filterKeepExchange.subject == "$JS.API.STREAM.PURGE.ORDERS" &&
        filterKeepExchange.timeoutMs == 4321 &&
        String.fromUTF8? filterKeepExchange.payload ==
          some "{\"filter\":\"orders.>\",\"keep\":1}"
    | _ => false
  check name (outcomesOk && exchangesOk)
    s!"outcomes ok {outcomesOk} ({describePurgeResult full}, \
      {describePurgeResult seqOnly}, {describePurgeResult filterOnly}, \
      {describePurgeResult filterKeep}), exchanges ok {exchangesOk}, \
      recorded {recorded.length}"

/-- A purge response carrying `success: false` without an `error` member is
`.notDeleted` naming the stream, never a successful purge. -/
def purgeStreamNotDeleted : IO Result := do
  let name :=
    "purgeStream reports success false without an error as notDeleted naming the stream"
  let (result, recorded) ←
    runPurgeStream (.ok (replyText purgeFailedJson)) "ORDERS" (seq := some 3)
  let outcomeOk :=
    match result with
    | .error (.notDeleted message) =>
      message.contains "success=false" && message.contains "ORDERS"
    | _ => false
  check name (outcomeOk && recorded.length == 1)
    s!"outcome {describePurgeResult result}, recorded {recorded.length}"

/-- A server refusal maps to `.apiError` carrying the whole `ApiError` in one
exchange, while a success response is returned in the same run. -/
def purgeStreamApiErrors : IO Result := do
  let name :=
    "purgeStream maps server refusals to apiError with the whole ApiError in one exchange"
  let sealed : ApiError :=
    { code := 400, err_code := some 10109, description := some "stream is sealed" }
  let denyPurge : ApiError :=
    { code := 500, err_code := some 10110, description := some "stream purge not permitted" }
  let checkError (json : String) (expected : ApiError) : IO Bool := do
    let (result, recorded) ←
      runPurgeStream (.ok (replyText json)) "ORDERS" (seq := some 3)
    pure <|
      (match result with
       | .error (.apiError error) => error == expected
       | _ => false) &&
        recorded.length == 1
  let sealedOk ← checkError (errorResponseJson purgeType sealed) sealed
  let streamMissingOk ←
    checkError (errorResponseJson purgeType streamNotFoundError) streamNotFoundError
  let badRequestOk ←
    checkError (errorResponseJson systemType badRequestError) badRequestError
  let deniedOk ← checkError (errorResponseJson systemType denyPurge) denyPurge
  let genericOk ←
    checkError (errorResponseJson systemType noRespondersError) noRespondersError
  let (control, controlExchanges) ←
    runPurgeStream (.ok (replyText purgeSuccessJson))
  let controlOk :=
    (match control with | .ok response => response.success && response.purged == 7 | _ => false) &&
      controlExchanges.length == 1
  check name
    (sealedOk && streamMissingOk && badRequestOk && deniedOk && genericOk && controlOk)
    s!"sealed {sealedOk}, stream missing {streamMissingOk}, \
      bad request {badRequestOk}, denied {deniedOk}, generic {genericOk}, \
      control {controlOk} ({describePurgeResult control})"

/-- A `seq` combined with a `keep` and a stream name that is not one subject
token are refused with `.invalidRequest` before any exchange, while a valid
purge on the same counting host makes exactly one exchange in the same run. -/
def purgeStreamInvalidRequest : IO Result := do
  let name :=
    "purgeStream refuses seq with keep and a non-token stream before any exchange"
  let requests ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun _ => do
        requests.modify (fun count => count + 1)
        return .ok (.ok (replyText purgeSuccessJson)) }
  let client : Client String := { host := host }
  let both ← Client.purgeStream client "ORDERS" (seq := some 3) (keep := some 1)
  let badStream ← Client.purgeStream client "OR.DERS" (seq := some 3)
  let countAfterInvalid ← requests.get
  let control ← Client.purgeStream client "ORDERS" (seq := some 3)
  let countAfterControl ← requests.get
  let invalidOk :=
    (match both with | .error (.invalidRequest _) => true | _ => false) &&
      (match badStream with | .error (.invalidRequest _) => true | _ => false)
  let controlOk :=
    match control with
    | .ok response => response.success && response.purged == 7
    | _ => false
  check name
    (invalidOk && countAfterInvalid == 0 && controlOk && countAfterControl == 1)
    s!"seq with keep {describePurgeResult both}, \
      bad stream {describePurgeResult badStream}, \
      invalid exchanges {countAfterInvalid}, control {describePurgeResult control}, \
      control exchanges {countAfterControl}"

/-- A non-JSON reply, a wrong success type, a missing `purged` member and a
non-UTF-8 reply are `.malformed`, a settled request without an answer is
`.request` and a transport failure is `.transport`, while the same client
returns a response from a valid reply in the same run. -/
def purgeStreamMalformedAndSeparation : IO Result := do
  let name :=
    "purgeStream reports malformed replies and keeps request and transport errors distinct"
  let (notJson, notJsonExchanges) ←
    runPurgeStream (.ok (replyText "not json"))
  let (wrongType, wrongTypeExchanges) ←
    runPurgeStream (.ok (replyText
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\"," ++
        "\"success\":true,\"purged\":1}")))
  let (missingPurged, missingExchanges) ←
    runPurgeStream (.ok (replyText ("{\"type\":\"" ++ purgeType ++ "\",\"success\":true}")))
  let (notUtf8, notUtf8Exchanges) ←
    runPurgeStream (.ok (replyBytes (ByteArray.mk #[0xFF, 0xFE])))
  let (requestResult, requestExchanges) ← runPurgeStream (.error .timeout)
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := transportHost transportExchanges "socket closed" }
  let transportResult ← Client.purgeStream transportClient "ORDERS" (seq := some 3)
  let transportRecorded ← transportExchanges.get
  let (control, controlExchanges) ←
    runPurgeStream (.ok (replyText purgeSuccessJson))
  let malformedOk :=
    (match notJson with | .error (.malformed _) => true | _ => false) &&
      notJsonExchanges.length == 1 &&
      (match wrongType with | .error (.malformed _) => true | _ => false) &&
      wrongTypeExchanges.length == 1 &&
      (match missingPurged with | .error (.malformed _) => true | _ => false) &&
      missingExchanges.length == 1 &&
      (match notUtf8 with | .error (.malformed _) => true | _ => false) &&
      notUtf8Exchanges.length == 1
  let separationOk :=
    (match requestResult with
     | .error (.request .timeout) => true
     | _ => false) &&
      requestExchanges.length == 1 &&
      (match transportResult with
       | .error (.transport "socket closed") => true
       | _ => false) &&
      transportRecorded.length == 1
  let controlOk :=
    (match control with | .ok response => response.success && response.purged == 7 | _ => false) &&
      controlExchanges.length == 1
  check name (malformedOk && separationOk && controlOk)
    s!"not json {describePurgeResult notJson}, wrong type {describePurgeResult wrongType}, \
      missing purged {describePurgeResult missingPurged}, \
      not UTF-8 {describePurgeResult notUtf8}, \
      request {describePurgeResult requestResult}, \
      transport {describePurgeResult transportResult}, \
      control {describePurgeResult control}"

/-! ## Account info and limits -/

/-- The success `type` for `$JS.API.INFO`. -/
private def accountInfoType : String :=
  "io.nats.jetstream.api.v1.account_info_response"

/-- A server-shaped `$JS.API.INFO` success carrying usage, mixed `-1` and
configured limits, a `tiers` map this layer does not model and API statistics
whose `inflight` is absent. -/
private def accountInfoSuccessJson : String :=
  "{\"type\":\"" ++ accountInfoType ++ "\"," ++
    "\"memory\":2048,\"storage\":8192,\"reserved_memory\":16," ++
    "\"reserved_storage\":32,\"streams\":2,\"consumers\":3," ++
    "\"limits\":{\"max_memory\":-1,\"max_storage\":96000000," ++
    "\"max_streams\":7,\"max_consumers\":9,\"max_ack_pending\":-1," ++
    "\"memory_max_stream_bytes\":16000000," ++
    "\"storage_max_stream_bytes\":-1,\"max_bytes_required\":true}," ++
    "\"api\":{\"level\":1,\"total\":17,\"errors\":2}," ++
    "\"tiers\":{\"R1\":{\"memory\":1,\"storage\":2,\"streams\":1," ++
    "\"consumers\":0,\"limits\":{}}}}"

/-- The limits `accountInfoSuccessJson` reports. -/
private def expectedAccountLimits : Api.Account.AccountLimits :=
  { max_memory := -1, max_storage := 96000000, max_streams := 7,
    max_consumers := 9, max_ack_pending := -1, memory_max_stream_bytes := 16000000,
    storage_max_stream_bytes := -1, max_bytes_required := true }

/-- The wire form of `expectedAccountLimits`, for embedding in literal envelopes. -/
private def expectedAccountLimitsJson : String :=
  "{\"max_memory\":-1,\"max_storage\":96000000,\"max_streams\":7," ++
    "\"max_consumers\":9,\"max_ack_pending\":-1,\"memory_max_stream_bytes\":16000000," ++
    "\"storage_max_stream_bytes\":-1,\"max_bytes_required\":true}"

/-- The account info `accountInfoSuccessJson` decodes to. -/
private def expectedAccountInfo : Api.Account.AccountInfo :=
  { memory := 2048, storage := 8192, reserved_memory := 16, reserved_storage := 32,
    streams := 2, consumers := 3, limits := expectedAccountLimits, domain := none,
    api := { level := 1, total := 17, errors := 2, inflight := none } }

/-- The outcome of one `Client.accountInfo` in words, for a failure detail. -/
private def describeAccountInfoResult :
    Except (Client.Error String) Api.Account.AccountInfo → String
  | .ok info =>
    s!"ok streams={info.streams} consumers={info.consumers} \
       limits={repr info.limits} domain={repr info.domain} api={repr info.api}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- The outcome of one `Client.accountLimits` in words, for a failure detail. -/
private def describeAccountLimitsResult :
    Except (Client.Error String) Api.Account.AccountLimits → String
  | .ok limits => s!"ok limits={repr limits}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- Run one `Client.accountInfo` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runAccountInfo (answer : Nats.RequestResult) :
    IO (Except (Client.Error String) Api.Account.AccountInfo × List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.accountInfo client
  let recorded ← exchanges.get
  pure (result, recorded)

/-- Run one `Client.accountLimits` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runAccountLimits (answer : Nats.RequestResult) :
    IO (Except (Client.Error String) Api.Account.AccountLimits × List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.accountLimits client
  let recorded ← exchanges.get
  pure (result, recorded)

/-- `accountInfo` sends one exchange on `$JS.API.INFO` with the empty object
body and the client's deadline, and returns the decoded statistics with the
ignored `tiers` map. -/
def accountInfoSuccess : IO Result := do
  let name :=
    "accountInfo sends one $JS.API.INFO exchange with an empty body and returns the account statistics"
  let (result, recorded) ← runAccountInfo (.ok (replyText accountInfoSuccessJson))
  let outcomeOk :=
    match result with
    | .ok info => info == expectedAccountInfo
    | _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$JS.API.INFO" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload == some "{}"
    | _ => false
  check name (outcomeOk && exchangeOk)
    s!"outcome {describeAccountInfoResult result}, exchange ok {exchangeOk}, \
      recorded {recorded.length}"

/-- A server refusal carrying the account-info type, the generic
`system_response` type or a success-shaped body maps to `.apiError` with the
whole `ApiError` in one exchange, while a success response is returned in the
same run. -/
def accountInfoApiErrors : IO Result := do
  let name :=
    "accountInfo maps server refusals to apiError with the whole ApiError in one exchange"
  let jetstreamDisabled : ApiError :=
    { code := 503, err_code := some 10039, description := some "JetStream not enabled" }
  let clusterUnavailable : ApiError :=
    { code := 503, err_code := some 10008, description := some "cluster not available" }
  let requiredApiLevel : ApiError :=
    { code := 412, err_code := some 10185, description := some "required API level" }
  let checkError (json : String) (expected : ApiError) : IO Bool := do
    let (result, recorded) ← runAccountInfo (.ok (replyText json))
    pure <|
      (match result with
       | .error (.apiError error) => error == expected
       | _ => false) &&
        recorded.length == 1
  let ownTypeOk ←
    checkError (errorResponseJson accountInfoType jetstreamDisabled) jetstreamDisabled
  let clusterOk ←
    checkError (errorResponseJson systemType clusterUnavailable) clusterUnavailable
  let levelOk ←
    checkError (errorResponseJson systemType requiredApiLevel) requiredApiLevel
  let genericOk ←
    checkError (errorResponseJson systemType noRespondersError) noRespondersError
  let successBodyOk ←
    checkError
      ("{\"type\":\"" ++ accountInfoType ++ "\",\"memory\":1,\"storage\":2," ++
        "\"reserved_memory\":0,\"reserved_storage\":0,\"streams\":0,\"consumers\":0," ++
        "\"limits\":" ++ expectedAccountLimitsJson ++ "," ++
        "\"api\":{\"level\":1,\"total\":0,\"errors\":0},\"error\":" ++
        Json.compress (Lean.toJson jetstreamDisabled) ++ "}") jetstreamDisabled
  let (control, controlExchanges) ←
    runAccountInfo (.ok (replyText accountInfoSuccessJson))
  let controlOk :=
    (match control with
     | .ok info => info == expectedAccountInfo
     | _ => false) &&
      controlExchanges.length == 1
  check name
    (ownTypeOk && clusterOk && levelOk && genericOk && successBodyOk && controlOk)
    s!"own type {ownTypeOk}, cluster {clusterOk}, level {levelOk}, \
      generic {genericOk}, success body {successBodyOk}, control {controlOk} \
      ({describeAccountInfoResult control})"

/-- A non-JSON reply, a wrong success type, a missing modeled member and a
non-UTF-8 reply are `.malformed`, a settled request without an answer is
`.request` and a transport failure is `.transport`, each in one exchange,
while the same client returns account info from a valid reply in the same
run. -/
def accountInfoMalformedAndSeparation : IO Result := do
  let name :=
    "accountInfo reports malformed replies and keeps request and transport errors distinct"
  let (notJson, notJsonExchanges) ←
    runAccountInfo (.ok (replyText "not json"))
  let (wrongType, wrongTypeExchanges) ←
    runAccountInfo (.ok (replyText
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
        "\"memory\":1,\"storage\":2,\"reserved_memory\":0,\"reserved_storage\":0," ++
        "\"streams\":0,\"consumers\":0,\"limits\":" ++
        expectedAccountLimitsJson ++ "," ++
        "\"api\":{\"level\":1,\"total\":0,\"errors\":0}}")))
  let (missingMemory, missingExchanges) ←
    runAccountInfo (.ok (replyText
      ("{\"type\":\"" ++ accountInfoType ++ "\",\"storage\":2," ++
        "\"reserved_memory\":0,\"reserved_storage\":0,\"streams\":0," ++
        "\"consumers\":0,\"limits\":" ++
        expectedAccountLimitsJson ++ "," ++
        "\"api\":{\"level\":1,\"total\":0,\"errors\":0}}")))
  let (notUtf8, notUtf8Exchanges) ←
    runAccountInfo (.ok (replyBytes (ByteArray.mk #[0xFF, 0xFE])))
  let (requestResult, requestExchanges) ← runAccountInfo (.error .timeout)
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := transportHost transportExchanges "socket closed" }
  let transportResult ← Client.accountInfo transportClient
  let transportRecorded ← transportExchanges.get
  let (control, controlExchanges) ←
    runAccountInfo (.ok (replyText accountInfoSuccessJson))
  let malformedOk :=
    (match notJson with | .error (.malformed _) => true | _ => false) &&
      notJsonExchanges.length == 1 &&
      (match wrongType with | .error (.malformed _) => true | _ => false) &&
      wrongTypeExchanges.length == 1 &&
      (match missingMemory with | .error (.malformed _) => true | _ => false) &&
      missingExchanges.length == 1 &&
      (match notUtf8 with | .error (.malformed _) => true | _ => false) &&
      notUtf8Exchanges.length == 1
  let separationOk :=
    (match requestResult with
     | .error (.request .timeout) => true
     | _ => false) &&
      requestExchanges.length == 1 &&
      (match transportResult with
       | .error (.transport "socket closed") => true
       | _ => false) &&
      transportRecorded.length == 1
  let controlOk :=
    (match control with
     | .ok info => info == expectedAccountInfo
     | _ => false) &&
      controlExchanges.length == 1
  check name (malformedOk && separationOk && controlOk)
    s!"not json {describeAccountInfoResult notJson}, \
      wrong type {describeAccountInfoResult wrongType}, \
      missing memory {describeAccountInfoResult missingMemory}, \
      not UTF-8 {describeAccountInfoResult notUtf8}, \
      request {describeAccountInfoResult requestResult}, \
      transport {describeAccountInfoResult transportResult}, \
      control {describeAccountInfoResult control}"

/-- `accountLimits` performs one `$JS.API.INFO` exchange per call with the
empty object body and the client deadline, and returns the response's `limits`
projection equal to the limits `accountInfo` decodes from the same reply. -/
def accountLimitsSuccess : IO Result := do
  let name :=
    "accountLimits performs one $JS.API.INFO exchange and returns the limits projection equal to the decoded limits"
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges (.ok (replyText accountInfoSuccessJson))
      timeoutMs := 4321 }
  let info ← Client.accountInfo client
  let limits ← Client.accountLimits client
  let recorded ← exchanges.get
  let infoLimits? :=
    match info with
    | .ok info => some info.limits
    | _ => none
  let limitsOk :=
    match limits with
    | .ok projected => projected == expectedAccountLimits &&
        infoLimits? == some projected
    | _ => false
  let exchangesOk :=
    match recorded with
    | [infoExchange, limitsExchange] =>
      infoExchange.subject == "$JS.API.INFO" &&
        infoExchange.timeoutMs == 4321 &&
        String.fromUTF8? infoExchange.payload == some "{}" &&
        limitsExchange.subject == "$JS.API.INFO" &&
        limitsExchange.timeoutMs == 4321 &&
        String.fromUTF8? limitsExchange.payload == some "{}"
    | _ => false
  check name (limitsOk && exchangesOk)
    s!"limits {describeAccountLimitsResult limits}, \
      info limits {repr infoLimits?}, exchanges ok {exchangesOk}, \
      recorded {recorded.length}"

/-- A server refusal propagates through `accountLimits` as `.apiError` with
the whole `ApiError` in one exchange, whatever the response type says, while a
success response returns the limits in the same run. -/
def accountLimitsApiErrors : IO Result := do
  let name :=
    "accountLimits propagates a server refusal as apiError with the whole ApiError in one exchange"
  let jetstreamDisabled : ApiError :=
    { code := 503, err_code := some 10039, description := some "JetStream not enabled" }
  let checkError (json : String) (expected : ApiError) : IO Bool := do
    let (result, recorded) ← runAccountLimits (.ok (replyText json))
    pure <|
      (match result with
       | .error (.apiError error) => error == expected
       | _ => false) &&
        recorded.length == 1
  let ownTypeOk ←
    checkError (errorResponseJson accountInfoType jetstreamDisabled) jetstreamDisabled
  let genericOk ←
    checkError (errorResponseJson systemType noRespondersError) noRespondersError
  let (control, controlExchanges) ←
    runAccountLimits (.ok (replyText accountInfoSuccessJson))
  let controlOk :=
    (match control with
     | .ok limits => limits == expectedAccountLimits
     | _ => false) &&
      controlExchanges.length == 1
  check name (ownTypeOk && genericOk && controlOk)
    s!"own type {ownTypeOk}, generic {genericOk}, \
      control {controlOk} ({describeAccountLimitsResult control})"

/-! ## Consumer pause, resume and info -/

/-- The success `type` for `CONSUMER.PAUSE`. -/
private def pauseType : String :=
  "io.nats.jetstream.api.v1.consumer_pause_response"

/-- A server-shaped pause success reporting a paused consumer with a
remaining duration. -/
private def pauseSuccessJson : String :=
  "{\"type\":\"" ++ pauseType ++ "\",\"paused\":true," ++
    "\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
    "\"pause_remaining\":86400000000000}"

/-- A server-shaped resume success reporting a resumed consumer with the
zero-time `pause_until` string and no `pause_remaining` member. -/
private def resumeSuccessJson : String :=
  "{\"type\":\"" ++ pauseType ++ "\",\"paused\":false," ++
    "\"pause_until\":\"0001-01-01T00:00:00Z\"}"

/-- The outcome of one consumer pause or resume call in words, for a failure
detail. -/
private def describePauseResult :
    Except (Client.Error String) Api.Consumer.PauseResponse → String
  | .ok response =>
    s!"ok paused={response.paused} pause_until={response.pause_until} \
       pause_remaining={repr response.pause_remaining}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- The outcome of one `Client.infoConsumer` in words, for a failure detail. -/
private def describeInfoResult :
    Except (Client.Error String) Api.Consumer.ConsumerInfo → String
  | .ok info =>
    s!"ok name={info.name} paused={info.paused} \
       pause_remaining={repr info.pause_remaining} pending={info.num_pending}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notDeleted message) => s!"notDeleted ({message})"

/-- Run one `Client.pauseConsumer` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runPauseConsumer (answer : Nats.RequestResult)
    (stream : String := "ORDERS") (consumer : String := "worker")
    (pauseUntil : String := "2099-01-01T00:00:00Z") :
    IO (Except (Client.Error String) Api.Consumer.PauseResponse ×
      List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.pauseConsumer client stream consumer pauseUntil
  let recorded ← exchanges.get
  pure (result, recorded)

/-- Run one `Client.resumeConsumer` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runResumeConsumer (answer : Nats.RequestResult)
    (stream : String := "ORDERS") (consumer : String := "worker") :
    IO (Except (Client.Error String) Api.Consumer.PauseResponse ×
      List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.resumeConsumer client stream consumer
  let recorded ← exchanges.get
  pure (result, recorded)

/-- `pauseConsumer` sends one exchange carrying `pause_until` and
`resumeConsumer` sends one exchange carrying the empty object, each on the
exact pause subject with the client's deadline, and each returns the typed
response with its `paused`, `pause_until` and optional `pause_remaining`. -/
def pauseAndResumeSuccess : IO Result := do
  let name :=
    "pauseConsumer and resumeConsumer each send one pause exchange and return the typed response"
  let (pauseResult, pauseExchanges) ←
    runPauseConsumer (.ok (replyText pauseSuccessJson))
  let (resumeResult, resumeExchanges) ←
    runResumeConsumer (.ok (replyText resumeSuccessJson)) "PAYMENTS" "auditor"
  let pauseOk :=
    match pauseResult with
    | .ok response =>
      response.paused &&
        response.pause_until == "2099-01-01T00:00:00Z" &&
        response.pause_remaining == some 86400000000000
    | _ => false
  let resumeOk :=
    match resumeResult with
    | .ok response =>
      !response.paused &&
        response.pause_until == "0001-01-01T00:00:00Z" &&
        response.pause_remaining == none
    | _ => false
  let pauseExchangeOk :=
    match pauseExchanges with
    | [exchange] =>
      exchange.subject == "$JS.API.CONSUMER.PAUSE.ORDERS.worker" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload ==
          some "{\"pause_until\":\"2099-01-01T00:00:00Z\"}"
    | _ => false
  let resumeExchangeOk :=
    match resumeExchanges with
    | [exchange] =>
      exchange.subject == "$JS.API.CONSUMER.PAUSE.PAYMENTS.auditor" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload == some "{}"
    | _ => false
  check name
    (pauseOk && resumeOk && pauseExchangeOk && resumeExchangeOk)
    s!"pause {describePauseResult pauseResult}, resume {describePauseResult resumeResult}, \
      pause exchange {pauseExchangeOk}, resume exchange {resumeExchangeOk}, \
      recorded {pauseExchanges.length} and {resumeExchanges.length}"

/-- An invalid stream or consumer name is refused by both pause operations as
`.invalidRequest` before any exchange, while valid controls on the same
counting host make one exchange each in the same run. -/
def pauseAndResumeInvalidRequest : IO Result := do
  let name :=
    "pauseConsumer and resumeConsumer refuse invalid names before any exchange while valid calls make one"
  let requests ← IO.mkRef 0
  let host : Client.Host String :=
    { request := fun _ => do
        requests.modify (fun count => count + 1)
        return .ok (.ok (replyText pauseSuccessJson)) }
  let client : Client String := { host := host }
  let badStream ← Client.pauseConsumer client "OR.DERS" "worker" "2099-01-01T00:00:00Z"
  let badConsumer ← Client.pauseConsumer client "ORDERS" "*" "2099-01-01T00:00:00Z"
  let badResumeStream ← Client.resumeConsumer client "OR.DERS" "worker"
  let badResumeConsumer ← Client.resumeConsumer client "ORDERS" "OR DERS"
  let countAfterInvalid ← requests.get
  let pauseControl ← Client.pauseConsumer client "ORDERS" "worker" "2099-01-01T00:00:00Z"
  let countAfterPause ← requests.get
  let resumeControl ← Client.resumeConsumer client "ORDERS" "worker"
  let countAfterResume ← requests.get
  let invalidOk :=
    (match badStream with | .error (.invalidRequest _) => true | _ => false) &&
      (match badConsumer with | .error (.invalidRequest _) => true | _ => false) &&
      (match badResumeStream with | .error (.invalidRequest _) => true | _ => false) &&
      (match badResumeConsumer with | .error (.invalidRequest _) => true | _ => false)
  let pauseControlOk :=
    match pauseControl with
    | .ok response => response.paused
    | _ => false
  let resumeControlOk :=
    match resumeControl with
    | .ok _ => true
    | _ => false
  check name
    (invalidOk && countAfterInvalid == 0 && pauseControlOk &&
      countAfterPause == 1 && resumeControlOk && countAfterResume == 2)
    s!"bad stream {describePauseResult badStream}, \
      bad consumer {describePauseResult badConsumer}, \
      bad resume stream {describePauseResult badResumeStream}, \
      bad resume consumer {describePauseResult badResumeConsumer}, \
      invalid exchanges {countAfterInvalid}, \
      pause control {describePauseResult pauseControl} ({countAfterPause}), \
      resume control {describePauseResult resumeControl} ({countAfterResume})"

/-- A server refusal for a missing consumer `(404, 10014)`, an invalid
timestamp `(400, 10025)` or a generic `system_response` maps to `.apiError`
with the whole `ApiError` in one exchange for both pause operations, while a
success response is returned in the same run. -/
def pauseAndResumeApiErrors : IO Result := do
  let name :=
    "pauseConsumer and resumeConsumer map server refusals to apiError with the whole ApiError in one exchange"
  let consumerNotFound : ApiError :=
    { code := 404, err_code := some 10014, description := some "consumer not found" }
  let invalidTimestamp : ApiError :=
    { code := 400, err_code := some 10025,
      description := some "invalid JSON: parsing time \"\" as RFC3339" }
  let checkPauseError (json : String) (expected : ApiError) : IO Bool := do
    let (result, recorded) ← runPauseConsumer (.ok (replyText json))
    pure <|
      (match result with
       | .error (.apiError error) => error == expected
       | _ => false) &&
        recorded.length == 1
  let checkResumeError (json : String) (expected : ApiError) : IO Bool := do
    let (result, recorded) ← runResumeConsumer (.ok (replyText json))
    pure <|
      (match result with
       | .error (.apiError error) => error == expected
       | _ => false) &&
        recorded.length == 1
  let pauseNotFoundOk ←
    checkPauseError (errorResponseJson pauseType consumerNotFound) consumerNotFound
  let pauseInvalidOk ←
    checkPauseError (errorResponseJson systemType invalidTimestamp) invalidTimestamp
  let pauseGenericOk ←
    checkPauseError (errorResponseJson systemType noRespondersError) noRespondersError
  let resumeNotFoundOk ←
    checkResumeError (errorResponseJson pauseType consumerNotFound) consumerNotFound
  let resumeGenericOk ←
    checkResumeError (errorResponseJson systemType noRespondersError) noRespondersError
  let (pauseControl, pauseExchanges) ←
    runPauseConsumer (.ok (replyText pauseSuccessJson))
  let (resumeControl, resumeExchanges) ←
    runResumeConsumer (.ok (replyText resumeSuccessJson))
  let controlOk :=
    (match pauseControl with | .ok response => response.paused | _ => false) &&
      pauseExchanges.length == 1 &&
      (match resumeControl with | .ok response => !response.paused | _ => false) &&
      resumeExchanges.length == 1
  check name
    (pauseNotFoundOk && pauseInvalidOk && pauseGenericOk &&
      resumeNotFoundOk && resumeGenericOk && controlOk)
    s!"pause not found {pauseNotFoundOk}, pause invalid {pauseInvalidOk}, \
      pause generic {pauseGenericOk}, resume not found {resumeNotFoundOk}, \
      resume generic {resumeGenericOk}, control {controlOk} \
      ({describePauseResult pauseControl}, {describePauseResult resumeControl})"

/-- A non-JSON reply, a wrong success type, a missing `paused` member, a
wrongly typed `pause_remaining` and a non-UTF-8 reply are `.malformed`, a
settled request without an answer is `.request` and a transport failure is
`.transport`, each in one exchange, while the same client returns a response
from a valid reply in the same run. -/
def pauseMalformedAndSeparation : IO Result := do
  let name :=
    "pauseConsumer reports malformed replies and keeps request and transport errors distinct"
  let (notJson, notJsonExchanges) ← runPauseConsumer (.ok (replyText "not json"))
  let (wrongType, wrongTypeExchanges) ←
    runPauseConsumer (.ok (replyText
      ("{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\"," ++
        "\"paused\":true,\"pause_until\":\"2099-01-01T00:00:00Z\"}")))
  let (missingPaused, missingExchanges) ←
    runPauseConsumer (.ok (replyText
      ("{\"type\":\"" ++ pauseType ++ "\"," ++
        "\"pause_until\":\"2099-01-01T00:00:00Z\"}")))
  let (stringRemaining, stringExchanges) ←
    runPauseConsumer (.ok (replyText
      ("{\"type\":\"" ++ pauseType ++ "\",\"paused\":true," ++
        "\"pause_until\":\"2099-01-01T00:00:00Z\",\"pause_remaining\":\"10\"}")))
  let (notUtf8, notUtf8Exchanges) ←
    runPauseConsumer (.ok (replyBytes (ByteArray.mk #[0xFF, 0xFE])))
  let (requestResult, requestExchanges) ← runResumeConsumer (.error .timeout)
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := transportHost transportExchanges "socket closed" }
  let transportResult ← Client.pauseConsumer transportClient "ORDERS" "worker"
    "2099-01-01T00:00:00Z"
  let transportRecorded ← transportExchanges.get
  let (control, controlExchanges) ←
    runPauseConsumer (.ok (replyText pauseSuccessJson))
  let malformedOk :=
    (match notJson with | .error (.malformed _) => true | _ => false) &&
      notJsonExchanges.length == 1 &&
      (match wrongType with | .error (.malformed _) => true | _ => false) &&
      wrongTypeExchanges.length == 1 &&
      (match missingPaused with | .error (.malformed _) => true | _ => false) &&
      missingExchanges.length == 1 &&
      (match stringRemaining with | .error (.malformed _) => true | _ => false) &&
      stringExchanges.length == 1 &&
      (match notUtf8 with | .error (.malformed _) => true | _ => false) &&
      notUtf8Exchanges.length == 1
  let separationOk :=
    (match requestResult with
     | .error (.request .timeout) => true
     | _ => false) &&
      requestExchanges.length == 1 &&
      (match transportResult with
       | .error (.transport "socket closed") => true
       | _ => false) &&
      transportRecorded.length == 1
  let controlOk :=
    (match control with
     | .ok response => response.paused &&
         response.pause_remaining == some 86400000000000
     | _ => false) &&
      controlExchanges.length == 1
  check name (malformedOk && separationOk && controlOk)
    s!"not json {describePauseResult notJson}, wrong type {describePauseResult wrongType}, \
      missing paused {describePauseResult missingPaused}, \
      string remaining {describePauseResult stringRemaining}, \
      not UTF-8 {describePauseResult notUtf8}, \
      request {describePauseResult requestResult}, \
      transport {describePauseResult transportResult}, \
      control {describePauseResult control}"

/-- A pull consumer configuration for the consumer info check. -/
private def infoConfig : ConsumerConfig :=
  { name := some "worker"
    durable_name := some "worker"
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := some 30000000000
    max_deliver := some 5
    replay_policy := .instant
    filter_subject := some "orders.created"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := some 100
    max_waiting := some 512 }

/-- A server-shaped consumer info response carrying the common structured
fields and the given pause members. -/
private def infoJsonWith (pauseTail : String) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\"," ++
    "\"stream_name\":\"ORDERS\",\"name\":\"worker\"," ++
    "\"created\":\"2026-11-29T10:00:00.000000001Z\"," ++
    "\"config\":" ++ Json.compress (Lean.toJson infoConfig) ++ "," ++
    "\"delivered\":{\"consumer_seq\":3,\"stream_seq\":5}," ++
    "\"ack_floor\":{\"consumer_seq\":1,\"stream_seq\":2}," ++
    "\"num_ack_pending\":4,\"num_redelivered\":6,\"num_waiting\":8," ++
    "\"num_pending\":10,\"ts\":\"2026-11-29T10:00:01.000000002Z\"" ++
    pauseTail ++ "}"

/-- A server-shaped consumer info response reporting a paused consumer with a
remaining duration beside the structured fields. -/
private def infoPausedJson : String :=
  infoJsonWith ",\"paused\":true,\"pause_remaining\":60000000000"

/-- A server-shaped consumer info response omitting both pause members. -/
private def infoUnpausedJson : String :=
  infoJsonWith ""

/-- Run one `Client.infoConsumer` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runInfoConsumer (answer : Nats.RequestResult) :
    IO (Except (Client.Error String) Api.Consumer.ConsumerInfo ×
      List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := scriptedHost exchanges answer, timeoutMs := 4321 }
  let result ← Client.infoConsumer client "ORDERS" "worker"
  let recorded ← exchanges.get
  pure (result, recorded)

/-- `infoConsumer` sends one exchange on the info subject with the empty object
body and returns the extended structured view: the existing fields plus a
present `paused` and `pause_remaining`, and the defaults `false` and `none`
when the server omits them. -/
def infoConsumerExtended : IO Result := do
  let name :=
    "infoConsumer returns the extended structured view with present and absent pause fields"
  let (pausedResult, pausedExchanges) ←
    runInfoConsumer (.ok (replyText infoPausedJson))
  let (unpausedResult, unpausedExchanges) ←
    runInfoConsumer (.ok (replyText infoUnpausedJson))
  let structuredOk (info : Api.Consumer.ConsumerInfo) : Bool :=
    info.stream_name == "ORDERS" &&
      info.name == "worker" &&
      info.created == "2026-11-29T10:00:00.000000001Z" &&
      info.config == infoConfig &&
      info.delivered.consumer_seq == 3 &&
      info.delivered.stream_seq == 5 &&
      info.delivered.last_active == none &&
      info.ack_floor.consumer_seq == 1 &&
      info.ack_floor.stream_seq == 2 &&
      info.ack_floor.last_active == none &&
      info.num_ack_pending == 4 &&
      info.num_redelivered == 6 &&
      info.num_waiting == 8 &&
      info.num_pending == 10 &&
      info.ts == "2026-11-29T10:00:01.000000002Z"
  let pausedOk :=
    match pausedResult with
    | .ok info =>
      structuredOk info && info.paused && info.pause_remaining == some 60000000000
    | _ => false
  let unpausedOk :=
    match unpausedResult with
    | .ok info =>
      structuredOk info && !info.paused && info.pause_remaining == none
    | _ => false
  let exchangeOk (recorded : List Client.Exchange) : Bool :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$JS.API.CONSUMER.INFO.ORDERS.worker" &&
        exchange.timeoutMs == 4321 &&
        String.fromUTF8? exchange.payload == some "{}"
    | _ => false
  check name
    (pausedOk && unpausedOk &&
      exchangeOk pausedExchanges && exchangeOk unpausedExchanges)
    s!"paused {describeInfoResult pausedResult}, \
      unpaused {describeInfoResult unpausedResult}, \
      paused exchanges {pausedExchanges.length}, \
      unpaused exchanges {unpausedExchanges.length}"

/-! ## Configured API prefix -/

/-- A stream configuration fixture for the prefix route checks. -/
private def prefixStreamConfig (name : String) : StreamConfig :=
  { name := name
    subjects := #["orders.>"]
    retention := .limits
    storage := .file
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .new
    num_replicas := 1
    no_ack := false
    duplicate_window := 120000000000 }

/-- A consumer configuration fixture for the prefix route checks. -/
private def prefixConsumerConfig : ConsumerConfig :=
  { name := some "worker"
    durable_name := some "worker"
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "orders.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- The generic API error reply the route host answers with where an operation
only needs its one exchange recorded. -/
private def prefixSystemErrorJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
    "\"error\":{\"code\":400,\"err_code\":10003,\"description\":\"bad request\"}}"

/-- A successful stream-list or stream-names page for the route host. -/
private def prefixStreamPageJson (kind : String) (offset limit total : Nat) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1." ++ kind ++ "_response\"," ++
    "\"streams\":[],\"total\":" ++ toString total ++
    ",\"offset\":" ++ toString offset ++ ",\"limit\":" ++ toString limit ++ "}"

/-- A successful consumer-list or consumer-names page for the route host. -/
private def prefixConsumerPageJson (kind : String) (offset limit total : Nat) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1." ++ kind ++ "_response\"," ++
    "\"consumers\":[],\"total\":" ++ toString total ++
    ",\"offset\":" ++ toString offset ++ ",\"limit\":" ++ toString limit ++ "}"

/-- A fake host recording each exchange and answering the two pages of each
list/names route so both page subjects are observed, and an API error
otherwise. -/
private def prefixAdminHost (root : String)
    (exchanges : IO.Ref (List Client.Exchange)) : Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      let text := (String.fromUTF8? exchange.payload).getD ""
      let second := text.contains "\"offset\":1"
      let answer :=
        if exchange.subject == root ++ ".STREAM.LIST" then
          if second then prefixStreamPageJson "stream_list" 1 1 2
          else prefixStreamPageJson "stream_list" 0 1 2
        else if exchange.subject == root ++ ".STREAM.NAMES" then
          if second then prefixStreamPageJson "stream_names" 1 1 2
          else prefixStreamPageJson "stream_names" 0 1 2
        else if exchange.subject == root ++ ".CONSUMER.LIST.ORDERS" then
          if second then prefixConsumerPageJson "consumer_list" 1 1 2
          else prefixConsumerPageJson "consumer_list" 0 1 2
        else if exchange.subject == root ++ ".CONSUMER.NAMES.ORDERS" then
          if second then prefixConsumerPageJson "consumer_names" 1 1 2
          else prefixConsumerPageJson "consumer_names" 0 1 2
        else
          prefixSystemErrorJson
      return .ok (.ok (replyText answer)) }

/-- The exact subjects every administration route sends under `root`, in the
order the suite issues them. -/
private def prefixAdminSubjects (root : String) : List String :=
  [ root ++ ".STREAM.CREATE.ORDERS"
  , root ++ ".STREAM.INFO.ORDERS"
  , root ++ ".STREAM.UPDATE.ORDERS"
  , root ++ ".STREAM.DELETE.ORDERS"
  , root ++ ".STREAM.PURGE.ORDERS"
  , root ++ ".STREAM.LIST"
  , root ++ ".STREAM.LIST"
  , root ++ ".STREAM.NAMES"
  , root ++ ".STREAM.NAMES"
  , root ++ ".CONSUMER.CREATE.ORDERS.worker"
  , root ++ ".CONSUMER.INFO.ORDERS.worker"
  , root ++ ".CONSUMER.PAUSE.ORDERS.worker"
  , root ++ ".CONSUMER.PAUSE.ORDERS.worker"
  , root ++ ".CONSUMER.DELETE.ORDERS.worker"
  , root ++ ".CONSUMER.LIST.ORDERS"
  , root ++ ".CONSUMER.LIST.ORDERS"
  , root ++ ".CONSUMER.NAMES.ORDERS"
  , root ++ ".CONSUMER.NAMES.ORDERS"
  , root ++ ".INFO"
  , root ++ ".INFO"
  , root ++ ".STREAM.MSG.GET.ORDERS"
  , root ++ ".STREAM.MSG.DELETE.ORDERS" ]

/-- Run every administration operation once over the recording host under
`apiPrefix` and return the recorded exchanges. -/
private def runPrefixAdminSuite (apiPrefix : ApiPrefix) :
    IO (List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := prefixAdminHost apiPrefix.prefix exchanges
      timeoutMs := 4321
      apiPrefix := apiPrefix }
  let streamConfig := prefixStreamConfig "ORDERS"
  let _ ← Client.createStream client streamConfig
  let _ ← Client.infoStream client "ORDERS"
  let _ ← Client.updateStream client streamConfig
  let _ ← Client.deleteStream client "ORDERS"
  let _ ← Client.purgeStream client "ORDERS" (some 5) (some "orders.>") none
  let _ ← Client.listStreams client (some "orders.>")
  let _ ← Client.streamNames client (some "orders.>")
  let _ ← Client.createConsumer client "ORDERS" "worker" prefixConsumerConfig
  let _ ← Client.infoConsumer client "ORDERS" "worker"
  let _ ← Client.pauseConsumer client "ORDERS" "worker"
    "2099-01-01T00:00:00Z"
  let _ ← Client.resumeConsumer client "ORDERS" "worker"
  let _ ← Client.deleteConsumer client "ORDERS" "worker"
  let _ ← Client.listConsumers client "ORDERS"
  let _ ← Client.consumerNames client "ORDERS"
  let _ ← Client.accountInfo client
  let _ ← Client.accountLimits client
  let _ ← Client.getMessage client "ORDERS" { seq := some 7 }
  let _ ← Client.deleteMessage client "ORDERS" 42 true
  exchanges.get

/-- Every administration route addresses the configured domain prefix with
exact subjects, and the default prefix stays `$JS.API` with byte-identical
bodies and deadlines; a client built without an `apiPrefix` defaults to
`$JS.API`. -/
def configuredPrefixRoutes : IO Result := do
  let name :=
    "every admin route uses the configured apiPrefix and the default stays $JS.API"
  let domain : ApiPrefix :=
    match ApiPrefix.ofDomain? "X" with
    | .ok value => value
    | .error _ => .default
  let defaultExchanges ← runPrefixAdminSuite .default
  let configuredExchanges ← runPrefixAdminSuite domain
  let defaultSubjects := defaultExchanges.map (fun exchange => exchange.subject)
  let configuredSubjects := configuredExchanges.map (fun exchange => exchange.subject)
  let defaultOk := defaultSubjects == prefixAdminSubjects "$JS.API"
  let configuredOk := configuredSubjects == prefixAdminSubjects "$JS.X.API"
  let payloadsOk :=
    defaultExchanges.length == configuredExchanges.length &&
      (defaultExchanges.zip configuredExchanges).all fun (defaultOne, configuredOne) =>
        defaultOne.payload == configuredOne.payload &&
          defaultOne.timeoutMs == configuredOne.timeoutMs
  let hasLiteral (exchanges : List Client.Exchange) (subject body : String) : Bool :=
    exchanges.any fun exchange =>
      exchange.subject == subject &&
        String.fromUTF8? exchange.payload == some body
  let literalPayloadsOk :=
    hasLiteral defaultExchanges "$JS.API.STREAM.INFO.ORDERS" "{}" &&
      hasLiteral configuredExchanges "$JS.X.API.STREAM.INFO.ORDERS" "{}" &&
      hasLiteral defaultExchanges "$JS.API.STREAM.MSG.GET.ORDERS" "{\"seq\":7}" &&
      hasLiteral configuredExchanges "$JS.X.API.STREAM.MSG.GET.ORDERS" "{\"seq\":7}" &&
      hasLiteral defaultExchanges "$JS.API.INFO" "{}" &&
      hasLiteral configuredExchanges "$JS.X.API.INFO" "{}"
  let omittedExchanges ← IO.mkRef ([] : List Client.Exchange)
  let omittedClient : Client String :=
    { host := prefixAdminHost "$JS.API" omittedExchanges, timeoutMs := 4321 }
  let _ ← Client.accountInfo omittedClient
  let omittedRecorded ← omittedExchanges.get
  let omittedOk :=
    match omittedRecorded with
    | [exchange] => exchange.subject == "$JS.API.INFO"
    | _ => false
  check name
    (defaultOk && configuredOk && payloadsOk && literalPayloadsOk && omittedOk)
    s!"default subjects {defaultOk} ({defaultSubjects.length} exchanges), \
      configured subjects {configuredOk} ({configuredSubjects.length} exchanges), \
      payloads {payloadsOk}, literal payloads {literalPayloadsOk}, \
      omitted field {omittedOk}"

/-- Every administration client message-access, stream-purge, account and
consumer-pause check. -/
def run : IO (List Result) := do
  let getSuccess ← getMessageSuccess
  let getBodies ← getMessageSelectorBodies
  let getInvalid ← getMessageInvalidSelector
  let getErrors ← getMessageApiErrors
  let getMalformed ← getMessageMalformed
  let getSeparation ← getMessageRequestAndTransport
  let deleteSuccess ← deleteMessageSuccess
  let deleteInvalid ← deleteMessageInvalidRequest
  let deleteNotDeleted ← deleteMessageNotDeleted
  let deleteErrors ← deleteMessageApiErrors
  let deleteMalformed ← deleteMessageMalformed
  let deleteSeparation ← deleteMessageRequestAndTransport
  let purgeSuccess ← purgeStreamSuccess
  let purgeNotDeleted ← purgeStreamNotDeleted
  let purgeErrors ← purgeStreamApiErrors
  let purgeInvalid ← purgeStreamInvalidRequest
  let purgeMalformed ← purgeStreamMalformedAndSeparation
  let accountInfoOk ← accountInfoSuccess
  let accountInfoErrors ← accountInfoApiErrors
  let accountInfoMalformed ← accountInfoMalformedAndSeparation
  let accountLimitsOk ← accountLimitsSuccess
  let accountLimitsErrors ← accountLimitsApiErrors
  let pauseSuccess ← pauseAndResumeSuccess
  let pauseInvalid ← pauseAndResumeInvalidRequest
  let pauseErrors ← pauseAndResumeApiErrors
  let pauseMalformed ← pauseMalformedAndSeparation
  let infoExtended ← infoConsumerExtended
  let prefixRoutes ← configuredPrefixRoutes
  return [getSuccess, getBodies, getInvalid, getErrors, getMalformed,
    getSeparation, deleteSuccess, deleteInvalid, deleteNotDeleted, deleteErrors,
    deleteMalformed, deleteSeparation, purgeSuccess, purgeNotDeleted, purgeErrors,
    purgeInvalid, purgeMalformed, accountInfoOk, accountInfoErrors,
    accountInfoMalformed, accountLimitsOk, accountLimitsErrors,
    pauseSuccess, pauseInvalid, pauseErrors, pauseMalformed, infoExtended,
    prefixRoutes]

end NatsTest.JetStream.Admin
