/-
  Checks for `Nats.JetStream.Api.Msg`: the stream-message delete subject, the
  request bodies and the typed response.

  The subject fixtures use different stream names, so a constructor wired to a
  fixed name or another operation cannot pass.  The subject refusal is paired
  with the same constructor accepting plain tokens in the same run.

  The request bodies assert the exact compressed body with `no_erase` absent
  and with it present, so an omitted flag cannot be written as `false` and a
  present flag cannot be dropped, and `seq` is written as an unsigned JSON
  number.  The request constructor's refusal of a name that is not one subject
  token is paired with it accepting a valid name.

  The response decodes are driven by literal server-shaped JSON: a success
  carries the operation's own type literal and a boolean `success` (both true
  and false), unknown members are ignored, and a present `error` decides
  failure with its whole `ApiError` whatever the type says.  Another
  operation's type, a missing or non-string type, a missing or wrongly typed
  `success`, a malformed error member and malformed JSON are refused while the
  same decoder accepts valid responses in the same run.
-/
import Nats.JetStream.Api.Msg
import NatsTest.Harness

namespace NatsTest.JetStream.Msg

open NatsTest
open Lean
open Nats.JetStream
open Nats.JetStream.Api.Msg

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_msg_delete_response"

/-! ## Subjects -/

/-- The delete subject appends the requested stream name as its final token,
and the same constructor refuses a name that is not one subject token while
accepting plain names in the same run. -/
def subject : IO Result :=
  let name :=
    "a stream message delete subject appends the requested stream name and refuses a non-token name"
  let orders := (MsgDeleteSubject.delete? "ORDERS").toOption
  let payments := (MsgDeleteSubject.delete? "PAYMENTS").toOption
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream => (MsgDeleteSubject.delete? stream).isOk == false
  let accepted := (MsgDeleteSubject.delete? "ORDERS").isOk &&
    (MsgDeleteSubject.delete? "PAYMENTS").isOk
  check name
    (orders == some "$JS.API.STREAM.MSG.DELETE.ORDERS" &&
      payments == some "$JS.API.STREAM.MSG.DELETE.PAYMENTS" &&
      refused && accepted)
    s!"ORDERS {repr orders}, PAYMENTS {repr payments}, \
      refused {refused}, accepted {accepted}"

/-! ## Request bodies -/

/-- Build a delete request and return its subject and exact compressed body. -/
private def encode? (stream : String) (seq : UInt64) (noErase : Bool) :
    Option (String × String) :=
  match MsgDeleteRequest.make? stream seq noErase with
  | .error _ => none
  | .ok request => some (request.subject, (MsgDeleteRequest.body request).compress)

/-- With `no_erase` at its default and with it set, the request carries its own
stream in the subject and its own sequence in the body; `no_erase` is omitted
when false and written when true. -/
def requestBodies : IO Result :=
  let name :=
    "a stream message delete body writes seq always and no_erase only when true"
  let defaultFlag :=
    match MsgDeleteRequest.make? "ORDERS" 7 with
    | .error message => ("", s!"build failed: {message}")
    | .ok request =>
      (request.subject, (MsgDeleteRequest.body request).compress)
  let noErase := encode? "PAYMENTS" 42 true
  let erased := encode? "INVOICES" 9 false
  check name
    (defaultFlag == ("$JS.API.STREAM.MSG.DELETE.ORDERS", "{\"seq\":7}") &&
      noErase == some ("$JS.API.STREAM.MSG.DELETE.PAYMENTS",
        "{\"no_erase\":true,\"seq\":42}") &&
      erased == some ("$JS.API.STREAM.MSG.DELETE.INVOICES", "{\"seq\":9}"))
    s!"default {repr defaultFlag}, no_erase {repr noErase}, erase {repr erased}"

/-- The request constructor refuses a name that is not one subject token, while
the same constructor accepts a valid name in the same run. -/
def requestRefusals : IO Result :=
  let name := "a stream message delete request refuses a name that is not one subject token"
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream =>
    (MsgDeleteRequest.make? stream 7 true).isOk == false
  let accepted := (MsgDeleteRequest.make? "ORDERS" 7 true).isOk
  check name (refused && accepted) s!"refused {refused}, accepted {accepted}"

/-! ## Responses -/

/-- A server-shaped delete success, with a member this layer does not model. -/
private def successJson : String :=
  "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"domain\":\"acc-eu\"}"

/-- A server-shaped delete response reporting `success: false`. -/
private def notDeletedJson : String :=
  "{\"type\":\"" ++ responseType ++ "\",\"success\":false}"

/-- A delete response binds its `success` flag to its own member, and a member
this layer does not model is ignored. -/
def deleteResponse : IO Result :=
  let name := "a stream message delete response decodes its success flag"
  let success := (MsgDeleteResult.ofJsonString? successJson).toOption
  let notDeleted := (MsgDeleteResult.ofJsonString? notDeletedJson).toOption
  check name
    (success == some (.ok { success := true }) &&
      notDeleted == some (.ok { success := false }))
    s!"success {repr success}, success false {repr notDeleted}"

/-- The error a missing message reports: `(404, 10037)`. -/
private def noMessageError : ApiError :=
  { code := 404, err_code := some 10037, description := some "no message found" }

/-- The error a missing sequence reports: `(400, 10043)` naming the sequence. -/
private def sequenceMissingError : ApiError :=
  { code := 400, err_code := some 10043, description := some "sequence 42 not found" }

/-- The error a missing stream reports: `(404, 10059)`. -/
private def streamMissingError : ApiError :=
  { code := 404, err_code := some 10059, description := some "stream not found" }

/-- The error a sealed stream reports: `(400, 10109)`. -/
private def sealedError : ApiError :=
  { code := 400, err_code := some 10109, description := some "stream is sealed" }

/-- A generic `system_response` failure: no responders. -/
private def noRespondersError : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- An error envelope carrying `type` and the error object. -/
private def errorResponseJson (type : String) (error : ApiError) : String :=
  "{\"type\":\"" ++ type ++ "\",\"error\":" ++ Json.compress (Lean.toJson error) ++ "}"

/-- The generic `system_response` type a pre-dispatch failure carries. -/
private def systemType : String := "io.nats.jetstream.api.v1.system_response"

/-- A present `error` decides failure whatever the `type` and `success` say and
keeps the whole `ApiError`: the generic `system_response` type and this
operation's own type beside `success: false` are both failures, and the same
decoder accepts a success in the same run. -/
def errorResponses : IO Result :=
  let name :=
    "a stream message delete error decides the outcome whatever the type says and keeps the whole ApiError"
  let generic := (MsgDeleteResult.ofJsonString? (errorResponseJson systemType noRespondersError)).toOption
  let ownTypeDecoded :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"success\":false,\"error\":" ++
        Json.compress (Lean.toJson sequenceMissingError) ++ "}")).toOption
  let streamMissing :=
    (MsgDeleteResult.ofJsonString? (errorResponseJson responseType streamMissingError)).toOption
  let sealedResponse :=
    (MsgDeleteResult.ofJsonString? (errorResponseJson systemType sealedError)).toOption
  let withSuccessFalseAndError :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"success\":false,\"error\":" ++
        Json.compress (Lean.toJson noMessageError) ++ "}")).toOption
  let control := (MsgDeleteResult.ofJsonString? successJson).toOption
  check name
    (generic == some (.error noRespondersError) &&
      ownTypeDecoded == some (.error sequenceMissingError) &&
      streamMissing == some (.error streamMissingError) &&
      sealedResponse == some (.error sealedError) &&
      withSuccessFalseAndError == some (.error noMessageError) &&
      control == some (.ok { success := true }))
    s!"generic {repr generic}, own type {repr ownTypeDecoded}, \
      stream missing {repr streamMissing}, sealed {repr sealedResponse}, \
      success false with error {repr withSuccessFalseAndError}, control {repr control}"

/-- A success response of another operation's type, one with no `type`, and one
whose `type` is not a string are refused; the same decoder accepts the correct
type in the same run. -/
def wrongType : IO Result :=
  let name := "a stream message delete response requires its own success type and a string type member"
  let otherOperation :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\",\"success\":true}"
  let noType := "{\"success\":true}"
  let notAString := "{\"type\":42,\"success\":true}"
  let otherRefused := (MsgDeleteResult.ofJsonString? otherOperation).toOption.isNone
  let missingRefused := (MsgDeleteResult.ofJsonString? noType).toOption.isNone
  let typedRefused := (MsgDeleteResult.ofJsonString? notAString).toOption.isNone
  let accepted := (MsgDeleteResult.ofJsonString? successJson).isOk
  check name (otherRefused && missingRefused && typedRefused && accepted)
    s!"other operation {otherRefused}, missing type {missingRefused}, \
      non-string type {typedRefused}, control {accepted}"

/-- Malformed JSON, a non-object document, a missing or non-boolean `success`,
a malformed error member, and error envelopes with no or non-string `type` are
refused, while the same decoder accepts valid responses in the same run. -/
def malformed : IO Result :=
  let name :=
    "malformed and wrongly typed stream message delete responses are refused while valid ones decode"
  let truncated :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"success\":true")).toOption.isNone
  let notObject := (MsgDeleteResult.ofJsonString? "[]").toOption.isNone
  let missingSuccess :=
    (MsgDeleteResult.ofJsonString? ("{\"type\":\"" ++ responseType ++ "\"}")).toOption.isNone
  let stringSuccess :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"success\":\"yes\"}")).toOption.isNone
  let numberSuccess :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"success\":1}")).toOption.isNone
  let errorNotObject :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"" ++ responseType ++ "\",\"success\":false,\"error\":42}")).toOption.isNone
  let errorMissingCode :=
    (MsgDeleteResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
        "\"error\":{\"description\":\"no responders\"}}")).toOption.isNone
  let errorNoType :=
    (MsgDeleteResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let errorTypedType :=
    (MsgDeleteResult.ofJsonString?
      "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let accepted :=
    (MsgDeleteResult.ofJsonString? successJson).isOk &&
      (MsgDeleteResult.ofJsonString? notDeletedJson).isOk
  check name
    (truncated && notObject && missingSuccess && stringSuccess && numberSuccess &&
      errorNotObject && errorMissingCode && errorNoType && errorTypedType && accepted)
    s!"truncated {truncated}, not an object {notObject}, missing success {missingSuccess}, \
      string success {stringSuccess}, numeric success {numberSuccess}, \
      error not object {errorNotObject}, error without code {errorMissingCode}, \
      error without type {errorNoType}, error with non-string type {errorTypedType}, \
      control {accepted}"

/-- Every stream-message delete check. -/
def run : IO (List Result) := do
  let msgSubject ← subject
  let bodies ← requestBodies
  let refusals ← requestRefusals
  let response ← deleteResponse
  let errors ← errorResponses
  let otherType ← wrongType
  let badInput ← malformed
  return [msgSubject, bodies, refusals, response, errors, otherType, badInput]

end NatsTest.JetStream.Msg
