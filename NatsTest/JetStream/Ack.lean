/-
  Checks for `Nats.JetStream.Ack`: the acknowledgement-subject grammar, the
  acknowledgement command bodies and the publish acknowledgement response.

  Every address fixture carries a distinct value in each numeric position, so a
  parser that read a field from the wrong token could not pass.  The v2 fixture
  differs from the v1 fixture in every position the two forms share, and its
  domain and account hash occupy different token positions, so a parser that
  applied the v1 layout to it could not produce the expected record.  Each
  refusal is paired with the same parser accepting a valid subject in the same
  run; the ten-token refusal is the count between the two valid forms, which
  distinguishes it from both.  The stream and consumer names are validated as
  subject tokens, so an empty, `*` or `>` name is refused while the otherwise
  identical valid address parses.

  The body check compares exact bytes for every acknowledgement kind, so a
  missing space, a missing brace or a truncated word fails.  The publish
  acknowledgement checks bind `stream`, `seq` and `duplicate` to their own
  members, assert the `duplicate` default for an omitted member, assert that an
  `error` object alongside `stream` and `seq: 0` still decodes as a failure, and
  pin the `UInt16` boundary of `err_code` with the same decoder accepting the
  largest value and refusing the first value above it.
-/
import Nats.JetStream.Ack
import NatsTest.Harness

namespace NatsTest.JetStream.Ack

open NatsTest
open Nats.JetStream
open Nats.JetStream.Ack

/-! ## Acknowledgement subjects -/

/-- A v1 acknowledgement subject: nine tokens, every numeric position a
distinct value. -/
private def v1Subject : String :=
  "$JS.ACK.ORDERS.C1.3.11.21.1499999999999999999.7"

/-- The delivery `v1Subject` describes. -/
private def v1Expected : AckAddress :=
  { stream := "ORDERS"
    consumer := "C1"
    delivery := 3
    streamSeq := 11
    consumerSeq := 21
    timestamp := 1499999999999999999
    pending := 7 }

/-- A v2 acknowledgement subject: eleven tokens with a domain and an account
hash, and distinct values in the positions the two forms share. -/
private def v2Subject : String :=
  "$JS.ACK.acc-eu.9yH2x.ORDERS.C2.4.12.22.1599999999999999999.8"

/-- The delivery `v2Subject` describes. -/
private def v2Expected : AckAddress :=
  { stream := "ORDERS"
    consumer := "C2"
    delivery := 4
    streamSeq := 12
    consumerSeq := 22
    timestamp := 1599999999999999999
    pending := 8 }

/-- A v1 subject parses with delivery, stream sequence, consumer sequence,
timestamp and pending bound to their own token positions. -/
def v1Fields : IO Result :=
  checkEq "a v1 ack subject binds every field to its own token position"
    (some v1Expected) (AckAddress.parse? v1Subject)

/-- A v2 subject's domain and account hash are skipped whole, and the shared
fields are read from the positions the v2 form puts them in. -/
def v2Fields : IO Result :=
  checkEq "a v2 ack subject skips its domain and account hash and binds the remaining fields"
    (some v2Expected) (AckAddress.parse? v2Subject)

/-- Extension tokens after `pending` are opaque and do not disturb the parsed
fields. -/
def v2Extension : IO Result :=
  checkEq "a v2 ack subject with extension tokens parses its known fields"
    (some v2Expected) (AckAddress.parse? (v2Subject ++ ".opaque.extension"))

/-- `_` is the v2 no-domain marker and parses like any other domain. -/
def v2NoDomain : IO Result :=
  let subject :=
    "$JS.ACK._.9yH2x.ORDERS.C2.4.12.22.1599999999999999999.8"
  checkEq "a v2 ack subject with the no-domain marker parses"
    (some v2Expected) (AckAddress.parse? subject)

/-- Each malformed subject is refused and a valid subject is accepted by the
same parser in the same run.  The cases are a non-`$JS.ACK` prefix, the
ten-token count between the two forms, a non-numeric v1 sequence, a truncated
v1 subject, and a non-numeric v2 sequence. -/
def refusals : IO Result :=
  let name :=
    "malformed ack subjects are refused while the same parser accepts a valid one"
  let cases : List (String × String) :=
    [ ("$JS.MSG.ORDERS.C1.3.11.21.1499999999999999999.7", v1Subject)
    , ("$JS.ACK.ORDERS.C1.3.11.21.1499999999999999999.7.5", v1Subject)
    , ("$JS.ACK.ORDERS.C1.3.11x.21.1499999999999999999.7", v1Subject)
    , ("$JS.ACK.ORDERS.C1.3.11.21.7", v1Subject)
    , ("$JS.ACK.acc-eu.9yH2x.ORDERS.C2.4.12x.22.1599999999999999999.8",
       v2Subject) ]
  let refused := cases.all fun (text, _) => (AckAddress.parse? text).isNone
  let accepted := cases.all fun (_, control) => (AckAddress.parse? control).isSome
  let messages := cases.filterMap fun (text, _) =>
    match AckAddress.parse text with
    | .error message => some s!"{text}: {message}"
    | .ok _ => none
  check name (refused && accepted)
    s!"refused {refused}, accepted {accepted}; messages {repr messages}"

/-- The stream and consumer names are subject tokens, so an empty name, a `*`
and a `>` are refused.  Each refusal is paired with the otherwise identical
valid address accepted by the same parser in the same run, so the refusal is
attributable to the name token alone.  The v2 domain, account hash and
extension tokens stay opaque and are not validated. -/
def nameRefusals : IO Result :=
  let name := "an ack subject's stream and consumer names must be subject tokens"
  let cases : List (String × String) :=
    [ ("$JS.ACK..C1.1.2.3.4.5", "$JS.ACK.ORDERS.C1.1.2.3.4.5")
    , ("$JS.ACK.*.C1.1.2.3.4.5", "$JS.ACK.ORDERS.C1.1.2.3.4.5")
    , ("$JS.ACK.ORDERS.>.1.2.3.4.5", "$JS.ACK.ORDERS.C1.1.2.3.4.5")
    , ("$JS.ACK.ORDERS..1.2.3.4.5", "$JS.ACK.ORDERS.C1.1.2.3.4.5") ]
  let refused := cases.all fun (text, _) => (AckAddress.parse? text).isNone
  let accepted := cases.all fun (_, control) => (AckAddress.parse? control).isSome
  let messages := cases.filterMap fun (text, _) =>
    match AckAddress.parse text with
    | .error message => some s!"{text}: {message}"
    | .ok _ => none
  check name (refused && accepted)
    s!"refused {refused}, accepted {accepted}; messages {repr messages}"

/-! ## Acknowledgement bodies -/

/-- Every acknowledgement kind encodes its exact body bytes, including the
delayed negative acknowledgement's decimal nanosecond count written after
exactly one space. -/
def bodies : IO Result :=
  let name := "each ack kind encodes its exact body bytes"
  let cases : List (AckKind × String) :=
    [ (.ack, "+ACK")
    , (.nak, "-NAK")
    , (.nakWithDelay 5000000000, "-NAK {\"delay\": 5000000000}")
    , (.nakWithDelay 0, "-NAK {\"delay\": 0}")
    , (.inProgress, "+WPI")
    , (.term, "+TERM") ]
  let wrong := cases.filterMap fun (kind, text) =>
    if kind.body == text.toUTF8 then none
    else some s!"{repr kind} encoded {repr kind.body}, expected {repr text}"
  check name wrong.isEmpty (String.intercalate "; " wrong)

/-! ## Publish acknowledgements -/

/-- Decode a publish acknowledgement document, keeping the decoded value. -/
private def decode (text : String) : Option PubAckResult :=
  (PubAckResult.ofJsonString? text).toOption

/-- The success members bind to their own JSON members. -/
def successPresent : IO Result :=
  checkEq "a publish acknowledgement binds stream, sequence and duplicate"
    (some (PubAckResult.ok { stream := "ORDERS", seq := 42, duplicate := true }))
    (decode "{\"stream\":\"ORDERS\",\"seq\":42,\"duplicate\":true}")

/-- An omitted `duplicate` member decodes as `false`, not as an unknown value. -/
def duplicateDefault : IO Result :=
  checkEq "an omitted duplicate member decodes as false"
    (some (PubAckResult.ok { stream := "ORDERS", seq := 42, duplicate := false }))
    (decode "{\"stream\":\"ORDERS\",\"seq\":42}")

/-- A present `error` is the failure outcome even when the reply also carries a
stream name and a zero sequence, and `err_code` binds to its own member. -/
def errorEnvelope : IO Result :=
  checkEq
    "an error member with a stream and seq 0 decodes as a failure carrying the error"
    (some (PubAckResult.error
      { code := 503, err_code := some 10071, description := some "stream not found" }))
    (decode
      "{\"stream\":\"ORDERS\",\"seq\":0,\"error\":{\"code\":503,\"err_code\":10071,\"description\":\"stream not found\"}}")

/-- `err_code` accepts the largest `UInt16` and refuses the first value above
it, through the same decoder. -/
def errCodeBoundary : IO Result :=
  let name := "err_code accepts 65535 and refuses 65536 through the same decoder"
  let accepted :=
    decode "{\"error\":{\"code\":400,\"err_code\":65535}}" ==
      some (PubAckResult.error { code := 400, err_code := some 65535, description := none })
  let refused := (decode "{\"error\":{\"code\":400,\"err_code\":65536}}").isNone
  check name (refused && accepted) s!"refused {refused}, accepted {accepted}"

/-- Server extension members, including a `type` member this response does not
define, are ignored; the success members still bind to their own keys. -/
def extensions : IO Result :=
  let name := "unmodeled publish acknowledgement members are ignored"
  let json :=
    "{\"stream\":\"ORDERS\",\"seq\":42,\"domain\":\"d1\",\"val\":\"v\",\"batch\":\"b\",\"count\":2,\"type\":\"ignored\"}"
  checkEq name
    (some (PubAckResult.ok { stream := "ORDERS", seq := 42, duplicate := false }))
    (decode json)

/-- Each malformed acknowledgement is refused and the same decoder accepts a
minimal well-formed change of it in the same run, so a refusal is attributable
to the member the pair changes: a missing stream, a negative sequence, a
wrong-typed duplicate, a wrong-typed error code, and an absent error code. -/
def refusalsPubAck : IO Result :=
  let name :=
    "malformed publish acknowledgements are refused while the same decoder accepts a valid one"
  let cases : List (String × String) :=
    [ ("{\"seq\":42}", "{\"stream\":\"ORDERS\",\"seq\":42}")
    , ("{\"stream\":\"ORDERS\",\"seq\":-1}", "{\"stream\":\"ORDERS\",\"seq\":1}")
    , ("{\"stream\":\"ORDERS\",\"seq\":42,\"duplicate\":1}",
       "{\"stream\":\"ORDERS\",\"seq\":42,\"duplicate\":false}")
    , ("{\"error\":{\"code\":\"503\"}}", "{\"error\":{\"code\":503}}")
    , ("{\"error\":{}}", "{\"error\":{\"code\":400}}")
    , ("{\"error\":{\"code\":400,\"description\":7}}",
       "{\"error\":{\"code\":400,\"description\":\"boom\"}}")
    , ("{\"error\":{\"code\":400,\"err_code\":-1}}",
       "{\"error\":{\"code\":400,\"err_code\":0}}") ]
  let refused := cases.all fun (text, _) => (decode text).isNone
  let accepted := cases.all fun (_, control) => (decode control).isSome
  let messages := cases.filterMap fun (text, _) =>
    match PubAckResult.ofJsonString? text with
    | .error message => some s!"{text}: {message}"
    | .ok _ => none
  check name (refused && accepted)
    s!"refused {refused}, accepted {accepted}; messages {repr messages}"

/-- An API error encodes the members it holds and omits the absent ones. -/
def apiErrorEncode : IO Result :=
  let withCode :=
    (Lean.toJson ({ code := 400, err_code := some 65535, description := none } : ApiError)).compress
  let withDescription :=
    (Lean.toJson ({ code := 503, err_code := none, description := some "boom" } : ApiError)).compress
  check "an API error encodes its present members and omits the absent ones"
    (withCode == "{\"code\":400,\"err_code\":65535}" &&
      withDescription == "{\"code\":503,\"description\":\"boom\"}")
    s!"err_code form {withCode}, description form {withDescription}"

/-- Every acknowledgement and publish-acknowledgement check. -/
def run : IO (List Result) := do
  let v1 ← v1Fields
  let fields2 ← v2Fields
  let extension ← v2Extension
  let noDomain ← v2NoDomain
  let refused ← refusals
  let nameRefused ← nameRefusals
  let body ← bodies
  let success ← successPresent
  let duplicate ← duplicateDefault
  let error ← errorEnvelope
  let boundary ← errCodeBoundary
  let extra ← extensions
  let pubAckRefused ← refusalsPubAck
  let encoded ← apiErrorEncode
  return [v1, fields2, extension, noDomain, refused, nameRefused, body, success,
    duplicate, error, boundary, extra, pubAckRefused, encoded]

end NatsTest.JetStream.Ack
