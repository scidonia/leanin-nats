/-
  The account claims endpoints of nats-server v2.15.3's system-account
  request/reply family.

  The `$SYS.REQ.CLAIMS.*` and `$SYS.REQ.ACCOUNT.<account>.CLAIMS.*` handlers
  are registered by the directory account resolvers (`DirAccResolver` and
  `CacheDirAccResolver`, `server/accounts.go`), so a server using a full or
  cache directory resolver answers them:

  * `$SYS.REQ.CLAIMS.UPDATE` carries the raw account JWT text (not JSON) and
    answers a `ServerAPIClaimUpdateResponse` envelope.  Success carries
    `data: {account?, code?, message?}` (typically `code = 200`, message
    `"jwt updated"`); failure carries `error: {account?, code, description?}`
    (typically `code = 500`, description `"jwt update resulted in error - …"`,
    with `account = "n/a"` for an undecodable JWT).  A malformed claim payload
    is therefore a typed claim-update rejection, not a transport malformed
    response.
  * `$SYS.REQ.ACCOUNT.<account>.CLAIMS.UPDATE` is the same raw JWT request and
    response, additionally requiring the JWT's subject to equal `<account>`
    (`"subject does not match jwt content"` otherwise).
  * `$SYS.REQ.ACCOUNT.<account>.CLAIMS.LOOKUP` has an empty request body and
    answers the raw JWT text, or an empty payload when the resolver has no
    claim for the account.  The subject is not a queue subscription, so
    several servers may answer; the helper reads one reply and returns
    `Option String`: an empty payload is `none`, and a nonempty payload must be
    UTF-8 and a three-segment JWT with a `sub` claim (checked by
    `Nats.Auth.jwtSubject`), otherwise it is `.malformed`.
  * `$SYS.REQ.CLAIMS.LIST` ignores the request body and answers
    `{server, data: [<account public keys>]}`; a store error produces no reply
    rather than an error member.
  * `$SYS.REQ.CLAIMS.DELETE` carries a raw generic JWT minted by the caller:
    it must be self-signed by the operator (`sub == iss`), trusted by the
    resolver, carry `data.accounts` as an array of valid account public keys,
    and name no system account; the resolver must also have `allow_delete`
    enabled.  It answers the same claim-update envelope as `UPDATE`.
  * `$SYS.REQ.CLAIMS.PACK` carries a raw 32-byte SHA-256 hash, or an empty
    payload to request every claim.  The queue-group responder streams one
    message per account with payload text `<accountPublicKey>|<jwt>` and ends
    with an empty-payload terminator; when the supplied hash matches the
    store's hash the only message is the empty terminator.  The helper
    collects until the first empty payload within the client's timeout, so a
    stream with no terminator settles as `.timeout`.

  The account name in `$SYS.REQ.ACCOUNT.<account>.CLAIMS.*` is one subject
  token and is refused as invalid before any exchange.  Every helper is a
  system-account operation and refuses a declared non-system account context
  with `permissionDenied` before any exchange.  No helper mints, signs or
  verifies a JWT: payloads are caller-supplied wire text and responses are
  the server's own.
-/
import Lean.Data.Json
import Nats.Auth
import Nats.Sys.Common

namespace Nats
namespace Sys
namespace Claims

open Lean
open Nats.Sys.Decode

/-! ## Claim subjects -/

/-- The update subject `$SYS.REQ.CLAIMS.UPDATE`, carrying the raw account JWT
text for the resolver to store. -/
def claimsUpdateSubject : String := "$SYS.REQ.CLAIMS.UPDATE"

/-- The list subject `$SYS.REQ.CLAIMS.LIST`, answering the stored account
public keys. -/
def claimsListSubject : String := "$SYS.REQ.CLAIMS.LIST"

/-- The delete subject `$SYS.REQ.CLAIMS.DELETE`, carrying a raw signed generic
JWT naming the accounts to delete. -/
def claimsDeleteSubject : String := "$SYS.REQ.CLAIMS.DELETE"

/-- The pack subject `$SYS.REQ.CLAIMS.PACK`, streaming `<account>|<jwt>` lines
and an empty-payload terminator. -/
def claimsPackSubject : String := "$SYS.REQ.CLAIMS.PACK"

/-- Build one account-scoped claims subject after validating the account as a
single subject token. -/
private def accountClaimsSubject? (account endpoint : String) :
    Except String String := do
  let token ← requireToken "account" account
  pure s!"$SYS.REQ.ACCOUNT.{token}.CLAIMS.{endpoint}"

/-- The account lookup subject
`$SYS.REQ.ACCOUNT.<account>.CLAIMS.LOOKUP`. -/
def accountClaimsLookupSubject? (account : String) : Except String String :=
  accountClaimsSubject? account "LOOKUP"

/-- The account update subject
`$SYS.REQ.ACCOUNT.<account>.CLAIMS.UPDATE`. -/
def accountClaimsUpdateSubject? (account : String) : Except String String :=
  accountClaimsSubject? account "UPDATE"

/-! ## Claim-update response models -/

/-- The success `data` object of a claim update (`ClaimUpdateStatus` in
`server/accounts.go`): `account` and `message` are strings, `code` is an
integer, and each member is omitted when the server leaves it zero. -/
structure ClaimUpdateStatus where
  /-- The account public key or name the status describes, when reported. -/
  account : Option String := none
  /-- The HTTP-like status code, when reported. -/
  code : Option Int := none
  /-- The human-readable status message, when reported. -/
  message : Option String := none
  deriving Repr, DecidableEq, BEq

namespace ClaimUpdateStatus

/-- Decode the claim-update status; every modeled member is optional and a
present one must carry its exact JSON type.  Unknown members are ignored. -/
def ofJson? (json : Json) : Except String ClaimUpdateStatus := do
  requireObject "claim update status" json
  let account ← optionalStringMember "claim update status" "account" json
  let code ← optionalIntMember "claim update status" "code" json
  let message ← optionalStringMember "claim update status" "message" json
  pure { account := account, code := code, message := message }

/-- Decode the claim-update status from a JSON document. -/
def ofJsonString? (text : String) : Except String ClaimUpdateStatus :=
  Json.parse text >>= ofJson?

instance : FromJson ClaimUpdateStatus := ⟨ofJson?⟩

end ClaimUpdateStatus

/-- The failure `error` object of a claim update (`ClaimUpdateError` in
`server/accounts.go`): `code` is required, while `account` and `description`
are strings omitted when unset.  This is the claim-update rejection shape, not
the generic `ApiError` with an optional `err_code`. -/
structure ClaimUpdateError where
  /-- The account public key, name, or `"n/a"` for an undecodable JWT. -/
  account : Option String := none
  /-- The required HTTP-like failure code. -/
  code : Int
  /-- The human-readable failure description, when reported. -/
  description : Option String := none
  deriving Repr, DecidableEq, BEq

namespace ClaimUpdateError

/-- Decode the claim-update error; `code` is a required integer and `account`
and `description` are optional strings.  Unknown members are ignored. -/
def ofJson? (json : Json) : Except String ClaimUpdateError := do
  requireObject "claim update error" json
  let account ← optionalStringMember "claim update error" "account" json
  let code ← intMember "claim update error" "code" json
  let description ←
    optionalStringMember "claim update error" "description" json
  pure { account := account, code := code, description := description }

/-- Decode the claim-update error from a JSON document. -/
def ofJsonString? (text : String) : Except String ClaimUpdateError :=
  Json.parse text >>= ofJson?

instance : FromJson ClaimUpdateError := ⟨ofJson?⟩

end ClaimUpdateError

/-- The closed outcome of a claim update, delete or account update: an
accepted status or a rejected claim-update error. -/
inductive ClaimUpdateResult where
  /-- The resolver accepted the claim and answered a status object. -/
  | accepted (status : ClaimUpdateStatus)
  /-- The resolver rejected the claim and answered a claim-update error. -/
  | rejected (error : ClaimUpdateError)
  deriving Repr, DecidableEq, BEq

/-- A decoded `ServerAPIClaimUpdateResponse` envelope: the answering server
and the accepted-status or rejected-error result. -/
structure ClaimUpdateResponse where
  /-- The answering server's identity. -/
  server : ServerInfo
  /-- The closed accepted or rejected outcome. -/
  result : ClaimUpdateResult
  deriving Repr, DecidableEq, BEq

namespace ClaimUpdateResponse

/-- Decode a claim-update reply.

`error` is classified first: a present `error` member is decoded strictly as
`ClaimUpdateError` and decides `.rejected` whatever `data` carries, so a
present-and-malformed `data` is not read.  The envelope's `server` is required
and strictly decoded.  Without `error`, `data` is required and decoded strictly
as `ClaimUpdateStatus` for `.accepted`.  A malformed `error` or `data` member
is refused; unknown members are ignored. -/
def ofJson? (json : Json) : Except String ClaimUpdateResponse := do
  requireObject "claim update response" json
  let server ← decodedMember "claim update response" "server" json
  match json.getObjVal? "error" with
  | .ok errorJson =>
    match ClaimUpdateError.ofJson? errorJson with
    | .ok error => pure { server := server, result := .rejected error }
    | .error message =>
      throw s!"claim update response member error: {message}"
  | .error _ =>
    let dataJson ← member "claim update response" json "data"
    match ClaimUpdateStatus.ofJson? dataJson with
    | .ok status => pure { server := server, result := .accepted status }
    | .error message =>
      throw s!"claim update response member data: {message}"

/-- Decode a claim-update reply from a JSON document. -/
def ofJsonString? (text : String) : Except String ClaimUpdateResponse :=
  Json.parse text >>= ofJson?

instance : FromJson ClaimUpdateResponse := ⟨ofJson?⟩

end ClaimUpdateResponse

/-- The `CLAIMS.LIST` response: the answering server and the stored account
public keys.  The server emits no `error` member for this endpoint; a store
error produces no reply at all. -/
structure ClaimListResponse where
  /-- The answering server's identity. -/
  server : ServerInfo
  /-- The stored account public keys, in the order the server packed them. -/
  data : Array String
  deriving Repr, DecidableEq, BEq

namespace ClaimListResponse

/-- A required array member whose elements must all be strings. -/
private def stringArrayMember (label key : String) (json : Json) :
    Except String (Array String) := do
  let elements ← arrayMember label key json
  elements.mapM fun element =>
    match element.getStr? with
    | .ok text => pure text
    | .error _ =>
      throw s!"{label} member {key} elements must be strings, got {element.compress}"

/-- Decode the claim list response; `server` and the string array `data` are
required and typed, and unknown members are ignored. -/
def ofJson? (json : Json) : Except String ClaimListResponse := do
  requireObject "claim list response" json
  let server ← decodedMember "claim list response" "server" json
  let data ← stringArrayMember "claim list response" "data" json
  pure { server := server, data := data }

/-- Decode the claim list response from a JSON document. -/
def ofJsonString? (text : String) : Except String ClaimListResponse :=
  Json.parse text >>= ofJson?

instance : FromJson ClaimListResponse := ⟨ofJson?⟩

end ClaimListResponse

/-! ## Claim request payloads -/

/-- A raw signed generic JWT payload for `$SYS.REQ.CLAIMS.DELETE`.

The server decodes the payload with `jwt.DecodeGeneric` and requires:

* the resolver was configured with `allow_delete`;
* the JWT is self-signed by the operator (`sub == iss`);
* the issuer is a trusted operator key of the resolver;
* `data.accounts` is an array of valid account public keys, and none of them
  names the system account.

The request is sent as the raw JWT text, not as JSON.  This module neither
mints nor signs the JWT; the caller supplies one it already holds. -/
structure ClaimDeleteRequest where
  /-- The raw generic JWT text, sent as the request payload. -/
  jwt : String
  deriving Repr, DecidableEq, BEq

/-- One entry of the `$SYS.REQ.CLAIMS.PACK` stream: the line
`<accountPublicKey>|<jwt>` the resolver writes per stored account. -/
structure PackEntry where
  /-- The account public key before the `|` separator. -/
  account : String
  /-- The JWT text after the `|` separator. -/
  jwt : String
  deriving Repr, DecidableEq, BEq

namespace PackEntry

/-- Decode one pack stream line `<account>|<jwt>`.

The line must carry exactly one `|` separator with a nonempty account key
before it and a nonempty JWT text after it; a line with another separator
count or an empty side is refused. -/
def ofLine? (line : String) : Except String PackEntry :=
  match line.splitOn "|" with
  | [account, jwt] =>
    if account.isEmpty then
      throw "pack entry has an empty account"
    else if jwt.isEmpty then
      throw "pack entry has an empty JWT"
    else
      pure { account := account, jwt := jwt }
  | parts =>
    throw s!"pack entry must be <account>|<jwt>, got {parts.length} pipe-separated parts"

/-- Decode one pack stream line from its payload bytes: UTF-8 text is
required before the line shape is checked. -/
def ofPayload? (label : String) (payload : ByteArray) :
    Except String PackEntry :=
  match String.fromUTF8? payload with
  | none => throw s!"{label} is not UTF-8 text: {payload.size} bytes"
  | some text => ofLine? text

end PackEntry

/-! ## Claim helpers -/

/-- The hash length of a `$SYS.REQ.CLAIMS.PACK` request: a SHA-256 digest, or
an empty payload to request every claim. -/
private def packHashBytes : Nat := 32

/-- Send one raw JWT claim update and decode its typed claim-update response.

The payload is the raw JWT text (not JSON).  A server reply that is not UTF-8
JSON or does not decode as `ClaimUpdateResponse` is `.malformed`; a server
claim-update rejection is `.ok` with a `.rejected` result rather than a
transport error. -/
private def requestClaimUpdate {transportError : Type}
    (client : Client transportError) (label subject jwt : String) :
    IO (Except (Error transportError) ClaimUpdateResponse) := do
  match ← Client.requestRaw client subject jwt.toUTF8 with
  | .error error => return .error error
  | .ok message =>
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      return .error (.malformed
        s!"{label} is not UTF-8 text: {message.payload.size} bytes")
    | some text =>
      match Json.parse text with
      | .error message => return .error (.malformed message)
      | .ok json =>
        match ClaimUpdateResponse.ofJson? json with
        | .error message => return .error (.malformed message)
        | .ok response => return .ok response

/-- Update one account claim on `$SYS.REQ.CLAIMS.UPDATE`.

The request payload is the raw account JWT text (not JSON), and the reply is
decoded into the closed accepted-status or rejected-error result.  A malformed
claim payload is the server's typed `.rejected` claim-update response. -/
def updateClaim {transportError : Type} (client : Client transportError)
    (jwt : String) :
    IO (Except (Error transportError) ClaimUpdateResponse) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  requestClaimUpdate client "claim update response" claimsUpdateSubject jwt

/-- Update one named account's claim on
`$SYS.REQ.ACCOUNT.<account>.CLAIMS.UPDATE`.

The account name must be one subject token, checked before any exchange; the
request payload is the raw account JWT text and the server also requires the
JWT's subject to equal that account.  The reply is decoded into the closed
accepted-status or rejected-error result. -/
def accountUpdateClaim {transportError : Type} (client : Client transportError)
    (account : String) (jwt : String) :
    IO (Except (Error transportError) ClaimUpdateResponse) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match accountClaimsUpdateSubject? account with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    requestClaimUpdate client "claim update response" subject jwt

/-- List the resolver's stored account public keys on `$SYS.REQ.CLAIMS.LIST`.

The request payload is empty (the server ignores the body).  The reply is
`{server, data: [<account public keys>]}`; a server store error sends no reply,
which settles as the client's typed `.timeout` or `.noResponders`. -/
def listClaims {transportError : Type} (client : Client transportError) :
    IO (Except (Error transportError) ClaimListResponse) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match ← Client.requestRaw client claimsListSubject ByteArray.empty with
  | .error error => return .error error
  | .ok message =>
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      return .error (.malformed
        s!"claim list response is not UTF-8 text: {message.payload.size} bytes")
    | some text =>
      match Json.parse text with
      | .error message => return .error (.malformed message)
      | .ok json =>
        match ClaimListResponse.ofJson? json with
        | .error message => return .error (.malformed message)
        | .ok response => return .ok response

/-- Look up one account's stored JWT on
`$SYS.REQ.ACCOUNT.<account>.CLAIMS.LOOKUP`.

The account name must be one subject token, checked before any exchange, and
the request payload is empty.  An empty reply payload means the resolver has no
claim for the account and yields `none`.  A nonempty payload must be UTF-8 and
a three-segment JWT carrying a `sub` claim (`Nats.Auth.jwtSubject`); anything
else is `.malformed`. -/
def lookupClaim {transportError : Type} (client : Client transportError)
    (account : String) :
    IO (Except (Error transportError) (Option String)) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match accountClaimsLookupSubject? account with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← Client.requestRaw client subject ByteArray.empty with
    | .error error => return .error error
    | .ok message =>
      if message.payload.size == 0 then
        return .ok none
      else
        match String.fromUTF8? message.payload.toByteArray with
        | none =>
          return .error (.malformed
            s!"claim lookup response is not UTF-8 text: \
              {message.payload.size} bytes")
        | some text =>
          match Nats.Auth.jwtSubject text with
          | .error message =>
            return .error (.malformed
              s!"claim lookup response is not a valid JWT: {message}")
          | .ok _ => return .ok (some text)

/-- Delete the accounts named by a raw signed generic JWT on
`$SYS.REQ.CLAIMS.DELETE`.

The payload is the caller-supplied raw JWT text (`ClaimDeleteRequest` records
the server's self-signed, trusted, non-system-account requirements); the reply
is the same closed accepted-status or rejected-error claim-update response as
`updateClaim`.  A malformed or untrusted JWT is the server's typed `.rejected`
response. -/
def deleteClaimsRaw {transportError : Type} (client : Client transportError)
    (request : ClaimDeleteRequest) :
    IO (Except (Error transportError) ClaimUpdateResponse) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  requestClaimUpdate client "claim delete response" claimsDeleteSubject
    request.jwt

/-- Whether a collected message is the server's status-503 no-responders
reply. -/
private def isNoRespondersReply (message : Nats.Msg) : Bool :=
  match message.headers with
  | some block => Nats.Headers.isNoResponders block
  | none => false

/-- Decode pack stream messages until the first empty-payload terminator.

Returns the decoded entries before the terminator and whether a terminator was
seen.  A nonempty message that is not UTF-8 text or does not decode as a
`<account>|<jwt>` line is `.malformed` naming the entry's index; messages after
the terminator are not read. -/
private def decodePackMessages {transportError : Type} (label : String) :
    List Nats.Msg → Nat →
      Except (Error transportError) (List PackEntry × Bool)
  | [], _ => .ok ([], false)
  | message :: rest, index =>
    if message.payload.size == 0 then
      .ok ([], true)
    else
      match String.fromUTF8? message.payload.toByteArray with
      | none =>
        .error (.malformed
          s!"{label} entry {index} is not UTF-8 text: \
            {message.payload.size} bytes")
      | some text =>
        match PackEntry.ofLine? text with
        | .error message =>
          .error (.malformed s!"{label} entry {index}: {message}")
        | .ok entry =>
          match decodePackMessages label rest (index + 1) with
          | .error error => .error error
          | .ok (entries, terminated) => .ok (entry :: entries, terminated)

/-- Collect the resolver's claim pack on `$SYS.REQ.CLAIMS.PACK`.

The request payload is a raw 32-byte SHA-256 hash, or empty to request every
claim; any other payload length is refused as `.invalidRequest` before
collection.  The queue-group responder streams `<account>|<jwt>` lines and
ends with an empty-payload terminator, so the collection stops at the first
empty payload within the client's `timeoutMs` (`stopOnEmpty := true`).  A
stream with no terminator, no replies, or a terminator past the deadline is
`.timeout`; a single status-503 reply is `.noResponders`, a transport failure
is `.transport`, and an unreadable or malformed entry is `.malformed`. -/
def packClaims {transportError : Type} (client : Client transportError)
    (hash : ByteArray := ByteArray.empty) :
    IO (Except (Error transportError) (Array PackEntry)) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  if hash.size != 0 && hash.size != packHashBytes then
    return .error (.invalidRequest
      s!"claims pack hash must be {packHashBytes} bytes or empty, got {hash.size} bytes")
  let exchange : CollectExchange :=
    { subject := claimsPackSubject
      payload := hash
      timeoutMs := client.timeoutMs
      stopOnEmpty := true }
  match ← client.host.collect exchange with
  | .error error => return .error (.transport error)
  | .ok messages =>
    if messages.size == 0 then
      return .error .timeout
    else if messages.size == 1 && isNoRespondersReply messages[0]! then
      return .error .noResponders
    else
      match decodePackMessages "claims pack response" messages.toList 0 with
      | .error error => return .error error
      | .ok (entries, terminated) =>
        if terminated then
          return .ok entries.toArray
        else
          return .error .timeout

end Claims
end Sys
end Nats
