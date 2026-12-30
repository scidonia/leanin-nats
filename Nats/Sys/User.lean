/-
  The user-info endpoint of nats-server v2.15.3's system-account request/reply
  family.

  The server subscribes internally on `$SYS.REQ.USER.*.INFO`
  (`server/events.go`) and every account has a service import mapping
  `$SYS.REQ.USER.INFO` to `$SYS.REQ.USER.<account>.INFO`, so a system or
  non-system connection can ask `$SYS.REQ.USER.INFO` for its own user
  information.  The handler (`userInfoReq`) answers from the
  `Nats-Request-Info` header that the account service import injects, which
  is why `$SYS.REQ.USER.INFO` reports the requesting connection's own user
  and account.  A direct publish to `$SYS.REQ.USER.<user>.INFO` bypasses that
  import: the system account's internal subscription answers it with a typed
  `UserInfo` whose `user` and `account` are empty and whose optional members
  are absent, while a non-system account has no interest in the wildcard
  subject and gets no reply.  The targeted subject form is still a valid
  publishable subject, not an impersonation.
  Both requests carry an empty body.

  The reply is a `ServerAPIResponse` envelope `{"server": ServerInfo, "data":
  UserInfo}`; a request-info failure answers `error.code = 400` with no
  description.  `UserInfo` (`server/events.go`) requires `user` and `account`
  strings and carries optional `account_name`, `user_name`, `permissions` and
  `expires` (a Go `time.Duration` in integer nanoseconds, omitted when zero).
  `Permissions` (`server/auth.go`) carries required `publish` and `subscribe`
  `SubjectPermission` objects (whose optional `allow` and `deny` arrays are
  string arrays defaulting to empty when omitted) and an optional `responses`
  `ResponsePermission {max, ttl}` where `ttl` is a duration in integer
  nanoseconds.  The user-info `SubjectPermission` lives in this module's
  namespace and is distinct from `Nats.Sys.Server.SubjectPermission`, whose
  `allow` and `deny` are optional route/detail entries.

  Both helpers send an empty payload and are allowed from every account
  context, because the server answers for the requesting connection itself.
  The malformed and server-error classifications are the shared envelope's:
  a present `error` decides failure first, a success requires both `server`
  and `data`, and a present optional member with the wrong type or `null` is
  refused.
-/
import Lean.Data.Json
import Nats.Sys.Common

namespace Nats
namespace Sys
namespace User

open Lean
open Nats.Sys.Decode

/-! ## Subjects -/

/-- The requesting user's own user-info subject `$SYS.REQ.USER.INFO`, mapped
by every account's service import to `$SYS.REQ.USER.<account>.INFO`. -/
def userInfoSubject : String := "$SYS.REQ.USER.INFO"

/-- The targeted subject form `$SYS.REQ.USER.<user>.INFO`.

The builder only checks that the token is a single subject token.  In
nats-server v2.15.3 a direct request on this form does not carry the
service-import `Nats-Request-Info` header, so the system-account handler
answers with an empty `user` and `account` and a non-system account has no
interest; it never selects or impersonates the named user. -/
def userInfoForSubject? (user : String) : Except String String := do
  let token ← requireToken "user" user
  pure s!"$SYS.REQ.USER.{token}.INFO"

/-! ## Permission and user-info models -/

/-- One publish or subscribe subject permission in a user's effective
permissions (`SubjectPermission` in `server/auth.go`).

This is the user-info shape, with `allow` and `deny` defaulting to empty
arrays when the server omits them; it is distinct from
`Nats.Sys.Server.SubjectPermission`. -/
structure SubjectPermission where
  /-- Allowed subjects, empty when the server omits the member. -/
  allow : Array String := #[]
  /-- Denied subjects, empty when the server omits the member. -/
  deny : Array String := #[]
  deriving Repr, DecidableEq, BEq

namespace SubjectPermission

/-- Decode a user-info subject permission; both `allow` and `deny` are
optional string arrays, and a present wrong-typed or `null` member is
refused.  Unknown members are ignored. -/
def ofJson? (json : Json) : Except String SubjectPermission := do
  requireObject "subject permission" json
  let allow? ← optionalStringArrayMember "subject permission" "allow" json
  let deny? ← optionalStringArrayMember "subject permission" "deny" json
  pure { allow := allow?.getD #[], deny := deny?.getD #[] }

/-- Decode a user-info subject permission from a JSON document. -/
def ofJsonString? (text : String) : Except String SubjectPermission :=
  Json.parse text >>= ofJson?

instance : FromJson SubjectPermission := ⟨ofJson?⟩

end SubjectPermission

/-- The response permission for replies to request subjects (`ResponsePermission`
in `server/auth.go`): `max` is the maximum response count and `ttl` is a Go
`time.Duration` in integer nanoseconds. -/
structure ResponsePermission where
  /-- The maximum number of responses allowed. -/
  max : Int
  /-- The permission's lifetime in nanoseconds. -/
  ttl : Nat
  deriving Repr, DecidableEq, BEq

namespace ResponsePermission

/-- Decode a response permission; `max` is a required integer and `ttl` a
required nonnegative integer of nanoseconds.  Unknown members are ignored. -/
def ofJson? (json : Json) : Except String ResponsePermission := do
  requireObject "response permission" json
  let max ← intMember "response permission" "max" json
  let ttl ← natMember "response permission" "ttl" json
  pure { max := max, ttl := ttl }

/-- Decode a response permission from a JSON document. -/
def ofJsonString? (text : String) : Except String ResponsePermission :=
  Json.parse text >>= ofJson?

instance : FromJson ResponsePermission := ⟨ofJson?⟩

end ResponsePermission

/-- A user's effective permissions (`Permissions` in `server/auth.go`).

When the server reports permissions it emits both `publish` and `subscribe`
objects (each may have empty `allow`/`deny`); `responses` is present only when
a response permission is configured. -/
structure Permissions where
  /-- The publish subject permission. -/
  publish : SubjectPermission
  /-- The subscribe subject permission. -/
  subscribe : SubjectPermission
  /-- The response permission, when configured. -/
  responses : Option ResponsePermission := none
  deriving Repr, DecidableEq, BEq

namespace Permissions

/-- Decode `Permissions`; `publish` and `subscribe` are required
`SubjectPermission` objects, `responses` is an optional `ResponsePermission`
object, and a present wrong-typed or `null` member is refused.  Unknown
members are ignored. -/
def ofJson? (json : Json) : Except String Permissions := do
  requireObject "permissions" json
  let publish ← decodedMember "permissions" "publish" json
  let subscribe ← decodedMember "permissions" "subscribe" json
  let responses ← optionalDecodedMember "permissions" "responses" json
  pure { publish := publish, subscribe := subscribe, responses := responses }

/-- Decode `Permissions` from a JSON document. -/
def ofJsonString? (text : String) : Except String Permissions :=
  Json.parse text >>= ofJson?

instance : FromJson Permissions := ⟨ofJson?⟩

end Permissions

/-- The user-info reply data (`UserInfo` in `server/events.go`).

`user` and `account` are required strings.  `account_name`, `user_name`,
`permissions` and `expires` are optional; `expires` is a Go `time.Duration` in
integer nanoseconds and is omitted when zero.  A present optional member must
have its exact type (a present `null` is refused), and unknown members are
ignored. -/
structure UserInfo where
  /-- The requesting user's identity. -/
  user : String
  /-- The requesting account's identity. -/
  account : String
  /-- The account's display name, when reported. -/
  account_name : Option String := none
  /-- The user's display name, when reported. -/
  user_name : Option String := none
  /-- The effective permissions, when the user has a permission set. -/
  permissions : Option Permissions := none
  /-- The claim expiration in nanoseconds, when nonzero. -/
  expires : Option Int := none
  deriving Repr, DecidableEq, BEq

namespace UserInfo

/-- Decode `UserInfo`; `user` and `account` are required strings, the four
optional members are optional and strictly typed, and unknown members are
ignored. -/
def ofJson? (json : Json) : Except String UserInfo := do
  requireObject "user info" json
  let user ← stringMember "user info" "user" json
  let account ← stringMember "user info" "account" json
  let account_name ← optionalStringMember "user info" "account_name" json
  let user_name ← optionalStringMember "user info" "user_name" json
  let permissions ← optionalDecodedMember "user info" "permissions" json
  let expires ← optionalIntMember "user info" "expires" json
  pure
    { user := user
      account := account
      account_name := account_name
      user_name := user_name
      permissions := permissions
      expires := expires }

/-- Decode `UserInfo` from a JSON document. -/
def ofJsonString? (text : String) : Except String UserInfo :=
  Json.parse text >>= ofJson?

instance : FromJson UserInfo := ⟨ofJson?⟩

end UserInfo

/-- The decoded `ServerAPIResponse` envelope of a user-info reply: a success
carries the answering server and the decoded `UserInfo`, and a refusal carries
the server's error. -/
abbrev UserInfoResponse := ServerEnvelope UserInfo

namespace UserInfoResponse

/-- Decode a user-info envelope: a present `error` member decides failure
first, and a success requires both `server` and `data` decoded strictly as
`UserInfo`. -/
def ofJson? (json : Json) : Except String UserInfoResponse :=
  decodeEnvelope "user info response" UserInfo.ofJson? json

/-- Decode a user-info envelope from a JSON document. -/
def ofJsonString? (text : String) : Except String UserInfoResponse :=
  Json.parse text >>= ofJson?

end UserInfoResponse

/-! ## User-info helpers -/

/-- Send one empty-body user-info request and decode the reply envelope.

The request payload is empty.  A server error envelope becomes
`.serverError`, and a reply that is not UTF-8 JSON or whose envelope or data
does not decode is `.malformed`.  No context guard is applied: both subject
forms answer for the requesting connection and are valid from every declared
account context. -/
private def requestUserInfo {transportError : Type}
    (client : Client transportError) (subject : String) :
    IO (Except (Error transportError) UserInfo) := do
  match ← Client.requestRaw client subject ByteArray.empty with
  | .error error => return .error error
  | .ok message =>
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      return .error (.malformed
        s!"user info response is not UTF-8 text: {message.payload.size} bytes")
    | some text =>
      match Json.parse text with
      | .error message => return .error (.malformed message)
      | .ok json =>
        match UserInfoResponse.ofJson? json with
        | .error message => return .error (.malformed message)
        | .ok (.serverError error) => return .error (.serverError error)
        | .ok (.ok _ data) => return .ok data

/-- Request the requesting connection's own user info on `$SYS.REQ.USER.INFO`.

The request body is empty; the helper is allowed from every account context
and classifies the reply envelope into `.serverError` or `.malformed`. -/
def userInfo {transportError : Type} (client : Client transportError) :
    IO (Except (Error transportError) UserInfo) :=
  requestUserInfo client userInfoSubject

/-- Request user info on the targeted subject form
`$SYS.REQ.USER.<user>.INFO`.

The user token is validated as one subject token before any exchange, checked
through `userInfoForSubject?`; the request body is empty and the helper is
allowed from every account context.  The server's v2.15.3 handler only
populates identity from the `Nats-Request-Info` header injected by the account
service import, which a direct publish to this form bypasses: from the system
account the reply is a typed `UserInfo` with empty `user` and `account` and no
optional members, and from a non-system account the request has no responder.
This helper therefore does not fetch the named user's identity; use
`userInfo` for the requesting connection's own identity. -/
def userInfoFor {transportError : Type} (client : Client transportError)
    (user : String) : IO (Except (Error transportError) UserInfo) := do
  match userInfoForSubject? user with
  | .error message => return .error (.invalidRequest message)
  | .ok subject => requestUserInfo client subject

end User
end Sys
end Nats
