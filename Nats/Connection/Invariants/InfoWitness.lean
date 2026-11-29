/-
  The fixed `INFO` object's own evaluations, and the credentials payload's.

  Two of these are support criteria rather than universal claims: the limit a
  literal `{"max_payload":8}` object carries, and the member list of the JWT
  payload a credentials file puts in front of the client.  Both are kernel
  evaluations over the literal bytes, so `decide +kernel` closes them without
  `native_decide`'s axiom.  The third instantiates the later-`INFO` replacement
  theorem on that fixed object, so the replacement has a concrete witness.
-/
import Nats.Connection.Invariants.Machine

namespace Nats
namespace Connection
namespace Invariants
namespace InfoWitness

/-! ## A decidable equality for `Except` -/

/-- Lean's `Except` carries no `DecidableEq`, and the fixed-input evaluations
below compare `Except` results.  This is the structural decision procedure: two
`ok`s and two `error`s are equal exactly when their payloads are, and the two
constructors never are. -/
instance instDecidableEqExcept {ε α} [DecidableEq ε] [DecidableEq α] :
    DecidableEq (Except ε α) :=
  fun a b =>
    match a, b with
    | .ok x, .ok y =>
      if h : x = y then isTrue (by rw [h])
      else isFalse (by intro hab; cases hab; exact h rfl)
    | .error x, .error y =>
      if h : x = y then isTrue (by rw [h])
      else isFalse (by intro hab; cases hab; exact h rfl)
    | .ok _, .error _ => isFalse (by intro hab; cases hab)
    | .error _, .ok _ => isFalse (by intro hab; cases hab)

/-! ## The fixed `INFO` object -/

/-- `Nats.Info.parse` on the literal `{"max_payload":8}` yields an `Info` whose
only set field is the payload limit `8`. -/
theorem info_parse_max_payload_eight :
    Nats.Info.parse "{\"max_payload\":8}".toUTF8 = .ok { maxPayload := some 8 } := by
  decide +kernel

/-! ## The credentials file's JWT payload -/

/-- The payload the credentials fixture's JWT carries, base64url-decoded.  Its
`sub` names the user NKey the file identifies. -/
def jwtPayload : String :=
  "{\"jti\":\"abcdef\",\"iat\":1700000000,\"sub\":\"UBIFCUSTKRKVMV2YLFNFWXC5LZPWAYLCMNSGKZTHNBUWU23MNVXG775D\",\"iss\":\"ADTEST\",\"name\":\"tester\"}"

/-- The fixture payload's top-level members, in wire order, each with its
value's raw JSON text.  The `sub` claim appears exactly once. -/
theorem jwt_payload_members :
    Nats.Info.members jwtPayload.toUTF8 =
      .ok [("jti", "\"abcdef\"".toUTF8), ("iat", "1700000000".toUTF8),
           ("sub", "\"UBIFCUSTKRKVMV2YLFNFWXC5LZPWAYLCMNSGKZTHNBUWU23MNVXG775D\"".toUTF8),
           ("iss", "\"ADTEST\"".toUTF8), ("name", "\"tester\"".toUTF8)] := by
  decide +kernel

/-- `Nats.Info.ofMembers` over those members: none is an `INFO` field, so every
member is skipped and the object keeps the protocol's defaults. -/
theorem jwt_payload_of_members :
    Nats.Info.ofMembers
      [("jti", "\"abcdef\"".toUTF8), ("iat", "1700000000".toUTF8),
       ("sub", "\"UBIFCUSTKRKVMV2YLFNFWXC5LZPWAYLCMNSGKZTHNBUWU23MNVXG775D\"".toUTF8),
       ("iss", "\"ADTEST\"".toUTF8), ("name", "\"tester\"".toUTF8)]
      = .ok ({} : Nats.Info.Info) := by
  decide +kernel

/-! ## The later `INFO`'s concrete witness -/

/-- A later `INFO` replacing the greeting's carried limit: a connected state
carries `4`, the fixed frame carries `8`, and the step's state carries `8`. -/
example :
    let state : State := { phase := .connected, policy := { maxPayload := some 4 } }
    (step state (.info "{\"max_payload\":8}")).state.policy.maxPayload = some 8 :=
  Machine.later_info_replaces_carried_max_payload
    { phase := .connected, policy := { maxPayload := some 4 } }
    "{\"max_payload\":8}" { maxPayload := some 8 } 8 rfl info_parse_max_payload_eight rfl

end InfoWitness
end Invariants
end Connection
end Nats
