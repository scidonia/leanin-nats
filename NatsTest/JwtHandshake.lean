/-
  Checks for a NATS client application's JWT handshake at the core connection
  interface: the application supplies a credential, receives the server's first
  `INFO`, and the machine emits `CONNECT`.

  The checks are driven by literal server bytes and a pure deterministic
  signer; no socket, broker, network, clock, filesystem or randomness is
  involved.
-/
import Nats.Connection
import NatsTest.Auth
import NatsTest.Harness

namespace NatsTest.JwtHandshake

open NatsTest
open Nats.Connection
open Nats.Wire

/-- A string's bytes, spelled the way a check reads its input. -/
def bytes (s : String) : Bytes := s.toUTF8

/-- The bytes the machine asked a transport to send, in order. -/
def sends (outcome : Outcome) : List Bytes :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .send frame => some frame
    | _ => none)

/-- The `CONNECT` options object's mandatory members, before the auth fields.

Spelled out here rather than derived from the machine, so an expectation cannot
agree with a wrong serialization by construction. -/
def options (extra : String) : String :=
  "{\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"name\":\"\",\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1" ++ extra ++ "}"

/-- The `CONNECT` command carrying `options`. -/
def connectCommand (extra : String) : Bytes :=
  bytes ("CONNECT " ++ options extra ++ "\r\n")

/-- Hand the server's first `INFO` to a freshly initialized connection that holds
`credential` and answers the greeting with `signer`. -/
def greet (info : String) (credential : Credential) (signer : Nats.Auth.Signer) :
    Except String Outcome :=
  feed (start (some credential) signer) (bytes s!"INFO {info}\r\n")

/-! ## A seeded JWT connects with its signature and no NKey -/

/-- A greeting that demands a credential and carries the nonce to sign. -/
def seededInfo : String :=
  "{\"auth_required\":true,\"nonce\":\"nonce1\",\"proto\":1,\"max_payload\":100}"

/-- The application initializes a connection with the JWT credential whose
decoded user seed signs the greeting's nonce, then receives the first `INFO`:
`CONNECT` binds the exact supplied JWT to `jwt`, the signer's result for that
seed and nonce to `sig`, and carries no `nkey`. -/
def seededJwtBindsJwtAndSignature : IO Result :=
  let name :=
    "a seeded JWT CONNECT binds the supplied JWT and the signature for its seed and nonce, with no nkey"
  match Nats.Auth.decodeSeed NatsTest.Auth.goodSeed with
  | .error message => check name false s!"the user seed fixture does not decode: {message}"
  | .ok seed =>
    match greet seededInfo (.jwt NatsTest.Auth.jwt (some seed))
        NatsTest.Auth.signWithFixtureSeed with
    | .error message => check name false s!"expected a handshake, got error: {message}"
    | .ok outcome =>
      let signature := NatsTest.Auth.fixtureSignature "nonce1"
      let expected := connectCommand
        s!",\"echo\":false,\"jwt\":\"{NatsTest.Auth.jwt}\",\"sig\":\"{signature}\""
      check name (sends outcome == [expected])
        s!"effects {repr outcome.effects}, phase {repr outcome.state.phase}"

/-! ## A bearer JWT connects without a nonce -/

/-- A greeting that demands a credential but carries no nonce to sign. -/
def bearerInfo : String :=
  "{\"auth_required\":true,\"proto\":1,\"max_payload\":100}"

/-- A signer that must not be reached: a bearer JWT needs no signature. -/
def signerMustNotRun : Nats.Auth.Signer := fun _ _ =>
  .error "the signer was called for a bearer JWT"

/-- The application initializes a connection with the JWT credential that has no
seed and receives a first `INFO` without a nonce: `CONNECT` binds that JWT to
`jwt` and contains neither `nkey` nor `sig`, and the signer is never called. -/
def bearerJwtSendsOnlyTheJwt : IO Result :=
  let name :=
    "a bearer JWT CONNECT binds the supplied JWT and has neither nkey nor sig, needing no nonce"
  let expected := connectCommand
    s!",\"echo\":false,\"jwt\":\"{NatsTest.Auth.jwt}\""
  match greet bearerInfo (.jwt NatsTest.Auth.jwt none) signerMustNotRun with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name (sends outcome == [expected])
      s!"effects {repr outcome.effects}, phase {repr outcome.state.phase}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ seededJwtBindsJwtAndSignature
  , bearerJwtSendsOnlyTheJwt
  ].mapM id

end NatsTest.JwtHandshake
