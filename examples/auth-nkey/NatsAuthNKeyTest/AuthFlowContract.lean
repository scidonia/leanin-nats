/-
  The three authentication flows at the TCP transport's public start boundary,
  against a literal local peer.

  Each scenario is independent: it constructs one credential with the package,
  starts the real `Nats.Transport.TCP.Client.start` with that credential, and
  compares the authentication fields the peer parsed out of the `CONNECT` object
  with the exact expected pairs.  The comparison is on parsed structure, so a
  field that is missing, extra, empty or rewritten fails even when the rest of
  the line looks right.

  The peer is `FakeBroker`: a loopback socket the kernel gives a free port, one
  literal `INFO`, and one captured `CONNECT`.  It is not `nats-server` and
  makes no external call.  The NKey and the seeded JWT scenarios use the
  package's OpenSSL signer, whose known answer for the peer nonce `r` is an RFC
  8032 test vector.  The bearer scenario supplies a signer that errors if it is
  ever called, so a completed handshake is the evidence that no signature was
  requested.
-/
import NatsAuthNKey
import FakeBroker
import NatsTransport

namespace NatsAuthNKeyTest

open Nats.Transport.TCP

/-! ## Fixtures -/

/-- The canonical user-seed text for RFC 8032 test 2: its decoded key bytes
sign the single byte `r` to `contractNonceSignature`. -/
def contractSeedText : String :=
  "SUAEZTIITMUP7FW2TW3MGRXMCFHA6W4KGGPTLK5GETNIZ5XNJ64KN63OVI"

/-- That seed's user public NKey: the Ed25519 public key in the canonical
base32/CRC16 spelling the server matches. -/
def contractPublicNKey : String :=
  "UA6UAF6D5BBYSWUSW4FKOTI3P26JZGBMZ4XMJFUMYDGVL4JK6RTAYUDN"

/-- RFC 8032 test 2's signature over the message `r`, in unpadded base64url.
The peer's nonce is exactly that message. -/
def contractNonceSignature : String :=
  "kqAJqfDUyrhyDoILX2QlQKKye1QWUD-Ps3YiI-vbadoIWsHkPhWZbkWPNhPQ8R2MOHsurrQwKu6wDSkWErsMAA"

/-- The credentials file's JWT header segment. -/
def contractJwtHeader : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ"

/-- The credentials file's JWT payload segment, whose `sub` is a user NKey. -/
def contractJwtPayload : String :=
  "eyJqdGkiOiJhYmNkZWYiLCJpYXQiOjE3MDAwMDAwMDAsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIiwiaXNzIjoiQURURVNUIiwibmFtZSI6InRlc3RlciJ9"

/-- The credentials file's JWT signature segment; its bytes are not checked
here, because the server owns JWT verification. -/
def contractJwtSignature : String :=
  "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- The JWT the credentials file carries. -/
def contractJwt : String :=
  contractJwtHeader ++ "." ++ contractJwtPayload ++ "." ++ contractJwtSignature

/-- A credentials file pairing the JWT with the user seed. -/
def contractCredsText (jwt seed : String) : String :=
  "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n" ++
  "\n************************* IMPORTANT *************************\n" ++
  "NKEY Seed printed below can be used to sign and prove identity.\n" ++
  "NKEYs are sensitive and should be treated as secrets.\n\n" ++
  "-----BEGIN USER NKEY SEED-----\n" ++ seed ++ "\n------END USER NKEY SEED------\n"

/-- The peer's greeting: authentication required, nonce `r`, protocol 1 and a
small payload limit, so no socket setting is guessed. -/
def contractInfo : String :=
  "{\"auth_required\":true,\"nonce\":\"r\",\"proto\":1,\"max_payload\":100}"

/-! ## Scenario outcomes -/

/-- One scenario's outcome: what it requires, whether that held, and what was
expected and observed when it did not. -/
structure Scenario where
  /-- The requirement, in the words the run prints. -/
  name : String
  /-- Whether the parsed authentication fields were exactly the expected ones. -/
  ok : Bool
  /-- The expected and observed pairs, when `ok` is false. -/
  detail : String := ""
  deriving Repr

/-- Compare the fields the peer parsed from `CONNECT` with the exact expected
pairs, reporting both when they differ. -/
def compareFields (name : String) (expected actual : List (String × String)) : IO Scenario := do
  if expected == actual then
    return { name, ok := true }
  else
    return { name, ok := false, detail := s!"expected {repr expected}, got {repr actual}" }

/-! ## A — seed-only NKey -/

/-- A client that holds only the canonical seed sends the derived public NKey
and the signature over the peer's nonce.

Given a canonical user seed and a greeting whose nonce is `r`,
when the application starts the client with `nkeyFromSeed`,
then the peer's parsed `CONNECT` carries those exact two pairs and nothing
else. -/
def nkeyFlow : IO Scenario := do
  let name := "A client sends the derived public NKey and the nonce signature from a seed alone"
  match NatsAuthNKey.nkeyFromSeed contractSeedText with
  | .error message =>
    return { name, ok := false, detail := s!"the seed did not construct a credential: {message}" }
  | .ok credential => do
    let peer ← FakeBroker.start contractInfo
    match ← start
        { host := "127.0.0.1", port := peer.port, credential := some credential
          signer := NatsAuthNKey.signer } with
    | .error error =>
      return { name, ok := false, detail := s!"the client did not start: {error.message}" }
    | .ok client => do
      let captured ← IO.wait peer.connect.result?
      let _ ← Client.close client
      match captured with
      | none =>
        return { name, ok := false, detail := "the fake peer was dropped without a CONNECT" }
      | some (.error message) =>
        return { name, ok := false, detail := message }
      | some (.ok line) =>
        match FakeBroker.authFieldsOfConnect line with
        | .error message =>
          return { name, ok := false, detail := message }
        | .ok fields =>
          compareFields name
            [("nkey", contractPublicNKey), ("sig", contractNonceSignature)] fields

/-! ## B — seeded JWT from a credentials file -/

/-- A client whose `.creds` file names a JWT and a seed sends the file's JWT
plus the nonce signature, with no `nkey` field.

Given credentials text containing the JWT and a valid user seed and a greeting
whose nonce is `r`, when the application starts the client with `creds`, then
the peer's parsed `CONNECT` binds the exact input JWT to `jwt` and the RFC 8032
test-2 signature to `sig`, and carries no `nkey`.  Whether the server accepts
that JWT/seed pairing is not claimed here. -/
def seededJwtFlow : IO Scenario := do
  let name := "A client sends the credentials file's JWT and the nonce signature, with no NKey"
  match NatsAuthNKey.creds (contractCredsText contractJwt contractSeedText) with
  | .error message =>
    return { name, ok := false, detail := s!"the credentials did not construct a credential: {message}" }
  | .ok credential => do
    let peer ← FakeBroker.start contractInfo
    match ← start
        { host := "127.0.0.1", port := peer.port, credential := some credential
          signer := NatsAuthNKey.signer } with
    | .error error =>
      return { name, ok := false, detail := s!"the client did not start: {error.message}" }
    | .ok client => do
      let captured ← IO.wait peer.connect.result?
      let _ ← Client.close client
      match captured with
      | none =>
        return { name, ok := false, detail := "the fake peer was dropped without a CONNECT" }
      | some (.error message) =>
        return { name, ok := false, detail := message }
      | some (.ok line) =>
        match FakeBroker.authFieldsOfConnect line with
        | .error message =>
          return { name, ok := false, detail := message }
        | .ok fields =>
          compareFields name
            [("jwt", contractJwt), ("sig", contractNonceSignature)] fields

/-! ## C — bearer JWT -/

/-- A client that holds only a JWT sends the JWT and neither signs nor sends an
NKey.

Given a nonempty JWT and a greeting whose nonce is `r`, when the application
starts the client with `bearerJwt` and a signer that errors if called, then the
peer's parsed `CONNECT` binds that exact JWT to `jwt` and carries no `sig` and
no `nkey`. -/
def bearerJwtFlow : IO Scenario := do
  let name := "A client sends a bearer JWT alone and never signs"
  match NatsAuthNKey.bearerJwt contractJwt with
  | .error message =>
    return { name, ok := false, detail := s!"the JWT did not construct a credential: {message}" }
  | .ok credential => do
    let peer ← FakeBroker.start contractInfo
    match ← start
        { host := "127.0.0.1", port := peer.port, credential := some credential
          signer := fun _ _ => .error "the bearer JWT's signer was called" } with
    | .error error =>
      return { name, ok := false, detail := s!"the client did not start: {error.message}" }
    | .ok client => do
      let captured ← IO.wait peer.connect.result?
      let _ ← Client.close client
      match captured with
      | none =>
        return { name, ok := false, detail := "the fake peer was dropped without a CONNECT" }
      | some (.error message) =>
        return { name, ok := false, detail := message }
      | some (.ok line) =>
        match FakeBroker.authFieldsOfConnect line with
        | .error message =>
          return { name, ok := false, detail := message }
        | .ok fields =>
          compareFields name [("jwt", contractJwt)] fields

/-! ## The suite -/

/-- Run every scenario, each with its own peer and its own client. -/
def run : IO (List Scenario) := do
  let nkey ← nkeyFlow
  let seeded ← seededJwtFlow
  let bearer ← bearerJwtFlow
  return [nkey, seeded, bearer]

end NatsAuthNKeyTest
