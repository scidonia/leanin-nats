/-
  The three credentials at the transport's public start boundary, against a
  literal local peer.

  Each scenario constructs a credential with the package, starts the real LeanIn
  client with that credential and the package signer, and compares the
  `CONNECT` authentication fields the peer parsed with the expected list.  The
  seeded and NKey scenarios use the peer's nonce `r`, whose signature is an
  RFC 8032 vector; the bearer scenario uses a signer that fails if it is ever
  called, so a green start is the evidence that no signature was asked for.
-/
import NatsAuthNKey
import FakeBroker
import TransportBridge

namespace NatsAuthNKeyTest

open TransportBridge

/-! ## Check harness -/

/-- One check's outcome. -/
structure Result where
  /-- What was checked, in the words the check prints. -/
  name : String
  /-- Whether the checked proposition held. -/
  ok : Bool
  /-- What was expected and what was seen, when `ok` is false. -/
  detail : String := ""
  deriving Repr

/-- Report one check. -/
def check (name : String) (ok : Bool) (detail : String := "") : IO Result := do
  if ok then
    IO.println s!"ok    {name}"
  else
    IO.println s!"FAIL  {name}{(if detail.isEmpty then "" else " — " ++ detail)}"
  return { name, ok, detail }

/-- Report whether two values are equal, showing both when they are not. -/
def checkEq [BEq α] [Repr α] (name : String) (expected actual : α) : IO Result :=
  check name (expected == actual) s!"expected {repr expected}, got {repr actual}"

/-- Print the tally and say whether every check passed. -/
def summarize (results : List Result) : IO Bool := do
  let failed := results.filter fun result => !result.ok
  if failed.isEmpty then
    IO.println s!"{results.length} checks passed"
    return true
  else
    IO.println s!"{failed.length} of {results.length} checks failed"
    return false

/-! ## Fixtures -/

/-- The canonical user-seed text whose signature over `r` is RFC 8032 test 2. -/
def seedText : String :=
  "SUAEZTIITMUP7FW2TW3MGRXMCFHA6W4KGGPTLK5GETNIZ5XNJ64KN63OVI"

/-- That seed's public user NKey. -/
def publicText : String :=
  "UA6UAF6D5BBYSWUSW4FKOTI3P26JZGBMZ4XMJFUMYDGVL4JK6RTAYUDN"

/-- The RFC 8032 test 2 signature, in unpadded base64url. -/
def expectedSignature : String :=
  "kqAJqfDUyrhyDoILX2QlQKKye1QWUD-Ps3YiI-vbadoIWsHkPhWZbkWPNhPQ8R2MOHsurrQwKu6wDSkWErsMAA"

/-- The JWT fixture's header segment. -/
def jwtHeader : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ"

/-- The JWT fixture's payload segment, whose `sub` is a public user NKey. -/
def jwtPayload : String :=
  "eyJqdGkiOiJhYmNkZWYiLCJpYXQiOjE3MDAwMDAwMDAsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIiwiaXNzIjoiQURURVNUIiwibmFtZSI6InRlc3RlciJ9"

/-- The JWT fixture's signature segment; its bytes are never checked. -/
def jwtSignature : String :=
  "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose payload names its subject. -/
def jwt : String := jwtHeader ++ "." ++ jwtPayload ++ "." ++ jwtSignature

/-- A credentials file around the JWT and the user seed. -/
def credsText (jwt seed : String) : String :=
  "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n" ++
  "\n************************* IMPORTANT *************************\n" ++
  "NKEY Seed printed below can be used to sign and prove identity.\n" ++
  "NKEYs are sensitive and should be treated as secrets.\n\n" ++
  "-----BEGIN USER NKEY SEED-----\n" ++ seed ++ "\n------END USER NKEY SEED------\n"

/-- The peer's literal greeting: authentication required, nonce `r`, protocol 1
and a small payload limit, so no socket settings are guessed. -/
def fakeInfo : String :=
  "{\"auth_required\":true,\"nonce\":\"r\",\"proto\":1,\"max_payload\":100}"

/-! ## One scenario -/

/-- Start the client with `credential` and `signer` against a fresh peer, then
compare the parsed `CONNECT` authentication fields with `expected`. -/
def runScenario (name : String) (credential : Except String Nats.Connection.Credential)
    (signer : Nats.Auth.Signer) (expected : List (String × String)) : IO Result := do
  match credential with
  | .error message => check name false s!"the credential did not construct: {message}"
  | .ok credential =>
    let peer ← FakeBroker.start fakeInfo
    match ← start
        { host := "127.0.0.1", port := peer.port, credential := some credential, signer } with
    | .error error => check name false s!"the client did not start: {error.message}"
    | .ok client =>
      let captured ← IO.wait peer.connect.result?
      let _ ← client.close
      match captured with
      | none => check name false "the fake peer was dropped without a CONNECT"
      | some (.error message) => check name false message
      | some (.ok line) =>
        match FakeBroker.authFieldsOfConnect line with
        | .error message => check name false message
        | .ok fields => checkEq name expected fields

/-! ## The three styles -/

def nkeyScenario : IO Result :=
  runScenario
    "an NKey CONNECT carries the derived public NKey and the signature over the peer's nonce"
    (NatsAuthNKey.nkeyFromSeed seedText)
    NatsAuthNKey.signer
    [("nkey", publicText), ("sig", expectedSignature)]

def seededJwtScenario : IO Result :=
  runScenario
    "a seeded JWT CONNECT carries its JWT and the signature over the peer's nonce, with no nkey"
    (NatsAuthNKey.creds (credsText jwt seedText))
    NatsAuthNKey.signer
    [("jwt", jwt), ("sig", expectedSignature)]

def bearerScenario : IO Result :=
  runScenario
    "a bearer JWT CONNECT carries only the JWT, and the signer is never called"
    (NatsAuthNKey.bearerJwt jwt)
    (fun _ _ => .error "the bearer JWT's signer was called")
    [("jwt", jwt)]

/-- The shared parser exposes every supported CONNECT auth field, including the
token and user/password fields, not only the three JWT/NKey ones. -/
def parserExposesEveryAuthField : IO Result :=
  let name := "the fake peer's parser exposes auth_token, user, pass, jwt, nkey and sig"
  let line := "CONNECT {\"verbose\":false,\"auth_token\":\"token\",\"user\":\"alice\",\"pass\":\"secret\",\"jwt\":\"jwt\",\"nkey\":\"UNKEY\",\"sig\":\"sig\"}"
  match FakeBroker.authFieldsOfConnect line with
  | .error message => check name false message
  | .ok fields =>
    checkEq name
      [("auth_token", "token"), ("user", "alice"), ("pass", "secret"),
       ("jwt", "jwt"), ("nkey", "UNKEY"), ("sig", "sig")] fields

/-- Every scenario. -/
def run : IO (List Result) :=
  [parserExposesEveryAuthField, nkeyScenario, seededJwtScenario, bearerScenario].mapM id

end NatsAuthNKeyTest
