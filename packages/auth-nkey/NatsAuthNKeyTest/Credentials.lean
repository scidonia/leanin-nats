/-
  Checks for the three credentials this package constructs.

  The seed and public-key texts are known vectors computed by an independent
  base32/CRC16 implementation from RFC 8032's key bytes; the JWT is a literal
  credential whose payload names its subject.  The field checks run the core's
  own `nkeyAuth`/`jwtAuth` with this package's signer, so a credential is
  checked at the point the connection would bind it, not only as data.
-/
import NatsAuthNKey
import NatsAuthNKeyTest.Harness
import NatsAuthNKeyTest.Signer

namespace NatsAuthNKeyTest.Credentials

open NatsAuthNKeyTest
open NatsAuthNKeyTest.Signer

/-! ## Fixtures -/

/-- RFC 8032 test 1's canonical user-seed text, computed independently. -/
def seed1Text : String :=
  "SUAJ2YNRTXX72WTAXKCEV5ES5QWMIRCJYVUXWMTJDFYDXLADDSXH6YALCA"

/-- RFC 8032 test 1's public key as a user NKey, computed independently. -/
def public1Text : String :=
  "UDLVVGABQKYQVN6VJP7NHSLEA45A5YLS6PNKMIZFV4BBU2HXA5IRUVAL"

/-- RFC 8032 test 2's canonical user-seed text, computed independently. -/
def seed2Text : String :=
  "SUAEZTIITMUP7FW2TW3MGRXMCFHA6W4KGGPTLK5GETNIZ5XNJ64KN63OVI"

/-- RFC 8032 test 2's public key as a user NKey, computed independently. -/
def public2Text : String :=
  "UA6UAF6D5BBYSWUSW4FKOTI3P26JZGBMZ4XMJFUMYDGVL4JK6RTAYUDN"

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

/-! ## Tools -/

/-- A credentials file around the two blocks `nsc` writes. -/
def credsText (jwt seed : String) : String :=
  "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n" ++
  "\n************************* IMPORTANT *************************\n" ++
  "NKEY Seed printed below can be used to sign and prove identity.\n" ++
  "NKEYs are sensitive and should be treated as secrets.\n\n" ++
  "-----BEGIN USER NKEY SEED-----\n" ++ seed ++ "\n------END USER NKEY SEED------\n"

/-- The JWT block alone, without a seed block. -/
def jwtOnly (jwt : String) : String :=
  "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n"

/-- The seed block alone, without a JWT block. -/
def seedOnly (seed : String) : String :=
  "-----BEGIN USER NKEY SEED-----\n" ++ seed ++ "\n------END USER NKEY SEED------\n"

/-- Whether a construction failed. -/
def fails : Except String α → Bool
  | .error _ => true
  | .ok _ => false

/-! ## The credentials -/

def nkeyFromSeedDerivesTheCredential : IO Result :=
  match seedOfHex rfcSeed1 with
  | none => check "a seed-only credential is the derived public NKey and the seed" false
      "the seed fixture is not hexadecimal"
  | some seed =>
    checkExcept "a seed-only credential carries the derived public NKey and the decoded seed"
      (Except.ok (.nkey public1Text seed)) (NatsAuthNKey.nkeyFromSeed seed1Text)

def nkeyFromSeedRefusesABadSeed : IO Result :=
  check "a seed-only credential refuses seed text the core's decoder rejects"
    (fails (NatsAuthNKey.nkeyFromSeed (seed1Text.dropEnd 1).toString))
    "the malformed seed text constructed a credential"

def credsReturnsTheSeededJwt : IO Result :=
  match seedOfHex rfcSeed2 with
  | none => check "a .creds file yields the seeded JWT credential" false
      "the seed fixture is not hexadecimal"
  | some seed =>
    checkExcept "a .creds file yields the JWT it holds with the seed it pairs"
      (Except.ok (.jwt jwt (some seed))) (NatsAuthNKey.creds (credsText jwt seed2Text))

def credsRefusesASeedlessFile : IO Result :=
  check "a .creds file without a seed block is refused"
    (fails (NatsAuthNKey.creds (jwtOnly jwt)))
    "a seed-less file constructed a credential"

def credsRefusesAJwtlessFile : IO Result :=
  check "a .creds file without a JWT block is refused"
    (fails (NatsAuthNKey.creds (seedOnly seed1Text)))
    "a JWT-less file constructed a credential"

def bearerJwtReturnsNoSeed : IO Result :=
  checkExcept "a bearer JWT credential is the JWT with no seed"
    (Except.ok (.jwt jwt none)) (NatsAuthNKey.bearerJwt jwt)

def bearerJwtRefusesAnEmptyToken : IO Result :=
  check "a bearer JWT credential refuses an empty JWT with the core's wording"
    (refusesWith "no JWT" (NatsAuthNKey.bearerJwt ""))
    "the refusal did not name the missing JWT"

/-! ## The fields each credential binds -/

def nkeyCredentialBindsNkeyAndSignature : IO Result :=
  match Nats.Auth.decodeSeed seed2Text with
  | .error message => check "an NKey credential binds nkey and sig" false message
  | .ok seed =>
    checkExcept "an NKey credential binds the derived public NKey and the signature over the nonce"
      (Except.ok [("nkey", public2Text), ("sig", rfcSignature2Base64)])
      (Nats.Auth.nkeyAuth public2Text seed (some "r") NatsAuthNKey.signer)

def seededJwtCredentialBindsJwtAndSignature : IO Result :=
  match Nats.Auth.decodeSeed seed2Text with
  | .error message => check "a seeded JWT binds jwt and sig, with no nkey" false message
  | .ok seed =>
    checkExcept "a seeded JWT binds the exact JWT and the signature over the nonce, with no nkey"
      (Except.ok [("jwt", jwt), ("sig", rfcSignature2Base64)])
      (Nats.Auth.jwtAuth jwt (some seed) (some "r") NatsAuthNKey.signer)

def bearerJwtCredentialBindsOnlyJwt : IO Result :=
  checkExcept "a bearer JWT binds only the JWT, without calling the signer"
    (Except.ok [("jwt", jwt)])
    (Nats.Auth.jwtAuth jwt none none (fun _ _ => .error "a bearer JWT does not sign"))

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ nkeyFromSeedDerivesTheCredential
  , nkeyFromSeedRefusesABadSeed
  , credsReturnsTheSeededJwt
  , credsRefusesASeedlessFile
  , credsRefusesAJwtlessFile
  , bearerJwtReturnsNoSeed
  , bearerJwtRefusesAnEmptyToken
  , nkeyCredentialBindsNkeyAndSignature
  , seededJwtCredentialBindsJwtAndSignature
  , bearerJwtCredentialBindsOnlyJwt
  ].mapM id

end NatsAuthNKeyTest.Credentials
