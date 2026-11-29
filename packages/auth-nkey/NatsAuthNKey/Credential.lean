/-
  The three credentials this package constructs: a seed-only NKey, a seeded JWT
  read from a `.creds` file, and a bearer JWT with no seed.

  Each returns the core's `Nats.Connection.Credential`, so the machine carries
  it across a reconnect exactly as it carries a token or a user/password.  The
  constructors refuse what the core would refuse; `bearerJwt` asks
  `Nats.Auth.jwtAuth` for its refusal wording, and `creds` relies on the core's
  strict `.creds` parser for the JWT, the seed and the subject.

  An NKey credential carries the public NKey text the server matches and the
  seed that signs its nonce; its `CONNECT` is `nkey` and `sig`.  A seeded JWT
  carries the file's JWT and seed; its `CONNECT` is `jwt` and `sig`, with no
  `nkey`.  A bearer JWT carries only `jwt`, sends no signature, and needs no
  nonce; the server verifies it against the JWT's own claims.
-/
import Nats.Connection
import NatsAuthNKey.Signer

namespace NatsAuthNKey

/-- A seed-only NKey credential: the canonical user seed text is decoded by the
core, the raw Ed25519 public key is derived with OpenSSL, and the public NKey
text is the core's canonical base32/CRC16 encoding.

A malformed seed, a seed that is not a user seed, a wrong key size and an
OpenSSL refusal are all errors; the returned credential is one the core's
`nkeyAuth` can bind once a nonce is supplied. -/
def nkeyFromSeed (seedText : String) : Except String Nats.Connection.Credential := do
  let seed ← Nats.Auth.decodeSeed seedText
  let raw ← publicKey seed
  let text ← Nats.Auth.encodeUserPublicNKey raw
  return .nkey text seed

/-- A seeded JWT credential from `.creds` text: the core's strict parser reads
the JWT and its user seed, and the credential carries both.

The parser still requires the subject the JWT names and refuses a second block,
a missing block or a bad seed checksum; those refusals pass through unchanged.
The subject is not sent as `nkey` — the server verifies the JWT against it. -/
def creds (text : String) : Except String Nats.Connection.Credential := do
  let parsed ← Nats.Auth.parseCreds text
  return .jwt parsed.jwt (some parsed.seed)

/-- A bearer JWT credential: the JWT with no seed, so `CONNECT` carries `jwt`
alone, sends no signature and needs no nonce.

An empty JWT is refused with the core's own wording, because an empty `jwt`
field is not a credential. -/
def bearerJwt (jwt : String) : Except String Nats.Connection.Credential := do
  let _ ← Nats.Auth.jwtAuth jwt none none
    (fun _ _ => .error "a bearer JWT does not sign")
  return .jwt jwt none

end NatsAuthNKey
