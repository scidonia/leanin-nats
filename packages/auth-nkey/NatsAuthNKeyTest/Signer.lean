/-
  Checks for the Ed25519 signer and its base64url spelling.

  The signatures and public keys are RFC 8032's test vectors, not values this
  package computed: a wrong signing path, a wrong message encoding or a wrong
  base64url alphabet fails against text that came from outside the repository.
  The base64url edge vectors use bytes whose six-bit groups are 62 and 63, so
  the spelling of `-` and `_` and the absence of padding are checked directly.
-/
import NatsAuthNKey
import NatsAuthNKeyTest.Harness

namespace NatsAuthNKeyTest.Signer

open NatsAuthNKeyTest

/-! ## RFC 8032 vectors -/

/-- Test 1's secret key seed. -/
def rfcSeed1 : String :=
  "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"

/-- Test 1's public key. -/
def rfcPublic1 : String :=
  "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"

/-- Test 1's signature over the empty message, in hexadecimal. -/
def rfcSignature1 : String :=
  "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"

/-- Test 1's signature in unpadded base64url, computed independently. -/
def rfcSignature1Base64 : String :=
  "5VZDAMNgrHKQhuLMgG6CioSHfx645dl02HPgZSJJAVVfuIIVkKM7rMYeOXAc-bRr0lv18FlbviRlUUFDjnoQCw"

/-- Test 2's secret key seed. -/
def rfcSeed2 : String :=
  "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb"

/-- Test 2's public key. -/
def rfcPublic2 : String :=
  "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c"

/-- Test 2's signature over the one-byte message `72`, in unpadded base64url. -/
def rfcSignature2Base64 : String :=
  "kqAJqfDUyrhyDoILX2QlQKKye1QWUD-Ps3YiI-vbadoIWsHkPhWZbkWPNhPQ8R2MOHsurrQwKu6wDSkWErsMAA"

/-! ## Tools -/

/-- The decoded seed a hexadecimal fixture names, or `none` for malformed hex. -/
def seedOfHex (hex : String) : Option Nats.Auth.Seed :=
  (hexBytes? hex).map fun bytes =>
    { seedType := Nats.Auth.userSeedType, seed := bytes }

/-- Whether the signer, run with the seed `seedHex`, signs `nonce` to `expected`. -/
def signsTo (seedHex nonce expected : String) : Bool :=
  match seedOfHex seedHex with
  | none => false
  | some seed =>
    match NatsAuthNKey.signer seed nonce with
    | .ok signature => signature == expected
    | .error _ => false

/-- Whether the public key derived from `seedHex` is the bytes `publicHex`. -/
def derivesTo (seedHex publicHex : String) : Bool :=
  match seedOfHex seedHex, hexBytes? publicHex with
  | some seed, some expected =>
    match NatsAuthNKey.publicKey seed with
    | .ok raw => raw == expected
    | .error _ => false
  | _, _ => false

/-- Whether `built` is a refusal whose reason contains `keyword`. -/
def refusesWith {α : Type} (keyword : String) (built : Except String α) : Bool :=
  match built with
  | .error message => mentions message keyword
  | .ok _ => false

/-- Whether `text` is canonical unpadded base64url: only its alphabet, no `=`. -/
def isBase64Url (text : String) : Bool :=
  !text.isEmpty && !text.contains '=' &&
    text.toList.all fun char =>
      ('A' ≤ char && char ≤ 'Z') || ('a' ≤ char && char ≤ 'z') ||
        ('0' ≤ char && char ≤ '9') || char == '-' || char == '_'

/-! ## Checks -/

def signsTheRfcEmptyMessage : IO Result :=
  check "the Ed25519 signer signs the empty nonce to RFC 8032 test 1's base64url signature"
    (signsTo rfcSeed1 "" rfcSignature1Base64)
    s!"the fixture signature is {rfcSignature1Base64}"

def signsTheRfcOneByteMessage : IO Result :=
  check "the Ed25519 signer signs a one-byte nonce's UTF-8 bytes to RFC 8032 test 2's signature"
    (signsTo rfcSeed2 "r" rfcSignature2Base64)
    s!"the fixture signature is {rfcSignature2Base64}"

def derivesTheRfcPublicKeys : IO Result :=
  check "the Ed25519 public key from each RFC 8032 seed is that vector's public key"
    (derivesTo rfcSeed1 rfcPublic1 && derivesTo rfcSeed2 rfcPublic2)
    s!"expected {rfcPublic1} and {rfcPublic2}"

def spellsUrlDigits : IO Result :=
  let hyphen := NatsAuthNKey.encodeBase64Url (ByteArray.mk #[0xF8, 0x00, 0x00])
  let underscore := NatsAuthNKey.encodeBase64Url (ByteArray.mk #[0xFC, 0x00, 0x00])
  let adjacent := NatsAuthNKey.encodeBase64Url (ByteArray.mk #[0xFB, 0xEF])
  check "base64url spells six-bit digits 62 and 63 as - and _ and keeps them adjacent"
    (hyphen == "-AAA" && underscore == "_AAA" && adjacent == "--8")
    s!"got {repr hyphen}, {repr underscore} and {repr adjacent}"

def writesNoPadding : IO Result :=
  let one := NatsAuthNKey.encodeBase64Url (ByteArray.mk #[0xFF])
  let two := NatsAuthNKey.encodeBase64Url (ByteArray.mk #[0xFF, 0xFF])
  let sixtyFour := NatsAuthNKey.encodeBase64Url
    (ByteArray.mk (Array.mk (List.replicate 64 (0 : UInt8))))
  check "base64url writes no padding: one byte is two characters, two are three, 64 are 86"
    (one == "_w" && two == "__8" && sixtyFour.length == 86)
    s!"got {repr one}, {repr two} and {sixtyFour.length} characters"

def signatureUsesTheCanonicalSpelling : IO Result :=
  match seedOfHex rfcSeed1 with
  | none => check "a signature is canonical base64url" false "the seed fixture is malformed"
  | some seed =>
    match NatsAuthNKey.signer seed "" with
    | .ok signature =>
      check "a signature is canonical base64url: its alphabet, 86 characters, no padding"
        (isBase64Url signature && signature.length == 86)
        s!"the signature was {repr signature}"
    | .error message => check "a signature is canonical base64url" false message

def refusesWrongSeedSizes : IO Result :=
  let short : Nats.Auth.Seed :=
    { seedType := Nats.Auth.userSeedType
      seed := ByteArray.mk (Array.mk (List.replicate 31 (0 : UInt8))) }
  let empty : Nats.Auth.Seed :=
    { seedType := Nats.Auth.userSeedType, seed := ByteArray.empty }
  check "the signer and the public-key derivation refuse seeds that are not 32 bytes"
    (refusesWith "expected 32" (NatsAuthNKey.signer short "nonce") &&
      refusesWith "expected 32" (NatsAuthNKey.publicKey empty))
    "one of the refusals did not name the expected size"

/-! ## Raw entry points -/

/-- A byte array of `size` zero bytes. -/
def zeroBytes (size : Nat) : ByteArray :=
  ByteArray.mk (Array.mk (List.replicate size (0 : UInt8)))

/-- The raw entry points refuse a seed whose length is not the Ed25519 seed size.

The signer and `publicKey` above refuse a wrong seed size before the bridge is
called, so these checks call `signRaw` and `publicRaw` directly.  They pin the
observable refusal without attributing it to `OpenSSL.c`'s own length check:
OpenSSL also rejects a non-32-byte Ed25519 key, so the check cannot tell the two
apart. -/
def refusesRawWrongSeedSizes : IO Result :=
  let sizes := [0, 31, 33]
  let accepted := sizes.filter fun size =>
    let seed := zeroBytes size
    (NatsAuthNKey.publicRaw seed).isSome ||
      (NatsAuthNKey.signRaw seed "nonce".toUTF8).isSome
  check "the raw public-key and signing entry points refuse seeds of 0, 31 and 33 bytes"
    accepted.isEmpty
    s!"accepted the seed sizes {repr accepted}"

/-- The raw entry points accept a 32-byte seed, so the refusal above is about
the seed's length rather than the entry points never producing a value. -/
def acceptsRawRfcSeed : IO Result :=
  let name := "the raw public-key and signing entry points return a 32-byte key \
    and a 64-byte signature for RFC 8032's seed"
  match hexBytes? rfcSeed1 with
  | none => check name false "the seed fixture is malformed"
  | some seed =>
    match NatsAuthNKey.publicRaw seed, NatsAuthNKey.signRaw seed "".toUTF8 with
    | some key, some signature =>
      check name (key.size == 32 && signature.size == 64)
        s!"got a {key.size}-byte key and a {signature.size}-byte signature"
    | key, signature =>
      check name false s!"got {repr key} and {repr signature}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ signsTheRfcEmptyMessage
  , signsTheRfcOneByteMessage
  , derivesTheRfcPublicKeys
  , spellsUrlDigits
  , writesNoPadding
  , signatureUsesTheCanonicalSpelling
  , refusesWrongSeedSizes
  , refusesRawWrongSeedSizes
  , acceptsRawRfcSeed
  ].mapM id

end NatsAuthNKeyTest.Signer
