/-
  Checks for `Nats.Auth`: which blocks a credentials file yields, that a user
  seed's base32 text is validated down to its type and checksum, that a JWT's
  subject is the payload's `sub` claim rather than text that merely looks like
  one, and that each credential kind binds exactly the `CONNECT` authentication
  fields it owns, refusing data it cannot authenticate with.

  The fixtures are local literals.  The seed's checksum was computed by an
  independent implementation of CRC16/XMODEM over the bytes the fixture's
  prefix, type and key bytes encode, so a parser that checks the wrong bytes
  fails to read it.  The signer fixtures are pure text functions, not
  cryptography: the seam only carries a signature back.
-/
import Nats.Auth
import NatsTest.Harness

namespace NatsTest.Auth

open NatsTest
open Nats.Wire

/-- A string's bytes, spelled the way a check reads its expectation. -/
def bytes (s : String) : Bytes := s.toUTF8

/-! ## Fixtures -/

/-- The 32 secret bytes the seed fixture encodes. -/
def seedText : String := "0123456789:;<=>?@ABCDEFGHIJKLMNO"

/-- A user NKey seed for `seedText`, with its prefix, type and little-endian
CRC16. -/
def goodSeed : String := "SUADAMJSGM2DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU4TZIAU"

/-- The public user NKey the JWT fixture's `sub` names. -/
def subject : String := "UBIFCUSTKRKVMV2YLFNFWXC5LZPWAYLCMNSGKZTHNBUWU23MNVXG775D"

/-- The JWT fixture's header segment. -/
def jwtHeaderSegment : String := "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ"

/-- The JWT fixture's payload segment, whose `sub` is `subject`. -/
def jwtPayloadSegment : String :=
  "eyJqdGkiOiJhYmNkZWYiLCJpYXQiOjE3MDAwMDAwMDAsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIiwiaXNzIjoiQURURVNUIiwibmFtZSI6InRlc3RlciJ9"

/-- The JWT fixture's signature segment; its bytes are never checked. -/
def jwtSignatureSegment : String :=
  "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose payload's `sub` is `subject`; its signature is not verified. -/
def jwt : String := jwtHeaderSegment ++ "." ++ jwtPayloadSegment ++ "." ++ jwtSignatureSegment

/-- A JWT whose header's object also carries a `sub`; only the payload counts. -/
def jwtHeaderDecoy : String :=
  "eyJzdWIiOiJVREVDT1kifQ.eyJzdWIiOiJVQklGQ1VTVEtSS1ZNVjJZTEZORldYQzVMWlBXQVlMQ01OU0dLWlRITkJVV1UyM01OVlhHNzc1RCJ9.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT with a `sub` nested in another value and the real one at the top
level. -/
def jwtNestedSub : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJpc3N1ZXIiOnsic3ViIjoiVURFQ09ZIn0sInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIn0.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT payload with no `sub`. -/
def jwtNoSub : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJqdGkiOiJhYmNkZWYifQ.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose `sub` is a number. -/
def jwtNumericSub : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJzdWIiOjV9.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT with an empty `sub`. -/
def jwtEmptySub : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJzdWIiOiIifQ.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT payload that carries `sub` twice. -/
def jwtDuplicateSub : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJzdWIiOiJVQklGQ1VTVEtSS1ZNVjJZTEZORldYQzVMWlBXQVlMQ01OU0dLWlRITkJVV1UyM01OVlhHNzc1RCIsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIn0.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose payload is an array. -/
def jwtArrayPayload : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.WzEsMl0.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT with two segments. -/
def jwtTwoSegments : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJqdGkiOiJhYmNkZWYiLCJpYXQiOjE3MDAwMDAwMDAsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIiwiaXNzIjoiQURURVNUIiwibmFtZSI6InRlc3RlciJ9"

/-- A JWT with four segments. -/
def jwtFourSegments : String := jwt ++ ".AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT with an empty payload segment. -/
def jwtEmptyPayload : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ..AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose payload segment is not base64url. -/
def jwtBadPayloadChars : String :=
  "eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.abc+def.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose header segment is not base64url. -/
def jwtBadHeader : String :=
  "eyJ+abc.eyJqdGkiOiJhYmNkZWYiLCJpYXQiOjE3MDAwMDAwMDAsInN1YiI6IlVCSUZDVVNUS1JLVk1WMllMRk5GV1hDNUxaUFdBWUxDTU5TR0taVEhOQlVXVTIzTU5WWEc3NzVEIiwiaXNzIjoiQURURVNUIiwibmFtZSI6InRlc3RlciJ9.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0-Pw"

/-- A JWT whose signature segment is not base64url. -/
def jwtBadSignature : String := jwtHeaderSegment ++ "." ++ jwtPayloadSegment ++ ".abc+"

/-- A JWT payload segment of one character, which cannot end on a byte. -/
def jwtShortPayload : String := jwtHeaderSegment ++ ".a." ++ jwtSignatureSegment

/-- A JWT payload segment whose spare bits after its last whole byte are not
zero, so more than one text spells the same bytes. -/
def jwtNonCanonicalPayload : String := jwtHeaderSegment ++ ".ab." ++ jwtSignatureSegment

/-- A seed whose base32 text carries a character outside the alphabet. -/
def seedBadAlphabet : String := "SUADAMJSGM1DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU4TZIAU"

/-- The good seed with one key byte fewer and its checksum made consistent with
the shorter body. -/
def seedTruncated : String := "SUADAMJSGM2DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU5ADF"

/-- A seed-shaped encoding whose first byte does not carry the seed prefix. -/
def seedWrongPrefix : String := "RAADAMJSGM2DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU4TYOHM"

/-- An account seed, well formed but not the user seed a credentials file pairs
with its user JWT. -/
def seedWrongType : String := "SAADAMJSGM2DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU4T63ZE"

/-- The good seed with one checksum bit flipped. -/
def seedBadChecksum : String := "SUADAMJSGM2DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU4TZJAU"

/-- The good seed in lowercase, which is not the NKey alphabet. -/
def seedLowercase : String := "suadamjsgm2dknrxha4tuoz4hu7d6qcbijbuirkgi5eesssljrgu4tziau"

/-- The good seed one character short, a length that cannot end on a byte. -/
def seedShort : String := (goodSeed.dropEnd 1).toString

/-- The good seed with its last character's spare bits set, so more than one
text spells the same bytes. -/
def seedNonCanonical : String := "SUADAMJSGM2DKNRXHA4TUOZ4HU7D6QCBIJBUIRKGI5EESSSLJRGU4TZIAV"

/-- A token, distinct from every other fixture. -/
def tokenValue : String := "s3cret-token"

/-- The user name a user/password credential sends. -/
def userName : String := "alice"

/-- The password paired with `userName`. -/
def userPassword : String := "hunter2"

/-- A public NKey text, deliberately different from the JWT fixture's `sub` so
a check can tell which one an NKey credential carries. -/
def nkeyPublic : String := "UNKEYPUBLICKEYDISTINCTFROMSUBJECT"

/-- The nonce a server challenges a signing credential with, as base64url text
like the ones NATS sends. -/
def nonce : String := "dGhpcy1pcy1hLW5vbmNl"

/-- A signer that proves which seed reached it by prefixing that seed's key
bytes in hex to the nonce it signed.

It is not cryptography and its output goes nowhere: the seam is pure, and these
checks only observe the text the seam handed back. -/
def signWithFixtureSeed : Nats.Auth.Signer := fun seed message =>
  if seed.seed == bytes seedText then
    .ok s!"{Nats.Wire.hexOf seed.seed}-{message}"
  else
    .error s!"unexpected seed {repr seed.seed}"

/-- A signer that cannot sign. -/
def signFails : Nats.Auth.Signer := fun _ _ => .error "no signing key"

/-- A signer that returns no signature at all. -/
def signEmpty : Nats.Auth.Signer := fun _ _ => .ok ""

/-- The signature `signWithFixtureSeed` produces for `message`. -/
def fixtureSignature (message : String) : String :=
  Nats.Wire.hexOf (bytes seedText) ++ "-" ++ message

/-! ## Tools -/

/-- A credentials file around two blocks, with the commentary `nsc` writes
between them. -/
def credsText (jwt seed : String) : String :=
  "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n" ++
  "\n************************* IMPORTANT *************************\n" ++
  "NKEY Seed printed below can be used to sign and prove identity.\n" ++
  "NKEYs are sensitive and should be treated as secrets.\n\n" ++
  "-----BEGIN USER NKEY SEED-----\n" ++ seed ++ "\n------END USER NKEY SEED------\n"

/-- The seed block alone, without a JWT block. -/
def seedOnly (seed : String) : String :=
  "-----BEGIN USER NKEY SEED-----\n" ++ seed ++ "\n------END USER NKEY SEED------\n"

/-- The JWT block alone, without a seed block. -/
def jwtOnly (jwt : String) : String :=
  "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n"

/-- `text` with every line ended by CRLF. -/
def withCrlf (text : String) : String :=
  String.join ((text.splitOn "\n").map (fun line => line ++ "\r\n"))

/-- Parse `text` and report whether `holds` is true of the credentials. -/
def expect (name : String) (text : String) (holds : Nats.Auth.Creds → Bool)
    (detail : Nats.Auth.Creds → String) : IO Result :=
  match Nats.Auth.parseCreds text with
  | .ok creds => check name (holds creds) (detail creds)
  | .error message => check name false s!"expected a parse, got error: {message}"

/-- Expect a credentials parse error: the file cannot be read as credentials,
whatever the client would do with it. -/
def expectError (name : String) (text : String) : IO Result :=
  match Nats.Auth.parseCreds text with
  | .error _ => check name true
  | .ok creds => check name false s!"expected an error, got {repr creds}"

/-- Expect a seed decoding error. -/
def expectSeedError (name : String) (text : String) : IO Result :=
  match Nats.Auth.decodeSeed text with
  | .error _ => check name true
  | .ok seed => check name false s!"expected an error, got {repr seed}"

/-- Expect a JWT subject error. -/
def expectJwtError (name : String) (text : String) : IO Result :=
  match Nats.Auth.jwtSubject text with
  | .error _ => check name true
  | .ok subject => check name false s!"expected an error, got {repr subject}"

/-- Expect `jwt` to name `expected` as its subject. -/
def expectSubject (name : String) (expected jwt : String) : IO Result :=
  match Nats.Auth.jwtSubject jwt with
  | .ok found => checkEq name expected found
  | .error message => check name false s!"expected a subject, got error: {message}"

/-- Expect exactly these `CONNECT` authentication fields. -/
def expectFields (name : String) (expected : Nats.Auth.AuthFields)
    (built : Except String Nats.Auth.AuthFields) : IO Result :=
  match built with
  | .ok fields => checkEq name expected fields
  | .error message => check name false s!"expected auth fields, got error: {message}"

/-- Expect an auth-field construction error whose reason names `keyword`. -/
def expectAuthError (name : String) (keyword : String)
    (built : Except String Nats.Auth.AuthFields) : IO Result :=
  match built with
  | .error message =>
    check name ((message.splitOn keyword).length > 1)
      s!"the refusal does not name {repr keyword}: {message}"
  | .ok fields => check name false s!"expected an error, got {repr fields}"

/-- Expect exactly these fields, built with the fixture's decoded seed.  A seed
fixture that no longer decodes fails the check rather than hiding the defect. -/
def expectSeedFields (name : String) (expected : Nats.Auth.AuthFields)
    (build : Nats.Auth.Seed → Except String Nats.Auth.AuthFields) : IO Result :=
  match Nats.Auth.decodeSeed goodSeed with
  | .error message => check name false s!"the seed fixture does not decode: {message}"
  | .ok seed => expectFields name expected (build seed)

/-- Expect an error built with the fixture's decoded seed, the reason naming
`keyword`. -/
def expectSeedAuthError (name : String) (keyword : String)
    (build : Nats.Auth.Seed → Except String Nats.Auth.AuthFields) : IO Result :=
  match Nats.Auth.decodeSeed goodSeed with
  | .error message => check name false s!"the seed fixture does not decode: {message}"
  | .ok seed => expectAuthError name keyword (build seed)

/-! ## Reading a credentials file -/

def readsJwtSubjectAndSeed : IO Result :=
  expect "a credentials file yields its JWT, its user seed and the JWT's subject"
    (credsText jwt goodSeed)
    (fun creds =>
      creds.jwt == jwt && creds.subject == subject
        && creds.seed.seedType == Nats.Auth.userSeedType
        && creds.seed.seed == bytes seedText)
    fun creds => s!"{repr creds}"

def blocksAreIdentifiedByMarker : IO Result :=
  expect "the blocks are identified by their markers, not by their order"
    ("-----BEGIN USER NKEY SEED-----\n" ++ goodSeed ++ "\n------END USER NKEY SEED------\n" ++
      "-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n------END NATS USER JWT------\n")
    (fun creds => creds.jwt == jwt && creds.subject == subject
      && creds.seed.seed == bytes seedText)
    fun creds => s!"{repr creds}"

def crlfLineEndingsAreRead : IO Result :=
  expect "CRLF line endings are read like LF"
    (withCrlf (credsText jwt goodSeed))
    (fun creds => creds.subject == subject && creds.seed.seed == bytes seedText)
    fun creds => s!"{repr creds}"

/-! ## The seed -/

def seedCarriesTypeAndKey : IO Result :=
  match Nats.Auth.decodeSeed goodSeed with
  | .ok seed =>
    check "a user seed decodes to the user type and its 32 key bytes"
      (seed.seedType == Nats.Auth.userSeedType && seed.seed.size == 32
        && seed.seed == bytes seedText)
      s!"decoded type {seed.seedType} and seed {repr seed.seed}"
  | .error message =>
    check "a user seed decodes to the user type and its 32 key bytes" false
      s!"expected a decode, got error: {message}"

def seedAlphabetIsEnforced : IO Result :=
  expectSeedError "a seed character outside the base32 alphabet is refused" seedBadAlphabet

def seedLengthIsEnforced : IO Result :=
  expectSeedError "a seed that does not decode to 32 key bytes is refused" seedTruncated

def seedPrefixIsEnforced : IO Result :=
  expectSeedError "a seed whose first byte does not carry the seed prefix is refused"
    seedWrongPrefix

def seedTypeIsEnforced : IO Result :=
  expectSeedError "a well-formed seed for another NKey type is refused" seedWrongType

def seedChecksumIsEnforced : IO Result :=
  expectSeedError "a seed whose CRC16 does not match its bytes is refused" seedBadChecksum

/-! ## A witness for the checksum-refusal theorem

The corrupted fixture's base32 text decodes to the size, prefix and user type a
user seed has, with a trailing checksum that does not match the body, so the
refusal theorem applies to it: `decodeSeed` rejects it and the reason contains
the word `checksum`, shown here as an append decomposition. -/

/-- The decoded bytes of `seedBadChecksum`: prefix `0x95`, type byte `0x00`, the
32 key bytes, and the little-endian checksum `0x0529`. -/
def seedBadChecksumBytes : Bytes :=
  ByteArray.mk
    #[0x95, 0x00, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39,
      0x3A, 0x3B, 0x3C, 0x3D, 0x3E, 0x3F, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45,
      0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C, 0x4D, 0x4E, 0x4F, 0x29, 0x05]

set_option maxRecDepth 500000 in
/-- The checksum fixture is refused, and the refusal's reason carries the word
`checksum`. -/
example : ∃ message, Nats.Auth.decodeSeed seedBadChecksum = .error message ∧
    ∃ pre : String, ∃ post : String, message = pre ++ "checksum" ++ post :=
  Nats.Auth.decodeSeed_bad_crc_names_checksum seedBadChecksum seedBadChecksumBytes
    (by rfl)
    (by
      unfold Nats.Auth.userSeedBytesWithBadCrc
      decide)

def seedAlphabetIsCaseSensitive : IO Result :=
  expectSeedError "a lowercase seed is not the NKey alphabet" seedLowercase

def seedTextMustEndOnAByte : IO Result :=
  expectSeedError "a seed text whose length cannot end on a byte is refused" seedShort

def seedSpareBitsAreEnforced : IO Result :=
  expectSeedError "a seed whose spare bits are not zero is refused" seedNonCanonical

def badSeedInCredsIsRefused : IO Result :=
  expectError "a credentials file whose seed fails its checksum is refused"
    (credsText jwt seedBadChecksum)

/-! ## The JWT -/

def readsPayloadSubject : IO Result :=
  expectSubject "a JWT's subject is its payload's sub claim" subject jwt

def ignoresHeaderSubject : IO Result :=
  expectSubject "a sub in the JWT header is not the subject" subject jwtHeaderDecoy

def ignoresNestedSubject : IO Result :=
  expectSubject "a sub nested inside another value is not the subject" subject jwtNestedSub

def refusesTwoSegments : IO Result :=
  expectJwtError "a JWT of two segments is malformed framing" jwtTwoSegments

def refusesFourSegments : IO Result :=
  expectJwtError "a JWT of four segments is malformed framing" jwtFourSegments

def refusesEmptyPayload : IO Result :=
  expectJwtError "a JWT with an empty payload segment is malformed" jwtEmptyPayload

def refusesShortPayload : IO Result :=
  expectJwtError "a payload segment whose length cannot end on a byte is refused"
    jwtShortPayload

def refusesNonCanonicalPayload : IO Result :=
  expectJwtError "a payload segment whose spare bits are not zero is refused"
    jwtNonCanonicalPayload

def refusesPayloadOutsideBase64Url : IO Result :=
  expectJwtError "a payload segment with a base64 character outside base64url is refused"
    jwtBadPayloadChars

def refusesHeaderOutsideBase64Url : IO Result :=
  expectJwtError "a header segment with a base64 character outside base64url is refused"
    jwtBadHeader

def refusesSignatureOutsideBase64Url : IO Result :=
  expectJwtError "a signature segment with a base64 character outside base64url is refused"
    jwtBadSignature

def refusesNonObjectPayload : IO Result :=
  expectJwtError "a JWT payload that is not a JSON object is refused" jwtArrayPayload

def refusesMissingSubject : IO Result :=
  expectJwtError "a JWT payload without a sub claim is refused" jwtNoSub

def refusesNonStringSubject : IO Result :=
  expectJwtError "a JWT payload whose sub is not a string is refused" jwtNumericSub

def refusesDuplicateSubject : IO Result :=
  expectJwtError "a JWT payload that carries sub twice is refused" jwtDuplicateSub

def refusesEmptySubject : IO Result :=
  expectJwtError "a JWT payload with an empty sub is refused" jwtEmptySub

def badJwtInCredsIsRefused : IO Result :=
  expectError "a credentials file whose JWT has no subject is refused"
    (credsText jwtNoSub goodSeed)

/-! ## The file's shape -/

def refusesMissingJwtBlock : IO Result :=
  expectError "a credentials file without a JWT block is refused" (seedOnly goodSeed)

def refusesMissingSeedBlock : IO Result :=
  expectError "a credentials file without a seed block is refused" (jwtOnly jwt)

def refusesDuplicateJwtBlock : IO Result :=
  expectError "a credentials file with two JWT blocks is refused"
    (credsText jwt goodSeed ++ jwtOnly jwt)

def refusesDuplicateSeedBlock : IO Result :=
  expectError "a credentials file with two seed blocks is refused"
    (credsText jwt goodSeed ++ seedOnly goodSeed)

def refusesUnterminatedJwtBlock : IO Result :=
  expectError "a JWT block that never closes is refused"
    ("-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n")

def refusesUnterminatedSeedBlock : IO Result :=
  expectError "a seed block that never closes is refused"
    (jwtOnly jwt ++ "-----BEGIN USER NKEY SEED-----\n" ++ goodSeed ++ "\n")

def refusesEmptyJwtBlock : IO Result :=
  expectError "an empty JWT block is refused"
    ("-----BEGIN NATS USER JWT-----\n------END NATS USER JWT------\n" ++ seedOnly goodSeed)

def refusesEmptySeedBlock : IO Result :=
  expectError "an empty seed block is refused" (credsText jwt "")

def refusesMultiLineJwtBlock : IO Result :=
  expectError "a JWT block split across two lines is refused"
    (credsText (jwt ++ "\n" ++ jwt) goodSeed)

def refusesWhitespaceInsideBlock : IO Result :=
  expectError "trailing whitespace inside a JWT block is refused"
    (credsText (jwt ++ " ") goodSeed)

def refusesUnknownBlockMarker : IO Result :=
  expectError "an unknown block marker is refused"
    (seedOnly goodSeed ++ "-----BEGIN NATS ACCOUNT JWT-----\n" ++ jwt ++
      "\n------END NATS ACCOUNT JWT------\n")

def refusesEndWithoutBegin : IO Result :=
  expectError "an end marker without its begin marker is refused"
    ("------END NATS USER JWT------\n" ++ seedOnly goodSeed)

def refusesInterruptedBlock : IO Result :=
  expectError "a block interrupted by another block's begin marker is refused"
    ("-----BEGIN NATS USER JWT-----\n" ++ jwt ++ "\n-----BEGIN USER NKEY SEED-----\n" ++
      goodSeed ++ "\n------END USER NKEY SEED-----\n------END NATS USER JWT------\n")

/-! ## CONNECT authentication fields -/

def tokenFields : IO Result :=
  expectFields "token authentication binds auth_token to the token and no other field"
    [("auth_token", tokenValue)]
    (Nats.Auth.tokenAuth tokenValue)

def userPasswordFields : IO Result :=
  expectFields "user/password authentication binds user and pass and no other field"
    [("user", userName), ("pass", userPassword)]
    (Nats.Auth.userPasswordAuth userName (some userPassword))

def nkeyFields : IO Result :=
  expectSeedFields
    "NKey authentication binds nkey to the supplied public key and sig to the signed nonce"
    [("nkey", nkeyPublic), ("sig", fixtureSignature nonce)]
    (fun seed => Nats.Auth.nkeyAuth nkeyPublic seed (some nonce) signWithFixtureSeed)

def jwtFields : IO Result :=
  let name := "JWT authentication binds jwt, its payload's sub as nkey, and sig over the nonce"
  match Nats.Auth.parseCreds (credsText jwt goodSeed) with
  | .error message => check name false s!"the credentials fixture does not parse: {message}"
  | .ok creds =>
    expectFields name
      [("jwt", creds.jwt), ("nkey", subject), ("sig", fixtureSignature nonce)]
      (Nats.Auth.jwtAuth creds.jwt (some creds.seed) (some nonce) signWithFixtureSeed)

def jwtFieldsUsePayloadSubject : IO Result :=
  expectSeedFields
    "JWT authentication's nkey is the payload's sub, not a sub in its header"
    [("jwt", jwtHeaderDecoy), ("nkey", subject), ("sig", fixtureSignature nonce)]
    (fun seed => Nats.Auth.jwtAuth jwtHeaderDecoy (some seed) (some nonce) signWithFixtureSeed)

def tokenEmptyIsRefused : IO Result :=
  expectAuthError "token authentication refuses an empty token" "no token was supplied"
    (Nats.Auth.tokenAuth "")

def userNameEmptyIsRefused : IO Result :=
  expectAuthError "user/password authentication refuses an empty user name"
    "no user name was supplied"
    (Nats.Auth.userPasswordAuth "" (some userPassword))

def passwordMissingIsRefused : IO Result :=
  expectAuthError "user/password authentication refuses a missing password"
    "no password was supplied"
    (Nats.Auth.userPasswordAuth userName none)

def passwordEmptyIsRefused : IO Result :=
  expectAuthError "user/password authentication refuses an empty password"
    "the password is empty"
    (Nats.Auth.userPasswordAuth userName (some ""))

def nkeyPublicEmptyIsRefused : IO Result :=
  expectSeedAuthError "NKey authentication refuses an empty public NKey"
    "no public NKey was supplied"
    (fun seed => Nats.Auth.nkeyAuth "" seed (some nonce) signWithFixtureSeed)

def nkeyNonceMissingIsRefused : IO Result :=
  expectSeedAuthError "NKey authentication refuses a missing nonce"
    "no nonce was supplied"
    (fun seed => Nats.Auth.nkeyAuth nkeyPublic seed none signWithFixtureSeed)

def nkeyNonceEmptyIsRefused : IO Result :=
  expectSeedAuthError "NKey authentication refuses an empty nonce"
    "the nonce is empty"
    (fun seed => Nats.Auth.nkeyAuth nkeyPublic seed (some "") signWithFixtureSeed)

def nkeySignerFailureIsReported : IO Result :=
  expectSeedAuthError "NKey authentication reports a signer failure"
    "the signer failed"
    (fun seed => Nats.Auth.nkeyAuth nkeyPublic seed (some nonce) signFails)

def nkeyEmptySignatureIsRefused : IO Result :=
  expectSeedAuthError "NKey authentication refuses an empty signature"
    "empty signature"
    (fun seed => Nats.Auth.nkeyAuth nkeyPublic seed (some nonce) signEmpty)

def jwtMissingSeedIsRefused : IO Result :=
  expectAuthError "JWT authentication refuses a credential with no seed"
    "no user seed"
    (Nats.Auth.jwtAuth jwt none (some nonce) signWithFixtureSeed)

def jwtEmptyIsRefused : IO Result :=
  expectSeedAuthError "JWT authentication refuses an empty JWT"
    "no JWT was supplied"
    (fun seed => Nats.Auth.jwtAuth "" (some seed) (some nonce) signWithFixtureSeed)

def jwtMissingSubjectIsRefused : IO Result :=
  expectSeedAuthError "JWT authentication refuses a JWT with no subject"
    "no sub claim"
    (fun seed => Nats.Auth.jwtAuth jwtNoSub (some seed) (some nonce) signWithFixtureSeed)

def jwtNonceMissingIsRefused : IO Result :=
  expectSeedAuthError "JWT authentication refuses a missing nonce"
    "no nonce was supplied"
    (fun seed => Nats.Auth.jwtAuth jwt (some seed) none signWithFixtureSeed)

def jwtSignerFailureIsReported : IO Result :=
  expectSeedAuthError "JWT authentication reports a signer failure"
    "the signer failed"
    (fun seed => Nats.Auth.jwtAuth jwt (some seed) (some nonce) signFails)

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ readsJwtSubjectAndSeed
  , blocksAreIdentifiedByMarker
  , crlfLineEndingsAreRead
  , seedCarriesTypeAndKey
  , seedAlphabetIsEnforced
  , seedLengthIsEnforced
  , seedPrefixIsEnforced
  , seedTypeIsEnforced
  , seedChecksumIsEnforced
  , seedAlphabetIsCaseSensitive
  , seedTextMustEndOnAByte
  , seedSpareBitsAreEnforced
  , badSeedInCredsIsRefused
  , readsPayloadSubject
  , ignoresHeaderSubject
  , ignoresNestedSubject
  , refusesTwoSegments
  , refusesFourSegments
  , refusesEmptyPayload
  , refusesShortPayload
  , refusesNonCanonicalPayload
  , refusesPayloadOutsideBase64Url
  , refusesHeaderOutsideBase64Url
  , refusesSignatureOutsideBase64Url
  , refusesNonObjectPayload
  , refusesMissingSubject
  , refusesNonStringSubject
  , refusesDuplicateSubject
  , refusesEmptySubject
  , badJwtInCredsIsRefused
  , refusesMissingJwtBlock
  , refusesMissingSeedBlock
  , refusesDuplicateJwtBlock
  , refusesDuplicateSeedBlock
  , refusesUnterminatedJwtBlock
  , refusesUnterminatedSeedBlock
  , refusesEmptyJwtBlock
  , refusesEmptySeedBlock
  , refusesMultiLineJwtBlock
  , refusesWhitespaceInsideBlock
  , refusesUnknownBlockMarker
  , refusesEndWithoutBegin
  , refusesInterruptedBlock
  , tokenFields
  , userPasswordFields
  , nkeyFields
  , jwtFields
  , jwtFieldsUsePayloadSubject
  , tokenEmptyIsRefused
  , userNameEmptyIsRefused
  , passwordMissingIsRefused
  , passwordEmptyIsRefused
  , nkeyPublicEmptyIsRefused
  , nkeyNonceMissingIsRefused
  , nkeyNonceEmptyIsRefused
  , nkeySignerFailureIsReported
  , nkeyEmptySignatureIsRefused
  , jwtMissingSeedIsRefused
  , jwtEmptyIsRefused
  , jwtMissingSubjectIsRefused
  , jwtNonceMissingIsRefused
  , jwtSignerFailureIsReported
  ].mapM id

end NatsTest.Auth
