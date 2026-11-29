/-
  Credentials files: the JWT and user NKey seed a client authenticates with.

  A `.creds` file is what `nsc` writes for a user: a JWT in one marked block,
  the user's NKey seed in another, and commentary between them.

  <https://docs.nats.io/using-nats/developer/connecting/creds>

  This module reads those two blocks and validates the seed's encoding, then
  binds a chosen credential to the authentication fields a `CONNECT` carries:
  a token, a user and password, an NKey's public key and signature, a seeded
  JWT with its signature, or a bearer JWT on its own.  It deliberately stops at
  the encoding and the bindings:

  * It does not verify the JWT's signature or its claims, which is the server's
    decision and would need Ed25519.
  * It does not derive the public NKey from the seed: a `.creds` file's JWT
    names its public key in its own `sub` claim, and deriving it from the seed
    would need the same cryptography.
  * It does not implement the signer.  A credential's `sig` is over a nonce the
    server supplies, so `nkeyAuth` and `jwtAuth` take a `Signer` seam and the
    `sig` value is whatever that returns; phase 3's Ed25519 implementation
    fills the seam.  `Nats.Auth.Seed` carries the 32 key bytes it is handed.

  The NKey encoding is the `nkeys` one: base32 over the raw bytes, with the seed
  prefix and the key type packed into the first two bytes and a CRC16/XMODEM
  checksum appended little-endian.

  <https://github.com/nats-io/nkeys/blob/main/strkey.go>

  Strictness is deliberate.  A credentials file has exactly one JWT block and
  exactly one seed block, each carrying one line of encoded text; a second
  block, an empty block, a block split across lines or a marker that never
  closes makes the file ambiguous rather than merely unusual, and ambiguity
  here means signing with the wrong key.
-/
import Nats.Info

namespace Nats
namespace Auth

open Nats.Wire

/-- A decoded NKey seed: the type it is a seed for and its secret bytes.

`seedType` is the NKey type prefix, `0xA0` for a user.  The type is kept even
though a credentials file only ever carries a user seed, because a caller that
signs has to know which kind of key it holds. -/
structure Seed where
  /-- The NKey type prefix: `0xA0` for a user seed. -/
  seedType : UInt8
  /-- The 32 secret key bytes. -/
  seed : Bytes
  deriving Repr, Inhabited, BEq

/-- What a credentials file carries: the JWT text, its decoded seed, and the
user public NKey the JWT names.

`subject` is the JWT payload's `sub` claim: the public user NKey the JWT names.
It is the credential's identity, kept so a caller can read it without parsing
the file again; the `CONNECT` binding sends the JWT and leaves claim and key
matching to the server. -/
structure Creds where
  /-- The JWT exactly as the file holds it, three base64url segments. -/
  jwt : String
  /-- The user NKey seed the JWT pairs with. -/
  seed : Seed
  /-- The JWT payload's `sub`: the public user NKey the JWT names. -/
  subject : String
  deriving Repr, Inhabited, BEq

/-- The prefix byte a seed's first byte carries, `18 << 3`.

It is packed with the top three bits of the key type, which is why a user seed
begins `SU` rather than `S` followed by the type byte. -/
def seedPrefixByte : UInt8 := 144

/-- The NKey type prefix for a user, `20 << 3`. -/
def userSeedType : UInt8 := 160

/-- The number of secret key bytes in an NKey seed. -/
def seedKeyBytes : Nat := 32

/-! ## Base encodings -/

/-- The digit a base32 character stands for: RFC 4648's alphabet, uppercase,
without padding. -/
private def base32Digit (char : Char) : Option Nat :=
  let n := char.toNat
  if 0x41 ≤ n && n ≤ 0x5A then some (n - 0x41)
  else if 0x32 ≤ n && n ≤ 0x37 then some (26 + n - 0x32)
  else none

/-- The digit a base64url character stands for: RFC 4648 §5's alphabet, which
uses `-` and `_` where base64 uses `+` and `/`, without padding. -/
private def base64UrlDigit (char : Char) : Option Nat :=
  let n := char.toNat
  if 0x41 ≤ n && n ≤ 0x5A then some (n - 0x41)
  else if 0x61 ≤ n && n ≤ 0x7A then some (26 + n - 0x61)
  else if 0x30 ≤ n && n ≤ 0x39 then some (52 + n - 0x30)
  else if char == '-' then some 62
  else if char == '_' then some 63
  else none

/-- Decode an unpadded base encoding into bytes.

`width` is the digit width in bits and `group` the number of digits in a whole
group; `allowed` lists the character counts modulo `group` that end on a byte
boundary.  Every other count is refused, and so are padding, a character outside
the alphabet, and spare bits that are not zero: an encoding with a choice of
spellings cannot be compared for equality, so only the canonical one is read.

The bit buffer never holds a whole byte when a digit is added — a digit is at
most eight bits wide — so at most one byte leaves it per character. -/
private def decodeBase (text : String) (width group : Nat) (allowed : List Nat)
    (digitOf : Char → Option Nat) (what : String) : Except String Bytes :=
  let chars := text.toList
  if chars.isEmpty then
    .error s!"{what}: the text is empty"
  else if !allowed.contains (chars.length % group) then
    .error s!"{what}: {chars.length} characters do not end on a byte boundary"
  else
    let rec go (chars : List Char) (buf pending : Nat) (out : Bytes) : Except String Bytes :=
      match chars with
      | [] =>
        if buf != 0 then
          .error s!"{what}: the text has non-zero bits after its last whole byte"
        else
          .ok out
      | char :: rest =>
        match digitOf char with
        | none => .error s!"{what}: {repr char} is not one of its characters"
        | some digit =>
          let buf := (buf <<< width) ||| digit
          let pending := pending + width
          if pending ≥ 8 then
            go rest (buf &&& ((1 <<< (pending - 8)) - 1)) (pending - 8)
              (out.push (UInt8.ofNat ((buf >>> (pending - 8)) &&& 0xFF)))
          else
            go rest buf pending out
    go chars 0 0 ByteArray.empty

/-! ## Checksums -/

/-- Two lowercase hex digits for `n`, which must be below 256. -/
private def hex2 (n : Nat) : String :=
  String.ofList [hexDigit (n / 16), hexDigit (n % 16)]

/-- Four lowercase hex digits for `n`, which must be below 65536. -/
private def hex4 (n : Nat) : String :=
  String.ofList
    [hexDigit (n / 4096), hexDigit (n / 256 % 16), hexDigit (n / 16 % 16), hexDigit (n % 16)]

/-- CRC16/XMODEM, the checksum an NKey appends to its bytes: polynomial `0x1021`,
initial value zero, most significant bit first, no reflection and no final XOR.

The checksum covers the seed's prefix and type bytes as well as the key, so a
seed edited in any of those bytes fails it. -/
private def crc16 (data : Bytes) : UInt16 :=
  let shiftBit (crc : Nat) (_ : Nat) : Nat :=
    if crc &&& 0x8000 != 0 then ((crc <<< 1) ^^^ 0x1021) &&& 0xFFFF
    else (crc <<< 1) &&& 0xFFFF
  let feedByte (crc : Nat) (byte : UInt8) : Nat :=
    (List.range 8).foldl shiftBit (crc ^^^ (byte.toNat <<< 8))
  UInt16.ofNat (data.foldl feedByte 0)

/-! ## Encoding a user public NKey -/

/-- The single-byte prefix of a user public NKey.

It is the same user type value `userSeedType` names; a seed encoding splits
that value over its first two bytes, while a public-key encoding starts with it
as one byte. -/
def userPublicPrefixByte : UInt8 := userSeedType

/-- The character a base32 digit stands for: RFC 4648's uppercase alphabet,
without padding. -/
private def base32Char (digit : Nat) : Char :=
  if digit < 26 then Char.ofNat (0x41 + digit)
  else Char.ofNat (0x32 + (digit - 26))

/-- Encode bytes as unpadded base32, the `nkeys` spelling.

Each byte's bits are appended to a buffer and five-bit digits are taken from its
high end; a final partial group is zero-filled, which is the canonical spelling
`decodeBase` accepts.  Thirty-five bytes — a user public key's prefix, key and
checksum — are exactly 56 digits, so no padding is ever written. -/
private def encodeBase32 (data : Bytes) : String :=
  let step (state : Nat × Nat × List Char) (byte : UInt8) : Nat × Nat × List Char :=
    let (buf, pending, out) := state
    let buf := (buf <<< 8) ||| byte.toNat
    let pending := pending + 8
    let rec emit (buf pending : Nat) (out : List Char) : Nat × Nat × List Char :=
      if pending ≥ 5 then
        let digit := (buf >>> (pending - 5)) &&& 0x1F
        emit (buf &&& ((1 <<< (pending - 5)) - 1)) (pending - 5)
          (base32Char digit :: out)
      else
        (buf, pending, out)
    emit buf pending out
  let (buf, pending, out) := data.foldl step (0, 0, [])
  let out :=
    if pending == 0 then out
    else base32Char ((buf <<< (5 - pending)) &&& 0x1F) :: out
  String.ofList out.reverse

/-- The canonical user public NKey text for a 32-byte raw Ed25519 public key.

The encoding is the `nkeys` one `decodeSeed` reads: the user type prefix, the
key bytes, a little-endian CRC16/XMODEM, all base32 without padding.  A wrong
key size is refused rather than encoded, because a shorter or longer body would
name a different key.

The key bytes are supplied by the caller; this function neither derives them
nor verifies that they are a point on the curve, which belongs to the
cryptography behind the seed. -/
def encodeUserPublicNKey (publicKey : Bytes) : Except String String := do
  if publicKey.size != seedKeyBytes then
    throw s!"user public NKey: {publicKey.size} key bytes, expected {seedKeyBytes}"
  let body := (ByteArray.empty.push userPublicPrefixByte) ++ publicKey
  let checksum := crc16 body
  let raw := body.push (UInt8.ofNat (checksum.toNat &&& 0xFF))
    |>.push (UInt8.ofNat (checksum.toNat >>> 8))
  return encodeBase32 raw

/-! ## The seed -/

/-- Decode and validate a user NKey seed's base32 text.

The decoded bytes are the seed prefix packed with the key type's top bits, the
type's low bits in the next byte, 32 secret bytes, and a little-endian CRC16.

A seed for anything but a user is refused: a credentials file pairs a user JWT
with a user seed, and signing with an account or operator key would produce a
signature the server rejects at a point much harder to diagnose. -/
def decodeSeed (text : String) : Except String Seed := do
  let raw ← decodeBase text 5 8 [0, 2, 4, 5, 7] base32Digit "NKey seed"
  let expectedSize := seedKeyBytes + 4
  if raw.size != expectedSize then
    throw s!"NKey seed: {raw.size} bytes decoded, expected {expectedSize} (a prefix, a type, {seedKeyBytes} key bytes and a checksum)"
  let first := (raw.get! 0).toNat
  let second := (raw.get! 1).toNat
  let seedPrefix := first &&& 0xF8
  if seedPrefix != seedPrefixByte.toNat then
    throw s!"NKey seed: first byte 0x{hex2 first} does not carry the seed prefix 0x{hex2 seedPrefixByte.toNat}"
  let seedType := ((first &&& 0x07) <<< 5) ||| (second >>> 3)
  if seedType != userSeedType.toNat then
    throw s!"NKey seed: type 0x{hex2 seedType} is not a user seed (0x{hex2 userSeedType.toNat})"
  let body := raw.extract 0 (raw.size - 2)
  let checksum := (crc16 body).toNat
  let low := (raw.get! (raw.size - 2)).toNat
  let high := (raw.get! (raw.size - 1)).toNat
  let found := low ||| (high <<< 8)
  if found != checksum then
    throw s!"NKey seed: checksum 0x{hex4 found} does not match 0x{hex4 checksum}"
  return { seedType := UInt8.ofNat seedType, seed := raw.extract 2 (raw.size - 2) }

/-! ## The JWT -/

/-- The JWT payload's `sub` claim: the public user NKey the JWT names.

The JWT is `header.payload.signature`, each segment base64url text without
padding.  Only the payload is read, and only its `sub`; the signature is the
server's to check and this module has no key to check it with.

The payload is read with the flat-object reader `INFO` already uses, so a `sub`
nested inside another value is not this JWT's subject and a duplicate `sub` is
ambiguous rather than silently the last one. -/
def jwtSubject (jwt : String) : Except String String :=
  match jwt.splitOn "." with
  | [header, payload, signature] => do
    let _header ← decodeBase header 6 4 [0, 2, 3] base64UrlDigit "JWT header"
    let payloadBytes ← decodeBase payload 6 4 [0, 2, 3] base64UrlDigit "JWT payload"
    let _signature ← decodeBase signature 6 4 [0, 2, 3] base64UrlDigit "JWT signature"
    let members ←
      match Nats.Info.members payloadBytes with
      | .ok members => pure members
      | .error message => throw s!"JWT payload is not a JSON object: {message}"
    match members.filter (fun member => member.1 == "sub") with
    | [] => throw "JWT payload has no sub claim"
    | [(_, value)] => do
      let subject ←
        match Nats.Info.decodeString value with
        | .ok subject => pure subject
        | .error message => throw s!"JWT sub is not a string: {message}"
      if subject.isEmpty then throw "JWT sub is empty" else return subject
    | _ => throw "JWT payload carries more than one sub claim"
  | segments =>
    throw s!"JWT: expected three dot-separated segments, got {segments.length}"

/-! ## The credentials file -/

/-- The two kinds of block a credentials file carries. -/
private inductive BlockKind where
  | jwt
  | seed
  deriving BEq

/-- The line a block begins with. -/
private def beginMarker : BlockKind → String
  | .jwt => "-----BEGIN NATS USER JWT-----"
  | .seed => "-----BEGIN USER NKEY SEED-----"

/-- The line a block ends with.  The end markers carry six dashes where the
begin markers carry five, which is how `nsc` writes them. -/
private def endMarker : BlockKind → String
  | .jwt => "------END NATS USER JWT------"
  | .seed => "------END USER NKEY SEED------"

/-- A block's name as an error message says it. -/
private def blockName : BlockKind → String
  | .jwt => "NATS user JWT"
  | .seed => "user NKey seed"

/-- Whether a line looks like a block marker of any kind: at least five dashes
followed by `BEGIN` or `END`.  A marker this parser does not know is an error
rather than a comment, because it marks content the file means to be read. -/
private def isMarkerLine (line : String) : Bool :=
  let chars := line.toList
  let dashes := chars.takeWhile (fun char => char == '-')
  if dashes.length < 5 then
    false
  else
    let rest := String.ofList (chars.drop dashes.length)
    rest.startsWith "BEGIN " || rest.startsWith "END "

/-- One line of a scan: the block still open, its body so far, and the text of
each block that has closed. -/
private structure Scan where
  openKind : Option BlockKind := none
  body : List String := []
  jwt : Option String := none
  seedText : Option String := none

/-- The one line of encoded text a block must contain.

A block's body is one non-empty line; a second line, a blank body or whitespace
inside the line would make the encoded text ambiguous, and the base decoders
would then read bytes no encoder wrote. -/
private def blockBody (kind : BlockKind) (body : List String) : Except String String :=
  match body with
  | [] => .error s!"creds: the {blockName kind} block is empty"
  | [value] =>
    if value.isEmpty then
      .error s!"creds: the {blockName kind} block is empty"
    else if value.toList.any Char.isWhitespace then
      .error s!"creds: the {blockName kind} block carries whitespace in its text"
    else
      .ok value
  | _ => .error s!"creds: the {blockName kind} block carries more than one line"

/-- Feed one line to the scan.

Outside a block, a marker opens one and any other line is commentary, which is
what the `IMPORTANT` banner is.  Inside a block, only its own end marker closes
it; another marker interrupts it, because a file that opens a second block
before closing the first does not say which text belongs to which. -/
private def scanLine (scan : Scan) (line : String) : Except String Scan :=
  match scan.openKind with
  | some kind =>
    if line == endMarker kind then do
      let value ← blockBody kind scan.body
      match kind with
      | .jwt => return { scan with openKind := none, body := [], jwt := some value }
      | .seed => return { scan with openKind := none, body := [], seedText := some value }
    else if isMarkerLine line then
      .error s!"creds: the {blockName kind} block is interrupted by {repr line}"
    else
      .ok { scan with body := scan.body ++ [line] }
  | none =>
    if line == beginMarker .jwt then
      match scan.jwt with
      | some _ => .error "creds: the NATS user JWT block appears more than once"
      | none => .ok { scan with openKind := some .jwt, body := [] }
    else if line == beginMarker .seed then
      match scan.seedText with
      | some _ => .error "creds: the user NKey seed block appears more than once"
      | none => .ok { scan with openKind := some .seed, body := [] }
    else if line == endMarker .jwt || line == endMarker .seed then
      .error s!"creds: an end marker appears without its begin marker: {repr line}"
    else if isMarkerLine line then
      .error s!"creds: unknown block marker {repr line}"
    else
      .ok scan

/-- A credentials file's lines, with a CRLF ending's `\r` removed. -/
private def splitLines (text : String) : List String :=
  (text.splitOn "\n").map (fun line =>
    if line.endsWith "\r" then (line.dropEnd 1).toString else line)

/-- Parse a credentials file.

The file must hold exactly one JWT block and exactly one seed block, each with
one line of text; the blocks are identified by their markers, so the seed may
come first.  Everything outside the blocks is commentary. -/
def parseCreds (text : String) : Except String Creds := do
  let scan ← (splitLines text).foldlM scanLine {}
  match scan.openKind with
  | some kind => throw s!"creds: the {blockName kind} block is not closed"
  | none => pure ()
  let some jwt := scan.jwt | throw "creds: no NATS user JWT block"
  let some seedText := scan.seedText | throw "creds: no user NKey seed block"
  let seed ← decodeSeed seedText
  let subject ← jwtSubject jwt
  return { jwt, seed, subject }

/-! ## CONNECT authentication fields -/

/-- The signature a `CONNECT`'s `sig` field carries, over the challenge the
server's `INFO` nonce names.

`Signer` is a seam, not an implementation: `sign seed nonce` returns the
base64url signature text the `sig` field carries, or an error.  Phase 3 supplies
the Ed25519 implementation; this module neither hashes nor signs. -/
abbrev Signer := Seed → String → Except String String

/-- The `CONNECT` authentication fields: JSON member names and the text they
carry, in a fixed order.

`tokenAuth` yields `auth_token`; `userPasswordAuth` yields `user` and `pass`;
`nkeyAuth` yields `nkey` and `sig`; a seeded `jwtAuth` yields `jwt` and `sig`,
and a bearer `jwtAuth` yields `jwt` alone.
A field a credential kind does not use is absent rather than empty, and no
constructor emits a field whose value is empty.  The connection writes these
into its options object; escaping a value as JSON text is the connection's job,
not this module's. -/
abbrev AuthFields := List (String × String)

/-- The nonce a signing credential has to answer, when the server sent a usable
one.

Absence is an error rather than a reason to send an unsigned credential: an NKey
or a seeded JWT authenticates by signing the server's challenge, so a server
that sent no nonce is not one these fields can authenticate to.  An empty nonce
is treated the same way, because there is nothing to sign.  A bearer JWT does
not reach this check, because it sends no signature. -/
private def nonceToSign (what : String) (nonce : Option String) : Except String String :=
  match nonce with
  | none => .error s!"{what}: no nonce was supplied to sign"
  | some "" => .error s!"{what}: the nonce is empty"
  | some nonce => .ok nonce

/-- The signature the seam returns, refused when the signer failed or returned
nothing.

An empty signature would be a `sig` field with an empty value, which no server
accepts and which a caller cannot distinguish from a missing credential. -/
private def signature (what : String) (sign : Signer) (seed : Seed) (nonce : String) :
    Except String String :=
  match sign seed nonce with
  | .error message => .error s!"{what}: the signer failed: {message}"
  | .ok "" => .error s!"{what}: the signer returned an empty signature"
  | .ok signature => .ok signature

/-- The fields a token credential sends: `auth_token` carries the token and no
other authentication field is present.

<https://docs.nats.io/reference/reference-protocols/nats-protocol#connect>

An empty token is refused rather than emitted as `auth_token: ""`: an empty
field is not a credential, and the server would refuse the connection with a
message that does not say which input was missing. -/
def tokenAuth (token : String) : Except String AuthFields :=
  if token.isEmpty then
    .error "token authentication: no token was supplied"
  else
    .ok [("auth_token", token)]

/-- The fields a user/password credential sends: `user` and `pass`.

The password is an `Option` so a caller that has none says so instead of passing
an empty string; either is refused, because `pass: ""` is not a password and the
server cannot tell it from a missing one. -/
def userPasswordAuth (user : String) (password : Option String) : Except String AuthFields := do
  if user.isEmpty then
    throw "user/password authentication: no user name was supplied"
  let some password := password
    | throw "user/password authentication: no password was supplied"
  if password.isEmpty then
    throw "user/password authentication: the password is empty"
  return [("user", user), ("pass", password)]

/-- The fields an NKey credential sends: `nkey` is the public NKey text the
caller supplied, and `sig` is the signer's signature over the `INFO` nonce.

The public key is passed in rather than derived: deriving it from the seed needs
Ed25519, which this module does not have.  The signature needs the seed, and the
nonce is the server's challenge, so both are required; a missing or empty nonce,
or a signer that fails or returns nothing, is an error.

A credentials file's JWT is not involved here: that is `jwtAuth`. -/
def nkeyAuth (publicKey : String) (seed : Seed) (nonce : Option String) (sign : Signer) :
    Except String AuthFields := do
  if publicKey.isEmpty then
    throw "NKey authentication: no public NKey was supplied"
  let nonce ← nonceToSign "NKey authentication" nonce
  let signature ← signature "NKey authentication" sign seed nonce
  return [("nkey", publicKey), ("sig", signature)]

/-- The fields a JWT credential sends.

A seeded JWT sends the JWT itself and `sig`, the signer's signature over the
`INFO` nonce: exactly those two fields, in that order.  The server matches the
JWT's `sub` claim to the key that signs and verifies its claims, so this
function neither reads the subject nor emits an `nkey` field.

A JWT with no seed is a bearer credential: it sends `jwt` alone and needs
neither a nonce nor a signer.  Nothing is signed, so a missing nonce or an
unusable signer is irrelevant; an empty JWT is still refused, because an empty
`jwt` field is not a credential. -/
def jwtAuth (jwt : String) (seed : Option Seed) (nonce : Option String) (sign : Signer) :
    Except String AuthFields := do
  if jwt.isEmpty then
    throw "JWT authentication: no JWT was supplied"
  match seed with
  | none => return [("jwt", jwt)]
  | some seed =>
    let nonce ← nonceToSign "JWT authentication" nonce
    let signature ← signature "JWT authentication" sign seed nonce
    return [("jwt", jwt), ("sig", signature)]

/-- Every successful seeded JWT authentication sends exactly the JWT it was
given and the signer's nonempty signature over the greeting's nonempty nonce,
in that order, and no other field.

The nonce is the challenge the signature answers, and the signature is the
seam's exact result, so a seeded credential cannot authenticate with an empty
challenge or with a signature some other input produced. -/
theorem jwtAuth_seeded_success_fields
    {jwt : String} {seed : Seed} {nonce : String}
    {sign : Signer} {fields : AuthFields}
    (h : jwtAuth jwt (some seed) (some nonce) sign = .ok fields) :
    ∃ signature,
      signature ≠ "" ∧
      jwt ≠ "" ∧ nonce ≠ "" ∧
      sign seed nonce = .ok signature ∧
      fields = [("jwt", jwt), ("sig", signature)] := by
  by_cases hjwt : jwt.isEmpty
  · simp only [jwtAuth, hjwt, ite_true, Except.bind, Bind.bind] at h
    cases h
  · have hjwtNe : jwt ≠ "" := by
      intro hEq
      subst hEq
      simp at hjwt
    by_cases hnonce : nonce = ""
    · simp only [jwtAuth, hjwt, nonceToSign, hnonce, Bool.false_eq_true,
        ite_false, Except.bind, Bind.bind] at h
      cases h
    · cases hs : sign seed nonce with
      | error e =>
        simp only [jwtAuth, hjwt, nonceToSign, signature, hs, Bool.false_eq_true,
          ite_false, Except.bind, Bind.bind] at h
        cases h
      | ok sig =>
        by_cases hsig : sig = ""
        · subst hsig
          simp only [jwtAuth, hjwt, nonceToSign, signature, hs, Bool.false_eq_true,
            ite_false, Except.bind, Bind.bind] at h
          cases h
        · simp only [jwtAuth, hjwt, nonceToSign, signature, hs, Bool.false_eq_true,
            ite_false, Except.bind, Bind.bind] at h
          cases h
          exact ⟨sig, hsig, hjwtNe, hnonce, rfl, rfl⟩

/-- Every successful bearer JWT authentication sends exactly the nonempty JWT
it was given, for any nonce and any signer.

Nothing is signed in this mode, so an absent nonce or a signer that would
refuse every request leaves the field list unchanged. -/
theorem jwtAuth_bearer_success_fields
    {jwt : String} {nonce : Option String} {sign : Signer} {fields : AuthFields}
    (h : jwtAuth jwt none nonce sign = .ok fields) :
    jwt ≠ "" ∧ fields = [("jwt", jwt)] := by
  by_cases hjwt : jwt.isEmpty
  · simp only [jwtAuth, hjwt, ite_true, Except.bind, Bind.bind] at h
    cases h
  · have hjwtNe : jwt ≠ "" := by
      intro hEq
      subst hEq
      simp at hjwt
    simp only [jwtAuth, hjwt, Bool.false_eq_true, ite_false, Except.bind,
      Bind.bind] at h
    cases h
    exact ⟨hjwtNe, rfl⟩

/-! ## A structurally valid user seed with a wrong checksum -/

/-- The decoded bytes of a seed that is structurally a user seed — the size the
encoding gives, the seed prefix, the user type — but whose trailing CRC16
disagrees with its body.  This is the class of inputs for which the checksum is
the only defect, so parsing must reject at the checksum branch and say so. -/
def userSeedBytesWithBadCrc (raw : Bytes) : Prop :=
  raw.size = seedKeyBytes + 4 ∧
  ((raw.get! 0).toNat &&& 0xF8) = seedPrefixByte.toNat ∧
  ((((raw.get! 0).toNat &&& 0x07) <<< 5) ||| ((raw.get! 1).toNat >>> 3))
    = userSeedType.toNat ∧
  ((raw.get! (raw.size - 2)).toNat ||| ((raw.get! (raw.size - 1)).toNat <<< 8))
    ≠ (crc16 (raw.extract 0 (raw.size - 2))).toNat

/-- Every Base32 text that decodes to a correctly sized user seed whose CRC16
does not match its body is refused, and the refusal's reason carries the literal
word `checksum`: parsing reaches the checksum branch rather than rejecting the
size, the prefix or the type first.

The reason is stated as an append decomposition, which is what "names the
checksum" means for the text a caller reads: the word occurs in it, whatever the
particular byte values are. -/
theorem decodeSeed_bad_crc_names_checksum
    (text : String) (raw : Bytes)
    (hdecode : decodeBase text 5 8 [0, 2, 4, 5, 7] base32Digit "NKey seed" = .ok raw)
    (hbad : userSeedBytesWithBadCrc raw) :
    ∃ message, decodeSeed text = .error message ∧
      ∃ pre : String, ∃ post : String, message = pre ++ "checksum" ++ post := by
  obtain ⟨hsize, hprefix, htype, hcrc⟩ := hbad
  have hrun : decodeSeed text
      = .error s!"NKey seed: checksum 0x{hex4 ((raw.get! (raw.size - 2)).toNat ||| ((raw.get! (raw.size - 1)).toNat <<< 8))} does not match 0x{hex4 (crc16 (raw.extract 0 (raw.size - 2))).toNat}" := by
    unfold decodeSeed
    rw [hdecode]
    simp only [Except.bind, Bind.bind, hsize, hprefix, htype, bne_iff_ne, ne_eq]
    have hcrc' :
        ((raw.get! (seedKeyBytes + 2)).toNat ||| ((raw.get! (seedKeyBytes + 3)).toNat <<< 8))
          ≠ (crc16 (raw.extract 0 (seedKeyBytes + 2))).toNat := by
      simpa [hsize] using hcrc
    simp [hcrc']
    rfl
  refine ⟨_, hrun, "NKey seed: ", ?_, ?_⟩
  · exact " 0x" ++ toString (hex4 ((raw.get! (raw.size - 2)).toNat ||| ((raw.get! (raw.size - 1)).toNat <<< 8))) ++ " does not match 0x" ++ toString (hex4 (crc16 (raw.extract 0 (raw.size - 2))).toNat)
  · rw [← String.append_assoc]
    rfl

end Auth
end Nats
