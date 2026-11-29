/-
  The Ed25519 signer behind the core's `Nats.Auth.Signer` seam.

  The core deliberately does not implement signing; it carries a `Signer` and
  hands it the decoded seed and the server's nonce.  This module supplies that
  function with OpenSSL's Ed25519: the nonce's UTF-8 bytes are signed unchanged,
  and the raw 64-byte signature is spelled as unpadded RFC 4648 base64url,
  which is what a `CONNECT`'s `sig` field carries.

  The C bridge in `OpenSSL.c` moves raw bytes only.  It checks the seed length
  again on its own side, returns `none` on a wrong seed size or an OpenSSL
  failure, and frees every EVP object; this module maps those failures to
  messages a caller can act on.  A 64-byte Ed25519 signature is 86 base64url
  characters, and the encoder writes no padding.

  The seed's type prefix is not re-checked here: `Nats.Auth.decodeSeed` has
  already refused anything but a user seed for a `.creds` file, and a caller
  that constructs a `Seed` directly is stating the key it means.
-/
import Nats.Auth

namespace NatsAuthNKey

/-- The raw Ed25519 signature of `message` under `seed`, or `none` when the
seed is not 32 bytes or OpenSSL cannot sign.

The message is passed as its exact bytes, so the caller decides the encoding;
the signer below passes the nonce's UTF-8 bytes. -/
@[extern "lean_nats_auth_nkey_sign_raw"]
opaque signRaw (seed : @& ByteArray) (message : @& ByteArray) : Option ByteArray

/-- The raw 32-byte Ed25519 public key for `seed`, or `none` when the seed is
not 32 bytes or OpenSSL cannot derive one. -/
@[extern "lean_nats_auth_nkey_public_raw"]
opaque publicRaw (seed : @& ByteArray) : Option ByteArray

/-- The number of bytes in an Ed25519 signature. -/
def signatureBytes : Nat := 64

/-- The base64url character a six-bit digit stands for: RFC 4648 §5's
alphabet, which uses `-` and `_` where base64 uses `+` and `/`. -/
private def base64UrlChar (digit : Nat) : Char :=
  if digit < 26 then Char.ofNat (0x41 + digit)
  else if digit < 52 then Char.ofNat (0x61 + (digit - 26))
  else if digit < 62 then Char.ofNat (0x30 + (digit - 52))
  else if digit == 62 then '-'
  else '_'

/-- Encode bytes as unpadded RFC 4648 base64url.

Three bytes become four characters; a final one or two bytes become two or
three characters with the unused low bits zero, and `=` is never written.  The
64-byte Ed25519 signature this package carries is therefore exactly 86
characters. -/
def encodeBase64Url (bytes : ByteArray) : String :=
  let byte (index : Nat) : Nat := (bytes.get! index).toNat
  let group (index : Nat) : List Char :=
    let n := (byte (3 * index) <<< 16) ||| (byte (3 * index + 1) <<< 8) |||
      byte (3 * index + 2)
    [ base64UrlChar (n >>> 18 &&& 0x3F), base64UrlChar (n >>> 12 &&& 0x3F)
    , base64UrlChar (n >>> 6 &&& 0x3F), base64UrlChar (n &&& 0x3F) ]
  let full := (List.range (bytes.size / 3)).flatMap group
  let rest := bytes.size % 3
  let tail :=
    if rest == 0 then
      []
    else
      let index := bytes.size - rest
      let n := byte index <<< 16
      if rest == 1 then
        [base64UrlChar (n >>> 18 &&& 0x3F), base64UrlChar (n >>> 12 &&& 0x3F)]
      else
        let n := n ||| (byte (index + 1) <<< 8)
        [ base64UrlChar (n >>> 18 &&& 0x3F), base64UrlChar (n >>> 12 &&& 0x3F)
        , base64UrlChar (n >>> 6 &&& 0x3F) ]
  String.ofList (full ++ tail)

/-- The raw 32-byte Ed25519 public key for a decoded seed.

A wrong seed size and an OpenSSL failure are distinct errors: the first names
the size the caller supplied, the second says the cryptography refused the
seed. -/
def publicKey (seed : Nats.Auth.Seed) : Except String ByteArray := do
  if seed.seed.size != Nats.Auth.seedKeyBytes then
    throw s!"NKey public key: the seed has {seed.seed.size} key bytes, \
      expected {Nats.Auth.seedKeyBytes}"
  let some raw := publicRaw seed.seed
    | throw "NKey public key: OpenSSL could not derive a public key from the seed"
  if raw.size != 32 then
    throw s!"NKey public key: OpenSSL returned {raw.size} bytes, expected 32"
  return raw

/-- The Ed25519 `Nats.Auth.Signer`: the nonce's UTF-8 bytes under the seed,
spelled as unpadded base64url.

The seed must carry exactly 32 key bytes; a shorter or longer one is refused
before the bridge is called.  The nonce is not inspected — the core already
refuses an empty one before asking for a signature — so the same bytes the
server sent are the bytes signed. -/
def signer : Nats.Auth.Signer := fun seed nonce => do
  if seed.seed.size != Nats.Auth.seedKeyBytes then
    throw s!"NKey signer: the seed has {seed.seed.size} key bytes, \
      expected {Nats.Auth.seedKeyBytes}"
  let some signature := signRaw seed.seed nonce.toUTF8
    | throw "NKey signer: OpenSSL could not sign the nonce"
  if signature.size != signatureBytes then
    throw s!"NKey signer: OpenSSL returned {signature.size} signature bytes, \
      expected {signatureBytes}"
  return encodeBase64Url signature

end NatsAuthNKey
