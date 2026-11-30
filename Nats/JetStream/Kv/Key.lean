/-
  A key-value bucket's key grammar and the subject a key is stored under.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>

  A bucket is a stream whose subjects are `$KV.<bucket>.>`, so a key is stored
  at `$KV.<bucket>.<key>`: the key's characters continue the subject after the
  bucket's own token.  A dotted key therefore addresses a subject hierarchy, and
  each complete key is still one subject.

  Official KV keys allow ASCII letters, digits, `-`, `_`, `=`, `.` and `/`.  A
  key is nonempty, does not begin or end with `.`, and does not contain two
  adjacent periods.  Everything else is refused: whitespace, the subject
  wildcards `*` and `>`, and every other punctuation.

  This grammar is written here rather than delegated to `Nats.isToken`: a key
  may carry `.`, `/` and `=`, so the general publish-subject token grammar
  refuses keys the store accepts, and it would accept punctuation a key may not
  carry.
-/

namespace Nats
namespace JetStream
namespace Kv
namespace Key

/-- One key character: an ASCII letter or digit, or `-`, `_`, `=`, `.` or `/`.

The ranges are written out so a non-ASCII letter or digit is not a key
character; the punctuation is the set the KV documentation lists. -/
def isKeyChar (c : Char) : Bool :=
  decide ((0x30 ≤ c.toNat ∧ c.toNat ≤ 0x39) ∨
    (0x41 ≤ c.toNat ∧ c.toNat ≤ 0x5A) ∨
    (0x61 ≤ c.toNat ∧ c.toNat ≤ 0x7A) ∨
    c = '-' ∨ c = '_' ∨ c = '=' ∨ c = '.' ∨ c = '/')

/-- Whether a character list carries two adjacent periods.

A key is a sequence of nonempty period-separated pieces, so `a..b` is refused
exactly like a leading or trailing period. -/
private def adjacentDots : List Char → Bool
  | first :: second :: rest =>
    (first == '.' && second == '.') || adjacentDots (second :: rest)
  | _ => false

/-- Whether `key` is a valid KV key.

A key is nonempty, every character is a key character, the first and last
characters are not `.`, and no two periods are adjacent.  Dotted keys such as
`a.b` are valid and keep both pieces; wildcards, whitespace and unsupported
punctuation are not key characters. -/
def valid (key : String) : Bool :=
  !key.isEmpty &&
    key.toList.all isKeyChar &&
    !key.startsWith "." &&
    !key.endsWith "." &&
    !adjacentDots key.toList

/-- The subject prefix every key of a bucket shares: `$KV.<bucket>.`. -/
def subjectPrefix (bucket : String) : String := "$KV." ++ bucket ++ "."

/-- The subject filter a bucket's stream watches: `$KV.<bucket>.>`.

The `>` wildcard covers every key's subject, so one stream holds the whole
bucket. -/
def subjectFilter (bucket : String) : String := subjectPrefix bucket ++ ">"

/-- The subject a key is stored under: `$KV.<bucket>.<key>`.

A dotted key contributes its periods to the subject, so `a.b` under `orders`
maps to `$KV.orders.a.b`; that is one subject, and a put to it replaces or adds
a revision under the same subject rather than creating a second key. -/
def subject (bucket key : String) : String := subjectPrefix bucket ++ key

/-- The subject of a key, refusing a key the KV grammar does not allow.

The refusal names the offending key; the accepted form is stated with it so a
caller learns what to send rather than only that this key was refused. -/
def subject? (bucket key : String) : Except String String :=
  if valid key then
    pure (subject bucket key)
  else
    throw s!"{repr key} is not a valid KV key: a key is nonempty, uses only \
      ASCII letters, digits, '-', '_', '=', '.' and '/', does not begin or end \
      with '.', and does not contain two adjacent periods"

end Key
end Kv
end JetStream
end Nats
