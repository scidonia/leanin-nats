/-
  Construction and default merging for `HeaderBlock`.

  `HeaderBlock.encode` is the canonical wire form of a header block; this module
  is the way a caller builds a block from key/value views without assembling
  wire bytes, and the exact-byte merge that layers call headers over a handle's
  default headers.  It is pure and performs no IO.
-/
import Nats.Headers

namespace Nats
namespace Headers

open Nats.Wire

/-! ## Exact view comparison -/

/-- Compare the bytes of `a` and `b` from index `i`, subject to the byte budget
`n`.  Every read goes through the checked `viewGet?`, so the scan cannot read
past either view. -/
private def viewBytesFrom (a b : View) (i : Nat) : Nat → Bool
  | 0 => true
  | n + 1 =>
    match viewGet? a i, viewGet? b i with
    | some x, some y => x == y && viewBytesFrom a b (i + 1) n
    | _, _ => false

/-- Whether two views are the same byte sequence, compared without copying
either view. -/
private def viewBytesEqual (a b : View) : Bool :=
  a.size = b.size && viewBytesFrom a b 0 a.size

/-! ## Building a block from pairs -/

/-- Check every pair in order with the same rules and order as
`HeaderBlock.encode`: an empty key is `emptyKey`, a key with a byte that is not
a key byte is `invalidKey`, and a value with a byte that is not a value byte is
`invalidValue`. -/
private def validatePairs : List (View × View) → Except HeaderError Unit
  | [] => .ok ()
  | pair :: rest =>
    if pair.1.size = 0 then
      .error .emptyKey
    else if keyValid pair.1 then
      if valueValid pair.2 then validatePairs rest
      else .error .invalidValue
    else
      .error .invalidKey

/-- Build a statusless header block from key/value views.

Each pair is validated in order with the same rules and order as
`HeaderBlock.encode`.  When every pair is valid the result keeps the pairs in
the given order, duplicates included, and no wire bytes are produced. -/
def HeaderBlock.fromPairs (pairs : List (View × View)) : Except HeaderError HeaderBlock :=
  match validatePairs pairs with
  | .error error => .error error
  | .ok () => .ok { status := none, fields := pairs }

/-! ## Merging default headers with call headers -/

/-- Merge default fields with call fields by exact key bytes.

A default entry survives when its key equals no call key, keeping the declared
order and duplicates within `defaults`; every call entry is appended in call
order, duplicates included.  The comparison is on exact view bytes, with no
trimming and no case folding.  The result keeps the call block's status. -/
def HeaderBlock.mergeFields (defaults call : HeaderBlock) : HeaderBlock :=
  { status := call.status
    fields :=
      defaults.fields.filter (fun pair =>
          !call.fields.any (fun other => viewBytesEqual pair.1 other.1))
        ++ call.fields }

/-- Merge an optional default block with an optional call block.

`none` with `none` stays `none`; a call block without defaults is kept; a
default block without a call is dropped when it is empty and statusless and
kept otherwise; two blocks are merged field-wise with the call's status kept. -/
def mergeHeaders (defaults call : Option HeaderBlock) : Option HeaderBlock :=
  match defaults, call with
  | none, none => none
  | none, some callBlock => some callBlock
  | some defaultBlock, none =>
    if defaultBlock.status.isNone && defaultBlock.fields.isEmpty then
      none
    else
      some defaultBlock
  | some defaultBlock, some callBlock => some (defaultBlock.mergeFields callBlock)

end Headers
end Nats
