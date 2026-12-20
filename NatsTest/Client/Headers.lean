/-
  Checks for `Nats.Headers`: which blocks parse, what they parse to, which
  malformed or truncated blocks are refused with which error, and that
  `HeaderBlock.encode` writes the canonical bytes of a block.

  The encoder checks use literal byte strings for every canonical form — a
  statusless block with duplicate ordered fields, a status with a description,
  and a status whose empty description must not leave a stray space — and they
  tie the encoding back to the parser and to `HeaderBlock.encodedSize`, so a
  byte the encoder adds or omits cannot pass.
-/
import Nats.Headers
import Nats.Headers.Builder
import NatsTest.Harness

namespace NatsTest.Client.Headers

open NatsTest
open Nats.Wire
open Nats.Headers

/-- A string's bytes as the view a parse scans, spelled the way a check reads
its input. -/
def bytes (text : String) : View := viewOfString text

/-- Parse `raw` and report whether `holds` is true of the result. -/
def expectBlock (name : String) (raw : String) (holds : HeaderBlock → Bool)
    (detail : HeaderBlock → String) : IO Result :=
  match parseHeaders (bytes raw) with
  | .ok block => check name (holds block) (detail block)
  | .error error => check name false s!"expected a parse, got {repr error}"

/-- The error a literal block is refused with, if it is refused. -/
def errorOf (raw : String) : Option HeaderError :=
  match parseHeaders (bytes raw) with
  | .error error => some error
  | .ok _ => none

/-- The pairs a statusless block carries stay in wire order, duplicate keys
included, and the block has no status. -/
def keepsOrderedFields : IO Result :=
  expectBlock "a statusless block keeps its ordered pairs, duplicate included"
    "NATS/1.0\r\nAlpha: one\r\nBeta: two\r\nAlpha: one\r\n\r\n"
    (fun block =>
      block.status == none &&
        block.fields == [(viewOfString "Alpha", viewOfString "one"),
                         (viewOfString "Beta", viewOfString "two"),
                         (viewOfString "Alpha", viewOfString "one")])
    fun block => s!"status {repr block.status}, fields {repr block.fields}"

/-- A 503 status line keeps its exact code and description bytes. -/
def keepsExactStatus : IO Result :=
  expectBlock "a 503 status line keeps its exact code and description"
    "NATS/1.0 503 No Responders\r\nNats-Request-Status: 503\r\n\r\n"
    (fun block =>
      block.status == some { code := 503, description := viewOfString "No Responders" } &&
        block.fields == [(viewOfString "Nats-Request-Status", viewOfString "503")])
    fun block => s!"status {repr block.status}"

/-- Status 503 is the no-responders status; 200 and a statusless block are not. -/
def recognizesNoResponders : IO Result :=
  let noResponders :=
    match parseHeaders (bytes "NATS/1.0 503 No Responders\r\n\r\n") with
    | .ok block => isNoResponders block
    | .error _ => false
  let ok :=
    match parseHeaders (bytes "NATS/1.0 200 OK\r\n\r\n") with
    | .ok block => isNoResponders block
    | .error _ => true
  let statusless :=
    match parseHeaders (bytes "NATS/1.0\r\n\r\n") with
    | .ok block => isNoResponders block
    | .error _ => true
  check "503 is noResponders, while 200 and a statusless block are not"
    (noResponders && !ok && !statusless)
    s!"503 {noResponders}, 200 {ok}, statusless {statusless}"

/-- A block that does not begin with the `NATS/1.0` line is refused. -/
def refusesWrongVersion : IO Result :=
  checkEq "a block with a different version line is refused"
    (some .badVersion) (errorOf "NATS/9.9\r\n\r\n")

/-- A status code that is not exactly three digits is refused. -/
def refusesMalformedStatus : IO Result :=
  check "a two-digit, non-digit or four-digit status code is refused"
    (errorOf "NATS/1.0 50\r\n\r\n" == some .malformedStatus &&
      errorOf "NATS/1.0 abc\r\n\r\n" == some .malformedStatus &&
      errorOf "NATS/1.0 0503\r\n\r\n" == some .malformedStatus)
    s!"two-digit {repr (errorOf "NATS/1.0 50\r\n\r\n")}, \
non-digit {repr (errorOf "NATS/1.0 abc\r\n\r\n")}, \
four-digit {repr (errorOf "NATS/1.0 0503\r\n\r\n")}"

/-- A field line without `: ` and one with an empty key are refused. -/
def refusesMalformedPair : IO Result :=
  check "a field without a separator and a field with an empty key are refused"
    (errorOf "NATS/1.0\r\nBroken\r\n\r\n" == some .missingSeparator &&
      errorOf "NATS/1.0\r\n: value\r\n\r\n" == some .emptyKey)
    s!"no separator {repr (errorOf "NATS/1.0\r\nBroken\r\n\r\n")}, \
empty key {repr (errorOf "NATS/1.0\r\n: value\r\n\r\n")}"

/-- A block without its terminating blank line, and one with bytes after it,
are refused. -/
def refusesIncompleteOrTrailing : IO Result :=
  check "a block without its blank line, with trailing bytes, or without CRLF is refused"
    (errorOf "NATS/1.0\r\nAlpha: one\r\n" == some .truncated &&
      errorOf "NATS/1.0\r\n\r\nx" == some .trailingBytes &&
      errorOf "NATS/1.0" == some .badVersion)
    s!"incomplete {repr (errorOf "NATS/1.0\r\nAlpha: one\r\n")}, \
trailing {repr (errorOf "NATS/1.0\r\n\r\nx")}, \
no-crlf {repr (errorOf "NATS/1.0")}"

/-- The canonical bytes of `block` are exactly `expected`.

The expected value is the literal wire segment, so a missing CRLF, a reordered
field or a stray space shows up as bytes that differ. -/
def expectEncoding (name : String) (block : HeaderBlock)
    (expected : String) : IO Result :=
  match HeaderBlock.encode block with
  | .ok encoded => checkEq name expected.toUTF8 encoded
  | .error error =>
    check name false s!"expected {repr expected.toUTF8}, got the error {repr error}"

/-- A statusless block encodes its duplicate fields in wire order. -/
def encodesStatuslessFields : IO Result :=
  let block : HeaderBlock :=
    { fields :=
        [(viewOfString "Alpha", viewOfString "one"),
         (viewOfString "Beta", viewOfString "two"),
         (viewOfString "Alpha", viewOfString "one")] }
  expectEncoding
    "a statusless block encodes with its duplicate fields in wire order"
    block "NATS/1.0\r\nAlpha: one\r\nBeta: two\r\nAlpha: one\r\n\r\n"

/-- A status and its description share the version line, ahead of the fields. -/
def encodesStatusWithDescription : IO Result :=
  let block : HeaderBlock :=
    { status := some { code := 503, description := viewOfString "No Responders" }
      fields := [(viewOfString "Nats-Request-Status", viewOfString "503")] }
  expectEncoding
    "a status and description encode on the version line before the fields"
    block "NATS/1.0 503 No Responders\r\nNats-Request-Status: 503\r\n\r\n"

/-- An empty description omits the space as well as the text. -/
def encodesStatusWithoutDescription : IO Result :=
  let block : HeaderBlock :=
    { status := some { code := 200, description := default } }
  expectEncoding
    "a status without a description encodes the code alone, with no stray space"
    block "NATS/1.0 200\r\n\r\n"

/-- Whether the encoder refuses `block` with exactly `error`: an `Except.error`
carries no bytes, so nothing is written for the refused block. -/
def refusedWith (block : HeaderBlock) (error : HeaderError) : Bool :=
  match HeaderBlock.encode block with
  | .error actual => actual == error
  | .ok _ => false

/-- A status code outside 100–999 and a description with a byte a line cannot
hold are refused with their named errors, and no bytes are returned. -/
def refusesInvalidStatus : IO Result :=
  let belowRange : HeaderBlock :=
    { status := some { code := 99, description := default } }
  let aboveRange : HeaderBlock :=
    { status := some { code := 1000, description := default } }
  let badDescription : HeaderBlock :=
    { status := some { code := 200, description := viewOfString "Bad\rDescription" } }
  check
    "an out-of-range status code and a description with a CR are refused, with no bytes"
    (refusedWith belowRange .malformedStatus
      && refusedWith aboveRange .malformedStatus
      && refusedWith badDescription .invalidStatusDescription)
    s!"99 {repr (HeaderBlock.encode belowRange)}, \
1000 {repr (HeaderBlock.encode aboveRange)}, \
description {repr (HeaderBlock.encode badDescription)}"

/-- An empty key, a key with a non-key byte and a value with a non-value byte
are refused with their named errors, and no bytes are returned. -/
def refusesInvalidFields : IO Result :=
  let noKey : HeaderBlock := { fields := [(viewOfString "", viewOfString "value")] }
  let spacedKey : HeaderBlock :=
    { fields := [(viewOfString "Bad Key", viewOfString "value")] }
  let badValue : HeaderBlock :=
    { fields := [(viewOfString "Key", viewOfString "bad\rvalue")] }
  check
    "an empty key, a key with a space and a value with a CR are refused, with no bytes"
    (refusedWith noKey .emptyKey
      && refusedWith spacedKey .invalidKey
      && refusedWith badValue .invalidValue)
    s!"empty key {repr (HeaderBlock.encode noKey)}, \
spaced key {repr (HeaderBlock.encode spacedKey)}, \
value {repr (HeaderBlock.encode badValue)}"

/-- Parsing a canonical block and encoding the parsed block returns exactly the
same bytes, and parsing those bytes returns the same block.

The cases cover a statusless block, ordered duplicates, a status with a
description, a status without one, and an empty value. -/
def roundTripsParsedBlocks : IO Result :=
  let raws : List String :=
    [ "NATS/1.0\r\n\r\n"
    , "NATS/1.0\r\nAlpha: one\r\nBeta: two\r\nAlpha: one\r\n\r\n"
    , "NATS/1.0 503 No Responders\r\nNats-Request-Status: 503\r\n\r\n"
    , "NATS/1.0 200\r\n\r\n"
    , "NATS/1.0\r\nEmpty-Value: \r\n\r\n"
    ]
  let roundTrips (raw : String) : Bool :=
    match parseHeaders (viewOfString raw) with
    | .error _ => false
    | .ok block =>
      match HeaderBlock.encode block with
      | .error _ => false
      | .ok encoded =>
        encoded == raw.toUTF8 &&
          (match parseHeaders encoded.toByteSlice with
           | .ok reparsed => reparsed == block
           | .error _ => false)
  let failed := raws.filter fun raw => !roundTrips raw
  check "a parsed block encodes back to its own bytes and parses to the same block"
    failed.isEmpty
    s!"literals that do not round-trip: {repr failed}"

/-- The encoding of a block is exactly `block.encodedSize` bytes, whether the
block came from a parse or was built directly. -/
def agreesWithEncodedSize : IO Result :=
  let statusless : HeaderBlock := {}
  let statuslessFields : HeaderBlock :=
    { fields :=
        [(viewOfString "Alpha", viewOfString "one"),
         (viewOfString "Beta", viewOfString "two")] }
  let statusWithDescription : HeaderBlock :=
    { status := some { code := 503, description := viewOfString "No Responders" }
      fields := [(viewOfString "Nats-Request-Status", viewOfString "503")] }
  let statusOnly : HeaderBlock :=
    { status := some { code := 200, description := default } }
  let sizeAgrees (block : HeaderBlock) : Bool :=
    match HeaderBlock.encode block with
    | .ok encoded => encoded.size == block.encodedSize
    | .error _ => false
  check "an encoding's byte count equals the block's encodedSize"
    (sizeAgrees statusless && sizeAgrees statuslessFields
      && sizeAgrees statusWithDescription && sizeAgrees statusOnly)
    s!"statusless {sizeAgrees statusless}, \
fields {sizeAgrees statuslessFields}, \
status {sizeAgrees statusWithDescription}, \
status-only {sizeAgrees statusOnly}"

/-- Building a block from valid pairs keeps them in declared order, duplicates
included, and leaves the block statusless. -/
def buildsFromPairsInOrder : IO Result :=
  let pairs : List (View × View) :=
    [ (viewOfString "Alpha", viewOfString "one")
    , (viewOfString "Beta", viewOfString "two")
    , (viewOfString "Alpha", viewOfString "one")
    , (viewOfString "Empty-Value", viewOfString "")
    ]
  let expected : HeaderBlock :=
    { status := none
      fields :=
        [ (viewOfString "Alpha", viewOfString "one")
        , (viewOfString "Beta", viewOfString "two")
        , (viewOfString "Alpha", viewOfString "one")
        , (viewOfString "Empty-Value", viewOfString "")
        ] }
  match HeaderBlock.fromPairs pairs with
  | .ok block =>
    checkEq
      "HeaderBlock.fromPairs keeps valid pairs in declared order, duplicates included, statusless"
      expected block
  | .error error =>
    check
      "HeaderBlock.fromPairs keeps valid pairs in declared order, duplicates included, statusless"
      false s!"expected a block, got the error {repr error}"

/-- The error building a block from `pairs` is refused with, if it is refused. -/
def buildErrorOf (pairs : List (View × View)) : Option HeaderError :=
  match HeaderBlock.fromPairs pairs with
  | .error error => some error
  | .ok _ => none

/-- An empty key, an invalid key byte and an invalid value byte are refused, and
an empty key outranks an invalid value byte while an invalid key byte outranks
it too. -/
def refusesInvalidPairs : IO Result :=
  let emptyKey : List (View × View) :=
    [(viewOfString "", viewOfString "value")]
  let invalidKey : List (View × View) :=
    [(viewOfString "Bad Key", viewOfString "value")]
  let invalidValue : List (View × View) :=
    [(viewOfString "Key", viewOfString "bad\rvalue")]
  let emptyKeyAndBadValue : List (View × View) :=
    [(viewOfString "", viewOfString "bad\rvalue")]
  let invalidKeyAndBadValue : List (View × View) :=
    [(viewOfString "Bad Key", viewOfString "bad\rvalue")]
  checkEq
    "HeaderBlock.fromPairs refuses an empty key, an invalid key byte and an invalid value byte"
    [some .emptyKey, some .invalidKey, some .invalidValue, some .emptyKey, some .invalidKey]
    [buildErrorOf emptyKey, buildErrorOf invalidKey, buildErrorOf invalidValue,
     buildErrorOf emptyKeyAndBadValue, buildErrorOf invalidKeyAndBadValue]

/-- A block built from pairs encodes to the canonical wire bytes, duplicates in
order, and those bytes parse back to the same statusless block. -/
def fromPairsEncodesCanonically : IO Result :=
  let name :=
    "a fromPairs block encodes to the canonical header bytes and parses back to the same pairs"
  let pairs : List (View × View) :=
    [ (viewOfString "Alpha", viewOfString "one")
    , (viewOfString "Beta", viewOfString "two")
    , (viewOfString "Alpha", viewOfString "one")
    ]
  let expectedRaw := "NATS/1.0\r\nAlpha: one\r\nBeta: two\r\nAlpha: one\r\n\r\n"
  let expected : HeaderBlock :=
    { status := none
      fields :=
        [ (viewOfString "Alpha", viewOfString "one")
        , (viewOfString "Beta", viewOfString "two")
        , (viewOfString "Alpha", viewOfString "one")
        ] }
  match HeaderBlock.fromPairs pairs with
  | .error error =>
    check name false s!"expected a block, got the error {repr error}"
  | .ok block =>
    match HeaderBlock.encode block with
    | .error error =>
      check name false s!"expected {repr expectedRaw.toUTF8}, got the error {repr error}"
    | .ok encoded =>
      match parseHeaders encoded.toByteSlice with
      | .ok block =>
        check name
          (encoded == expectedRaw.toUTF8 && block == expected)
          s!"bytes {repr encoded}, parsed {repr block}"
      | .error error =>
        check name false
          s!"bytes {repr encoded}, parse error {repr error}"

/-- Merging fields compares keys byte for byte: an overridden default name is
dropped from every occurrence, a differently cased key survives in declared
order, and every call entry is appended in call order with duplicates kept. -/
def mergesByExactKey : IO Result :=
  let defaults : HeaderBlock :=
    { fields :=
        [ (viewOfString "A", viewOfString "1")
        , (viewOfString "B", viewOfString "2")
        , (viewOfString "A", viewOfString "3")
        , (viewOfString "c", viewOfString "4")
        ] }
  let call : HeaderBlock :=
    { fields :=
        [ (viewOfString "A", viewOfString "9")
        , (viewOfString "b", viewOfString "8")
        , (viewOfString "A", viewOfString "7")
        ] }
  let expected : HeaderBlock :=
    { fields :=
        [ (viewOfString "B", viewOfString "2")
        , (viewOfString "c", viewOfString "4")
        , (viewOfString "A", viewOfString "9")
        , (viewOfString "b", viewOfString "8")
        , (viewOfString "A", viewOfString "7")
        ] }
  checkEq
    "mergeFields drops overridden default names, keeps other defaults in declared order and appends call duplicates"
    expected (defaults.mergeFields call)

/-- The optional-block merge drops an empty statusless default, keeps a call
block alone, and when both are present merges their fields and keeps the call's
status. -/
def mergeHeaderOptions : IO Result :=
  let empty : HeaderBlock := {}
  let defaults : HeaderBlock :=
    { fields := [(viewOfString "A", viewOfString "1")] }
  let call : HeaderBlock :=
    { status := some { code := 200, description := default }
      fields := [(viewOfString "X", viewOfString "1")] }
  let expected : HeaderBlock :=
    { status := call.status
      fields :=
        [ (viewOfString "A", viewOfString "1")
        , (viewOfString "X", viewOfString "1")
        ] }
  let both := mergeHeaders (some defaults) (some call)
  check
    "mergeHeaders keeps none/default/call blocks and preserves the call status when both are present"
    (mergeHeaders none none == none
      && mergeHeaders none (some call) == some call
      && mergeHeaders (some empty) none == none
      && mergeHeaders (some defaults) none == some defaults
      && both == some (defaults.mergeFields call)
      && both == some expected
      && both.map (fun block => block.status) == some call.status)
    s!"none/none {repr (mergeHeaders none none)}, \
none/call {repr (mergeHeaders none (some call))}, \
empty/none {repr (mergeHeaders (some empty) none)}, \
defaults/none {repr (mergeHeaders (some defaults) none)}, \
both {repr both}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ keepsOrderedFields
  , keepsExactStatus
  , recognizesNoResponders
  , refusesWrongVersion
  , refusesMalformedStatus
  , refusesMalformedPair
  , refusesIncompleteOrTrailing
  , encodesStatuslessFields
  , encodesStatusWithDescription
  , encodesStatusWithoutDescription
  , refusesInvalidStatus
  , refusesInvalidFields
  , roundTripsParsedBlocks
  , agreesWithEncodedSize
  , buildsFromPairsInOrder
  , refusesInvalidPairs
  , fromPairsEncodesCanonically
  , mergesByExactKey
  , mergeHeaderOptions
  ].mapM id

end NatsTest.Client.Headers
