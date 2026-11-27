/-
  Checks for `Nats.Headers`: which blocks parse, what they parse to, and which
  malformed or truncated blocks are refused with which error.
-/
import Nats.Headers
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

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ keepsOrderedFields
  , keepsExactStatus
  , recognizesNoResponders
  , refusesWrongVersion
  , refusesMalformedStatus
  , refusesMalformedPair
  , refusesIncompleteOrTrailing
  ].mapM id

end NatsTest.Client.Headers
