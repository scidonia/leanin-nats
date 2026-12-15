/-
  The JetStream dead-letter example's broker-trace reader.

  The live contract drivers read the `-DV` protocol trace that `scripts/test.sh`
  starts the broker with, and they read it the same way: a trace line is bound
  to its position and to the connection id the server named it by; an inbound
  or outbound publication is paired only with the payload line that follows it
  on the same connection; and that payload is accepted only when the size the
  frame declares agrees with the traced bytes.  A publication that fails either
  check is not a publication at all, so a truncated or interleaved line cannot
  stand in for one and satisfy a relation.

  This module carries that mechanism and no expectation.  No subject, consumer
  name, body, attempt bound, delay or expected count lives here: each driver
  composes its own values from the example's published names, so a fixture
  value cannot be retyped into the parser.  The values an acceptance check adds
  belong to the driver that composes them, not to this module.

  It is imported by the example's contract drivers only, never by
  `JetStreamDlqWorker`, `JetStreamDlqServer` or `JetStreamDlqCaller`, so the
  shipped example path carries no test module.
-/
import TransportBridge
import Nats.JetStream.Ack.Protocol
import Lean.Data.Json

namespace JetStreamDlq
namespace Trace

open Lean
open Nats.JetStream
open Std.Async

/-! ## Trace rows -/

/-- One trace line, with its position in the trace, the connection id the
server named it by, and the line's text after that id. -/
structure TraceRow where
  /-- The line's position in the trace, for ordering lines of one connection. -/
  ordinal : Nat
  /-- The connection id the line names. -/
  cid : Nat
  /-- The line's protocol text after the connection id and, once present, the
  client's tag. -/
  text : String
  deriving Repr, BEq

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself (`"v0.1.0:Lean" - `), leaving the
protocol text the parsers read. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace's lines, each bound to its position and the connection id it
names. -/
def traceRows (trace : String) : List TraceRow :=
  let rec go (ordinal : Nat) : List String → List TraceRow
    | [] => []
    | line :: rest =>
      match line.splitOn " - cid:" with
      | _ :: afterCid :: _ =>
        match afterCid.splitOn " - " with
        | cidText :: tail =>
          match cidText.toNat? with
          | some cid =>
            { ordinal, cid, text := dropClientTag (String.intercalate " - " tail) } ::
              go (ordinal + 1) rest
          | none => go (ordinal + 1) rest
        | [] => go (ordinal + 1) rest
      | _ => go (ordinal + 1) rest
  go 0 (trace.splitOn "\n")

/-- The trace lines of one connection, in the order that connection emitted
them. -/
def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-! ## Subscriptions -/

/-- The tokens of a traced operation's parenthesized argument.  The server
separates them with single spaces; a stray empty token is dropped rather than
shifting a field. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- One traced subscription, with the connection that issued it. -/
structure SubRow where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection that issued the subscription. -/
  cid : Nat
  /-- The subject the subscription was made on. -/
  subject : String
  /-- The queue group the subscription names, when it names one. -/
  queue : Option String
  /-- The subscription id. -/
  sid : String
  deriving Repr, BEq

/-- The inbound `SUB` a trace row records, when it records one. -/
def subRow? (row : TraceRow) : Option SubRow :=
  match row.text.dropPrefix? "<<- [SUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid] =>
        some { ordinal := row.ordinal, cid := row.cid, subject, queue := none, sid }
      | [subject, queue, sid] =>
        some { ordinal := row.ordinal, cid := row.cid, subject, queue := some queue, sid }
      | _ => none
    | none => none
  | none => none

/-- Every inbound subscription the trace records. -/
def subRows (rows : List TraceRow) : List SubRow :=
  rows.filterMap subRow?

/-! ## Publications -/

/-- Which way a publication crossed the broker on its connection. -/
inductive Direction where
  /-- The server received the publication from the client. -/
  | inbound
  /-- The server sent the publication to the client. -/
  | outbound
  deriving Repr, DecidableEq, BEq

/-- One traced publication frame before its payload line is paired: the frame's
own fields, without the body it declares. -/
private structure Frame where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the publication crossed on. -/
  cid : Nat
  /-- Which way the publication crossed. -/
  direction : Direction
  /-- The subject the message was sent on. -/
  subject : String
  /-- The message's reply subject, when it has one. -/
  reply : Option String
  /-- The declared header bytes, for a header message. -/
  headerSize : Option Nat
  /-- The declared total body bytes, including any header block. -/
  totalSize : Nat

/-- The parenthesized argument of a publication frame, when the row carries
one under the given opening text and is closed by `]`. -/
private def frameInner? (text : String) (opening : String) : Option String :=
  match text.dropPrefix? opening with
  | some inner => (inner.dropSuffix? "]").map (·.toString)
  | none => none

/-- A frame's tokens with the receiving subscription id removed.

An outbound message names the subscription it was sent to between its subject
and, when present, its reply; an inbound publication names no subscription.
The id is not part of a publication's meaning, so it is dropped before the
remaining fields are read. -/
private def publicationTokens (direction : Direction) (inner : String) : List String :=
  match direction with
  | .inbound => spaceTokens inner
  | .outbound =>
    match spaceTokens inner with
    | subject :: _sid :: rest => subject :: rest
    | _ => []

/-- The subject, optional reply, optional declared header bytes and declared
total bytes of a publication frame's argument.

The header form carries three or four tokens (`subject [reply] headerSize
totalSize`), and the plain form two or three (`subject [reply] size`).  A size
token that is not a decimal number leaves the frame unread rather than
defaulted, so a frame of the other form cannot be misread as a size. -/
private def frameFields? (direction : Direction) (header : Bool) (inner : String) :
    Option (String × Option String × Option Nat × Nat) :=
  match publicationTokens direction inner with
  | [subject, size] =>
    if header then
      none
    else
      size.toNat?.map fun total => (subject, none, none, total)
  | [subject, reply, size] =>
    if header then
      match reply.toNat?, size.toNat? with
      | some headerSize, some totalSize => some (subject, none, some headerSize, totalSize)
      | _, _ => none
    else
      size.toNat?.map fun total => (subject, some reply, none, total)
  | [subject, reply, headerSize, totalSize] =>
    if header then
      match headerSize.toNat?, totalSize.toNat? with
      | some headerSize, some totalSize => some (subject, some reply, some headerSize, totalSize)
      | _, _ => none
    else
      none
  | _ => none

/-- The publication frame a trace row records, when it records one. -/
private def frame? (row : TraceRow) : Option Frame :=
  let recognized : Option (Direction × Bool × String) :=
    match frameInner? row.text "<<- [PUB " with
    | some inner => some (.inbound, false, inner)
    | none =>
      match frameInner? row.text "<<- [HPUB " with
      | some inner => some (.inbound, true, inner)
      | none =>
        match frameInner? row.text "->> [MSG " with
        | some inner => some (.outbound, false, inner)
        | none =>
          match frameInner? row.text "->> [HMSG " with
          | some inner => some (.outbound, true, inner)
          | none => none
  match recognized with
  | none => none
  | some (direction, header, inner) =>
    match frameFields? direction header inner with
    | none => none
    | some (subject, reply, headerSize, totalSize) =>
      some
        { ordinal := row.ordinal
          cid := row.cid
          direction
          subject
          reply
          headerSize
          totalSize }

/-- The body a `MSG_PAYLOAD` trace row records, when it records a complete
printable body.  The row after the marker is a JSON array whose first element
is the body string, so an escaped payload is decoded. -/
private def payloadText? (text : String) : Option String :=
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none
where
  payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none

/-- Strip a traced header block from a payload, leaving the body, and accept the
payload only when its byte size agrees with what the frame declares.

The broker's quoted payload row carries the header block ahead of the body for
a header publication; the blank line that ends the block is the split point.
The declared size must agree with the traced payload before the body is read,
so a truncated line is refused rather than read as a shorter body. -/
private def bodyOf (headerSize : Option Nat) (totalSize : Nat) (traced : String) :
    Except String String := do
  let tracedSize := traced.toUTF8.size
  match headerSize with
  | some headerSize =>
    if tracedSize != totalSize && tracedSize + headerSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {headerSize} header \
        bytes of {totalSize} total; the trace line is not the complete body"
  | none =>
    if tracedSize != totalSize then
      throw s!"the traced payload is {tracedSize} bytes but the line declares {totalSize}; \
        the trace line is not the complete body"
  if traced.startsWith "NATS/1.0" then
    match traced.splitOn "\r\n\r\n" with
    | _ :: body :: rest => pure (String.intercalate "\r\n\r\n" (body :: rest))
    | _ => pure traced
  else
    pure traced

/-- One traced publication: the frame and the body its following payload line
recorded and its declared size accepted. -/
structure Publication where
  /-- The line's position in the trace. -/
  ordinal : Nat
  /-- The connection the publication crossed on. -/
  cid : Nat
  /-- Which way the publication crossed. -/
  direction : Direction
  /-- The subject the message was sent on. -/
  subject : String
  /-- The message's reply subject, when it has one. -/
  reply : Option String
  /-- The declared header bytes, for a header publication. -/
  headerSize : Option Nat
  /-- The body, after any header block, whose declared size was accepted. -/
  body : String
  deriving Repr

/-- Whether a trace row records a line the server sent to the client. -/
private def outboundRow (row : TraceRow) : Bool :=
  row.text.startsWith "->> "

/-- The payload paired with a publication frame: the next row on the same
connection in the same direction.  The broker traces the two directions from
different goroutines, so a line of the other direction can sit between a
header and its payload. -/
private def pairedPayload? (direction : Direction) (rest : List TraceRow) : Option String :=
  let outbound := match direction with
    | .outbound => true
    | .inbound => false
  match rest.find? (fun row => outboundRow row == outbound) with
  | some row => payloadText? row.text
  | none => none

/-- Every publication on one connection, in that connection's order, each
paired with the next payload line in the same direction on the same connection,
and accepted only when the declared size agrees. -/
def publicationsFor (rows : List TraceRow) (cid : Nat) : List Publication :=
  let rec collect : List TraceRow → List Publication
    | [] => []
    | row :: rest =>
      match frame? row with
      | some frame =>
        match pairedPayload? frame.direction rest with
        | some traced =>
          match bodyOf frame.headerSize frame.totalSize traced with
          | .ok body =>
            { ordinal := frame.ordinal, cid := frame.cid, direction := frame.direction,
              subject := frame.subject, reply := frame.reply,
              headerSize := frame.headerSize, body } :: collect rest
          | .error _ => collect rest
        | none => collect rest
      | none => collect rest
  collect (rowsFor rows cid)

/-- The acknowledgement address an outbound delivery carries, decoded from the
delivery's raw reply subject through the acknowledgement-subject grammar.  A
publication the server received, or one with no reply, is not a delivery. -/
def ackPublication? (publication : Publication) : Option Ack.AckAddress :=
  match publication.direction, publication.reply with
  | .outbound, some reply => Ack.AckAddress.parse? reply
  | _, _ => none

/-! ## Bounded waiting -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-- Poll `poll` until it produces a value or the monotonic `deadline` in
milliseconds is reached.

The wait is a setup control: it holds a run until an observation the run has
already caused is visible, and a deadline that passes reports the missing
observation instead of hanging.  A scenario's own relation is asserted by the
driver against the observation this returns, never by the deadline. -/
partial def waitFor {α : Type} (label : String) (deadline : Nat) (poll : IO (Option α)) :
    IO α := do
  match ← poll with
  | some value => pure value
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      throw (IO.userError s!"the setup wait for {label} did not observe it within its deadline")
    sleepMillis 25
    waitFor label deadline poll

end Trace
end JetStreamDlq
