/-
  The live checks: a real `nats-server` configured for user/password and for
  token authentication, and a client built from the core's machine plus this
  package's handshake.

  This module is the package's only transport.  It opens a TCP connection, feeds
  the broker's bytes to `Nats.Connection.feed`, and puts every `.send` effect on
  the wire, so the credential's `CONNECT` is the bytes the core built rather than
  anything the test assembled by hand.  It is a test driver, not a transport
  package: it lives in the test library and nothing in `NatsAuth` imports it.

  A connection ends in one of two ways here.  A flush and a delivery are waited
  for by reading until the effect they name arrives; a refusal is the core's own
  terminal transition, `Nats.Connection.Phase.failed cause`, which
  `Nats.Connection.complaint` reaches for every server `-ERR` outside the
  recoverable class.
-/
import NatsAuth
import Nats.Connection
import Nats.Info
import Nats.Wire
import NatsAuthTest.Harness
import Std.Async

namespace NatsAuthTest.Live

open NatsAuthTest
open Nats
open Nats.Connection

/-- The subject the exchange scenario subscribes to and publishes on. -/
def exchangeSubject : String := "auth.package.test"

/-- The payload the exchange scenario delivers. -/
def exchangePayload : String := "hello from the auth package"

/-- A client socket over the core's machine. -/
structure Live where
  /-- The TCP connection to the broker. -/
  socket : Std.Async.TCP.Socket.Client
  /-- The machine's state, including the credential it handshook with. -/
  state : Connection.State

/-- The result of reading until the caller's condition holds or the connection
ends.  `fatal` carries a cause only for the core's fatal transition; a clean
caller close is not produced by a broker the client has not closed itself. -/
structure Pumped where
  state : Connection.State
  deliveries : List Connection.Delivery
  /-- The `closed` effects the core emitted, in order. -/
  closes : List (Option String)
  /-- The `authFailure` texts the core reported, in order. -/
  authFailures : List String
  /-- The fatal cause the machine carries, when it reached `Phase.failed`. -/
  fatal : Option String

/-! ## Socket plumbing -/

def address (port : Nat) : Std.Net.SocketAddressV4 :=
  { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := UInt16.ofNat port }

def openSocket (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let socket ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (socket.connect (address port))
  return socket

def recvChunk (socket : Std.Async.TCP.Socket.Client) : IO (Option Nats.Wire.Bytes) :=
  Std.Async.Async.block (socket.recv? 65536)

def sendAll (socket : Std.Async.TCP.Socket.Client) (bytes : Nats.Wire.Bytes) : IO Unit :=
  Std.Async.Async.block (socket.send bytes)

/-- Put the effects a transport carries out on the wire, in order.

The other effect constructors are a delivery to a subscriber, a flush
acknowledgement, a recoverable report and a close; the caller reads those from
the outcome, so there is nothing to put on the wire for them here. -/
def perform (socket : Std.Async.TCP.Socket.Client) (outcome : Connection.Outcome) : IO Unit :=
  outcome.effects.forM fun effect =>
    match effect with
    | .send bytes => sendAll socket bytes
    | _ => pure ()

/-- The deliveries an effect list carries, in order. -/
def deliveriesOf (effects : List Connection.Effect) : List Connection.Delivery :=
  effects.filterMap fun effect =>
    match effect with
    | .deliver delivery => some delivery
    | _ => none

/-- The causes an effect list closes with, in order. -/
def closesOf (effects : List Connection.Effect) : List (Option String) :=
  effects.filterMap fun effect =>
    match effect with
    | .closed cause => some cause
    | _ => none

/-- The authorization-refusal texts an effect list reports, in order. -/
def authFailuresOf (effects : List Connection.Effect) : List String :=
  effects.filterMap fun effect =>
    match effect with
    | .authFailure message => some message
    | _ => none

/-- Whether an effect list acknowledges flush `id`. -/
def acknowledges (effects : List Connection.Effect) (id : Nat) : Bool :=
  effects.any fun effect =>
    match effect with
    | .flushAcked other => other == id
    | _ => false

/-! ## The greeting -/

/-- Read until the broker's first `INFO` frame is complete.

The broker speaks first, so the first frame must be `INFO`; anything else is a
protocol the client cannot join.  The bytes after the frame are handed back
because a server may put a `PING` in the same read, and the machine has to apply
it rather than the test dropping it. -/
partial def readGreeting (socket : Std.Async.TCP.Socket.Client) (pending : Nats.Wire.Bytes) :
    IO (Nats.Info.Info × Nats.Wire.Bytes) := do
  match Nats.Wire.decode pending with
  | .error message => throw (IO.userError s!"the greeting is not a server frame: {message}")
  | .ok none =>
    let some chunk ← recvChunk socket
      | throw (IO.userError "the broker closed the connection before sending INFO")
    readGreeting socket (pending ++ chunk)
  | .ok (some (frame, rest)) =>
    match frame with
    | .info json =>
      match Nats.Info.parse json.toUTF8 with
      | .error message => throw (IO.userError s!"the greeting's INFO is malformed: {message}")
      | .ok info => return (info, rest)
    | _ => throw (IO.userError "the broker's first frame is not INFO")

/-- Hand the bytes that followed `INFO` to the connected machine, if any. -/
def feedRemainder (socket : Std.Async.TCP.Socket.Client) (state : Connection.State)
    (rest : Nats.Wire.Bytes) : IO Connection.State := do
  if rest.size == 0 then
    return state
  else
    match Connection.feed state rest with
    | .error message => throw (IO.userError s!"the greeting's remainder was refused: {message}")
    | .ok outcome =>
      perform socket outcome
      return outcome.state

/-- Read the greeting on an open socket and answer it with this package's
handshake for `credential`.

A credential the core cannot bind is an error before any `CONNECT` exists, so a
failed handshake leaves the broker with nothing to reject. -/
def connectLiveOn (socket : Std.Async.TCP.Socket.Client)
    (credential : Connection.Credential) : IO Live := do
  let (info, rest) ← readGreeting socket ByteArray.empty
  match NatsAuth.handshake credential info with
  | .error message =>
    throw (IO.userError s!"the credential did not bind to the greeting: {message}")
  | .ok outcome =>
    perform socket outcome
    let state ← feedRemainder socket outcome.state rest
    return { socket, state }

/-- Open a connection and handshake on it. -/
def connectLive (port : Nat) (credential : Connection.Credential) : IO Live := do
  let socket ← openSocket port
  connectLiveOn socket credential

/-! ## Reading -/

/-- The server's bytes, one read at a time, applied in order.

Every read is fed whole: an incomplete frame stays in the machine's buffer, and
a read carrying several frames applies all of them.  The walk stops when `stop`
holds for the outcome and the deliveries so far, or when the machine reaches a
terminal phase.  A fatal phase is reported with its cause; every later byte
belongs to a connection the broker has already ended. -/
partial def pump (socket : Std.Async.TCP.Socket.Client) (state : Connection.State)
    (deliveries : List Connection.Delivery) (closesSoFar : List (Option String))
    (authFailuresSoFar : List String)
    (stop : Connection.Outcome → List Connection.Delivery → Bool) : IO Pumped := do
  match state.phase with
  | .failed cause =>
    return { state, deliveries, closes := closesSoFar,
             authFailures := authFailuresSoFar, fatal := some cause }
  | .closed =>
    return { state, deliveries, closes := closesSoFar,
             authFailures := authFailuresSoFar, fatal := none }
  | _ =>
    let some chunk ← recvChunk socket
      | throw (IO.userError "the broker closed the connection before the expected frame arrived")
    match Connection.feed state chunk with
    | .error message =>
      throw (IO.userError s!"the machine refused the broker's bytes: {message}")
    | .ok outcome =>
      perform socket outcome
      let delivered := deliveries ++ deliveriesOf outcome.effects
      let closes := closesSoFar ++ closesOf outcome.effects
      let authFailures := authFailuresSoFar ++ authFailuresOf outcome.effects
      match outcome.state.phase with
      | .failed cause =>
        return { state := outcome.state, deliveries := delivered, closes,
                 authFailures, fatal := some cause }
      | .closed =>
        return { state := outcome.state, deliveries := delivered, closes,
                 authFailures, fatal := none }
      | _ =>
        if stop outcome delivered then
          return { state := outcome.state, deliveries := delivered, closes,
                   authFailures, fatal := none }
        else
          pump socket outcome.state delivered closes authFailures stop

/-- Issue a flush and read until the broker acknowledges that exact `PING`.

The acknowledgement is the machine's own `flushAcked` effect, numbered from the
state the flush was issued on, so a `PONG` for an earlier `PING` cannot stand in
for this one. -/
def flushAndWait (live : Live) : IO Live := do
  let id := live.state.nextFlush
  match Connection.flush live.state with
  | .error message => throw (IO.userError s!"the flush was refused: {message}")
  | .ok outcome =>
    perform live.socket outcome
    let pumped ← pump live.socket outcome.state [] [] []
      (fun outcome _ => acknowledges outcome.effects id)
    match pumped.fatal with
    | some cause => throw (IO.userError s!"the connection ended while waiting for flush {id}: {cause}")
    | none => return { live with state := pumped.state }

/-! ## Commands -/

def subscribe (live : Live) (subject sid : String) : IO Live := do
  match Connection.subscribe live.state subject none sid with
  | .error message => throw (IO.userError s!"the subscription was refused: {message}")
  | .ok outcome =>
    perform live.socket outcome
    return { live with state := outcome.state }

def publish (live : Live) (subject : String) (payload : Nats.Wire.Bytes) : IO Live := do
  match Connection.publish live.state subject none payload with
  | .error message => throw (IO.userError s!"the publish was refused: {message}")
  | .ok outcome =>
    perform live.socket outcome
    return { live with state := outcome.state }

/-! ## Scenarios -/

/-- The check name the exchange scenario reports, so the top level can use it
when the scenario raises instead of returning. -/
def exchangeName (label : String) : String :=
  s!"{label}: a client handshakes and exchanges a message"

/-- The check name the refusal scenario reports. -/
def refusalName (label : String) : String :=
  s!"{label}: the broker refuses the credential and the refusal is reported as an auth failure"

/-- Whether a delivery belongs to `subject`. -/
def onSubject (subject : String) (delivery : Connection.Delivery) : Bool :=
  Nats.Wire.viewEqString delivery.subject subject

/-- One authenticated client subscribes, a second publishes, and the first
receives exactly that message.

The subscriber flushes after its `SUB`, and the publisher flushes after its
`PUB`, so the exchange is ordered by the broker's own acknowledgements rather
than by a sleep: the message cannot be published before the subscription is
registered, and the publisher knows the broker took the publish before the
subscriber is asked to read. -/
def exchange (label : String) (port : Nat) (credential : Connection.Credential) : IO Result := do
  let name := exchangeName label
  let checkSubject := exchangeSubject
  let checkPayload : Nats.Wire.Bytes := exchangePayload.toUTF8
  let socket ← openSocket port
  let subscriber ← connectLiveOn socket credential
  let subscriber ← subscribe subscriber checkSubject "1"
  let subscriber ← flushAndWait subscriber
  let publisher ← connectLive port credential
  let publisher ← publish publisher checkSubject checkPayload
  let publisher ← flushAndWait publisher
  let pumped ← pump subscriber.socket subscriber.state [] [] [] fun _ deliveries =>
    deliveries.any (onSubject checkSubject)
  let matching := pumped.deliveries.filter (onSubject checkSubject)
  let result ←
    match pumped.fatal, matching with
    | some cause, _ =>
      check name false s!"the subscriber's connection ended: {cause}"
    | none, [delivery] =>
      check name
        (pumped.closes.isEmpty
          && Nats.Wire.viewEqString delivery.sid "1"
          && delivery.header.isNone
          && delivery.payload.toByteArray == checkPayload)
        s!"expected sid 1 and payload {repr checkPayload} with no close, got {repr delivery} and closes {repr pumped.closes}"
    | none, other =>
      check name false s!"expected one delivery of {repr checkSubject}, got {other.length}"
  Std.Async.Async.block publisher.socket.shutdown
  Std.Async.Async.block subscriber.socket.shutdown
  return result

/-- The server refuses the credential: the core reports the server's text
through the typed `authFailure` effect, not a fatal phase. The transport owns
whether to retry; this direct connection-level observation asserts the refusal
class and that no message is delivered. -/
def refused (label : String) (port : Nat) (credential : Connection.Credential) : IO Result := do
  let name := refusalName label
  let live ← connectLive port credential
  let pumped ← pump live.socket live.state [] [] []
    (fun outcome _ => !(authFailuresOf outcome.effects).isEmpty)
  match pumped.authFailures with
  | [] => check name false "the broker did not report an authorization failure"
  | cause :: _ =>
    check name
      (!Connection.isRecoverable cause
        && mentions cause "Authorization Violation"
        && pumped.deliveries.isEmpty)
      s!"expected the server's authorization text and no delivery, got authFailures \
{repr pumped.authFailures}, phase {repr pumped.state.phase}, closes {repr pumped.closes}, \
{pumped.deliveries.length} deliveries"

end NatsAuthTest.Live
