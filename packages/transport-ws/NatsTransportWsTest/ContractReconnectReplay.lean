/-
  WS23 — An established `ws` connection is retried and its retained state is
  replayed on the replacement.

  Actor: a NATS application caller using the public `Nats.Transport.WS` client
  (`start`, `subscribe`, `flush`, `publish`).
  Boundary: those public results, plus the loopback peer's parsed NATS command
  stream.
  Given: a loopback WebSocket/NATS peer on `127.0.0.1` whose port the OS
  chooses, and a fake recovery clock supplied through the test-only
  `Client.Testing.startWithRecoveryClock` seam.  The peer sends one binary
  `INFO` greeting, reads the caller's `CONNECT` and `SUB`, answers the
  establishing flush's `PING`, then withholds the next `PONG` and ends the
  carrier's write side.  Its first replacement completes the upgrade and ends
  the carrier before sending `INFO`; its later replacement sends `INFO` and
  answers the final flush.
  When: after the establishing subscription and flush, the caller submits a
  second flush and awaits its result, then makes one publish.
  Then: that publish is accepted; the peer parses exactly one `PUB` across the
  run, naming the caller's exact subject and carrying the caller's exact
  payload; on the successful replacement the parsed retained `SUB` has a lower
  command index than that `PUB` on the same connection; the peer accepted an
  initial session and two replacements, so the first replacement failed and a
  later one succeeded; and the recovery clock released exactly the two retry
  waits those attempts required.

  Nothing here reaches a broker process, another host, or a clock the case does
  not release itself.  The temporary socket and the fake clock exist only for
  the run; the peer is stopped in a `finally` path and the client is closed in
  its own.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import Std.Async.Timer

open Nats.Transport.WS
open Nats.Transport.WS.Test
open Std
open Std.Async

/-! ## The scenario's fixed values -/

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "WS23: an established ws client accepts the next publish, retries, and replays the retained subscription before the buffered publication"

/-- The subject the caller retains an interest in and publishes on. -/
private def subject : String := "transport.contracts.ws23.reconnect.replay"

/-- The payload the caller publishes: printable text, so a mismatch is legible. -/
private def payloadText : String := "ws23-replayed-payload-4e91c2"

/-- The published payload's bytes. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The client's default fixed retry wait, in milliseconds, which this scenario
uses by leaving the recovery configuration at its public defaults.  The fake
clock's jitter sample is zero, so every retry target is this many milliseconds
past the fake time. -/
private def retryWaitMs : Nat := 2000

/-- The bound on one connection attempt's `INFO` wait, in milliseconds.  It is
distinct from the retry wait so the fake clock can tell a retry arm from a
greeting deadline. -/
private def connectTimeoutMs : Nat := 5000

/-- The flush's finite timeout.  It bounds a flush the peer never answers; the
loss itself settles the in-flight flush long before it elapses. -/
private def flushTimeoutMs : Nat := 5000

/-- The bound on any observation this check waits for. -/
private def waitBoundMs : Nat := 5000

/-- A client error with both its words and its structure, so a refusal's
explanation shows what was returned rather than only its text. -/
private def describeError (error : ClientError) : String :=
  s!"{error.message} ({repr error})"

/-! ## The fake recovery clock

The client reads retry waits and greeting deadlines from a `RecoveryClock`.
This fake returns a fixed time and records each retry arm as a promise the case
releases one at a time.  A greeting deadline is a promise that is never
released: the peer's `INFO` is what completes that wait, and a greeting that
never arrives fails the case as its bounded wait rather than through wall-clock
time.
-/

/-- The fake clock: its fixed reading, the retry arms not yet released, and
every retry target it armed, in order. -/
private structure FakeClock where
  /-- The fixed monotonic reading, so every target is deterministic. -/
  now : IO.Ref Nat
  /-- The retry arms awaiting release, oldest first. -/
  waits : Std.Mutex (List (IO.Promise Unit × Nat))
  /-- Every retry target the client armed, in order. -/
  armed : IO.Ref (Array Nat)

/-- A fresh fake clock, reading zero. -/
private def FakeClock.new : IO FakeClock := do
  let now ← IO.mkRef 0
  let waits ← Std.Mutex.new ([] : List (IO.Promise Unit × Nat))
  let armed ← IO.mkRef (#[] : Array Nat)
  return { now, waits, armed }

/-- A `Selector` that wins once `promise` is resolved. -/
private def promiseSelector (promise : IO.Promise Unit) : Selector Unit :=
  { tryFn := do
      if ← promise.isResolved then
        return some ()
      else
        return none
    registerFn := fun waiter => do
      BaseIO.chainTask promise.result? fun
        | none => pure ()
        | some _ =>
          let lose := pure ()
          let win target := target.resolve (.ok ())
          waiter.race lose win
    unregisterFn := pure () }

/-- Record a wait and return the selector the client races.  A target exactly
one fixed retry wait past the fake time is a retry arm; any other target is a
greeting deadline, which only the arriving `INFO` completes. -/
private def FakeClock.waitUntil (clock : FakeClock) (target : Nat) : IO (Selector Unit) := do
  let now ← clock.now.get
  if target ≥ now && target - now == retryWaitMs then
    let promise ← IO.Promise.new
    clock.waits.atomically do
      let waits ← get
      set (waits ++ [(promise, target)])
    clock.armed.modify (·.push target)
    return promiseSelector promise
  else
    let promise ← IO.Promise.new
    return promiseSelector promise

/-- The test clock the client is started with. -/
private def FakeClock.recoveryClock (clock : FakeClock) : Client.Testing.RecoveryClock :=
  { nowMs := clock.now.get
    waitUntil := clock.waitUntil
    jitterBelow := fun _ => pure 0 }

/-- Take the oldest unreleased retry arm, or report that none is armed. -/
private def FakeClock.releaseRetry (clock : FakeClock) : IO (Option Nat) := do
  let popped ← clock.waits.atomically do
    let waits ← get
    match waits with
    | [] => return (none : Option (IO.Promise Unit × Nat))
    | entry :: rest =>
      set rest
      return (some entry)
  match popped with
  | none => return none
  | some (promise, target) =>
    IO.Promise.resolve () promise
    return some target

/-- Wait at most `milliseconds` for a retry arm, releasing the one that appears
and returning the target it was armed for. -/
private partial def awaitRetryArm (clock : FakeClock) (milliseconds : Nat) :
    IO (Option Nat) := do
  match ← clock.releaseRetry with
  | some target => return some target
  | none =>
    if (← IO.monoMsNow) ≥ milliseconds then
      return none
    else do
      sleepMillis 5
      awaitRetryArm clock milliseconds

/-! ## The connection-tagged loopback peer

Each accepted connection gets a number in acceptance order.  Every parsed NATS
command is recorded with that number and a per-connection command index, so a
check can bind a `SUB`, a `PUB` and a connection to one another.  A `PUB`
payload is taken by its declared byte count, never by a line break, so payload
bytes cannot be mistaken for a command. -/

/-- One parsed NATS command, tagged by the connection that carried it. -/
private structure Command where
  /-- The accepted connection's number, in acceptance order. -/
  connection : Nat
  /-- The command's position on that connection. -/
  index : Nat
  /-- The command's keyword: `CONNECT`, `SUB`, `PUB`, `PING`, or another. -/
  kind : String
  /-- A `SUB`/`PUB` subject, when the command names one. -/
  subject : String := ""
  /-- A `SUB`'s subscription id, when the command is a `SUB`. -/
  sid : String := ""
  /-- A `PUB`'s payload bytes, taken by the line's declared size. -/
  payload : ByteArray := ByteArray.empty

/-- A running peer: its listener, the parsed command stream, and how many
connections it accepted. -/
private structure ReconnectPeer where
  /-- The listener, which also names the port the OS chose. -/
  server : Peer.Server
  /-- The parsed command stream, shared by every connection's dialogue. -/
  records : Std.Mutex (Array Command)
  /-- How many connections the peer accepted, in acceptance order. -/
  connections : IO.Ref Nat

/-- The loopback port the peer listens on. -/
private def ReconnectPeer.port (peer : ReconnectPeer) : UInt16 :=
  peer.server.localAddr.port

/-- The peer's parsed command stream. -/
private def ReconnectPeer.commands (peer : ReconnectPeer) : IO (Array Command) :=
  peer.records.atomically do
    return (← get)

/-- Append one parsed command to the shared stream. -/
private def recordCommand (records : Std.Mutex (Array Command)) (command : Command) :
    IO Unit :=
  records.atomically do
    let recorded ← get
    set (recorded.push command)

/-- The parser's state over one connection's byte stream: the bytes not yet
consumed, the next command's index, and a `PUB` whose payload is still owed. -/
private structure ParseState where
  /-- Bytes from the carrier that do not yet form one whole command. -/
  buffer : ByteArray := ByteArray.empty
  /-- The index the next parsed command takes. -/
  index : Nat := 0
  /-- The `PUB` whose payload is still to arrive: its command index, subject,
  and declared payload size. -/
  awaitingPub : Option (Nat × String × Nat) := none

/-- The offset of the next CRLF at or after `index`, when the buffer holds one. -/
private partial def crlfFrom (bytes : ByteArray) (index : Nat) : Option Nat :=
  if index + 1 ≥ bytes.size then
    none
  else if bytes.get! index == 13 && bytes.get! (index + 1) == 10 then
    some index
  else
    crlfFrom bytes (index + 1)

/-- Consume every complete command in the state's buffer, recording each.

A `PUB` line's payload is consumed by its declared byte count plus its trailing
CRLF.  On the initial connection the first `PING` is answered and the second is
withheld, ending the carrier's write side: the caller's in-flight flush settles
on that loss.  Every other connection answers its `PING`s. -/
private partial def pump (connection : Nat) (records : Std.Mutex (Array Command))
    (session : Peer.Session) (state : ParseState) (pingCount : Nat) :
    Async (ParseState × Nat × Bool) := do
  match state.awaitingPub with
  | some (commandIndex, pubSubject, size) =>
    if state.buffer.size ≥ size + 2 then
      let body := state.buffer.extract 0 size
      let rest := state.buffer.extract (size + 2) state.buffer.size
      recordCommand records
        { connection, index := commandIndex, kind := "PUB", subject := pubSubject, payload := body }
      pump connection records session
        { state with buffer := rest, index := commandIndex + 1, awaitingPub := none } pingCount
    else
      return (state, pingCount, false)
  | none =>
    match crlfFrom state.buffer 0 with
    | none => return (state, pingCount, false)
    | some stop =>
      let line := (String.fromUTF8? (state.buffer.extract 0 stop)).getD ""
      let rest := state.buffer.extract (stop + 2) state.buffer.size
      let next : ParseState := { state with buffer := rest, index := state.index + 1 }
      match line.splitOn " " with
      | ["PING"] =>
        recordCommand records { connection, index := state.index, kind := "PING" }
        let count := pingCount + 1
        if connection == 0 && count == 2 then
          return (next, count, true)
        else
          let _ ← session.send (.binary "PONG\r\n".toUTF8)
          pump connection records session next count
      | "SUB" :: subSubject :: sid :: _ =>
        recordCommand records
          { connection, index := state.index, kind := "SUB", subject := subSubject, sid }
        pump connection records session next pingCount
      | "PUB" :: pubSubject :: tail =>
        let size := (tail.getLast?).bind (fun field => field.toNat?) |>.getD 0
        pump connection records session
          { next with awaitingPub := some (state.index, pubSubject, size) } pingCount
      | kind :: _ =>
        recordCommand records { connection, index := state.index, kind }
        pump connection records session next pingCount
      | [] =>
        pump connection records session next pingCount

/-- Speak the peer's side of one connection until it ends. -/
private partial def converse (records : Std.Mutex (Array Command)) (connection : Nat)
    (session : Peer.Session) (state : ParseState) (pingCount : Nat) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some (.text _) => pure ()
  | some (.binary bytes) =>
    let state := { state with buffer := state.buffer ++ bytes }
    match ← pump connection records session state pingCount with
    | (_state, _pingCount, true) => session.close
    | (state, pingCount, false) => converse records connection session state pingCount

/-- The peer's dialogue for one accepted connection: the initial session
greets; the first replacement is aborted after its upgrade; every later
replacement greets and answers. -/
private def dialogue (records : Std.Mutex (Array Command)) (connections : IO.Ref Nat)
    (session : Peer.Session) : Async Unit := do
  let connection ← connections.modifyGet fun count => (count, count + 1)
  if connection == 1 then
    -- The upgrade completed; end the carrier before this replacement's INFO,
    -- so the attempt fails as a carrier loss rather than a protocol refusal.
    session.close
  else
    match ← session.send (.binary Nats.Transport.WS.Test.Contract.greeting.toUTF8) with
    | .ok () => converse records connection session ({ } : ParseState) 0
    | .error _ => pure ()

/-- Bind loopback, accept with the package's WebSocket peer, and serve one
dialogue per connection. -/
private def ReconnectPeer.start : IO ReconnectPeer := do
  let records ← Std.Mutex.new (#[] : Array Command)
  let connections ← IO.mkRef 0
  let address : Std.Net.SocketAddress :=
    .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }
  let server ← Async.block <|
    Peer.Server.serve address (fun session => dialogue records connections session)
  return { server, records, connections }

/-- Stop the listener and join every dialogue. -/
private def ReconnectPeer.shutdown (peer : ReconnectPeer) : IO Unit :=
  Async.block peer.server.shutdown

/-- Wait at most `milliseconds` for the peer's first parsed `PUB`, returning it. -/
private partial def awaitPub (peer : ReconnectPeer) (milliseconds : Nat) :
    IO (Option Command) := do
  let commands ← peer.commands
  match commands.find? (fun command => command.kind == "PUB") with
  | some command => return some command
  | none =>
    if (← IO.monoMsNow) ≥ milliseconds then
      return none
    else do
      sleepMillis 5
      awaitPub peer milliseconds

/-! ## The outcome's relation -/

/-- Bind the parsed stream to the caller's invocation: exactly one publication
with the exact subject and payload, preceded by the retained subscription on the
same successful connection, after one failed and one successful replacement. -/
private def verifyReplay (peer : ReconnectPeer) (clock : FakeClock)
    (subscription : Subscription) (published : Command) (firstTarget secondTarget : Nat) :
    IO (Option String) := do
  let commands ← peer.commands
  let publications := commands.filter (fun command => command.kind == "PUB")
  if publications.size != 1 then
    pure (some
      s!"the peer parsed {publications.size} publications across the run, not exactly one \
         (retry targets {firstTarget} then {secondTarget})")
  else if published.subject != subject then
    pure (some
      s!"the parsed PUB named subject {repr published.subject}, not the caller's exact subject \
         {repr subject}")
  else if published.payload != payload then
    pure (some
      s!"the parsed PUB carried {repr published.payload}, not the caller's exact payload \
         {repr payload}")
  else
    match commands.find? (fun command =>
        command.connection == published.connection && command.kind == "SUB" &&
          command.index < published.index) with
    | none =>
      pure (some
        s!"no retained SUB precedes the parsed PUB at index {published.index} on connection \
           {published.connection}; the replay wrote the publication before its interest")
    | some replayed =>
      if replayed.subject != subject then
        pure (some
          s!"the replayed SUB named subject {repr replayed.subject}, not the caller's {repr subject}")
      else if replayed.sid != subscription.sid then
        pure (some
          s!"the replayed SUB carried sid {repr replayed.sid}, not the caller's retained sid \
             {repr subscription.sid}")
      else
        let firstReplacement := commands.filter (fun command => command.connection == 1)
        if !firstReplacement.isEmpty then
          pure (some
            s!"the first replacement carried {firstReplacement.size} parsed commands although it \
               was aborted before its INFO")
        else
          let connections ← peer.connections.get
          if connections != 3 then
            pure (some
              s!"the peer accepted {connections} connections, not the initial session and two \
                 replacements")
          else
            let arms ← clock.armed.get
            if arms.size != 2 then
              pure (some
                s!"the recovery clock released {arms.size} retry waits, not the two attempts the \
                   first failed and later successful replacements required")
            else
              pure none

/-! ## The case -/

/-- Drive the establishing subscription and flush, the in-flight flush the peer
answers by aborting, the publish whose acceptance is this scenario's outcome,
and then the two retry releases that let the replacements happen. -/
private def replayCase : IO (Option String) := do
  let peer ← ReconnectPeer.start
  let clock ← FakeClock.new
  let config : Config :=
    { host := "127.0.0.1"
      scheme := .ws
      port := peer.port
      connectTimeoutMs := connectTimeoutMs }
  try
    match ← Client.Testing.startWithRecoveryClock config clock.recoveryClock with
    | .error error =>
      pure (some s!"the client did not start against the loopback peer: {describeError error}")
    | .ok client => do
      let outcome ← try
        match ← client.subscribe subject with
        | .error error =>
          pure (some s!"the retained subscription was refused: {describeError error}")
        | .ok subscription => do
          match ← client.flush flushTimeoutMs with
          | .error error =>
            pure (some s!"the establishing flush was refused: {describeError error}")
          | .ok () => do
            -- The peer withholds this flush's PONG and ends the carrier's write
            -- side, so awaiting the result is the loss barrier.
            match ← client.flush flushTimeoutMs with
            | .ok () =>
              pure (some
                "the in-flight flush was acknowledged although the peer withheld its PONG")
            | .error _ => do
              -- The very next public action and the first outcome assertion.
              match ← client.publish subject payload with
              | .error error =>
                pure (some
                  s!"the publication made after the established loss was refused: \
                     {describeError error}")
              | .ok () => do
                -- Only now may a retry wait be released.  The first replacement
                -- fails; the second retry arm exists only after that failure.
                match ← awaitRetryArm clock ((← IO.monoMsNow) + waitBoundMs) with
                | none =>
                  pure (some "the client armed no retry wait after the established loss")
                | some firstTarget => do
                  match ← awaitRetryArm clock ((← IO.monoMsNow) + waitBoundMs) with
                  | none =>
                    pure (some
                      s!"the client did not arm a retry after its first replacement failed \
                         (first retry target {firstTarget})")
                  | some secondTarget => do
                    match ← awaitPub peer ((← IO.monoMsNow) + waitBoundMs) with
                    | none =>
                      pure (some "the replacement connection carried no parsed publication")
                    | some published => do
                      match ← client.flush flushTimeoutMs with
                      | .error error =>
                        pure (some
                          s!"the flush after the successful replacement was refused: \
                             {describeError error}")
                      | .ok () =>
                        verifyReplay peer clock subscription published firstTarget secondTarget
      finally
        let _ ← client.close
        pure ()
      return outcome
  finally
    peer.shutdown

/-- Report the case's outcome under its own name. -/
private def runWs : IO UInt32 := do
  match ← tryIO replayCase with
  | .ok none => Contract.report checkName none
  | .ok (some detail) => Contract.report checkName (some detail)
  | .error failure => Contract.report checkName (some s!"the case could not run: {failure}")

/-- Run every case the driver currently carries. -/
private partial def runAll : List (String × IO UInt32) → UInt32 → IO UInt32
  | [], worst => pure worst
  | (name, action) :: rest, worst => do
    let code ← action
    IO.println s!"reconnect-replay|{name}|exit={code}"
    let next : UInt32 :=
      if code == 2 || worst == 2 then 2
      else if code == 1 || worst == 1 then 1
      else 0
    runAll rest next

/-- The driver's entry point: no argument runs the cases it carries, and `ws`
runs this contract's scenario. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] => runAll [("ws", runWs)] 0
  | ["ws"] => runWs
  | selector => do
    IO.eprintln s!"reconnect-replay|setup|unknown selector {selector}"
    return 2
