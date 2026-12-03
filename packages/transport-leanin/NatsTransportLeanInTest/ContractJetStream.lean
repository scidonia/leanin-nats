import NatsTransport.LeanIn.JetStream
import NatsTransportLeanInTest.JetStreamPeers
import Nats.JetStream.Api.Stream
import Nats.JetStream.Ack

/-!
# The `transport-leanin` JetStream contract driver

Each selector is one behavior contract at the public JetStream adapter
boundary. The caller builds a `Nats.Transport.LeanIn.Config`, starts one public
`Client`, and invokes `Nats.Transport.LeanIn.JetStream.publishWithAck` or
`submit`. The broker-backed contracts (`c1`, `c2`, `c4`, `c6`, `c8`) drive a
real loopback `nats-server` 2.15.3 with JetStream and a temporary store; the
controlled-peer contracts (`c3`, `c5`, `c7a`, `c7b`, `c9`) drive the loopback
peer in `NatsTransportLeanInTest.JetStreamPeers`, which withholds, delays or
orders the answers the caller receives.

A broker contract binds parsed trace fields rather than text: the inbound
`HPUB`'s reply subject is compared with the generated reply inbox's `SUB`, the
header block is parsed from the declared header bytes of the paired payload
row, and a subscribe contract folds the peer's exact events through the
unchanged `Nats.JetStream.Submit.Route`.

Every relation is printed as one `JETSTREAM|<relation>|PASS|…` or
`JETSTREAM|<relation>|FAIL|…` line, and the selector ends with
`JETSTREAM|result|PASS|…` or `JETSTREAM|result|FAIL|…`. The process exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run could
not reach its observations — a missing or unpinned broker, a missing stream,
peer or peer event.
-/

namespace NatsTransportLeanInTest.ContractJetStream

open Lean
open LeanIn

/-! ## Observation lines -/

/-- One relation of a scenario's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The relation's name. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

/-- Render one relation as an observation line. -/
private def Relation.render (relation : Relation) : String :=
  s!"JETSTREAM|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Lift one `IO` action onto the driver's error channel. -/
private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Reveal a client computation's typed failure as its `Except` value. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ClientError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ClientError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Stop the runtime loop for cleanup. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Run one scenario on a fresh executor and stop its loop afterwards on every
path. -/
private def runClient {α : Type} (tag : String) (body : Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor body finally stopRuntime tag
  pure outcome

/-- Await a handle with a bound. `none` is the bound winning, never a value. -/
private def awaitHandle {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (handle : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await handle)) with
  | none => pure none
  | some value => pure (some value)

/-- Sleep on the installed clock. -/
private def sleepMs (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Runtime.sleep clock (Std.Time.Millisecond.Offset.ofNat milliseconds))

/-- The driver's own event cell for a responder milestone. -/
private structure Signal where
  cell : Task.Join Unit
  token : Task.Cancel

private def Signal.new : IO Signal := do
  let cell ← (Task.Join.new : IO (Task.Join Unit))
  let token ← (Task.Cancel.new : IO Task.Cancel)
  return ⟨cell, token⟩

private def Signal.handle (s : Signal) : Task.Task Unit := ⟨s.cell, s.token⟩

private def Signal.fire (s : Signal) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolveFirst s.cell push ()))

/-- Wait for a peer log to satisfy `accept`, reading it at most until the
absolute instant `deadlineNs` (nanoseconds on the installed clock). -/
private partial def awaitPeerLog (clock : Runtime.Clock) (events : IO (List String))
    (accept : List String → Bool) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option (List String)) := do
  let snapshot ← liftIOAsync events
  if accept snapshot then return some snapshot
  let now ← liftIOAsync clock.now
  if now ≥ deadlineNs then return none
  sleepMs clock 10
  awaitPeerLog clock events accept deadlineNs

/-- Wait for a named peer event, reading the log under the same bound. -/
private def awaitPeerEvent (clock : Runtime.Clock) (events : IO (List String))
    (name : String) (milliseconds : Nat) : Task.EAsync IO.Error (Option (List String)) := do
  let deadline ← liftIOAsync (do return (← clock.now) + milliseconds * 1000000)
  awaitPeerLog clock events (fun log => log.contains name) deadline

/-! ## The broker fixture

`nats-server` 2.15.3 with JetStream and a temporary store is the real server a
broker contract handshakes with. Its debug/trace log names each accepted
connection and every command and payload it parsed. -/

/-- The broker version every broker observation is pinned to. -/
private def pinnedBrokerVersion : String := "nats-server: v2.15.3"

/-- A running broker, its log and the way to stop it. -/
private structure Broker where
  /-- The loopback port the listener bound. -/
  port : UInt16
  /-- The server's debug/trace log. -/
  log : IO String
  /-- Stop the server and reap the child. Idempotent. -/
  stop : IO Unit

/-- Whether a character is an ASCII digit. -/
private def isAsciiDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- The port in the first URL that begins with `marker`, from a ports file. -/
private def portAfter (ports : String) (marker : String) : Option UInt16 :=
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile isAsciiDigit
    match (String.ofList digits).toNat? with
    | some port => if port < 65536 then some port.toUInt16 else none
    | none => none
  | _ => none

/-- The server configuration: one loopback listener, debug/trace, and a
JetStream store under the run's temporary directory. -/
private def brokerConfiguration (storeDir logFile : System.FilePath) : String :=
  "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
    "log_file: \"" ++ logFile.toString ++ "\"\n" ++
    "jetstream {\n  store_dir: \"" ++ storeDir.toString ++ "\"\n}\n"

/-- Wait for the server's ports file, then read the plaintext port from it. -/
private partial def waitForPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (marker : String) : Nat → IO UInt16
  | 0 => throw (IO.userError "nats-server did not write a ports file within the deadline")
  | fuel + 1 => do
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match portAfter ports marker with
      | some port => return port
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no {marker} URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        IO.sleep 20
        waitForPort directory child marker fuel

/-- Whether the broker binary is the pinned 2.15.3 build. A different or missing
binary is a setup/prerequisite failure, never a behavior red. -/
private def checkBrokerVersion : IO Bool := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"JETSTREAM|setup|nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}"
    return false
  let version := outcome.stdout.trimAscii.toString
  if version == pinnedBrokerVersion then return true
  IO.eprintln s!"JETSTREAM|setup|nats-server reports {version}; the scenario is pinned to \
{pinnedBrokerVersion}"
  return false

/-- Run `action` against a freshly started JetStream broker, and stop the broker
afterwards however the action ends. -/
private def withBroker {α : Type} (action : Broker → IO α) : IO α := do
  unless ← checkBrokerVersion do
    throw (IO.userError "the pinned nats-server is not available")
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let storeDir := directory / "store"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (brokerConfiguration storeDir logFile)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "-js", "-DV",
                  "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    -- Poll the broker's exit at 100 ms intervals for at most `budget` sleeps, so
    -- cleanup never waits on a child that has not exited.
    let awaitExit (budget : Nat) : IO Bool := do
      let rec poll (remaining : Nat) : IO Bool := do
        match remaining with
        | 0 => return (← child.tryWait).isSome
        | n + 1 => do
          if (← child.tryWait).isSome then return true
          IO.sleep 100
          poll n
      poll budget
    let stop : IO Unit := do
      if ← stopped.get then return ()
      let exited ←
        if ← awaitExit 0 then pure true
        else do
          child.kill
          if ← awaitExit 10 then pure true
          else do
            let forced ←
              try
                some <$> IO.Process.output
                  { cmd := "kill", args := #["-9", toString child.pid] }
              catch error => do
                unless ← awaitExit 0 do
                  throw <| IO.userError s!"cannot force-kill the broker (pid {child.pid}) \
during cleanup: {error}"
                pure none
            match forced with
            | none => pure true
            | some signal => do
              unless signal.exitCode == 0 do
                unless ← awaitExit 0 do
                  throw <| IO.userError s!"force-killing the broker (pid {child.pid}) \
during cleanup exited {signal.exitCode}: {signal.stderr.trimAscii}"
              awaitExit 20
      unless exited do
        throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 2 s of a \
forced kill and may still be running"
      stopped.set true
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory child "nats://127.0.0.1:" 500
      action { port, log, stop }
    finally
      stop

/-! ## The broker's protocol trace -/

/-- One trace line, with its position, connection id and protocol text. -/
private structure TraceRow where
  ordinal : Nat
  cid : Nat
  text : String

/-- Drop the quoted client tag a server line carries after the connection id. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace's lines, each bound to its position and connection id. -/
private def traceRows (trace : String) : List TraceRow :=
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

/-- The distinct connection ids the trace names, in first-appearance order. -/
private def traceCids (rows : List TraceRow) : List Nat :=
  rows.foldl (fun seen row => if seen.contains row.cid then seen else seen ++ [row.cid]) []

/-- The trace lines of one connection, in emission order. -/
private def rowsFor (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter fun row => row.cid == cid

/-- The subject and sid of a traced `SUB`. -/
private def subBinding? (text : String) : Option (String × String) :=
  match text.dropPrefix? "<<- [SUB " with
  | none => none
  | some inner =>
    match inner.dropSuffix? "]" with
    | none => none
    | some inner =>
      match inner.toString.splitOn " " with
      | [subject, sid] => some (subject, sid)
      | _ => none

/-- The fields of a traced inbound publication. -/
private structure InboundPublication where
  subject : String
  reply : Option String
  headerSize : Option Nat
  totalSize : Nat

/-- The fields of a traced outbound message. -/
private structure OutboundMessage where
  subject : String
  sid : String
  reply : Option String

/-- One inbound publication, with its position, connection and paired payload
row. -/
private structure InboundEntry where
  ordinal : Nat
  cid : Nat
  publication : InboundPublication
  body : Option String

/-- One outbound message, with its position, connection and paired payload
row. -/
private structure OutboundEntry where
  ordinal : Nat
  cid : Nat
  message : OutboundMessage
  body : Option String

/-- The tokens of a traced operation's parenthesized argument. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- The inbound `PUB` or `HPUB` a trace row records, when it records one. -/
private def inboundPublication? (text : String) : Option InboundPublication :=
  match text.dropPrefix? "<<- [PUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, size] =>
        match size.toNat? with
        | some size => some { subject, reply := none, headerSize := none, totalSize := size }
        | none => none
      | [subject, reply, size] =>
        match size.toNat? with
        | some size => some { subject, reply := some reply, headerSize := none, totalSize := size }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "<<- [HPUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some header, some total =>
            some { subject, reply := none, headerSize := some header, totalSize := total }
          | _, _ => none
        | [subject, reply, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some header, some total =>
            some { subject, reply := some reply, headerSize := some header, totalSize := total }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The outbound `MSG` or `HMSG` a trace row records, when it records one. -/
private def outboundMessage? (text : String) : Option OutboundMessage :=
  match text.dropPrefix? "->> [MSG " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some inner =>
      match spaceTokens inner.toString with
      | [subject, sid, size] =>
        match size.toNat? with
        | some _ => some { subject, sid, reply := none }
        | none => none
      | [subject, sid, reply, size] =>
        match size.toNat? with
        | some _ => some { subject, sid, reply := some reply }
        | none => none
      | _ => none
    | none => none
  | none =>
    match text.dropPrefix? "->> [HMSG " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some inner =>
        match spaceTokens inner.toString with
        | [subject, sid, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some _, some _ => some { subject, sid, reply := none }
          | _, _ => none
        | [subject, sid, reply, headerText, totalText] =>
          match headerText.toNat?, totalText.toNat? with
          | some _, some _ => some { subject, sid, reply := some reply }
          | _, _ => none
        | _ => none
      | none => none
    | none => none

/-- The body a `MSG_PAYLOAD` trace row records, as the JSON array's first
element. -/
private def payloadText? (text : String) : Option String :=
  let payloadOf (inner : String) : Option String :=
    match Json.parse inner with
    | .ok json =>
      match json.getArr? with
      | .ok array =>
        match array[0]? with
        | some first => first.getStr?.toOption
        | none => none
      | .error _ => none
    | .error _ => none
  match text.dropPrefix? "<<- MSG_PAYLOAD: " with
  | some inner => payloadOf inner.toString
  | none =>
    match text.dropPrefix? "->> MSG_PAYLOAD: " with
    | some inner => payloadOf inner.toString
    | none => none

/-- Every inbound publication the trace records, paired with the payload row
that follows it on the same connection. -/
private def inboundEntries (rows : List TraceRow) : List InboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List InboundEntry
      | [] => []
      | header :: rest =>
        match inboundPublication? header.text with
        | some publication =>
          match rest with
          | payload :: _ =>
            { ordinal := header.ordinal, cid, publication, body := payloadText? payload.text } ::
              collect rest
          | [] => [{ ordinal := header.ordinal, cid, publication, body := none }]
        | none => collect rest
    collect (rowsFor rows cid)

/-- Every outbound message the trace records, paired with the payload row that
follows it on the same connection. -/
private def outboundEntries (rows : List TraceRow) : List OutboundEntry :=
  (traceCids rows).flatMap fun cid =>
    let rec collect : List TraceRow → List OutboundEntry
      | [] => []
      | header :: rest =>
        match outboundMessage? header.text with
        | some message =>
          match rest with
          | payload :: _ =>
            { ordinal := header.ordinal, cid, message, body := payloadText? payload.text } ::
              collect rest
          | [] => [{ ordinal := header.ordinal, cid, message, body := none }]
        | none => collect rest
    collect (rowsFor rows cid)

/-- Poll the broker's log until `ready` holds, or return the last read when the
deadline passes. -/
private partial def pollTraceUntil (broker : Broker) (deadline : Nat)
    (ready : List TraceRow → Bool) : IO (List TraceRow) := do
  let rows := traceRows (← broker.log)
  if ready rows then return rows
  if (← IO.monoMsNow) ≥ deadline then return rows
  IO.sleep 10
  pollTraceUntil broker deadline ready

private def pollTrace (broker : Broker) (ready : List TraceRow → Bool)
    (milliseconds : Nat) : IO (List TraceRow) := do
  pollTraceUntil broker ((← IO.monoMsNow) + milliseconds) ready

/-- Split one traced publication body into its header block and payload, using
the frame's own declared header and total byte counts. -/
private def splitBody (publication : InboundPublication) (traced : String) :
    Except String (String × String) := do
  let actual := traced.toUTF8.size
  if actual != publication.totalSize then
    throw s!"the traced body is {actual} bytes but the frame declares \
      {publication.totalSize}"
  match publication.headerSize with
  | none => pure ("", traced)
  | some headerSize =>
    if publication.totalSize < headerSize then
      throw s!"the frame declares {headerSize} header bytes of {publication.totalSize}"
    pure (String.ofList (traced.toList.take headerSize),
          String.ofList (traced.toList.drop headerSize))

/-- What the C1 trace shows for the distinctive publish. -/
private structure C1Observation where
  count : Nat
  reply : Option String
  replySubSid : Option String
  messageId : Option String
  body : Option String
  headerParsed : Bool
  detail : String

/-- Read the C1 trace: the single inbound publication on the work subject whose
payload is the distinctive body, its parsed reply and message id, and whether
the same connection subscribed to that reply inbox. -/
private def c1Observation (rows : List TraceRow) (workSubject bodyText messageId : String) :
    C1Observation :=
  let matchingEntries := (inboundEntries rows).filter fun entry =>
    entry.publication.subject == workSubject &&
      (match entry.body with
       | some traced =>
         (match splitBody entry.publication traced with
          | .ok (_, body) => body == bodyText
          | .error _ => false)
       | none => false)
  match matchingEntries with
  | [] =>
    { count := 0, reply := none, replySubSid := none, messageId := none,
      body := none, headerParsed := false,
      detail := s!"no inbound publication on {workSubject} carried the body {repr bodyText}" }
  | [entry] =>
    let reply := entry.publication.reply
    let replySubSid :=
      match reply with
      | some inbox =>
        (rowsFor rows entry.cid).findSome? fun row =>
          match subBinding? row.text with
          | some (subject, sid) => if subject == inbox then some sid else none
          | none => none
      | none => none
    let body := entry.body
    let split :=
      match body with
      | some traced => (splitBody entry.publication traced).toOption
      | none => none
    let headerParsed :=
      match split with
      | some (headerText, _) =>
        match Nats.Headers.parseHeaders (Nats.Wire.viewOfString headerText) with
        | .ok _ => true
        | .error _ => false
      | none => false
    let parsedId :=
      match split with
      | some (headerText, _) =>
        match Nats.Headers.parseHeaders (Nats.Wire.viewOfString headerText) with
        | .ok block => Nats.JetStream.Submit.messageIdOf block
        | .error _ => none
      | none => none
    let payload := split.map (fun pair => pair.2)
    { count := 1, reply, replySubSid, messageId := parsedId, body := payload,
      headerParsed,
      detail := s!"one {repr entry.publication.subject} frame on cid {entry.cid} \
declared {entry.publication.headerSize} header bytes of {entry.publication.totalSize}; \
reply {repr reply}, reply SUB sid {repr replySubSid}, parsed message id {repr parsedId}, \
payload {repr payload}, header parsed {headerParsed}" }
  | entries =>
    { count := entries.length, reply := none, replySubSid := none, messageId := none,
      body := none, headerParsed := false,
      detail := s!"{entries.length} inbound publications on {workSubject} carried the body \
{repr bodyText}; exactly one is required" }

/-- Whether the trace shows the broker's acknowledgement of stream
`L6A_C2` sequence 1 delivered to the caller. -/
private def c2AckTraced (rows : List TraceRow) : Bool :=
  (outboundEntries rows).any fun entry =>
    match entry.body with
    | some text =>
      match Nats.JetStream.Ack.PubAckResult.ofJsonString? text with
      | .ok decoded =>
        Nats.JetStream.Submit.classify decoded == .stored "L6A_C2" 1
      | .error _ => false
    | none => false

/-! ## Public client helpers -/

/-- Start one public client, reporting a refused start as a scenario failure. -/
private def startClient (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Client := do
  match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"the public Client.start failed: {error.message}")

/-- Subscribe through the public boundary. -/
private def subscribeClient (client : Nats.Transport.LeanIn.Client)
    (subject : String) (options : Nats.Options := {}) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Subscription := do
  match ← captureClient (Nats.Transport.LeanIn.Client.subscribe client subject options) with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the public Client.subscribe failed: {error.message}")

/-- Publish through the public boundary. -/
private def publishClient (client : Nats.Transport.LeanIn.Client)
    (subject : String) (payload : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.publish client subject payload) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Client.publish failed: {error.message}")

/-- Flush through the public boundary, so a subscription is registered with the
broker before the run publishes work the responder must see. -/
private def flushClient (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.flush client 5000) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Client.flush failed: {error.message}")

/-- Close a client as cleanup, reporting a refused close as a scenario failure. -/
private def closeClient (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Client.close failed: {error.message}")

/-- One bounded `Subscription.next` observation. -/
private abbrev NextOutcome :=
  Except IO.Error
    (Except Nats.Transport.LeanIn.ClientError (Option Nats.Msg))

private def nextWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (subscription : Nats.Transport.LeanIn.Subscription) :
    Task.EAsync IO.Error (Option NextOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
  awaitHandle clock milliseconds handle

/-- The subject of a delivered message as text. -/
private def messageSubject (msg : Nats.Msg) : String :=
  (String.fromUTF8? msg.subject.toByteArray).getD ""

/-- The payload of a delivered message as text. -/
private def messagePayload (msg : Nats.Msg) : String :=
  (String.fromUTF8? msg.payload.toByteArray).getD ""

/-- Render one bounded subscription observation. -/
private def renderNext (observed : Option NextOutcome) : String :=
  match observed with
  | none => "the bounded wait expired"
  | some (.error error) => s!"the computation raised {error}"
  | some (.ok (.error error)) => s!"the subscription failed: {error.message}"
  | some (.ok (.ok none)) => "the subscription stream ended"
  | some (.ok (.ok (some msg))) =>
    s!"subject {repr (messageSubject msg)} with payload {repr (messagePayload msg)}"


/-- Render one publish-with-acknowledgement result without requiring `Repr`
for the client's typed error channel. -/
private def renderPublishResult
    (result : Except Nats.Transport.LeanIn.ClientError
      (Except String Nats.JetStream.Submit.PublishOutcome)) : String :=
  match result with
  | .error error => s!"the client channel failed: {error.message}"
  | .ok (.error problem) => s!"the reply was not an acknowledgement: {problem}"
  | .ok (.ok outcome) => s!"the outcome was {repr outcome}"

/-- Render one bounded publish observation. -/
private def renderPublishObservation
    (observed : Option (Except IO.Error
      (Except Nats.Transport.LeanIn.ClientError
        (Except String Nats.JetStream.Submit.PublishOutcome)))) : String :=
  match observed with
  | none => "the bounded wait expired"
  | some (.error error) => s!"the computation raised {error}"
  | some (.ok result) => renderPublishResult result

/-- Render one submit result without requiring `Repr` for the client's typed
error channel. -/
private def renderSubmitResult
    (result : Except Nats.Transport.LeanIn.ClientError
      (Except String Nats.JetStream.Submit.SubmitResult)) : String :=
  match result with
  | .error error => s!"the client channel failed: {error.message}"
  | .ok (.error problem) => s!"the submit route failed: {problem}"
  | .ok (.ok settled) => s!"the result was {repr settled}"

/-- Render one bounded submit observation. -/
private def renderSubmitObservation
    (observed : Option (Except IO.Error
      (Except Nats.Transport.LeanIn.ClientError
        (Except String Nats.JetStream.Submit.SubmitResult)))) : String :=
  match observed with
  | none => "the bounded wait expired"
  | some (.error error) => s!"the computation raised {error}"
  | some (.ok result) => renderSubmitResult result

/-- Render one close observation. -/
private def renderCloseResult
    (result : Except Nats.Transport.LeanIn.ClientError Unit) : String :=
  match result with
  | .error error => s!"the close failed: {error.message}"
  | .ok () => "the close succeeded"


/-- Create one fresh in-memory stream capturing `subject`, through the public
client's request operation and the server's stream-create API. -/
private def createStream (client : Nats.Transport.LeanIn.Client)
    (stream subject : String) : Task.EAsync IO.Error Unit := do
  let config : Nats.JetStream.StreamConfig :=
    { name := stream
      subjects := #[subject]
      retention := .limits
      storage := .memory
      max_consumers := -1
      max_msgs := -1
      max_msgs_per_subject := -1
      max_bytes := -1
      max_age := 0
      max_msg_size := -1
      discard := .old
      num_replicas := 1
      no_ack := false
      duplicate_window := 0 }
  let request ←
    match Nats.JetStream.Api.Stream.CreateRequest.make? stream config with
    | .ok request => pure request
    | .error message => throw (IO.userError s!"the stream request is invalid: {message}")
  let body := (Nats.JetStream.Api.Stream.CreateRequest.body request).compress
  match ← captureClient
      (Nats.Transport.LeanIn.Client.request client request.subject body.toUTF8 5000 none) with
  | .error error =>
    throw (IO.userError s!"the stream-create request failed: {error.message}")
  | .ok (.error Nats.RequestError.timeout) =>
    throw (IO.userError "the stream-create request timed out")
  | .ok (.error Nats.RequestError.noResponders) =>
    throw (IO.userError "the stream-create request reported no responders")
  | .ok (.error (Nats.RequestError.closed cause)) =>
    throw (IO.userError s!"the client closed during the stream-create request: {cause}")
  | .ok (.ok message) =>
    let text :=
      match String.fromUTF8? message.payload.toByteArray with
      | some text => text
      | none => ""
    match Nats.JetStream.Api.Stream.CreateResult.ofJsonString? text with
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      throw (IO.userError s!"the server refused to create stream {stream}: {repr apiError}")
    | .error message =>
      throw (IO.userError s!"the stream-create response is not a create result: {message}")

/-- The client configuration for one broker. -/
private def brokerConfig (broker : Broker) (inboxId : String) : Nats.Transport.LeanIn.Config :=
  { endpoint := .tcp "127.0.0.1" broker.port
    inboxId := inboxId
    connectTimeoutMs := 5000 }

/-! ## `C1` — message id and reply inbox share one broker-observed publish -/

private def c1WorkSubject : String := "l6a.c1.work"
private def c1Body : String := "c1-distinctive-payload"
private def c1MessageId : String := "l6a-c1-message-id"

private def c1BodyRun (broker : Broker) : Task.EAsync IO.Error (List Relation) := do
  let client ← startClient (brokerConfig broker "c1")
  createStream client "L6A_C1" c1WorkSubject
  let published ← captureClient
    (Nats.Transport.LeanIn.JetStream.publishWithAck client c1WorkSubject c1Body.toUTF8
      c1MessageId 5000)
  let rows ← liftIOAsync (pollTrace broker
    (fun rows => (c1Observation rows c1WorkSubject c1Body c1MessageId).count > 0) 5000)
  closeClient client
  let observed := c1Observation rows c1WorkSubject c1Body c1MessageId
  let outerOk := match published with
    | .ok _ => true
    | .error _ => false
  pure
    [ { name := "c1-publish-completes",
        holds := outerOk,
        detail := s!"the public publishWithAck result was {renderPublishResult published}" },
      { name := "c1-same-frame-binding",
        holds := observed.count == 1 && observed.reply.isSome &&
          observed.replySubSid.isSome && observed.messageId == some c1MessageId &&
          observed.body == some c1Body && observed.headerParsed,
        detail := observed.detail } ]

private def scenarioC1 : IO (List Relation) :=
  withBroker fun broker => do
    match ← runClient "C1" (c1BodyRun broker) with
    | .error error => throw (IO.userError s!"C1: {error}")
    | .ok relations => pure relations

/-! ## `C2` — a successful acknowledgement is the stored receipt -/

private def c2WorkSubject : String := "l6a.c2.work"

private def c2BodyRun (broker : Broker) : Task.EAsync IO.Error (List Relation) := do
  let client ← startClient (brokerConfig broker "c2")
  createStream client "L6A_C2" c2WorkSubject
  let result ← captureClient
    (Nats.Transport.LeanIn.JetStream.publishWithAck client c2WorkSubject
      "c2-distinctive-body".toUTF8 "l6a-c2-message" 5000)
  let rows ← liftIOAsync (pollTrace broker (fun rows => c2AckTraced rows) 3000)
  closeClient client
  pure
    [ { name := "c2-broker-acknowledgement",
        holds := c2AckTraced rows,
        detail := s!"the broker trace carried the stream acknowledgement: {c2AckTraced rows}" },
      { name := "c2-stored-receipt",
        holds := match result with
          | .ok (.ok outcome) => outcome == .acknowledged (.stored "L6A_C2" 1)
          | _ => false,
        detail := s!"the public publishWithAck result was {renderPublishResult result}" } ]

private def scenarioC2 : IO (List Relation) :=
  withBroker fun broker => do
    match ← runClient "C2" (c2BodyRun broker) with
    | .error error => throw (IO.userError s!"C2: {error}")
    | .ok relations => pure relations

/-! ## `C3` — an unanswered acknowledgement request is the typed deadline

One peer answers a control request on that request's own reply inbox and
withholds the target request's answer. The acknowledgement detector is bound
to an exact reply inbox, so it accepts the control's acknowledgement and
reports the target's absence, and a detector that matched nothing would fail
the control. -/

private def peerConfig (peer : NatsTransportLeanInTest.JetStreamPeers.JetStreamPeer)
    (inboxId : String) : Nats.Transport.LeanIn.Config :=
  { endpoint := .tcp "127.0.0.1" peer.port
    inboxId := inboxId
    connectTimeoutMs := 5000 }

private def c3ControlSubject : String := "l6a.c3.control"
private def c3TargetSubject : String := "l6a.c3.target"
private def c3ControlPayload : String := "c3-control"
private def c3TargetPayload : String := "c3-target"
private def c3ControlMessageId : String := "l6a-c3-control-message"
private def c3TargetMessageId : String := "l6a-c3-target-message"
private def c3ControlStream : String := "L6A_C3_CONTROL"

/-- The reply inbox and SID the peer parsed for one request subject, from the
`REQ` row it records when it binds that request's generated inbox. -/
private def requestBinding? (log : List String) (subject : String) :
    Option (String × String) :=
  log.findSome? fun entry =>
    match entry.splitOn " " with
    | ["REQ", parsedSubject, inbox, sid] =>
      if parsedSubject == subject then some (inbox, sid) else none
    | _ => none

/-- Whether the peer recorded an acknowledgement sent on exactly `inbox`. The
`ack sent` row names the inbox the acknowledgement was written to, so the
detector is inbox-specific and finds nothing when it finds no such row. -/
private def acknowledgedOn (log : List String) (inbox : String) : Bool :=
  log.any fun entry =>
    match entry.splitOn " " with
    | ["ack", "sent", _stream, _seq, parsedInbox, _sid] => parsedInbox == inbox
    | _ => false

private def c3Body : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let peer ← liftIOAsync NatsTransportLeanInTest.JetStreamPeers.JetStreamPeer.start
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient (peerConfig peer "c3")
  -- The answered control: the peer parses the request, the run answers it on
  -- that request's exact generated reply inbox, and the caller awaits it.
  let controlHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.publishWithAck client c3ControlSubject
      c3ControlPayload.toUTF8 c3ControlMessageId 5000))
  let controlParsed ← awaitPeerEvent clock peer.events "request parsed" 3000
  if controlParsed.isSome then
    peer.sendAck c3ControlStream 1
  let control ← awaitHandle clock 3000 controlHandle
  -- The target: the same peer withholds every answer.
  let targetHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.publishWithAck client c3TargetSubject
      c3TargetPayload.toUTF8 c3TargetMessageId 150))
  let target ← awaitHandle clock 1000 targetHandle
  let parsedBoth ← awaitPeerLog clock peer.events
    (fun log => (log.filter (fun entry => entry == "request parsed")).length >= 2)
    ((← liftIOAsync (do return (← clock.now) + 2000000000)))
  let log ← liftIOAsync peer.events
  closeClient client
  let controlBinding := requestBinding? log c3ControlSubject
  let targetBinding := requestBinding? log c3TargetSubject
  let controlReceipt :=
    match control with
    | some (.ok (.ok (.ok (.acknowledged (.stored "L6A_C3_CONTROL" 1))))) => true
    | _ => false
  let controlAcknowledged :=
    match controlBinding with
    | some (inbox, _) => acknowledgedOn log inbox
    | none => false
  let targetUnacknowledged :=
    match targetBinding with
    | some (inbox, _) => !acknowledgedOn log inbox
    | none => false
  let bothRequests := parsedBoth.isSome &&
    (log.filter (fun entry => entry == "request parsed")).length == 2 &&
    match controlBinding, targetBinding with
    | some (controlInbox, controlSid), some (targetInbox, targetSid) =>
      controlInbox != targetInbox && controlSid != targetSid
    | _, _ => false
  let targetOuterOk :=
    match target with
    | some (.ok (.ok _)) => true
    | _ => false
  let targetDeadline :=
    match target with
    | some (.ok (.ok (.ok .deadline))) => true
    | _ => false
  pure
    [ { name := "c3-control-receipt",
        holds := controlReceipt,
        detail := s!"the answered control publishWithAck was \
{renderPublishObservation control}" },
      { name := "c3-control-ack",
        holds := controlAcknowledged,
        detail := s!"the acknowledgement detector bound to the control reply inbox \
{repr controlBinding} reported {controlAcknowledged}; the peer's ordered log was {repr log}" },
      { name := "c3-request-parsed",
        holds := bothRequests,
        detail := s!"the peer parsed the bindings {repr (controlBinding, targetBinding)} \
for its {log.filter (fun entry => entry == "request parsed") |>.length} requests; its \
ordered log was {repr log}" },
      { name := "c3-deadline",
        holds := targetOuterOk && targetDeadline,
        detail := s!"the unanswered target publishWithAck was \
{renderPublishObservation target}" },
      { name := "c3-target-no-ack",
        holds := targetUnacknowledged,
        detail := s!"the same acknowledgement detector bound to the target reply inbox \
{repr targetBinding} found an acknowledgement: {!targetUnacknowledged}" } ]

private def scenarioC3 : IO (List Relation) := do
  match ← runClient "C3" c3Body with
  | .error error => throw (IO.userError s!"C3: {error}")
  | .ok relations => pure relations

/-! ## `C4` — no responders stays distinct from deadline -/

private def c4ControlSubject : String := "l6a.c4.control"
private def c4TargetSubject : String := "l6a.c4.unserved"

private def c4BodyRun (broker : Broker) : Task.EAsync IO.Error (List Relation) := do
  let client ← startClient (brokerConfig broker "c4")
  createStream client "L6A_C4" c4ControlSubject
  let control ← captureClient
    (Nats.Transport.LeanIn.JetStream.publishWithAck client c4ControlSubject
      "c4-control".toUTF8 "l6a-c4-control" 5000)
  let target ← captureClient
    (Nats.Transport.LeanIn.JetStream.publishWithAck client c4TargetSubject
      "c4-target".toUTF8 "l6a-c4-target" 1500)
  closeClient client
  pure
    [ { name := "c4-answered-control",
        holds := match control with
          | .ok (.ok outcome) => outcome == .acknowledged (.stored "L6A_C4" 1)
          | _ => false,
        detail := s!"the answered control was {renderPublishResult control}" },
      { name := "c4-no-responders-distinct",
        holds := match target with
          | .ok (.ok outcome) => outcome == .noResponders
          | _ => false,
        detail := s!"the unserved subject was {renderPublishResult target}" } ]

private def scenarioC4 : IO (List Relation) :=
  withBroker fun broker => do
    match ← runClient "C4" (c4BodyRun broker) with
    | .error error => throw (IO.userError s!"C4: {error}")
    | .ok relations => pure relations

/-! ## `C5` — closing while the acknowledgement is pending is the typed close -/

private def c5Body : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let peer ← liftIOAsync NatsTransportLeanInTest.JetStreamPeers.JetStreamPeer.start
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient (peerConfig peer "c5")
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.publishWithAck client "l6a.c5.work"
      "c5-request".toUTF8 "l6a-c5-message" 5000))
  let parsed ← awaitPeerEvent clock peer.events "request parsed" 3000
  let closeResult ← captureClient (Nats.Transport.LeanIn.Client.close client)
  let outcome ← awaitHandle clock 3000 handle
  let log ← liftIOAsync peer.events
  let outerOk :=
    match outcome with
    | some (.ok (.ok _)) => true
    | _ => false
  let closedHeld :=
    match outcome with
    | some (.ok (.ok (.ok (.closed _)))) => true
    | _ => false
  pure
    [ { name := "c5-request-pending",
        holds := parsed.isSome,
        detail := s!"the peer's ordered log was {repr log}" },
      { name := "c5-close-outcome",
        holds := outerOk && closedHeld,
        detail := s!"the public publishWithAck observation was {renderPublishObservation outcome}; \
close was {renderCloseResult closeResult}" },
      { name := "c5-connection-ended",
        holds := log.contains "EOF observed",
        detail := s!"the peer observed {repr log}" } ]

private def scenarioC5 : IO (List Relation) := do
  match ← runClient "C5" c5Body with
  | .error error => throw (IO.userError s!"C5: {error}")
  | .ok relations => pure relations

/-! ## `C6` — submit keeps the application result and acknowledgement apart -/

private def c6WorkSubject : String := "l6a.c6.work"
private def c6ApplicationInbox : String := "_INBOX.l6a.c6.application"
private def c6WorkBody : String := "c6-work-body"
private def c6ResultBody : String := "c6-application-result"

/-- The application inbox a work payload carries, if the payload encodes one. -/
private def inboxOfWork (payload : String) : Option String :=
  match payload.splitOn "|" with
  | inbox :: _ => if inbox.isEmpty then none else some inbox
  | [] => none

private def c6Responder (client : Nats.Transport.LeanIn.Client)
    (subscription : Nats.Transport.LeanIn.Subscription)
    (ready done : Signal) : Task.EAsync IO.Error Unit := do
  flushClient client
  ready.fire
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  match ← nextWithin clock 5000 subscription with
  | some (.ok (.ok (some msg))) =>
    match inboxOfWork (messagePayload msg) with
    | some inbox => publishClient client inbox c6ResultBody.toUTF8
    | none => throw (IO.userError "C6: the work payload carried no application inbox")
  | other =>
    throw (IO.userError s!"C6: the responder did not read the work item: {renderNext other}")
  done.fire

private def c6BodyRun (broker : Broker) : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let submitter ← startClient (brokerConfig broker "c6-submitter")
  createStream submitter "L6A_C6" c6WorkSubject
  let responder ← startClient (brokerConfig broker "c6-responder")
  let workSub ← subscribeClient responder c6WorkSubject
  let ready ← liftIOAsync Signal.new
  let done ← liftIOAsync Signal.new
  let _ ← Task.MonadAsync.spawn (c6Responder responder workSub ready done)
  let handshake ← awaitHandle clock 5000 (Signal.handle ready)
  unless handshake.isSome do
    throw (IO.userError "C6: the responder subscription was not ready")
  let work := (c6ApplicationInbox ++ "|" ++ c6WorkBody).toUTF8
  let submission : Nats.JetStream.Submit.Submission :=
    { subject := c6WorkSubject, payload := work, messageId := "l6a-c6-message" }
  let result ← captureClient
    (Nats.Transport.LeanIn.JetStream.submit submitter submission c6ApplicationInbox 5000)
  let doneEvent ← awaitHandle clock 3000 (Signal.handle done)
  closeClient responder
  closeClient submitter
  let expected : Nats.JetStream.Submit.SubmitResult :=
    { outcome := .replied
        { subject := Nats.Wire.viewOfString c6ApplicationInbox
          payload := Nats.Wire.viewOfString c6ResultBody }
      acknowledgement := .acknowledged (.stored "L6A_C6" 1) }
  pure
    [ { name := "c6-application-result",
        holds := match result with
          | .ok (.ok settled) => settled.outcome == expected.outcome
          | _ => false,
        detail := s!"the public submit result was {renderSubmitResult result}" },
      { name := "c6-acknowledgement-field",
        holds := match result with
          | .ok (.ok settled) => settled.acknowledgement == expected.acknowledgement
          | _ => false,
        detail := s!"the public submit result was {renderSubmitResult result}" },
      { name := "c6-joined-structure",
        holds := match result with
          | .ok (.ok settled) => settled == expected
          | _ => false,
        detail := s!"the public submit result was {renderSubmitResult result}; the expected \
structure is {repr expected}; the responder completed {doneEvent.isSome}" } ]

private def scenarioC6 : IO (List Relation) :=
  withBroker fun broker => do
    match ← runClient "C6" (c6BodyRun broker) with
    | .error error => throw (IO.userError s!"C6: {error}")
    | .ok relations => pure relations

/-! ## `C7a` and `C7b` — one absolute deadline for both answers -/

private def c7AppInbox : String := "_INBOX.l6a.c7a.application"

/-- The bound the late submit gives its acknowledgement, in milliseconds. The
request's parse instant plus this bound is the conservative cutoff a completion
record is compared against. -/
private def c7bLateTimeoutMs : Nat := 120

/-- One late acknowledgement the peer completed writing, bound to the request's
parse instant, the reply inbox and SID it targeted, and the instant the write
completed. -/
private structure LateAckSend where
  stream : String
  seq : Nat
  inbox : String
  sid : String
  parsedAt : Nat
  completedAt : Nat

/-- The completed late acknowledgements in a peer log, parsed field by field. -/
private def lateAckSends (log : List String) : List LateAckSend :=
  log.filterMap fun entry =>
    match entry.splitOn " " with
    | ["late-ack", "sent", stream, seqText, inbox, sid, parsedAtText, completedAtText] =>
      match seqText.toNat?, parsedAtText.toNat?, completedAtText.toNat? with
      | some seq, some parsedAt, some completedAt =>
        some { stream, seq, inbox, sid, parsedAt, completedAt }
      | _, _, _ => none
    | _ => none

/-- The late acknowledgement the peer completed for `stream` and `seq` on the
reply inbox and SID it parsed for `subject`, strictly after that request's
parse instant plus `timeoutMs`. -/
private def lateAckAfterCutoff (log : List String) (subject stream : String)
    (seq timeoutMs : Nat) : Option LateAckSend :=
  match requestBinding? log subject with
  | none => none
  | some (inbox, sid) =>
    (lateAckSends log).find? fun sent =>
      sent.stream == stream && sent.seq == seq &&
      sent.inbox == inbox && sent.sid == sid &&
      sent.parsedAt + timeoutMs < sent.completedAt

/-- One acknowledgement the peer completed writing, bound to the request's
reply inbox and SID and to the instant the write returned. -/
private structure AckCompletion where
  stream : String
  seq : Nat
  inbox : String
  sid : String
  completedAt : Nat

/-- The completed acknowledgements in a peer log, parsed field by field. -/
private def ackCompletions (log : List String) : List AckCompletion :=
  log.filterMap fun entry =>
    match entry.splitOn " " with
    | ["ack", "completed", stream, seqText, inbox, sid, completedAtText] =>
      match seqText.toNat?, completedAtText.toNat? with
      | some seq, some completedAt =>
        some { stream, seq, inbox, sid, completedAt }
      | _, _ => none
    | _ => none

/-- The acknowledgement the peer completed for `stream` and `seq` on the reply
inbox and SID it parsed for `subject`, strictly before the caller's sampled
start plus `boundMs`. -/
private def ackCompletedBefore (log : List String) (subject stream : String)
    (seq sampledStart boundMs : Nat) : Option AckCompletion :=
  match requestBinding? log subject with
  | none => none
  | some (inbox, sid) =>
    (ackCompletions log).find? fun sent =>
      sent.stream == stream && sent.seq == seq &&
      sent.inbox == inbox && sent.sid == sid &&
      sent.completedAt < sampledStart + boundMs

private def c7aBody : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let peer ← liftIOAsync NatsTransportLeanInTest.JetStreamPeers.JetStreamPeer.start
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient (peerConfig peer "c7a")
  let submission : Nats.JetStream.Submit.Submission :=
    { subject := "l6a.c7a.work", payload := "c7a-work".toUTF8,
      messageId := "l6a-c7a-message" }
  -- Sample the clock immediately before the submit, so the acknowledgment's
  -- completion instant is compared with the start of the caller's bound rather
  -- than with an instant after the operation had already begun.
  let sampledStart ← liftIOAsync IO.monoMsNow
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.submit client submission c7AppInbox 800))
  let parsed ← awaitPeerEvent clock peer.events "request parsed" 3000
  if parsed.isSome then
    peer.sendAck "L6A_C7A" 1
  let completionDeadline ← liftIOAsync (do return (← clock.now) + 3000000000)
  let _ ← awaitPeerLog clock peer.events
    (fun log => !(ackCompletions log).isEmpty) completionDeadline
  let result ← awaitHandle clock 3000 handle
  let log ← liftIOAsync peer.events
  closeClient client
  let outcome :=
    match result with
    | some (.ok (.ok (.ok settled))) => some settled
    | _ => none
  let completedBefore :=
    ackCompletedBefore log "l6a.c7a.work" "L6A_C7A" 1 sampledStart 800
  pure
    [ { name := "c7a-ack-before-cutoff",
        holds := completedBefore.isSome,
        detail := match completedBefore with
          | some sent =>
            s!"the peer completed the acknowledgement for stream {sent.stream} sequence \
{sent.seq} on the request's parsed reply inbox {sent.inbox} and SID {sent.sid} at \
{sent.completedAt} ms, strictly before the sampled submit start {sampledStart} ms plus the \
800 ms bound = {sampledStart + 800} ms; its ordered log was {repr log}"
          | none =>
            s!"no acknowledgement completed before the sampled submit start {sampledStart} ms \
plus the 800 ms bound = {sampledStart + 800} ms on the request's parsed reply inbox and SID; \
its ordered log was {repr log}" },
      { name := "c7a-outcome-deadline",
        holds := match outcome with
          | some settled => settled.outcome == .deadline
          | none => false,
        detail := s!"the public submit observation was {renderSubmitObservation result}" },
      { name := "c7a-acknowledgement-survives",
        holds := match outcome with
          | some settled =>
            settled.acknowledgement == .acknowledged (.stored "L6A_C7A" 1)
          | none => false,
        detail := s!"the public submit observation was {renderSubmitObservation result}" } ]

private def c7bBody : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let peer ← liftIOAsync NatsTransportLeanInTest.JetStreamPeers.JetStreamPeer.start
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient (peerConfig peer "c7b")
  let controlSubmission : Nats.JetStream.Submit.Submission :=
    { subject := "l6a.c7b.control", payload := "c7b-control".toUTF8,
      messageId := "l6a-c7b-control" }
  let controlHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.submit client controlSubmission
      "_INBOX.l6a.c7b.control" 400))
  let firstParsed ← awaitPeerEvent clock peer.events "request parsed" 3000
  if firstParsed.isSome then
    peer.sendAck "L6A_C7B" 1
  let control ← awaitHandle clock 3000 controlHandle
  let lateSubmission : Nats.JetStream.Submit.Submission :=
    { subject := "l6a.c7b.late", payload := "c7b-late".toUTF8,
      messageId := "l6a-c7b-late" }
  let lateHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.submit client lateSubmission
      "_INBOX.l6a.c7b.late" c7bLateTimeoutMs))
  let secondParsed ← awaitPeerLog clock peer.events
    (fun log => (log.filter (fun entry => entry == "request parsed")).length >= 2)
    ((← liftIOAsync (do return (← clock.now) + 3000000000)))
  if secondParsed.isSome then
    peer.sendLateAck c7bLateTimeoutMs "L6A_C7B" 2
  let late ← awaitHandle clock 4000 lateHandle
  let _ ← awaitPeerLog clock peer.events
    (fun log => (lateAckAfterCutoff log "l6a.c7b.late" "L6A_C7B" 2 c7bLateTimeoutMs).isSome)
    ((← liftIOAsync (do return (← clock.now) + 4000000000)))
  let log ← liftIOAsync peer.events
  let lateSend := lateAckAfterCutoff log "l6a.c7b.late" "L6A_C7B" 2 c7bLateTimeoutMs
  closeClient client
  let controlSettled :=
    match control with
    | some (.ok (.ok (.ok settled))) => some settled
    | _ => none
  let lateSettled :=
    match late with
    | some (.ok (.ok (.ok settled))) => some settled
    | _ => none
  pure
    [ { name := "c7b-control-acknowledges",
        holds := match controlSettled with
          | some settled => settled.outcome == .deadline &&
            settled.acknowledgement == .acknowledged (.stored "L6A_C7B" 1)
          | none => false,
        detail := s!"the early-ack control was {renderSubmitObservation control}" },
      { name := "c7b-late-outcome-deadline",
        holds := match lateSettled with
          | some settled => settled.outcome == .deadline
          | none => false,
        detail := s!"the late-ack submit was {renderSubmitObservation late}" },
      { name := "c7b-late-ack-stays-deadline",
        holds := match lateSettled with
          | some settled => settled.acknowledgement == .deadline
          | none => false,
        detail := s!"the late-ack submit was {renderSubmitObservation late}" },
      { name := "c7b-late-frame-sent-after-cutoff",
        holds := lateSend.isSome,
        detail := match lateSend with
          | some send =>
            s!"the peer completed a late acknowledgement for stream {send.stream} sequence \
{send.seq} on the target request's reply inbox {send.inbox} and SID {send.sid}; the request \
parsed at {send.parsedAt} ms, the write completed at {send.completedAt} ms, and the cutoff was \
{send.parsedAt + c7bLateTimeoutMs} ms; its ordered log was {repr log}"
          | none =>
            s!"no late acknowledgement completed after the cutoff on the target request's \
parsed reply inbox and SID; the peer's ordered log was {repr log}" } ]

private def scenarioC7a : IO (List Relation) := do
  match ← runClient "C7a" c7aBody with
  | .error error => throw (IO.userError s!"C7a: {error}")
  | .ok relations => pure relations

private def scenarioC7b : IO (List Relation) := do
  match ← runClient "C7b" c7bBody with
  | .error error => throw (IO.userError s!"C7b: {error}")
  | .ok relations => pure relations

/-! ## `C8` — a delivery after cutoff cannot settle submit -/

private def c8WorkSubject : String := "l6a.c8.work"
private def c8ControlInbox : String := "_INBOX.l6a.c8.control"
private def c8LateInbox : String := "_INBOX.l6a.c8.late"
private def c8ControlBody : String := "c8-control-work"
private def c8LateBody : String := "c8-late-work"
private def c8ControlResult : String := "c8-control-result"
private def c8LateResult : String := "c8-late-result"

private def c8Responder (client : Nats.Transport.LeanIn.Client)
    (subscription : Nats.Transport.LeanIn.Subscription)
    (ready lateDone : Signal) (latePublished : IO.Ref Nat) :
    Task.EAsync IO.Error Unit := do
  flushClient client
  ready.fire
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  -- The control delivery is answered immediately, so its outcome is the
  -- affirmative control that this detector accepts an on-time result.
  match ← nextWithin clock 5000 subscription with
  | some (.ok (.ok (some msg))) =>
    match inboxOfWork (messagePayload msg) with
    | some inbox => publishClient client inbox c8ControlResult.toUTF8
    | none => throw (IO.userError "C8: the control work carried no application inbox")
  | other =>
    throw (IO.userError s!"C8: the responder did not read the control work: {renderNext other}")
  match ← nextWithin clock 5000 subscription with
  | some (.ok (.ok (some msg))) =>
    match inboxOfWork (messagePayload msg) with
    | some inbox =>
      sleepMs clock 300
      publishClient client inbox c8LateResult.toUTF8
      let published ← liftIOAsync IO.monoMsNow
      liftIOAsync (latePublished.set published)
      lateDone.fire
    | none => throw (IO.userError "C8: the late work carried no application inbox")
  | other =>
    throw (IO.userError s!"C8: the responder did not read the late work: {renderNext other}")

private def c8BodyRun (broker : Broker) : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let submitter ← startClient (brokerConfig broker "c8-submitter")
  createStream submitter "L6A_C8" c8WorkSubject
  let responder ← startClient (brokerConfig broker "c8-responder")
  let workSub ← subscribeClient responder c8WorkSubject
  let ready ← liftIOAsync Signal.new
  let lateDone ← liftIOAsync Signal.new
  let latePublished ← liftIOAsync (IO.mkRef (0 : Nat))
  let _ ← Task.MonadAsync.spawn
    (c8Responder responder workSub ready lateDone latePublished)
  let handshake ← awaitHandle clock 5000 (Signal.handle ready)
  unless handshake.isSome do
    throw (IO.userError "C8: the responder subscription was not ready")
  let controlSubmission : Nats.JetStream.Submit.Submission :=
    { subject := c8WorkSubject
      payload := (c8ControlInbox ++ "|" ++ c8ControlBody).toUTF8
      messageId := "l6a-c8-control" }
  let control ← captureClient
    (Nats.Transport.LeanIn.JetStream.submit submitter controlSubmission c8ControlInbox 2000)
  let lateStart ← liftIOAsync IO.monoMsNow
  let lateSubmission : Nats.JetStream.Submit.Submission :=
    { subject := c8WorkSubject
      payload := (c8LateInbox ++ "|" ++ c8LateBody).toUTF8
      messageId := "l6a-c8-late" }
  let late ← captureClient
    (Nats.Transport.LeanIn.JetStream.submit submitter lateSubmission c8LateInbox 120)
  let lateDoneEvent ← awaitHandle clock 4000 (Signal.handle lateDone)
  let publishedAt ← liftIOAsync latePublished.get
  closeClient responder
  closeClient submitter
  let controlExpected : Nats.JetStream.Submit.SubmitResult :=
    { outcome := .replied
        { subject := Nats.Wire.viewOfString c8ControlInbox
          payload := Nats.Wire.viewOfString c8ControlResult }
      acknowledgement := .acknowledged (.stored "L6A_C8" 1) }
  let latePostCutoff := lateDoneEvent.isSome && publishedAt ≥ lateStart + 300
  pure
    [ { name := "c8-control-on-time-result",
        holds := match control with
          | .ok (.ok settled) => settled == controlExpected
          | _ => false,
        detail := s!"the control submit was {renderSubmitResult control}" },
      { name := "c8-late-delivery-is-deadline",
        holds := match late with
          | .ok (.ok settled) => settled.outcome == .deadline
          | _ => false,
        detail := s!"the late submit was {renderSubmitResult late}" },
      { name := "c8-late-delivery-post-cutoff",
        holds := latePostCutoff,
        detail := s!"the late result publish completed at {publishedAt} ms against a submit \
start of {lateStart} ms (signal: {lateDoneEvent.isSome})" },
      { name := "c8-acknowledgement-separate",
        holds := match late with
          | .ok (.ok settled) =>
            match settled.acknowledgement with
            | .acknowledged (.stored "L6A_C8" _) => true
            | _ => false
          | _ => false,
        detail := s!"the late submit was {renderSubmitResult late}" } ]

private def scenarioC8 : IO (List Relation) :=
  withBroker fun broker => do
    match ← runClient "C8" (c8BodyRun broker) with
    | .error error => throw (IO.userError s!"C8: {error}")
    | .ok relations => pure relations

/-! ## `C9` — the public adapter result is the unchanged core route -/

private def c9WorkSubject : String := "l6a.c9.work"
private def c9ApplicationInbox : String := "_INBOX.l6a.c9.application"
private def c9WrongSubject : String := "l6a.c9.other"
private def c9WrongPayload : String := "c9-wrong-subject-payload"
private def c9ExactPayload : String := "c9-exact-inbox-payload"
private def c9AckStream : String := "L6A_C9"
private def c9AckSeq : Nat := 1

/-- One subscription the peer parsed, from the `SUB` row it records. -/
private structure C9Subscription where
  /-- The subscribed subject. -/
  subject : String
  /-- The SID the caller subscribed with. -/
  sid : String
  deriving Repr

/-- The subscription the peer parsed on exactly `subject`. -/
private def c9Subscription? (log : List String) (subject : String) :
    Option C9Subscription :=
  log.findSome? fun entry =>
    match entry.splitOn " " with
    | ["SUB", parsedSubject, sid] =>
      if parsedSubject == subject then some { subject := parsedSubject, sid } else none
    | _ => none

/-- One message the peer completed sending, from its `MSG sent` row. -/
private structure C9MsgSent where
  /-- The inbox whose SID the frame was addressed to. -/
  inbox : String
  /-- The SID the frame was addressed to. -/
  sid : String
  /-- The subject the delivered message carries. -/
  subject : String
  /-- The delivered payload as text. -/
  payload : String
  deriving Repr

/-- The messages the peer completed sending, in log order, parsed field by
field. A failed send is noted as `MSG failed` and produces no row here. -/
private def c9MsgSents (log : List String) : List C9MsgSent :=
  log.filterMap fun entry =>
    match entry.splitOn " " with
    | "MSG" :: "sent" :: inbox :: sid :: subject :: payloadParts =>
      some { inbox, sid, subject, payload := String.intercalate " " payloadParts }
    | _ => none

/-- One publish acknowledgement the peer completed writing, from its `ack sent`
row. -/
private structure C9AckSent where
  /-- The stream that stored the message. -/
  stream : String
  /-- The stored sequence. -/
  seq : Nat
  /-- The reply inbox the frame was addressed to. -/
  inbox : String
  /-- The SID the frame was addressed to. -/
  sid : String
  deriving Repr

/-- The acknowledgements the peer completed writing, in log order. A failed
write is noted as `ack failed` and produces no row here. -/
private def c9AckSents (log : List String) : List C9AckSent :=
  log.filterMap fun entry =>
    match entry.splitOn " " with
    | ["ack", "sent", stream, seqText, inbox, sid] =>
      (seqText.toNat?).map fun seq => { stream, seq, inbox, sid }
    | _ => none

/-- The core route's input, in order, from the peer's successful sends: one
`result` event per completed message and one acknowledgement event per
completed acknowledgement, each parsed from its own row. -/
private def c9RouteEvents (log : List String) :
    List Nats.JetStream.Submit.RouteEvent :=
  log.filterMap fun entry =>
    match entry.splitOn " " with
    | "MSG" :: "sent" :: _inbox :: _sid :: subject :: payloadParts =>
      some (.result
        { subject := Nats.Wire.viewOfString subject,
          payload := Nats.Wire.viewOfString (String.intercalate " " payloadParts) })
    | ["ack", "sent", stream, seqText, _inbox, _sid] =>
      match seqText.toNat? with
      | some seq => some (.acknowledgement (.acknowledged (.stored stream seq)))
      | none => none
    | _ => none

private def c9Body : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let peer ← liftIOAsync NatsTransportLeanInTest.JetStreamPeers.JetStreamPeer.start
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient (peerConfig peer "c9")
  let submission : Nats.JetStream.Submit.Submission :=
    { subject := c9WorkSubject, payload := "c9-work".toUTF8,
      messageId := "l6a-c9-message" }
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.JetStream.submit client submission
      c9ApplicationInbox 5000))
  -- Answer only once the peer has parsed the application `SUB` and the request,
  -- so every frame it sends is addressed to a SID it actually recorded.
  let parsed ← awaitPeerLog clock peer.events
    (fun log => (c9Subscription? log c9ApplicationInbox).isSome &&
      (requestBinding? log c9WorkSubject).isSome)
    ((← liftIOAsync (do return (← clock.now) + 3000000000)))
  if parsed.isSome then
    peer.sendOn c9ApplicationInbox c9WrongSubject c9WrongPayload.toUTF8
    peer.sendAck c9AckStream c9AckSeq
    peer.sendOn c9ApplicationInbox c9ApplicationInbox c9ExactPayload.toUTF8
  let result ← awaitHandle clock 5000 handle
  -- A send row is written only after the peer's frame write returned, so the
  -- contract reads those rows after they land rather than racing the write.
  let _ ← awaitPeerLog clock peer.events
    (fun log =>
      (c9MsgSents log).any (fun sent => sent.subject == c9WrongSubject) &&
      (c9MsgSents log).any (fun sent => sent.subject == c9ApplicationInbox) &&
      (c9AckSents log).any (fun ack =>
        ack.stream == c9AckStream && ack.seq == c9AckSeq))
    ((← liftIOAsync (do return (← clock.now) + 3000000000)))
  let log ← liftIOAsync peer.events
  closeClient client
  let applicationSub := c9Subscription? log c9ApplicationInbox
  let replyBinding := requestBinding? log c9WorkSubject
  -- The two positive controls bind a completed send's own row to the SID the
  -- peer parsed for the caller, so a send that failed and wrote no row cannot
  -- satisfy either.
  let wrongDelivered :=
    match applicationSub with
    | some sub =>
      (c9MsgSents log).any fun sent =>
        sent.inbox == sub.subject && sent.sid == sub.sid &&
        sent.subject == c9WrongSubject && sent.payload == c9WrongPayload
    | none => false
  let ackDelivered :=
    match replyBinding with
    | some (inbox, sid) =>
      (c9AckSents log).any fun ack =>
        ack.stream == c9AckStream && ack.seq == c9AckSeq &&
        ack.inbox == inbox && ack.sid == sid
    | none => false
  -- The expected result is the unchanged core route's decision over exactly
  -- the successful sends the peer recorded, folded in the order it recorded
  -- them and initialized with the application inbox it parsed.
  let expected :=
    match applicationSub with
    | some sub =>
      Nats.JetStream.Submit.Route.result?
        ((c9RouteEvents log).foldl Nats.JetStream.Submit.Route.step
          ({ applicationInbox := sub.subject } : Nats.JetStream.Submit.Route))
    | none => none
  let workPublishes := (log.filter fun entry =>
    entry.startsWith s!"HPUB {c9WorkSubject} ").length
  pure
    [ { name := "c9-wrong-subject-delivered",
        holds := wrongDelivered,
        detail := s!"the application SUB binding was {repr applicationSub}; the peer's \
completed sends were {repr (c9MsgSents log)}" },
      { name := "c9-valid-ack-delivered",
        holds := ackDelivered,
        detail := s!"the request binding was {repr replyBinding}; the peer's completed \
acknowledgements were {repr (c9AckSents log)}" },
      { name := "c9-public-matches-core-route",
        holds := match result with
          | some (.ok (.ok (.ok settled))) => expected == some settled
          | _ => false,
        detail := s!"the public submit observation was {renderSubmitObservation result}; the \
core route over the peer's successful sends {repr (c9RouteEvents log)} is {repr expected}" },
      { name := "c9-exactly-one-work-publish",
        holds := workPublishes == 1,
        detail := s!"the peer recorded {workPublishes} work publications; its ordered log was \
{repr log}" },
      { name := "c9-wrong-subject-ignored",
        holds := match result, applicationSub with
          | some (.ok (.ok (.ok settled))), some sub =>
            match settled.outcome with
            | .replied msg => messageSubject msg == sub.subject
            | _ => false
          | _, _ => false,
        detail := s!"the public submit observation was {renderSubmitObservation result}; the \
application SUB binding was {repr applicationSub}" } ]

private def scenarioC9 : IO (List Relation) := do
  match ← runClient "C9" c9Body with
  | .error error => throw (IO.userError s!"C9: {error}")
  | .ok relations => pure relations

end NatsTransportLeanInTest.ContractJetStream

open NatsTransportLeanInTest.ContractJetStream

/-! ## Selector dispatch -/

/-- Print one scenario's relations and the scenario's own result line. -/
private def emitScenario (name : String) (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println (Relation.render relation)
  let holds := relations.all (fun relation => relation.holds)
  IO.println s!"JETSTREAM|result|{if holds then "PASS" else "FAIL"}|{name}"
  return if holds then 0 else 1

/-- Run one selector, reporting any setup failure as exit 2. -/
private def runSelector (name : String) (action : IO (List Relation)) : IO UInt32 := do
  try
    emitScenario name (← action)
  catch error =>
    IO.eprintln s!"JETSTREAM|setup|{name}: {error}"
    (← IO.getStdout).flush
    return 2

/-- The driver's entry point: a named selector runs that one contract. -/
def NatsTransportLeanInTest.ContractJetStream.main (args : List String) : IO UInt32 :=
  match args with
  | ["c1"] => runSelector "c1" scenarioC1
  | ["c2"] => runSelector "c2" scenarioC2
  | ["c3"] => runSelector "c3" scenarioC3
  | ["c4"] => runSelector "c4" scenarioC4
  | ["c5"] => runSelector "c5" scenarioC5
  | ["c6"] => runSelector "c6" scenarioC6
  | ["c7a"] => runSelector "c7a" scenarioC7a
  | ["c7b"] => runSelector "c7b" scenarioC7b
  | ["c8"] => runSelector "c8" scenarioC8
  | ["c9"] => runSelector "c9" scenarioC9
  | selector => do
    IO.eprintln s!"JETSTREAM|setup|unknown selector {selector}"
    return 2

