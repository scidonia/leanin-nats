import NatsTransport.LeanIn.Client
import NatsTransportLeanInTest.ClientPeers
import Http.WebSocket.Handshake

/-!
# The LeanIn client's reconnect and replay contract

The `L5` contract drives one public connection through an established loss and
a replacement on each of the four carriers the package builds: `tcp`, `tls`,
`ws` and `wss`. Each case starts the connection on its worker's executor through
`Connection.Testing.startWithRecoveryClock e config recovery`, creates a
`Client` handle on that connection, establishes a
retained subscription, completes the
initial flush, starts a second public flush, lets the peer observe that flush's
`PING`, withholds the `PONG` and drops the carrier, and awaits the second
flush's error as the loss barrier. The next public action is `Client.publish`
with a subject and payload unique to the run; its acceptance is the first
outcome assertion. The client then recovers: the peer accepts a first
replacement that ends before its greeting, and a later replacement that greets,
parses the retained `SUB`, the buffered `PUB` and the queued flush's `PING`, and
answers it so the final public flush completes.

The only clock the connection reads for recovery is the case's
`Connection.Testing.RecoveryClock`: its `nowMs` is the fixture's virtual reading,
its retry waits park until the driver releases them, and its jitter sample is
zero. Every case configures `connectTimeoutMs` as a non-firing transport guard
far beyond any run, so no live-clock preface bound or greeting deadline can
expire while a case executes. Harness wall-clock bounds only keep a missing
peer from hanging the run; they are never the behavior under test, and a
timeout is never an expected red or a result assertion.

Every observation is a public `Connection`/`Client` result or a parsed command from the
case's one loopback listener. The listener's trace is tagged with the accepted
connection, so the retained `SUB`, its replayed copy and the replayed `PUB` are
bound to the later replacement, and the failed replacement is required to have
sent no command at all.
-/

namespace NatsTransportLeanInTest.ContractReconnectReplay

open LeanIn
open NatsTransportLeanInTest.ClientPeers

/-! ## Observation lines -/

/-- One relation of a case's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The relation's name, tagged with its case. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

private def Relation.render (relation : Relation) : String :=
  s!"CLIENT|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

private def emitRelation (relation : Relation) : IO Unit :=
  IO.println (Relation.render relation)

/-- Report a case that could not reach its observations. -/
private def setupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"CLIENT|setup|{message}"
  (← IO.getStdout).flush
  return 2

private def relation (tag name : String) (holds : Bool) (detail : String) : Relation :=
  { name := s!"{tag}|{name}", holds, detail }

/-! ## Running one case on its own loop -/

/-- Reveal a client computation's typed failure as its `Except` value. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Await a handle under a wall-clock bound; `none` is the bound winning. The
bound only keeps a missing peer from hanging the run. -/
private def awaitHandle {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (handle : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await handle)) with
  | none => pure none
  | some value => pure (some value)

private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-! ## The recovery clock

Two kinds of wait read the recovery clock: a replacement's retry wait, whose
duration is the default fixed wait with a zero jitter sample, and a
replacement's greeting deadline, whose duration is the connection budget. The
driver parks the retry waits until the publish has been accepted and the final
flush is queued, then releases both attempts; the greeting deadlines stay
parked, so a replacement that sends `INFO` completes and one that closes before
its greeting is decided by the close itself. -/

private structure Gates where
  retry : Task.Sync.Semaphore
  greeting : Task.Sync.Semaphore
  /-- The fixture's own recovery instant, advanced only when the driver releases
  a replacement retry wait. -/
  virtualMs : IO.Ref Nat

private def Gates.new : IO Gates := do
  return { retry := ← Task.Sync.Semaphore.new 0,
           greeting := ← Task.Sync.Semaphore.new 0,
           virtualMs := ← IO.mkRef 0 }

/-- How long the channel's live transport budgets are allowed to last.

The direct-TLS replacement preface deadline is computed by production from the
recovery clock's reading but spent by the channel against `IO.monoMsNow`, so it
is a live transport bound whatever reading the fixture supplies. This budget is
far beyond any host uptime in milliseconds — 10^12 ms is over thirty years — so
the bound cannot fire during a case; a peer that never sends its `INFO` is
caught by the harness watchdog as a setup failure instead. -/
private def liveConnectTimeoutMs : Nat := 1000000000000

/-- The clock a case's recovery reads. `nowMs` is the fixture's virtual instant,
not wall time; a retry target derives from it and its wait parks on the driver's
gate. Jitter is zero, and a replacement greeting deadline parks on the second
gate, so a replacement is decided by its peer's `INFO` or its close. The
channel's live transport bound above is not this clock. -/
private def Gates.clock (gates : Gates) :
    Nats.Transport.LeanIn.Connection.Testing.RecoveryClock :=
  { nowMs := gates.virtualMs.get
    sleep := fun duration =>
      if duration < Std.Time.Millisecond.Offset.ofNat 3000 then
        Task.Sync.Semaphore.acquire gates.retry
      else
        Task.Sync.Semaphore.acquire gates.greeting
    jitterBelow := fun _ => pure 0 }

/-- Advance the fixture's virtual instant and release one replacement retry
wait. -/
private def Gates.releaseRetry (gates : Gates) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO do
    let now ← gates.virtualMs.get
    gates.virtualMs.set (now + 1)
    Task.Sync.Semaphore.release gates.retry push)

/-! ## The certificate fixture

The direct-TLS and secure-WebSocket cases present one run-generated certificate
whose subject alternative names carry the loopback address the client verifies;
the same file is the trust anchor the client is configured with. -/

private def generateCertificate (directory : System.FilePath) :
    IO (Option (System.FilePath × System.FilePath)) := do
  let cert := directory / "reconnect-cert.pem"
  let key := directory / "reconnect-key.pem"
  let outcome ← IO.Process.output {
    cmd := "openssl"
    args := #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
              "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
              "-keyout", key.toString, "-out", cert.toString,
              "-subj", "/CN=127.0.0.1",
              "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
    stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"CLIENT|setup|openssl could not create the test certificate: \
{outcome.stderr.trimAscii.toString}"
    return none
  return some (cert, key)

/-! ## The scenario body -/

private def renderSub (command : Option ReconnectCommand) : String :=
  match command with
  | none => "none"
  | some command => s!"subject {repr command.subject} sid {repr command.sid}"

private def renderPayload (payload : Option ByteArray) : String :=
  match payload with
  | none => "none"
  | some bytes =>
    s!"{bytes.size} byte(s) {repr ((String.fromUTF8? bytes).getD "<not UTF-8>")}"

/-- One case's body: establish, lose, publish, recover, and read the peer's
connection-tagged trace. -/
private def caseBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (tag : String) (subject : String) (payload : ByteArray)
    (peer : ReconnectPeer) (gates : Gates)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
  match ← captureClient
      (Nats.Transport.LeanIn.Connection.Testing.startWithRecoveryClock
        executor config gates.clock) with
  | .error error =>
    throw (IO.userError s!"the public Connection.startOn failed: {error.message}")
  | .ok connection => do
    let client ← match ← captureClient
        (Nats.Transport.LeanIn.Connection.client connection {}) with
      | .ok client => pure client
      | .error error =>
        throw (IO.userError s!"the public Connection.client failed: {error.message}")
    match ← captureClient (Nats.Transport.LeanIn.Client.subscribe client subject) with
    | .error error =>
      throw (IO.userError s!"the public Client.subscribe failed: {error.message}")
    | .ok _subscription => do
      -- The first caller flush completes the initial session's handshake and
      -- proves the retained subscription reached the peer.
      match ← captureClient (Nats.Transport.LeanIn.Connection.flush connection 5000) with
      | .error error =>
        throw (IO.userError s!"the initial public Connection.flush failed: {error.message}")
      | .ok () => do
        -- The second flush is the loss barrier: the peer withholds its PONG and
        -- drops the carrier after parsing that flush's PING.
        let barrier ← Task.MonadAsync.spawn
          (captureClient (Nats.Transport.LeanIn.Connection.flush connection 5000))
        match ← awaitHandle clock 15000 barrier with
        | none =>
          throw (IO.userError "the loss-barrier flush did not settle within 15000 ms")
        | some (.error error) =>
          throw (IO.userError s!"the loss-barrier call raised {error}")
        | some (.ok (.ok ())) =>
          throw (IO.userError
            "the peer acknowledged the loss-barrier flush instead of dropping the carrier")
        | some (.ok (.error _error)) => do
          let observed ← liftIOAsync peer.observation
          unless observed.dropped do
            throw (IO.userError
              "the peer recorded no scripted drop after the second flush PING")
          match ← captureClient
              (Nats.Transport.LeanIn.Client.publish client subject payload) with
          | .error error =>
            -- The first outcome assertion. The case stops here: no retry wait is
            -- released and no replacement is awaited.
            pure
              [ relation tag "publish-accepted" false
                  s!"the publication made after the established loss was refused: {error.message}" ]
          | .ok () => do
            let accepted :=
              relation tag "publish-accepted" true
                "the public Client.publish accepted the publication after the established loss"
            let finalFlush ← Task.MonadAsync.spawn
              (captureClient (Nats.Transport.LeanIn.Connection.flush connection 5000))
            gates.releaseRetry
            gates.releaseRetry
            let flushRelation ←
              match ← awaitHandle clock 30000 finalFlush with
              | none =>
                throw (IO.userError "the final flush did not settle within 30000 ms")
              | some (.error error) =>
                throw (IO.userError s!"the final flush call raised {error}")
              | some (.ok (.ok ())) =>
                pure
                  (relation tag "final-flush-succeeds" true
                    "the public Connection.flush completed after the replacement's replay")
              | some (.ok (.error error)) =>
                pure
                  (relation tag "final-flush-succeeds" false
                    s!"the final public Connection.flush failed: {error.message}")
            let closeOutcome ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
            let observed ← liftIOAsync peer.observation
            let commands := observed.commands
            let initialSub := commands.find? fun command =>
              command.connection == 0 && command.kind == "SUB"
            let laterCommands := commands.filter fun command => command.connection == 2
            let laterSub := laterCommands.find? fun command => command.kind == "SUB"
            let laterSubIndex := laterCommands.findIdx? fun command => command.kind == "SUB"
            let pubIndex := laterCommands.findIdx? fun command => command.kind == "PUB"
            let pubs := commands.filter fun command => command.kind == "PUB"
            let failedCommands := commands.filter fun command => command.connection == 1
            let connectionsRelation :=
              relation tag "three-connections" (observed.accepted == 3)
                s!"the peer accepted {observed.accepted} connection(s): an initial session, \
a failed first replacement and a later replacement"
            let silentRelation :=
              relation tag "failed-replacement-silent" failedCommands.isEmpty
                s!"the failed first replacement sent {failedCommands.length} parsed command(s)"
            let sameSub :=
              match initialSub, laterSub with
              | some first, some later =>
                first.subject == later.subject && first.sid == later.sid
              | _, _ => false
            let subRelation :=
              relation tag "retained-sub-replayed" sameSub
                s!"the initial SUB was {renderSub initialSub}; the later replacement's SUB \
was {renderSub laterSub}"
            let orderRelation :=
              relation tag "sub-precedes-pub"
                (match laterSubIndex, pubIndex with
                 | some subIndex, some pubIndex => subIndex < pubIndex
                 | _, _ => false)
                s!"on the later replacement the SUB index was {repr laterSubIndex} and the \
PUB index {repr pubIndex}"
            let matchingPubs := pubs.filter fun command =>
              command.connection == 2 && command.subject == some subject &&
                command.payload == some payload
            let pubRelation :=
              relation tag "single-exact-pub"
                (pubs.length == 1 && matchingPubs.length == 1)
                s!"the trace carried {pubs.length} PUB(s); {matchingPubs.length} of them \
named subject {repr subject} with payload {renderPayload (some payload)}"
            let relations :=
              [accepted, flushRelation, connectionsRelation, silentRelation, subRelation,
               orderRelation, pubRelation]
            match closeOutcome with
            | .error error =>
              if relations.all (fun relation => relation.holds) then
                throw (IO.userError
                  s!"the public Connection.close failed after the replay: {error.message}")
              else pure relations
            | .ok () => pure relations

/-! ## The four cases -/

private structure Case where
  /-- The scenario ID the relations are tagged with. -/
  tag : String
  scheme : ReconnectScheme
  subject : String
  payload : ByteArray

private def caseList : List Case :=
  [ { tag := "L5a", scheme := .tcp, subject := "l5.a.replay",
      payload := "l5a-payload-4c21".toUTF8 },
    { tag := "L5b", scheme := .tls, subject := "l5.b.replay",
      payload := "l5b-payload-6d32".toUTF8 },
    { tag := "L5c", scheme := .ws, subject := "l5.c.replay",
      payload := "l5c-payload-8e43".toUTF8 },
    { tag := "L5d", scheme := .wss, subject := "l5.d.replay",
      payload := "l5d-payload-9f54".toUTF8 } ]

private def runCase (c : Case) : IO UInt32 := do
  let run (cert key : System.FilePath) : IO UInt32 := do
    let start : IO ReconnectPeer := match c.scheme with
      | .tcp => ReconnectPeer.startTcp Http.WebSocket.Handshake.acceptKey
      | .tls => ReconnectPeer.startTls cert key Http.WebSocket.Handshake.acceptKey
      | .ws => ReconnectPeer.startWs Http.WebSocket.Handshake.acceptKey
      | .wss => ReconnectPeer.startWss cert key Http.WebSocket.Handshake.acceptKey
    let gates ← Gates.new
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    let (peer, outcome) ← try
      Runtime.withCarrierLoop fun loop => do
        -- The peer binds its listener on the loop that exists now, and the case
        -- body drives the public client on that same owning loop.
        let peer ← start
        let endpoint := match c.scheme with
          | .tcp => .tcp "127.0.0.1" peer.port 65536
          | .tls => .tls "127.0.0.1" peer.port { caFile := some cert } 65536
          | .ws => .ws "127.0.0.1" peer.port
          | .wss => .wss "127.0.0.1" peer.port { caFile := some cert }
        let config : Nats.Transport.LeanIn.Connection.Config :=
          { endpoint := endpoint, connectTimeoutMs := liveConnectTimeoutMs }
        try
          let outcome ← Runtime.runOn loop executor
            (caseBody executor c.tag c.subject c.payload peer gates config)
          pure (peer, outcome)
        finally
          peer.shutdown
    finally
      stopRuntime c.tag
    match outcome with
    | .error error => do
      let events ← peer.events
      setupFailure s!"{c.tag}: {error}; peer events: {repr events}"
    | .ok relations => do
      let events ← peer.events
      IO.eprintln s!"{c.tag} peer events: {String.intercalate " / " events}"
      for relation in relations do emitRelation relation
      let holds := relations.all fun relation => relation.holds
      IO.println s!"CLIENT|result|{if holds then "PASS" else "FAIL"}|{c.tag}"
      return if holds then 0 else 1
  if c.scheme == .tls || c.scheme == .wss then
    IO.FS.withTempDir fun directory => do
      match ← generateCertificate directory with
      | none => setupFailure s!"{c.tag}: openssl could not create the test certificate"
      | some (cert, key) => run cert key
  else
    run "" ""

private partial def runCases : List Case → UInt32 → IO UInt32
  | [], worst => pure worst
  | c :: rest, worst => do
    let code ← runCase c
    let next : UInt32 :=
      if code == 2 || worst == 2 then 2
      else if code == 1 || worst == 1 then 1
      else 0
    runCases rest next

/-- Run each of L5a–L5d and report its own outcome, then the run's worst. -/
def run : IO UInt32 := do
  let code ← runCases caseList 0
  IO.println s!"CLIENT|result|{if code == 0 then "PASS" else "FAIL"}|reconnect-replay"
  pure code

end NatsTransportLeanInTest.ContractReconnectReplay
