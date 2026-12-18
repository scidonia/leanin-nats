import Std.Sync.Mutex
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Service
import NatsTransport.S3Gate
import NatsTransportLeanInTest.ClientPeers
import NatsTransportLeanInTest.MachineHandler
import NatsTransportLeanInTest.ServicePeers

/-!
# The `transport-leanin` service contract driver

The `service` selector drives the C1 and C3–C6 service scenarios and the
HP1–HP4 handler-publish and refused-publication scenarios at the public service
boundary against a real loopback `nats-server` 2.15.3, except C5 and C6, which
use a controlled `RecordingPeer`.

The actor is a NATS application that starts two LeanIn clients — a responder
connection and a caller connection — starts the public
`Nats.Transport.LeanIn.Service.start` route for one exact subject key on the
responder, and then issues a public request on that key over the caller. Both
clients start before the service, and the request follows `Service.start`
immediately with no wait; because LeanIn connections disable echo, a request on
the responder connection would never reach its own subscription. The service's
handler is the core handler's existing `IO` callback; the driver counts its
invocations and it answers with the request payload plus a fixed suffix. The
relation is therefore bound to this request's own bytes rather than to a constant
some other responder could also send.

The `machine` selector drives the same public boundary with the compiled
machine fixture: the service is started through public `Service.startMachine`
over the fixture's bound bundle, the caller's request is spawned so the driver
can observe it while it is unanswered, and the machine crosses two
driver-controlled suspensions — a timer on a harness clock the driver advances
and a pending operation whose cell the driver resolves. The clock signals once
the timer's deadline is in the harness list, and the fixture signals when its
wait on that still-unresolved cell is registered; the driver samples the request
only after each acknowledgement, requires it to remain unanswered at each held
point and to receive the typed answer only after the release, then binds that
answer's block and bytes to the broker's parsed reply field, which it reads once
after the request settles. The fixture's machine is an external `async def`; the
`IO` callback is never its answer source.

The same `machine` selector first runs the capability-routing scenario: two
dedicated carrier threads each host one public machine service on a
single-worker `Sched.Executor` and a persistent `Runtime.withCarrierLoop`, and a
third hosts the caller. Each machine's awaits use an application-supplied
`Service.Capability.push` from its `Env`, built from that carrier's own pinned
route for worker `0`; the relations require that capability to deliver the
handler's awaited continuation and the caller to receive that request's own
bytes. Both carriers start through `Service.startMachineQueueGroup` with one
explicit group, and the relations also bind each service subject's traced `SUB`
to that group and to that row's server connection id, requiring the two
connections to differ. Once both accepted handlers are held on their gates, each
carrier starts its own responder's `Service.Responder.drain` on that carrier's
loop and reports it; the relations require both drains to stay pending while
their own accepted handler is held and to return only after each gate is
released through its carrier's capability. Each carrier then closes its own
client only after its drain returned, and the relations bind that drain result
and close outcome to the same carrier and responder. No OS thread id is read and
no relation depends on scheduler-selected worker placement.

The `drain` selector drives the graceful and abrupt ends over the public
`Responder.drain` and `Client.close` routes. The `failure` selector drives a
handler that raises and a response the client refuses: each scenario first
publishes a same-service control response through the broker's parsed trace,
then observes that the failing request's own parsed reply field carries no
publication. The handler-failure scenario first requires a bounded fault read
with no failure to expire empty, then starts a second real read and executes one
of its steps to observe that its waiter is registered, issues two failing
requests concurrently on distinct subjects with distinct controlled errors, and
receives one exact fault through that reader's wake. It waits both callbacks
through the public drain, closes the responder, reads the other exact fault
retained in the queue, observes the queue's end, and drains. The
publication-failure scenario reads its fault with the client open and then
drains. Each drain is bounded. The same selector also drives the service
route's typed scheme refusal: a public client started with initial retry
enabled against a reserved closed loopback port is configured once for `ws://`
and once for `wss://`, and each public `Service.start` on that client must
return `ClientError.unsupportedScheme` naming its own scheme with no responder.

The `wildcard` selector drives the public `Service.startWildcard` route over the
same controlled loopback peer. The service's handlers are `a.*` and `b.*` with
distinct fixed response bytes, and both patterns are also the route's
subscription list. After the start returns, the peer delivers a positive-control
message with the concrete subject `b.example` through the subscription recorded
for `b.*`, then the target `a.example` through the subscription recorded for
`a.*`; each `MSG` names its own reply field. The driver then drains the retained
responder through the public route, flushes the same still-open client, and reads
the peer's log once, after both settled. The peer records each outbound
publication's subject and complete body bytes, so the relations bind the target
message's subject, sid, connection and reply to the parsed `a.*` `SUB` row, then
require the `a.*` handler's bytes on that reply field and no `b.*` bytes there
after the drain and flush, while the same detector finds the `b.*` handler's
bytes on the control's reply.

The `overlap` selector drives the same route with two registrations that both
match one arrival. The handlers are `a.*`, `a.>` and a nonmatching `b.*` control,
each with its own fixed response bytes, and all three patterns are the route's
subscription list. The peer delivers the same `a.example` message — the same
subject, reply field and payload — once on the `a.*` subscription and once on
the `a.>` subscription, then `b.example` on `b.*` with its own reply. After the
retained responder's drain and the same client's flush settled, the driver counts
the publications on the arrival's own reply by each handler's bytes: exactly one
for each matching handler and none from the control, while the same counter
finds exactly one `b.*` body on the control's reply.

The broker is the observation surface for the subject relation: its debug/trace
log names the parsed request `PUB` with its reply field on the caller's accepted
connection, and the parsed response `HPUB` with its subject, declared block size
and declared body size on the responder's accepted connection. The driver
requires the response subject to be the reply field parsed from that request,
with the block and body sizes the handler's `Answer.response` declares. The
caller's own request result is the payload and header observation: it must carry
exactly that answer's block and bytes.

Every relation is printed as one `SERVICE|<relation>|PASS|…` or
`SERVICE|<relation>|FAIL|…` line, followed by `SERVICE|result|…`. The process
exits `0` when every relation holds, `1` when a relation fails, and `2` when the
run could not reach its observations (a missing or unpinned broker, a temporary
directory or child-process failure).

No scenario reaches a network outside loopback, and no broker outlives the
invocation that created it.
-/

namespace NatsTransportLeanInTest.ContractService

open LeanIn

/-! ## Observation lines -/

/-- One relation of the scenario's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The relation's name. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

/-- Render one relation as an observation line. -/
private def Relation.render (relation : Relation) : String :=
  s!"SERVICE|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Report a setup failure: the run never reached its observations. -/
private def setupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"SERVICE|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-! ## The broker fixture

One process per scenario, a temporary configuration with an OS-chosen loopback
port, and the server's debug/trace log as the parsed-command record. The
configuration pins the host to `127.0.0.1`, so nothing outside loopback is
reachable. -/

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

/-- The server configuration: a loopback wildcard port, the trace log, and the
payload limit the greeting advertises when one is supplied. A limited broker is
how the publication-failure scenario obtains a refusal the client session
applies to the responder's response write. -/
private def brokerConfiguration (logFile : System.FilePath) (maxPayload : Option Nat := none) :
    String :=
  "host: \"127.0.0.1\"\nport: -1\n" ++
    (match maxPayload with
     | some limit => s!"max_payload: {limit}\n"
     | none => "") ++
    "debug: true\ntrace: true\nlog_file: \"" ++ logFile.toString ++ "\"\n"

/-- Wait for the server's ports file, then read the listener's port from it using
`marker`. -/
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

/-- Run `action` against a freshly started broker and stop the broker afterwards
however the action ends. `maxPayload` is the limit the greeting advertises;
`none` leaves the server's own default. -/
private def withBrokerConfig {α : Type} (maxPayload : Option Nat) (action : Broker → IO α) :
    IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (brokerConfiguration logFile maxPayload)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        IO.sleep 100
        match ← child.tryWait with
        | some _ => pure ()
        | none => do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          let _ ← child.wait
          pure ()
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

/-- Run `action` against a freshly started broker whose greeting carries the
server's own payload limit. -/
private def withBroker {α : Type} (action : Broker → IO α) : IO α :=
  withBrokerConfig none action

/-- Run `action` against a freshly started TLS-required loopback broker whose
certificate the run generated; the generated certificate is also the caller's
trust anchor. -/
private def withTlsBroker {α : Type} (action : Broker → System.FilePath → IO α) :
    IO α :=
  IO.FS.withTempDir fun directory => do
    let cert := directory / "server-cert.pem"
    let key := directory / "server-key.pem"
    let outcome ← IO.Process.output
      { cmd := "openssl",
        args := #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
                  "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
                  "-keyout", key.toString, "-out", cert.toString,
                  "-subj", "/CN=127.0.0.1",
                  "-addext", "subjectAltName=IP:127.0.0.1"],
        stdin := .null }
    if outcome.exitCode != 0 then
      throw (IO.userError s!"openssl could not create the TLS certificate: \
{outcome.stderr.trimAscii.toString}")
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    let configuration :=
      "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\nlog_file: \"" ++
        logFile.toString ++ "\"\n" ++
        "tls {\n  cert_file: \"" ++ cert.toString ++ "\"\n  key_file: \"" ++
        key.toString ++ "\"\n}\n"
    IO.FS.writeFile configPath configuration
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        IO.sleep 100
        match ← child.tryWait with
        | some _ => pure ()
        | none => do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          let _ ← child.wait
          pure ()
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory child "tls://127.0.0.1:" 500
      action { port, log, stop } cert
    finally
      stop

/-- Whether the broker binary is the pinned 2.15.3 build. A different or missing
binary is a setup/prerequisite failure, never a behavior red. -/
private def checkBrokerVersion : IO Bool := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"SERVICE|setup|nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}"
    return false
  let version := outcome.stdout.trimAscii.toString
  if version == pinnedBrokerVersion then return true
  IO.eprintln s!"SERVICE|setup|nats-server reports {version}; the scenario is pinned to \
{pinnedBrokerVersion}"
  return false

/-! ## The broker trace

One log line, bound to the accepted-connection id the server named it by. The
`cid` marker is the client-connection id; a row on another connection is not the
caller's connection and is never used as an observation of this scenario. -/

/-- One traced command, with the connection id the server named it by. -/
private structure TraceRow where
  /-- The accepted connection id. -/
  cid : Nat
  /-- The command text after the connection id, client tag removed. -/
  text : String

/-- Drop the quoted client tag a line carries after the connection id. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- One trace line's accepted-connection id and command text, from the `cid`
marker the server uses for client connections. -/
private def parseTraceRow (line : String) : Option TraceRow :=
  match line.splitOn " - cid:" with
  | _ :: rest :: _ =>
    match rest.splitOn " - " with
    | idText :: tail =>
      match idText.toNat? with
      | some cid => some { cid, text := dropClientTag (String.intercalate " - " tail) }
      | none => none
    | [] => none
  | _ => none

/-- The server's log lines, each bound to the connection id it names. -/
private def traceRows (log : String) : List TraceRow :=
  (log.splitOn "\n").filterMap parseTraceRow

/-- One parsed `PUB` or `HPUB`: where the server saw it published, its reply
field when it had one, the declared header-block size, and the declared body
size. A `PUB` declares no header block and its whole size is the body. -/
private structure Publication where
  /-- The accepted connection the server parsed the publish on. -/
  cid : Nat
  /-- The subject field. -/
  subject : String
  /-- The reply field, when the frame carried one. -/
  reply : Option String
  /-- The declared header-block size in bytes; `0` for a `PUB`. -/
  headerSize : Nat
  /-- The declared body size in bytes, excluding any header block. -/
  size : Nat

/-- The subject, optional reply, header size and body size fields of one
publish line. A `PUB` carries no header block; an `HPUB` declares its block and
a total that includes it, so its body is the declared total less the block. -/
private def publicationFields (headerBlock : Bool) (cid : Nat) (inner : String) :
    Option Publication :=
  match headerBlock, inner.splitOn " " with
  | false, [subject, sizeText] =>
    match sizeText.toNat? with
    | some size => some { cid, subject, reply := none, headerSize := 0, size }
    | none => none
  | false, [subject, reply, sizeText] =>
    match sizeText.toNat? with
    | some size => some { cid, subject, reply := some reply, headerSize := 0, size }
    | none => none
  | true, [subject, headerText, totalText] =>
    match headerText.toNat?, totalText.toNat? with
    | some headerSize, some total =>
      if total < headerSize then none
      else some { cid, subject, reply := none, headerSize, size := total - headerSize }
    | _, _ => none
  | true, [subject, reply, headerText, totalText] =>
    match headerText.toNat?, totalText.toNat? with
    | some headerSize, some total =>
      if total < headerSize then none
      else some { cid, subject, reply := some reply, headerSize, size := total - headerSize }
    | _, _ => none
  | _, _ => none

/-- The publish a trace line records, when the line is an inbound publish. -/
private def TraceRow.publication (row : TraceRow) : Option Publication :=
  match row.text.dropPrefix? "<<- [PUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some fields => publicationFields false row.cid fields.toString
    | none => none
  | none =>
    match row.text.dropPrefix? "<<- [HPUB " with
    | some inner =>
      match inner.dropSuffix? "]" with
      | some fields => publicationFields true row.cid fields.toString
      | none => none
    | none => none

/-- One parsed `SUB`: the accepted connection it arrived on, the subject it
names, and its queue group when the frame declares one. -/
private structure SubscribeRow where
  /-- The accepted connection the server parsed the subscribe on. -/
  cid : Nat
  /-- The subject field. -/
  subject : String
  /-- The queue-group field, when the frame declares one. -/
  queueGroup : Option String

/-- Split on spaces, dropping the empty fields a run of spaces would otherwise
contribute. -/
private def spaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- The subject, optional queue group, and sid fields of one subscribe line.
The sid is required by the frame but is not part of the observation. -/
private def subscribeFields (cid : Nat) (tokens : List String) : Option SubscribeRow :=
  match tokens with
  | [subject, _sid] => some { cid, subject, queueGroup := none }
  | [subject, queueGroup, _sid] => some { cid, subject, queueGroup := some queueGroup }
  | _ => none

/-- The subscription a trace line records, when the line is an inbound
subscribe. -/
private def TraceRow.subscription (row : TraceRow) : Option SubscribeRow :=
  match row.text.dropPrefix? "<<- [SUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some fields => subscribeFields row.cid (spaceTokens fields.toString)
    | none => none
  | none => none

/-- Poll the broker's log until `ready` holds, or return the last read when the
deadline passes. The bound is the subprocess bound and never becomes an
observation. -/
private partial def pollTraceUntil (broker : Broker) (deadline : Nat)
    (ready : List TraceRow → Bool) : IO (List TraceRow) := do
  let rows := traceRows (← broker.log)
  if ready rows then return rows
  if (← IO.monoMsNow) ≥ deadline then return rows
  IO.sleep 10
  pollTraceUntil broker deadline ready

/-- Poll until the trace holds both the request `PUB` and the response `HPUB`. -/
private def pollTrace (broker : Broker) (subject : String) (milliseconds : Nat) :
    IO (List TraceRow) := do
  let ready : List TraceRow → Bool := fun rows =>
    let publications : List Publication := rows.filterMap TraceRow.publication
    match publications.find? (fun (publication : Publication) =>
        publication.subject == subject && publication.reply.isSome) with
    | some request =>
      publications.any (fun (publication : Publication) =>
        publication.reply.isNone && publication.subject == request.reply.getD "")
    | none => false
  pollTraceUntil broker ((← IO.monoMsNow) + milliseconds) ready

/-! ## The service under test -/

/-- The exact subject key the responder serves. -/
private def serviceSubject : String := "transport.leanin.service.c1"

/-- The caller's request payload. -/
private def requestPayload : ByteArray := "transport-leanin service request".toUTF8

/-- The suffix the handler appends, so the answer is this request's own bytes
plus a marker rather than a constant. -/
private def answerSuffix : ByteArray := " | answered".toUTF8

/-- The answer this request must receive. -/
private def expectedAnswer : ByteArray := requestPayload ++ answerSuffix

/-- The caller's request deadline. Finite and well below the driver's own
observation bound, so a missing service reports a failed relation rather than
hanging the run. -/
private def requestTimeoutMs : Nat := 5000

/-- The response header block the handler's answer carries. Distinctive, so a
caller that received no block or another block could not match it. -/
private def answerHeaders : Nats.Headers.HeaderBlock :=
  { status := none,
    fields := [(Nats.Wire.viewOfString "X-Leanin-Service",
                Nats.Wire.viewOfString "answered")] }

/-- The handler's contract: it takes every payload, and its response is exactly
the answer's block with the payload plus `answerSuffix`. -/
private def answerContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request headers response =>
    headers = some answerHeaders ∧ response = request ++ answerSuffix

/-- The core handler whose `IO` callback the adapter runs. Each invocation is
counted, so the driver can show the compatibility callback itself answered; the
answer carries the block the contract names, so the service route must publish
the full `Response`. -/
private def handler (calls : Std.Mutex Nat) : Nats.Service.Handler where
  subject := serviceSubject
  contract := answerContract
  respond := fun payload _ _ => do
    calls.atomically do modify fun count => count + 1
    pure ⟨{ headers := some answerHeaders, bytes := payload ++ answerSuffix }, ⟨rfl, rfl⟩⟩

/-- The core service routing the exact key to that one handler. -/
private def service (calls : Std.Mutex Nat) : Nats.Service.Service where
  handlerFor := fun key => if key = serviceSubject then some (handler calls) else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = serviceSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-! ## The scenario body -/

/-- Reveal a client computation's typed failure as its `Except` value on the
driver's `IO.Error` channel. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ClientError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ClientError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Stop the runtime loop for cleanup. A stopped loop that reports a failure is
a setup failure with the scenario tag, never a cleanup detail to drop. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Run one scenario on a carrier loop the caller owns for the run, starting its
controlled peer once that loop exists and driving the body against that same
loop. The peer binds its listener on the loop that exists when it starts, so it
must be created here rather than before the loop; the body then runs on the
owning thread, which is what a pinned connect requires. The runtime is stopped
afterwards on every path. -/
private def runPeerOnOwnerLoop {Peer α : Type} {cap : Nat} (tag : String)
    (executor : Sched.Executor LeanIn.Task.Item cap) (start : IO Peer)
    (body : Peer → Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let outcome ← try
    Runtime.withCarrierLoop fun loop => do
      let peer ← start
      Runtime.runOn loop executor (body peer)
  finally
    stopRuntime tag
  pure outcome

/-- What the scenario observed through the public routes. -/
private structure Observation where
  /-- The public service `start` result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The public request's settlement, when the service started. -/
  request : Option Nats.RequestResult

/-- The scenario on the executor: start the responder and caller clients, start
the public service route for the exact key on the responder, issue one public
request on the caller immediately after `Service.start` with no wait, and close
both clients. The handler callback and the service run on the responder
connection; the request travels on the caller's own connection because echo is
disabled. -/
private def scenarioBody (port : UInt16) (calls : Std.Mutex Nat) :
    Task.EAsync IO.Error Observation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000 }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the caller client did not start: {error.message}")
    | .ok client => pure client
  let start ← match ← captureClient
      (Nats.Transport.LeanIn.Service.start responder (service calls) [serviceSubject]) with
    | .ok _responder => pure (.ok ())
    | .error error => pure (.error error)
  let request ←
    if start.isOk then
      match ← captureClient
          (Nats.Transport.LeanIn.Client.request caller serviceSubject requestPayload
            requestTimeoutMs) with
      | .ok result => pure (some result)
      | .error error =>
        throw (IO.userError s!"the request did not settle: {error.message}")
    else pure none
  match ← captureClient (Nats.Transport.LeanIn.Client.close caller) with
  | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
  | .ok () => pure ()
  match ← captureClient (Nats.Transport.LeanIn.Client.close responder) with
  | .error error =>
    throw (IO.userError s!"the responder client did not close: {error.message}")
  | .ok () => pure ()
  return { start, request }

/-- Run the scenario on a fresh executor and read the callback count afterwards.
The runtime loop is stopped on every path. -/
private def runScenario (port : UInt16) : IO (Except IO.Error Observation × Nat) := do
  let calls ← Std.Mutex.new (0 : Nat)
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (scenarioBody port calls)
    finally stopRuntime "SERVICE"
  let count ← calls.atomically do return (← get)
  return (outcome, count)

/-! ## Relations -/

/-- Render a request result for a detail line. -/
private def renderRequest : Option Nats.RequestResult → String
  | none => "no request was issued"
  | some (.ok msg) =>
    match String.fromUTF8? msg.payload.toByteArray with
    | some text => s!"the request answered {repr text} ({msg.payload.toByteArray.size} bytes)"
    | none => s!"the request answered {msg.payload.toByteArray.size} non-text bytes"
  | some (.error .timeout) => "the request timed out"
  | some (.error .noResponders) => "the request found no responders"
  | some (.error (.closed cause)) =>
    s!"the request was closed before an answer ({repr cause})"

/-- Render a service start result for a detail line. -/
private def renderStart : Except Nats.Transport.LeanIn.ClientError Unit → String
  | .ok () => "the public service start returned a responder"
  | .error error => s!"the public service start was refused: {error.message}"

/-- The relations the scenario states.

`request-answered` binds the caller's result payload to the answer this request's
own bytes must produce; `answer-headers` binds the caller's parsed block to the
`Answer`'s block; `io-bridge-answered` shows the core `IO` callback ran exactly
once; `reply-subject` binds the reply field the server parsed from the caller's
request `PUB` to the subject it parsed from the responder's response `HPUB` on
the responder's distinct accepted connection, with the answer's declared block
and body sizes. -/
private def relations (observation : Observation) (calls : Nat)
    (rows : List TraceRow) : List Relation :=
  let publications : List Publication := rows.filterMap TraceRow.publication
  let requestRow : Option Publication := publications.find? (fun (publication : Publication) =>
    publication.subject == serviceSubject && publication.reply.isSome)
  let bound : Option Publication := match requestRow with
    | some request =>
      publications.find? (fun (publication : Publication) =>
        publication.reply.isNone && publication.cid != request.cid &&
          some publication.subject == request.reply &&
            publication.headerSize == answerHeaders.encodedSize &&
              publication.size == expectedAnswer.size)
    | none => none
  let answered := match observation.request with
    | some (.ok msg) => msg.payload.toByteArray == expectedAnswer
    | _ => false
  let answeredHeaders := match observation.request with
    | some (.ok msg) => msg.headers == some answerHeaders
    | _ => false
  let receivedHeaders := match observation.request with
    | some (.ok msg) => repr msg.headers
    | _ => "no answer"
  let requestDetail := match requestRow with
    | some request =>
      match request.reply with
      | some reply =>
        s!"the server parsed the request PUB on {repr serviceSubject} with reply {repr reply} \
({request.size} bytes) on connection {request.cid}"
      | none => "the server parsed no reply field on the request PUB"
    | none => "the server's trace carries no request PUB on the service subject"
  let boundDetail := match bound with
    | some response =>
      s!"the server parsed the response HPUB subject {repr response.subject} on connection \
{response.cid} with a {response.headerSize}-byte block and {response.size}-byte body"
    | none => "the server's trace carries no response HPUB on the request's parsed reply field \
with the answer's declared block and body sizes on another connection"
  [ { name := "service-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "request-answered", holds := answered,
      detail := s!"{renderRequest observation.request}; the handler's answer for this request \
is {expectedAnswer.size} bytes" },
    { name := "answer-headers", holds := answeredHeaders,
      detail := s!"the caller parsed the answer's header block as {receivedHeaders}; \
the handler's block encodes to {answerHeaders.encodedSize} bytes" },
    { name := "io-bridge-answered", holds := calls == 1,
      detail := s!"the core IO callback ran {calls} time(s)" },
    { name := "reply-subject", holds := bound.isSome,
      detail := s!"{requestDetail}; {boundDetail}" } ]

/-! ## The `service` selector

The `service` selector runs the C1 request/reply scenario, the concurrency,
duplicate-key, refusal and rollback scenarios for C3–C6, and the HP1–HP4
handler-publish and refused-publication scenarios. Each scenario returns its
relations; the selector prints them in order and reports one result line. -/

/-- Run the C1 request/reply scenario against one real broker and read its
trace while the broker is still running. -/
private def runC1 (broker : Broker) : IO (List Relation) := do
  let (outcome, calls) ← runScenario broker.port
  match outcome with
  | .error error => throw (IO.userError s!"the scenario did not complete: {error}")
  | .ok observation =>
    let rows ← pollTrace broker serviceSubject 3000
    pure (relations observation calls rows)


/-! ## The compiled-machine selector

The machine actor is the same application shape as the service scenario: two
public clients, one responder serving the machine bundle for the exact subject,
and one caller request spawned so the driver can observe it while it is
unanswered. The machine's first suspension is a timer on a harness clock the
driver advances; its second is a pending operation whose cell the driver
resolves. The driver observes no answer at each held point, releases the
suspension, and then observes the typed answer.

The harness clock is the only source of the machine's timer, and the clock given
to the machine arms it on the harness clock's plain route — a deadline in the
harness list, never a carrier loop's wheel — so the timer stays pending until the
driver's `HarnessClock.advance` fires it. That clock also resolves the driver's
arm handle once the deadline is inserted, so the driver learns that the timer is
held from the machine's own event rather than by reading the harness clock's
pending count after a delay. The driver's own bounded waits use the live clock on
the carrier loop that serves the clients' loopback I/O, and that loop never holds
a harness deadline, so the two clocks cannot refuse each other's arm. The
request's payload and header block are the driver's observation of the answer,
and the broker's trace is the reply-subject observation, read once after the
caller's request has settled: the server traces a command before it routes it,
so the answer's arrival is the event that guarantees both traced lines. -/

/-- Lift a computation into the driver's `IO.Error` channel. -/
private def liftA {α : Type} (a : LeanIn.Task.Async α) : Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync a

/-- Lift an `IO` action into the driver's `IO.Error` channel. -/
private def liftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- A handle whose cell one side awaits and the other resolves. -/
private def newTask (α : Type) : IO (LeanIn.Task.Task α) := do
  let cell ← LeanIn.Task.Join.new (α := α)
  let token ← LeanIn.Task.Cancel.new
  pure ⟨cell, token⟩

/-- The caller's request deadline for the machine scenario. -/
private def machineRequestTimeoutMs : Nat := 15000

/-- The driver's bound on each observation. -/
private def machineBound : Std.Time.Millisecond.Offset := 15000

/-- Await `a` bounded by the live clock; `none` is the expired bound. -/
private def waitBounded {α : Type} (live : Runtime.Clock)
    (deadline : Std.Time.Millisecond.Offset) (a : LeanIn.Task.Async α) :
    Task.EAsync IO.Error (Option α) :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.Time.withTimeout live deadline a)

/-- What the machine scenario observed through the public routes. -/
private structure MachineObservation where
  /-- The public `Service.startMachine` result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The spawned request's settlement; `none` is the expired observation bound. -/
  request : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- Whether the machine's timer suspension was observed as held. -/
  timerArmed : Bool
  /-- Whether advancing the harness clock fired the machine's timer. -/
  timerFired : Bool
  /-- Whether the machine acknowledged its registered gate wait. -/
  gateAcknowledged : Bool
  /-- Whether the request was unanswered while the timer was held. -/
  unansweredTimer : Bool
  /-- Whether the request was unanswered while the pending operation was held. -/
  unansweredGate : Bool

/-- The machine scenario on the executor: start both clients and the machine
service, spawn the request, observe it unanswered at both controlled
suspensions, release them, and read the typed answer. -/
private def machineScenarioBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (hc : Runtime.HarnessClock) (controls : MachineHandler.Controls)
    (armed : LeanIn.Task.Task Unit) (port : UInt16) :
    Task.EAsync IO.Error MachineObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000 }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the caller client did not start: {error.message}")
    | .ok client => pure client
  let start ← match ← captureClient
      (Nats.Transport.LeanIn.Service.startMachine responder controls
        [MachineHandler.bundle] [MachineHandler.subject]) with
    | .ok _responder => pure (.ok ())
    | .error error => pure (.error error)
  let requestTask ←
    if start.isOk then
      let task ← liftA (LeanIn.Task.Async.spawn
          (captureClient (Nats.Transport.LeanIn.Client.request caller MachineHandler.subject
            MachineHandler.requestPayload machineRequestTimeoutMs)))
      pure (some task)
    else pure none
  let (timerArmed, unansweredTimer) ← match requestTask with
    | none => pure (false, false)
    | some task =>
      -- The machine resolves the arm handle only after its deadline is in the
      -- harness list, so the confirmation is the machine's own event and the
      -- request is sampled after it rather than after a guessed delay.
      match ← waitBounded live machineBound (LeanIn.Task.Async.await armed) with
      | some () =>
        let value ← liftIO (LeanIn.Task.Join.value? task.cell)
        pure (true, value.isNone)
      | none => pure (false, false)
  let timerFired ←
    if timerArmed then liftIO (Runtime.HarnessClock.advance hc) else pure false
  let gateAcknowledged ←
    if timerFired then
      match ← waitBounded live machineBound
          (LeanIn.Task.Async.await controls.gateReached) with
      | some () => pure true
      | none => pure false
    else pure false
  let unansweredGate ← match requestTask with
    | none => pure false
    | some task =>
      if gateAcknowledged then do
        -- The machine's continuation is registered on the still-unresolved
        -- gate, so it cannot answer; the request is sampled only after that
        -- registration is confirmed.
        let value ← liftIO (LeanIn.Task.Join.value? task.cell)
        pure value.isNone
      else pure false
  let _ ← liftIO (LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush executor) ())
  let requestResult ← match requestTask with
    | none => pure none
    | some task =>
      match ← waitBounded live machineBound (LeanIn.Task.Async.await task) with
      | some (.ok result) => pure (some result)
      | some (.error error) => throw (IO.userError s!"the machine request failed: {error}")
      | none => pure none
  match ← captureClient (Nats.Transport.LeanIn.Client.close caller) with
  | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
  | .ok () => pure ()
  match ← captureClient (Nats.Transport.LeanIn.Client.close responder) with
  | .error error =>
    throw (IO.userError s!"the responder client did not close: {error.message}")
  | .ok () => pure ()
  return { start
           request := requestResult
           timerArmed
           timerFired
           gateAcknowledged
           unansweredTimer
           unansweredGate }

/-- A millisecond offset as the harness clock's virtual instant: the harness
clock's reading is nanoseconds, so a millisecond deadline is scaled before it is
added to the current instant. -/
private def harnessOffsetNanos (delay : Std.Time.Millisecond.Offset) : Nat :=
  delay.toInt.toNat * 1000000

/-- The harness clock's plain, non-carrier route.

`HarnessClock.clock` arms a deadline on the calling thread's carrier loop when
that thread owns one, and fixes that loop's time base to the harness instant for
the rest of the run; the driver's live bounds would then have to share the same
loop. This clock arms the same harness clock on its other documented route
instead: the deadline stays in the harness list and only
`HarnessClock.advance` fires it. The timer is still the fixture's harness timer,
observed and released exactly as the held-timer relation states, while the
driver keeps its live clock and the clients keep the carrier loop's loopback
I/O.

`armed` is the handle the driver awaits to learn that the timer exists. The
machine's timer arms through `schedule`, and the handle is resolved on `push`
after `scheduleId` has returned, so the deadline is already in the harness list
when the signal reaches the driver; an advance can therefore never miss the arm.
The resolution is `resolveFirst`, whose first writer wins, so a later arm of the
same clock cannot rewrite the signal. -/
private def localHarnessClock (hc : Runtime.HarnessClock)
    (push : LeanIn.Task.Item → BaseIO Unit) (armed : LeanIn.Task.Task Unit) :
    Runtime.Clock :=
  { now := Runtime.HarnessClock.now hc
    sleep := fun delay => ⟨fun k ctx => do
      let fire : IO Unit := do ctx.resumeShared (LeanIn.Task.Item.ofDeferred ctx (k ()))
      let now0 ← Runtime.HarnessClock.now hc
      let _ ← Runtime.HarnessClock.scheduleId hc (now0 + harnessOffsetNanos delay) fire
      pure ()⟩
    schedule := fun delay cancel fire => do
      let now0 ← Runtime.HarnessClock.now hc
      let _ ← Runtime.HarnessClock.scheduleId hc (now0 + harnessOffsetNanos delay)
        (do if ← LeanIn.Task.Cancel.isSet cancel then pure () else fire)
      LeanIn.Task.Join.resolveFirst armed.cell push ()
    scheduleCancel := fun delay cancel fire onCancel => do
      let now0 ← Runtime.HarnessClock.now hc
      let id ← Runtime.HarnessClock.scheduleId hc (now0 + harnessOffsetNanos delay)
        (do if ← LeanIn.Task.Cancel.isSet cancel then onCancel else fire)
      pure (Runtime.HarnessClock.cancelTimer hc id)
    swept := false }

/-- Run the machine scenario on a fresh executor and harness clock.

The machine's timer runs on `localHarnessClock`, so it is a deadline in the
harness list and the driver's own advance is the only thing that fires it: a
queue-empty driver step never touches the harness clock. Its arm is reported
through the same clock by `armed`, a handle resolved on the executor's shared
route, so the driver awaits the machine's own event instead of reading the
harness clock's state after a delay. The driver's bounded observations stay on
the live clock, which the single-carrier runtime pumps on the same thread that
serves the clients' loopback I/O, so no carrier loop ever holds a harness
deadline and a live one at once. -/
private def runMachineScenario (port : UInt16) : IO (Except IO.Error MachineObservation) := do
  let hc ← Runtime.HarnessClock.new
  let gate ← newTask Unit
  let gateReached ← newTask Unit
  let armed ← newTask Unit
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let controls : MachineHandler.Controls :=
    { clock := localHarnessClock hc (Runtime.sharedPush executor) armed
      gate := gate
      gateReached := gateReached }
  let outcome ← try
      Runtime.run executor (machineScenarioBody executor live hc controls armed port)
    finally stopRuntime "SERVICE"
  return outcome

/-- Render the machine scenario's request result for a detail line. -/
private def renderMachineRequest :
    Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult) → String
  | none => "no request settled within the observation bound"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request failed: {error.message}"

/-- The relations the machine scenario states. -/
private def machineRelations (observation : MachineObservation) (rows : List TraceRow) :
    List Relation :=
  let publications : List Publication := rows.filterMap TraceRow.publication
  let requestRow : Option Publication := publications.find? (fun (publication : Publication) =>
    publication.subject == MachineHandler.subject && publication.reply.isSome)
  let bound : Option Publication := match requestRow with
    | some request =>
      publications.find? (fun (publication : Publication) =>
        publication.reply.isNone && publication.cid != request.cid &&
          some publication.subject == request.reply &&
            publication.headerSize == MachineHandler.answerHeaders.encodedSize &&
              publication.size == MachineHandler.expectedAnswer.size)
    | none => none
  let answered := match observation.request with
    | some (.ok (.ok msg)) => msg.payload.toByteArray == MachineHandler.expectedAnswer
    | _ => false
  let answeredHeaders := match observation.request with
    | some (.ok (.ok msg)) => msg.headers == some MachineHandler.answerHeaders
    | _ => false
  let receivedHeaders := match observation.request with
    | some (.ok (.ok msg)) => repr msg.headers
    | _ => "no answer"
  [ { name := "machine-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "timer-held", holds := observation.timerArmed && observation.unansweredTimer,
      detail := s!"the machine's timer suspension was armed = {observation.timerArmed}; \
the public request was unanswered while it was held = {observation.unansweredTimer}" },
    { name := "gate-held",
      holds := observation.timerFired && observation.gateAcknowledged &&
        observation.unansweredGate,
      detail := s!"advancing the harness clock fired the machine's timer = \
{observation.timerFired}; the machine acknowledged its registered gate wait = \
{observation.gateAcknowledged}; the public request was unanswered while the pending \
operation was held = {observation.unansweredGate}" },
    { name := "machine-answered", holds := answered,
      detail := s!"{renderMachineRequest observation.request}; the machine's answer for this \
request is {MachineHandler.expectedAnswer.size} bytes" },
    { name := "answer-headers", holds := answeredHeaders,
      detail := s!"the caller parsed the answer's header block as {receivedHeaders}; \
the machine's block encodes to {MachineHandler.answerHeaders.encodedSize} bytes" },
    { name := "reply-subject", holds := bound.isSome,
      detail := match requestRow, bound with
        | some request, some response =>
          s!"the server parsed the request PUB on {repr MachineHandler.subject} on connection \
{request.cid} and the response HPUB subject {repr response.subject} on connection \
{response.cid} with a {response.headerSize}-byte block and {response.size}-byte body"
        | _, _ =>
          "the server's trace does not hold the request PUB and the response HPUB on that \
request's parsed reply field with the answer's declared sizes" } ]

/-- The machine selector's trace observation: one read of the broker's log,
taken after the caller's request has settled.

The server traces a parsed command before it routes it, and its file logger
writes the line straight through to the file, so the request `PUB` and the
response `HPUB` are both in the log once the caller holds the answer: the answer
could not have travelled to it otherwise. The peer's own settlement is
therefore the readiness event, and this read waits on nothing — no sleep, no
re-check, no deadline of its own. A scenario that never received the answer is
still read once, so the relation reports the trace it actually has.

This ordering covers the inbound traces the `reply-subject` relation parses.
An outbound trace is written after its message is queued for the socket, so the
caller's receipt does not imply its row, and a relation that needed one would
need a different event. -/
private def machineTrace (broker : Broker) : IO (List TraceRow) := do
  return traceRows (← broker.log)

/-! ## The capability-routing scenario

A handler's own `awaitOp` continuation is delivered through an
application-supplied `Service.Capability.push` carried in the machine's `Env`,
not through the service shell's shared push. Each service/client pair runs on
one dedicated OS thread with one single-worker `Sched.Executor` and one
persistent `Runtime.withCarrierLoop`, so the carrier's own thread is the only
thread that drives its executor. The capability is that executor's own pinned
route for worker `0`, instrumented with a per-carrier delivery counter that the
handler observes when its continuation resumes.

The driver starts both carriers and the caller, has the caller issue one public
request per carrier concurrently, releases each gate only after the handler
registers its awaited continuation, and then requires the capability delivery,
the observed count, and the service-visible answer. Each carrier starts through
`startMachineQueueGroup` with the same explicit group, and the driver reads the
broker's recorded trace to bind each service subject's `SUB` to that group and
to that row's connection id. No OS thread id is read and no relation depends on
which worker the scheduler selects.

Each carrier also retains its own `Responder`. Once both handlers are held on
their gates, the driver signals each carrier to start that responder's `drain`
on the carrier's own loop and executor, before either gate is released. The
carrier reports the drain handle as started and then waits for the same drain on
that loop, so the handler continuation, its publication and the drain's waits
are serviced by the carrier itself. The driver requires each drain to be pending
while its own handler is still held, releases each gate through that carrier's
capability, and waits for the drain to return. Only then does each carrier close
its own client, and it reports that close outcome to the driver. -/

/-- The exact subject carrier A's machine answers. -/
private def capabilitySubjectA : String := "transport.leanin.service.capability.a"

/-- The exact subject carrier B's machine answers. -/
private def capabilitySubjectB : String := "transport.leanin.service.capability.b"

/-- The one explicit queue group both carriers' service subscriptions name. -/
private def capabilityQueueGroup : String := "transport-leanin-capability"

/-- Carrier A's request payload. -/
private def capabilityRequestA : ByteArray := "transport-leanin capability request A".toUTF8

/-- Carrier B's request payload. -/
private def capabilityRequestB : ByteArray := "transport-leanin capability request B".toUTF8

/-- The suffix each handler appends, so each answer is its request's own bytes. -/
private def capabilityAnswerSuffix : ByteArray := " | capability".toUTF8

/-- The answer carrier A's request must receive. -/
private def capabilityExpectedA : ByteArray := capabilityRequestA ++ capabilityAnswerSuffix

/-- The answer carrier B's request must receive. -/
private def capabilityExpectedB : ByteArray := capabilityRequestB ++ capabilityAnswerSuffix

/-- The caller's request deadline, below the driver's scenario bound. -/
private def capabilityRequestTimeoutMs : Nat := 10000

/-- The driver's one bound on the scenario, measured from its start. -/
private def capabilityBoundMs : Nat := 15000

/-- Each machine's contract: it takes every payload, and its response is that
request's own bytes plus the shared suffix. -/
private def capabilityContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ capabilityAnswerSuffix

/-- A core handler for this scenario. Its `respond` is not used on the machine
route. -/
private def capabilityCore (subject : String) : Nats.Service.Handler where
  subject := subject
  contract := capabilityContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ capabilityAnswerSuffix }, rfl⟩

/-- What one carrier's machine may use and report. `capability` is the
application-supplied push the handler's awaits use. `gate` is the pending
operation the driver releases through that same capability, and `awaiting` is
resolved after the handler registers its continuation on the still-unresolved
gate cell. `deliveries` counts the capability's own pushes, and `resumedAt` is
the count the handler's continuation observed when it resumed. `entries` counts
the entries the machine took. `drainStart` is the driver's signal to begin this
carrier's responder drain; `drainStarted` is resolved with the drain handle once
it is launched on that carrier's loop, `drainSettled` with the drain's result
once it returns, and `closed` with the client-close outcome after that. -/
private structure CapabilityControls where
  /-- The application-supplied push the handler's awaits use. -/
  capability : Nats.Transport.LeanIn.Service.Capability
  /-- The gate the driver releases through the capability. -/
  gate : LeanIn.Task.Task Unit
  /-- The driver's signal to start this carrier's responder drain. -/
  drainStart : LeanIn.Task.Task Unit
  /-- Resolved once the handler's continuation is registered on the gate. -/
  awaiting : IO.Promise Unit
  /-- Resolved once the handler's continuation resumed. -/
  resumed : IO.Promise Unit
  /-- The capability's own push count. -/
  deliveries : Std.Mutex Nat
  /-- The push count the handler observed when its continuation resumed. -/
  resumedAt : Std.Mutex Nat
  /-- The handler entries the machine took. -/
  entries : Std.Mutex Nat
  /-- The drain handle once launched, or the failure that stopped the launch. -/
  drainStarted :
    IO.Promise (Except String (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ClientError Unit)))
  /-- The drain's settlement once it returned. -/
  drainSettled : IO.Promise (Except String Unit)
  /-- The client-close outcome after the drain returned. -/
  closed : IO.Promise (Except String Unit)

/-- Add one to a `Nat` the scenario's threads share. -/
private def capabilityIncrement (mutex : Std.Mutex Nat) : IO Unit :=
  mutex.atomically do modify (fun count => count + 1)

/-- Read a `Nat` the scenario's threads share. -/
private def capabilityCountOf (mutex : Std.Mutex Nat) : IO Nat :=
  mutex.atomically do return (← get)

/-- Record a `Nat` the scenario's threads share. -/
private def capabilitySet (mutex : Std.Mutex Nat) (value : Nat) : IO Unit :=
  mutex.atomically do set value

/-- The test-defined `runOn` operation: register the handler's continuation on
the driver's gate cell, with the context the awaited operation was given. Every
route on that context is the application capability, so the driver's release
delivers this continuation through the capability rather than through the
shell's shared push. The awaiting signal follows the registration in the same
step, so the driver cannot release the gate before the registration exists. -/
private def capabilityRunOn (controls : CapabilityControls) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Join.onReady controls.gate.cell ctx k
    IO.Promise.resolve () controls.awaiting⟩

/-- The compiled machine both carriers run: take the entry, await the
test-defined `runOn` operation through the application capability, record the
capability's delivery count observed at the resume, and answer with this
request's own bytes. The shell's `push` parameter is received and is not the
route any of the handler's awaits uses. -/
async def capabilityMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (controls : CapabilityControls) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : capabilityContract.accepts payload = true) :
    Nats.Service.Answer capabilityContract payload := do
  let _entry : Unit := await (LeanIn.Async.awaitOp controls.capability.push
    (LeanIn.Task.Async.ofIO (capabilityIncrement controls.entries)))
  let _awaited : Unit := await (LeanIn.Async.awaitOp controls.capability.push
    (capabilityRunOn controls))
  let _resumed : Unit := await (LeanIn.Async.awaitOp controls.capability.push
    (LeanIn.Task.Async.ofIO (do
      let count ← capabilityCountOf controls.deliveries
      capabilitySet controls.resumedAt count
      IO.Promise.resolve () controls.resumed)))
  return ⟨{ headers := none, bytes := payload ++ capabilityAnswerSuffix }, rfl⟩

/-- One carrier's bundle: the capability machine bound to its own core handler. -/
private def capabilityBundleFor (subject : String) :
    Nats.Transport.LeanIn.Service.MachineHandler CapabilityControls :=
  { handler := capabilityCore subject, run := capabilityMachine.run }

/-- Poll a promise's result task to an absolute monotone deadline in
milliseconds. `none` is the deadline winning; the run uses this only as a
bound, never to decide that an event happened. -/
private partial def pollPromise {α : Type} (waiting : _root_.Task (Option α))
    (deadline : Nat) : IO (Option α) := do
  if ← IO.hasFinished waiting then
    IO.wait waiting
  else if (← IO.monoMsNow) ≥ deadline then
    pure none
  else
    IO.sleep 5
    pollPromise waiting deadline

/-- Wait for a promise's resolution bounded by an absolute monotone deadline in
milliseconds. -/
private def awaitPromiseBefore {α : Type} (deadline : Nat)
    (promise : IO.Promise α) : IO (Option α) :=
  pollPromise (IO.Promise.result? promise) deadline

/-- Run one carrier computation, turning a route failure into a setup exception
with this step's tag. -/
private def capabilityRunStep {α : Type} (tag : String) (step : IO (Except IO.Error α)) :
    IO α := do
  match ← step with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error}")

/-- One carrier's dedicated executor, controls, and instrumented capability. The
capability is the foreign pinned verb for worker `0` of that executor: its item
is placed on the worker's own pinned lane, sets that worker's readiness, and
wakes a parked carrier. The executor has one worker, and only this carrier's
thread drives it. -/
private def capabilityControls (executor : Runtime.Executor 1024) :
    IO CapabilityControls := do
  let gate ← newTask Unit
  let drainStart ← newTask Unit
  let awaiting ← IO.Promise.new (α := Unit)
  let resumed ← IO.Promise.new (α := Unit)
  let deliveries ← Std.Mutex.new (0 : Nat)
  let resumedAt ← Std.Mutex.new (0 : Nat)
  let entries ← Std.Mutex.new (0 : Nat)
  let drainStarted ← IO.Promise.new
    (α := Except String
      (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ClientError Unit)))
  let drainSettled ← IO.Promise.new (α := Except String Unit)
  let closed ← IO.Promise.new (α := Except String Unit)
  let push : LeanIn.Task.Item → BaseIO Unit := fun item => do
    (deliveries.atomically do modify (fun count => count + 1))
    Sched.Executor.pushPinnedRaw executor 0 (LeanIn.Task.Item.sendable item).val
  pure { capability := { push := push }
         gate := gate
         drainStart := drainStart
         awaiting := awaiting
         resumed := resumed
         deliveries := deliveries
         resumedAt := resumedAt
         entries := entries
         drainStarted := drainStarted
         drainSettled := drainSettled
         closed := closed }

/-- The two service subjects' recorded `SUB` rows, each bound to the connection
the server parsed it on. -/
private structure TopologyObservation where
  /-- Every recorded subscription on carrier A's subject. -/
  a : List SubscribeRow
  /-- Every recorded subscription on carrier B's subject. -/
  b : List SubscribeRow

/-- What one carrier's scenario observed. -/
private structure CapabilityObservation where
  /-- The carrier's name. -/
  tag : String
  /-- The answer this carrier's request must receive. -/
  expected : ByteArray
  /-- Whether the handler registered its awaited continuation within the bound. -/
  awaiting : Bool
  /-- Whether the handler's continuation resumed within the bound. -/
  resumed : Bool
  /-- The handler entries the machine took. -/
  entries : Nat
  /-- The capability's own pushes. -/
  deliveries : Nat
  /-- The delivery count the handler observed at its resume. -/
  resumedAt : Nat
  /-- The workers in this carrier's dedicated executor. -/
  workerCount : Nat
  /-- Whether this carrier reported that it launched its own responder's drain. -/
  drainLaunched : Bool
  /-- Whether its accepted handler's gate was still unresolved at the drain
  observation. -/
  handlerHeld : Bool
  /-- Whether that same drain task was still pending at that observation. -/
  drainPendingWhileHeld : Bool
  /-- The drain's settlement, `none` if the carrier never reported one. -/
  drainResult : Option (Except String Unit)
  /-- The client-close outcome after the drain returned, `none` if unreported. -/
  closed : Option (Except String Unit)
  /-- The carrier's request settlement. -/
  answer : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)

/-- Render a carrier's request settlement for a detail line. -/
private def renderCapabilityAnswer :
    Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult) → String
  | none => "no request settled within the scenario bound"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request failed: {error.message}"

/-- Render a drain's settlement for a detail line. -/
private def renderDrainResult (result : Option (Except String Unit)) : String :=
  match result with
  | none => "the drain never returned within the scenario bound"
  | some (.ok ()) => "the drain returned without error"
  | some (.error message) => s!"the drain failed: {message}"

/-- Render a carrier's client-close outcome for a detail line. -/
private def renderCarrierClose (result : Option (Except String Unit)) : String :=
  match result with
  | none => "the carrier reported no client close"
  | some (.ok ()) => "the carrier closed its own client after its drain returned"
  | some (.error message) => s!"the client close failed: {message}"

/-- Whether each service subject has exactly one recorded subscription naming
the explicit group, and those two arrived on distinct connections. -/
private def topologyHolds (topology : TopologyObservation) : Bool :=
  match topology.a, topology.b with
  | [rowA], [rowB] =>
    rowA.subject == capabilitySubjectA &&
      rowA.queueGroup == some capabilityQueueGroup &&
        rowB.subject == capabilitySubjectB &&
          rowB.queueGroup == some capabilityQueueGroup &&
            rowA.cid != rowB.cid
  | _, _ => false

/-- Render one recorded subscription for a detail line. -/
private def renderSubscribe (row : SubscribeRow) : String :=
  let group := match row.queueGroup with
    | some name => repr name
    | none => "none"
  s!"SUB {repr row.subject} with queue group {group} on connection {row.cid}"

/-- Render a subject's recorded subscriptions for a detail line. -/
private def renderSubscribes (rows : List SubscribeRow) : String :=
  match rows with
  | [] => "no recorded subscription"
  | _ => String.intercalate "; " (rows.map renderSubscribe)

/-- The relations the capability scenario states. -/
private def capabilityRelations (a b : CapabilityObservation)
    (topology : TopologyObservation) (callerFailure : Option String) : List Relation :=
  let answered (o : CapabilityObservation) : Bool :=
    match o.answer with
    | some (.ok (.ok message)) => message.payload.toByteArray == o.expected
    | _ => false
  let routed (o : CapabilityObservation) : Bool :=
    o.awaiting && o.resumed && o.entries == 1 && o.workerCount == 1 &&
      o.deliveries != 0 && o.resumedAt != 0
  let routeDetail (o : CapabilityObservation) : String :=
    s!"carrier {o.tag}: handler entries = {o.entries}, awaited continuation registered = \
{o.awaiting}, resumed = {o.resumed}, capability pushes = {o.deliveries}, the continuation observed \
{o.resumedAt} at resume, executor workers = {o.workerCount}"
  let answerDetail :=
    match callerFailure with
    | some message => s!"the caller carrier failed: {message}"
    | none => s!"carrier A: {renderCapabilityAnswer a.answer}; carrier B: \
{renderCapabilityAnswer b.answer}"
  let drainHeld (o : CapabilityObservation) : Bool :=
    o.awaiting && o.drainLaunched && o.handlerHeld && o.drainPendingWhileHeld
  let drainHeldDetail (o : CapabilityObservation) : String :=
    s!"carrier {o.tag}: its drain was launched on its own responder = {o.drainLaunched}; its \
accepted handler had registered on the gate = {o.awaiting} and that gate cell was still unresolved \
= {o.handlerHeld}; the same drain task was still pending = {o.drainPendingWhileHeld}"
  let drainSettled (o : CapabilityObservation) : Bool :=
    match o.drainResult with
    | some (.ok ()) => true
    | _ => false
  let closeAfterDrain (o : CapabilityObservation) : Bool :=
    o.drainLaunched && drainSettled o &&
      match o.closed with
      | some (.ok ()) => true
      | _ => false
  [ { name := "capability-continuation", holds := routed a && routed b,
      detail := s!"{routeDetail a}; {routeDetail b}. Each capability targets worker 0 of that \
carrier's own executor, the executor's only worker, which only that carrier's dedicated loop drives" },
    { name := "capability-answered", holds := answered a && answered b,
      detail := answerDetail },
    { name := "capability-topology", holds := topologyHolds topology,
      detail := s!"carrier A: {renderSubscribes topology.a}; carrier B: \
{renderSubscribes topology.b}; each subject has one subscription naming the one explicit group \
{repr capabilityQueueGroup}, and the two subscriptions arrived on distinct connections" },
    { name := "capability-drain-pending", holds := drainHeld a && drainHeld b,
      detail := s!"{drainHeldDetail a}; {drainHeldDetail b}. Each drain was observed before either \
carrier's gate cell was released" },
    { name := "capability-drain-settled", holds := drainSettled a && drainSettled b,
      detail := s!"carrier A: {renderDrainResult a.drainResult}; carrier B: \
{renderDrainResult b.drainResult}" },
    { name := "capability-drain-close", holds := closeAfterDrain a && closeAfterDrain b,
      detail := s!"carrier A: {renderCarrierClose a.closed}; carrier B: \
{renderCarrierClose b.closed}; each carrier closed its own client only after its own drain returned" } ]

/-- Issue every request concurrently on the caller and await them in the given
order, so one held handler cannot keep the other request from being delivered. -/
private def capabilityRequests (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error
      (List (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)) := do
  let handles ← [(capabilitySubjectA, capabilityRequestA),
                 (capabilitySubjectB, capabilityRequestB)].mapM fun request => do
    let handle ← liftA (LeanIn.Task.Async.spawn
      (Nats.Transport.LeanIn.Client.request client request.1 request.2
        capabilityRequestTimeoutMs))
    pure handle
  handles.mapM fun handle => liftA (LeanIn.Task.Async.await handle)

/-- Run the caller carrier: start one public client inside the caller's own
persistent loop, issue every request concurrently, await all of them, close the
client, and report the settlements. -/
private def capabilityCallerRun (port : UInt16) (executor : Runtime.Executor 1024)
    (started : IO.Promise Unit)
    (done : IO.Promise
      (Except String
        (List (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)))) : IO Unit := do
  let outcome ← try
      let answers ← Runtime.withCarrierLoop fun lp => do
        let config : Nats.Transport.LeanIn.Config :=
          { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
            inboxId := "capability-caller" }
        let client ← capabilityRunStep "the caller" (Runtime.runOn lp executor
          (captureClient (Nats.Transport.LeanIn.Client.start config)))
        let client ← match client with
          | .ok client => pure client
          | .error error =>
            throw (IO.userError s!"the caller client did not start: {error.message}")
        IO.Promise.resolve () started
        let answers ← capabilityRunStep "the caller"
          (Runtime.runOn lp executor (capabilityRequests client))
        match ← capabilityRunStep "the caller" (Runtime.runOn lp executor
            (captureClient (Nats.Transport.LeanIn.Client.close client))) with
        | .ok () => pure answers
        | .error error =>
          throw (IO.userError s!"the caller client did not close: {error.message}")
      -- The `try`'s result type is not known here, so the constructor is named
      -- rather than a `.ok` whose expected type cannot be inferred yet.
      pure (Except.ok answers)
    catch error => pure (Except.error s!"the caller carrier failed: {error}")
  match outcome with
  | .ok answers => IO.Promise.resolve (.ok answers) done
  | .error message => IO.Promise.resolve (.error message) done

/-- Run one carrier: start its public client and machine service inside the
carrier's own persistent loop, wait for the driver's drain signal, run that
same responder's `drain` on the same loop and executor, report the drain and its
settlement, and close the client only after the drain returned. -/
private def capabilityCarrierRun (tag : String) (port : UInt16) (subject : String)
    (bundle : Nats.Transport.LeanIn.Service.MachineHandler CapabilityControls)
    (executor : Runtime.Executor 1024) (controls : CapabilityControls)
    (ready : IO.Promise (Except String Unit)) : IO Unit := do
  Runtime.withCarrierLoop fun lp => do
    let config : Nats.Transport.LeanIn.Config :=
      { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
        inboxId := s!"capability-{tag}" }
    let started ← try
        let client ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (Nats.Transport.LeanIn.Client.start config)))
        let client ← match client with
          | .ok client => pure client
          | .error error =>
            throw (IO.userError s!"the responder client did not start: {error.message}")
        let start ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (Nats.Transport.LeanIn.Service.startMachineQueueGroup client controls
            [bundle] [subject] capabilityQueueGroup)))
        -- The `try`'s result type is not known here, so the constructor is named
        -- rather than a `.ok` whose expected type cannot be inferred yet.
        pure (Except.ok (client, start))
      catch error => pure (Except.error s!"{tag}: {error}")
    match started with
    | .error message =>
      IO.Promise.resolve (.error message) ready
      IO.Promise.resolve (.error message) controls.drainStarted
      IO.Promise.resolve (.error message) controls.drainSettled
      IO.Promise.resolve (.error message) controls.closed
    | .ok (client, start) =>
      IO.Promise.resolve
        (match start with
         | .ok _ => .ok ()
         | .error error => .error error.message) ready
      match start with
      | .error error =>
        IO.Promise.resolve (.error error.message) controls.drainStarted
        IO.Promise.resolve (.error error.message) controls.drainSettled
      | .ok responder =>
        -- Keep driving this carrier's loop until the driver starts the drain,
        -- so the service's serving loop, its handler step and its publication
        -- all run on this carrier.
        Runtime.runOn lp executor (LeanIn.Task.Async.await controls.drainStart)
        let drain ← Runtime.runOn lp executor
          (LeanIn.Task.Async.spawn
            (Nats.Transport.LeanIn.Service.Responder.drain responder))
        IO.Promise.resolve (.ok drain) controls.drainStarted
        -- Wait for that same drain on this carrier's loop: the handler's
        -- continuation, its publication and the drain's own waits are all
        -- serviced by this carrier while it waits.
        match ← Runtime.runOn lp executor (LeanIn.Task.Async.await drain) with
        | .ok () => IO.Promise.resolve (.ok ()) controls.drainSettled
        | .error error =>
          IO.Promise.resolve (.error s!"the drain stopped with {error.message}")
            controls.drainSettled
      match ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (Nats.Transport.LeanIn.Client.close client))) with
      | .ok () => IO.Promise.resolve (.ok ()) controls.closed
      | .error error =>
        IO.Promise.resolve (.error s!"the client did not close: {error.message}") controls.closed

/-- Run the capability scenario against one real broker: two dedicated carrier
threads each host one public responder client started through the group-aware
machine route with one explicit group, one machine service, one single-worker
executor and one persistent loop; a third dedicated thread hosts the caller. The
driver waits for both handlers to register their awaited continuation, starts
each carrier's own responder drain before either gate is released, observes each
drain still pending while its handler is held, releases each gate through that
carrier's capability, reads the broker's recorded subscription trace, waits for
each drain to return, and joins the carriers, which close their own clients only
after their drains returned. -/
private def capabilityScenario (broker : Broker) : IO (List Relation) := do
  let executorA ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let executorB ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let callerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let controlsA ← capabilityControls executorA
  let controlsB ← capabilityControls executorB
  let readyA ← IO.Promise.new (α := Except String Unit)
  let readyB ← IO.Promise.new (α := Except String Unit)
  let carrierA ← IO.asTask
    (capabilityCarrierRun "A" broker.port capabilitySubjectA
      (capabilityBundleFor capabilitySubjectA) executorA controlsA readyA)
    _root_.Task.Priority.dedicated
  let carrierB ← IO.asTask
    (capabilityCarrierRun "B" broker.port capabilitySubjectB
      (capabilityBundleFor capabilitySubjectB) executorB controlsB readyB)
    _root_.Task.Priority.dedicated
  let deadline := (← IO.monoMsNow) + capabilityBoundMs
  let _startA ← awaitPromiseBefore deadline readyA
  let _startB ← awaitPromiseBefore deadline readyB
  let callerStarted ← IO.Promise.new (α := Unit)
  let callerDone ← IO.Promise.new
    (α := Except String
      (List (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)))
  let callerTask ← IO.asTask
    (capabilityCallerRun broker.port callerExecutor callerStarted callerDone)
    _root_.Task.Priority.dedicated
  let _callerStarted ← awaitPromiseBefore deadline callerStarted
  let awaitingA ← awaitPromiseBefore deadline controlsA.awaiting
  let awaitingB ← awaitPromiseBefore deadline controlsB.awaiting
  -- Start each carrier's own drain before either held handler is released, and
  -- learn each drain's handle from the carrier that launched it.
  LeanIn.Task.Join.resolve controlsA.drainStart.cell (Runtime.sharedPush executorA) ()
  LeanIn.Task.Join.resolve controlsB.drainStart.cell (Runtime.sharedPush executorB) ()
  let drainStartedA ← awaitPromiseBefore deadline controlsA.drainStarted
  let drainStartedB ← awaitPromiseBefore deadline controlsB.drainStarted
  let drainHandle
      (reported : Option (Except String
        (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ClientError Unit)))) :
      Option (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ClientError Unit)) :=
    match reported with
    | some (.ok handle) => some handle
    | _ => none
  let drainLaunchedA := (drainHandle drainStartedA).isSome
  let drainLaunchedB := (drainHandle drainStartedB).isSome
  -- Neither gate is released yet: an unresolved gate cell is a handler still
  -- held on its own accepted entry.
  let heldGateA ← LeanIn.Task.Join.value? controlsA.gate.cell
  let heldGateB ← LeanIn.Task.Join.value? controlsB.gate.cell
  let drainPending
      (reported : Option (Except String
        (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ClientError Unit)))) :
      IO Bool := do
    match drainHandle reported with
    | some handle =>
      let value ← LeanIn.Task.Join.value? handle.cell
      pure value.isNone
    | none => pure false
  let drainPendingA ← drainPending drainStartedA
  let drainPendingB ← drainPending drainStartedB
  -- Release each gate through that carrier's own capability. The capability
  -- targets worker 0 of the carrier's single-worker executor, which only that
  -- carrier's thread drives; a capability that misses it leaves the handler
  -- suspended and the relation reports that rather than a thread-id guess.
  LeanIn.Task.Join.resolve controlsA.gate.cell controlsA.capability.push ()
  LeanIn.Task.Join.resolve controlsB.gate.cell controlsB.capability.push ()
  let resumedA ← awaitPromiseBefore deadline controlsA.resumed
  let resumedB ← awaitPromiseBefore deadline controlsB.resumed
  let callerOutcome ← awaitPromiseBefore deadline callerDone
  -- The group route's subscription shape, read from the server's own trace. Each
  -- row is recorded when a carrier subscribes, so a later client close does not
  -- remove it. Readiness is only the bound; the relation below is what asserts
  -- the rows.
  let subscribed : List TraceRow → Bool := fun rows =>
    let subscriptions := rows.filterMap TraceRow.subscription
    let onSubject (subject : String) : Bool :=
      subscriptions.any (fun row => row.subject == subject && row.queueGroup.isSome)
    onSubject capabilitySubjectA && onSubject capabilitySubjectB
  let rows ← pollTraceUntil broker ((← IO.monoMsNow) + 3000) subscribed
  let subscriptions := rows.filterMap TraceRow.subscription
  let topology : TopologyObservation :=
    { a := subscriptions.filter (fun row => row.subject == capabilitySubjectA)
      b := subscriptions.filter (fun row => row.subject == capabilitySubjectB) }
  -- Wait for each carrier's own drain to return before joining that carrier;
  -- the carrier closes its client only after its drain returned.
  let settledA ← awaitPromiseBefore deadline controlsA.drainSettled
  let settledB ← awaitPromiseBefore deadline controlsB.drainSettled
  match ← IO.wait carrierA with
  | .error error => throw (IO.userError s!"the A capability carrier failed: {error}")
  | .ok () => pure ()
  match ← IO.wait carrierB with
  | .error error => throw (IO.userError s!"the B capability carrier failed: {error}")
  | .ok () => pure ()
  match ← IO.wait callerTask with
  | .error error => throw (IO.userError s!"the capability caller carrier failed: {error}")
  | .ok () => pure ()
  let closeA ← awaitPromiseBefore deadline controlsA.closed
  let closeB ← awaitPromiseBefore deadline controlsB.closed
  let entriesA ← capabilityCountOf controlsA.entries
  let entriesB ← capabilityCountOf controlsB.entries
  let deliveriesA ← capabilityCountOf controlsA.deliveries
  let deliveriesB ← capabilityCountOf controlsB.deliveries
  let resumedAtA ← capabilityCountOf controlsA.resumedAt
  let resumedAtB ← capabilityCountOf controlsB.resumedAt
  let answers := match callerOutcome with
    | some (.ok answers) => answers
    | _ => []
  let callerFailure : Option String :=
    match callerOutcome with
    | some (.error message) => some message
    | _ => none
  let observationA : CapabilityObservation :=
    { tag := "A"
      expected := capabilityExpectedA
      awaiting := awaitingA.isSome
      resumed := resumedA.isSome
      entries := entriesA
      deliveries := deliveriesA
      resumedAt := resumedAtA
      workerCount := executorA.workerCount
      drainLaunched := drainLaunchedA
      handlerHeld := heldGateA.isNone
      drainPendingWhileHeld := drainPendingA
      drainResult := settledA
      closed := closeA
      answer := answers.head? }
  let observationB : CapabilityObservation :=
    { tag := "B"
      expected := capabilityExpectedB
      awaiting := awaitingB.isSome
      resumed := resumedB.isSome
      entries := entriesB
      deliveries := deliveriesB
      resumedAt := resumedAtB
      workerCount := executorB.workerCount
      drainLaunched := drainLaunchedB
      handlerHeld := heldGateB.isNone
      drainPendingWhileHeld := drainPendingB
      drainResult := settledB
      closed := closeB
      answer := (answers.drop 1).head? }
  return capabilityRelations observationA observationB topology callerFailure

/-- Run the capability scenario and the machine scenario against real brokers
and report every relation. -/
private def runMachine : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let routingRelations ← withBroker fun broker => capabilityScenario broker
    withBroker fun broker => do
      let outcome ← runMachineScenario broker.port
      match outcome with
      | .error error => throw (IO.userError s!"the machine scenario did not complete: {error}")
      | .ok observation =>
        let rows ← machineTrace broker
        let relations := routingRelations ++ machineRelations observation rows
        for relation in relations do IO.println relation.render
        let ok := relations.all (fun relation => relation.holds)
        IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|machine"
        (← IO.getStdout).flush
        return if ok then 0 else 1
  catch error =>
    setupFailure s!"machine: {error}"

/-! ## The concurrency scenario (C3)

The actor starts the machine service with a slow and a fast bundle, spawns the
slow request, waits until the slow machine has entered its suspension, then
issues the fast request while the slow request is still unanswered. Only after
the fast request settles does the driver release the slow machine's gate. The
fast relation binds the fast answer's bytes to the fast request's payload and
requires the slow request to be unresolved at that moment; the slow relation
then binds the slow answer to the slow request's payload after the release. The
broker's trace binds each request's parsed reply field to its response subject
on the responder's distinct connection. -/

/-- The slow caller deadline stays beyond the fast request's observation bound. -/
private def concurrencySlowRequestTimeoutMs : Nat := 30000

/-- The fast caller has its own shorter deadline if its route is not served. -/
private def concurrencyFastRequestTimeoutMs : Nat := 5000

/-- The driver's bound on each concurrency observation. -/
private def concurrencyBound : Std.Time.Millisecond.Offset := 20000

/-- What the concurrency scenario observed through the public routes. -/
private structure ConcurrencyObservation where
  /-- The public `Service.startMachine` result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the slow machine entered its suspension. -/
  entered : Bool
  /-- The fast request's settlement within the observation bound. -/
  fast : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- Whether the slow request was still unanswered when the fast one settled. -/
  slowUnansweredAtFast : Bool
  /-- The slow request's settlement after the gate release. -/
  slow : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)

/-- Render one settled request for a detail line. -/
private def renderSettled :
    Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult) → String
  | none => "no settlement within the observation bound"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request failed: {error.message}"

/-- The concurrency scenario on the executor: start both clients and the machine
service, spawn the slow request, wait for the slow machine's entry, issue the
fast request while the slow one is held, then release the slow gate. -/
private def concurrencyBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls) (port : UInt16) :
    Task.EAsync IO.Error ConcurrencyObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "c3" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the caller client did not start: {error.message}")
    | .ok client => pure client
  let start ← match ← captureClient
      (Nats.Transport.LeanIn.Service.startMachine responder controls
        [NatsTransportLeanInTest.ServicePeers.slowBundle,
         NatsTransportLeanInTest.ServicePeers.fastBundle]
        [NatsTransportLeanInTest.ServicePeers.slowSubject,
         NatsTransportLeanInTest.ServicePeers.fastSubject]) with
    | .ok _responder => pure (.ok ())
    | .error error => pure (.error error)
  let (entered, fast, slowUnanswered, slow) ←
    if start.isOk then do
      let slowTask ← liftA (LeanIn.Task.Async.spawn
        (Nats.Transport.LeanIn.Client.request caller
          NatsTransportLeanInTest.ServicePeers.slowSubject
          NatsTransportLeanInTest.ServicePeers.slowRequestPayload
      concurrencySlowRequestTimeoutMs))
      let entered ← match ← waitBounded live concurrencyBound
          (LeanIn.Task.Async.await controls.entered) with
        | some () => pure true
        | none => pure false
      let fast ← waitBounded live concurrencyBound
        (Nats.Transport.LeanIn.Client.request caller
          NatsTransportLeanInTest.ServicePeers.fastSubject
          NatsTransportLeanInTest.ServicePeers.fastRequestPayload
          concurrencyFastRequestTimeoutMs)
      let slowUnanswered ← liftIO (LeanIn.Task.Join.value? slowTask.cell) >>= fun cell =>
        pure cell.isNone
      let _ ← liftIO (LeanIn.Task.Join.resolve controls.gate.cell
        (Runtime.sharedPush executor) ())
      let slow ← waitBounded live concurrencyBound (LeanIn.Task.Async.await slowTask)
      pure (entered, fast, slowUnanswered, slow)
    else pure (false, none, false, none)
  match ← captureClient (Nats.Transport.LeanIn.Client.close caller) with
  | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
  | .ok () => pure ()
  match ← captureClient (Nats.Transport.LeanIn.Client.close responder) with
  | .error error =>
    throw (IO.userError s!"the responder client did not close: {error.message}")
  | .ok () => pure ()
  return { start, entered, fast, slowUnansweredAtFast := slowUnanswered, slow }

/-- The concurrency relations: the fast request answered while the slow machine
was held, the slow request answered after release, and each answer on its own
request's parsed reply field. -/
private def concurrencyRelations (observation : ConcurrencyObservation)
    (rows : List TraceRow) : List Relation :=
  let publications : List Publication := rows.filterMap TraceRow.publication
  let requestFor (subject : String) : Option Publication :=
    publications.find? (fun (publication : Publication) =>
      publication.subject == subject && publication.reply.isSome)
  let responseBound (subject : String) (expected : ByteArray) : Bool :=
    match requestFor subject with
    | some request =>
      publications.any (fun (publication : Publication) =>
        publication.reply.isNone && publication.cid != request.cid &&
          some publication.subject == request.reply &&
            publication.headerSize == 0 && publication.size == expected.size)
    | none => false
  let fastOk := match observation.fast with
    | some (.ok (.ok message)) =>
      message.payload.toByteArray ==
        NatsTransportLeanInTest.ServicePeers.fastExpectedAnswer
    | _ => false
  let slowOk := match observation.slow with
    | some (.ok (.ok message)) =>
      message.payload.toByteArray ==
        NatsTransportLeanInTest.ServicePeers.slowExpectedAnswer
    | _ => false
  [ { name := "concurrency-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "fast-answered-while-slow-held",
      holds := observation.entered && fastOk && observation.slowUnansweredAtFast,
      detail := s!"the slow machine entered its suspension = {observation.entered}; \
the fast request settled as {renderSettled observation.fast}; the slow request was unanswered \
when the fast one settled = {observation.slowUnansweredAtFast}" },
    { name := "slow-answered-after-release", holds := slowOk,
      detail := s!"{renderSettled observation.slow}; the slow answer is that request's payload \
plus the slow suffix" },
    { name := "concurrency-reply-subjects",
      holds := responseBound NatsTransportLeanInTest.ServicePeers.slowSubject
          NatsTransportLeanInTest.ServicePeers.slowExpectedAnswer &&
        responseBound NatsTransportLeanInTest.ServicePeers.fastSubject
          NatsTransportLeanInTest.ServicePeers.fastExpectedAnswer,
      detail := "each response must be on the reply field parsed from its own request, on a \
connection other than the request's, with the answer's declared size" } ]

/-- Run the concurrency scenario against one real broker and read its trace. -/
private def runConcurrency (broker : Broker) : IO (List Relation) := do
  let gate ← newTask Unit
  let entered ← newTask Unit
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls :=
    { gate := gate, entered := entered }
  let outcome ← try Runtime.run executor (concurrencyBody executor live controls broker.port)
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the concurrency scenario did not complete: {error}")
  | .ok observation =>
    let deadline := (← IO.monoMsNow) + 3000
    let rows ← pollTraceUntil broker deadline (fun rows =>
      let publications : List Publication := rows.filterMap TraceRow.publication
      let hasResponse (subject : String) : Bool :=
        match publications.find? (fun (publication : Publication) =>
            publication.subject == subject && publication.reply.isSome) with
        | some request =>
          publications.any (fun (publication : Publication) =>
            publication.reply.isNone && publication.cid != request.cid &&
              some publication.subject == request.reply)
        | none => false
      hasResponse NatsTransportLeanInTest.ServicePeers.slowSubject &&
        hasResponse NatsTransportLeanInTest.ServicePeers.fastSubject)
    pure (concurrencyRelations observation rows)

/-! ## The duplicate-key scenario (C4)

The actor starts the public `Service.start` route with the same exact subject
key supplied twice and issues one public request on that key. The scenario binds
the request's answer bytes to that request's own payload, requires the core
handler to have run exactly once, and requires the broker's trace to carry
exactly one response on that request's parsed reply field. Two subscriptions of
one key would deliver the request twice and produce a second answer. -/

private def duplicateSubject : String := "transport.leanin.service.c4"

private def duplicatePayload : ByteArray :=
  "transport-leanin duplicate request".toUTF8

private def duplicateSuffix : ByteArray := " | duplicate".toUTF8

private def duplicateExpectedAnswer : ByteArray := duplicatePayload ++ duplicateSuffix

private def duplicateRequestTimeoutMs : Nat := 5000

private def duplicateContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ duplicateSuffix

private def duplicateHandler (calls : Std.Mutex Nat) : Nats.Service.Handler where
  subject := duplicateSubject
  contract := duplicateContract
  respond := fun payload _ _ => do
    calls.atomically do modify fun count => count + 1
    pure ⟨{ headers := none, bytes := payload ++ duplicateSuffix }, rfl⟩

private def duplicateService (calls : Std.Mutex Nat) : Nats.Service.Service where
  handlerFor := fun key => if key = duplicateSubject then some (duplicateHandler calls) else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = duplicateSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- What the duplicate-key scenario observed through the public routes. -/
private structure DuplicateObservation where
  /-- The public service `start` result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The public request's settlement, when the service started. -/
  request : Option Nats.RequestResult

/-- The duplicate-key scenario on the executor. -/
private def duplicateBody (port : UInt16) (calls : Std.Mutex Nat) :
    Task.EAsync IO.Error DuplicateObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "c4" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the caller client did not start: {error.message}")
    | .ok client => pure client
  let start ← match ← captureClient
      (Nats.Transport.LeanIn.Service.start responder (duplicateService calls)
        [duplicateSubject, duplicateSubject]) with
    | .ok _responder => pure (.ok ())
    | .error error => pure (.error error)
  let request ←
    if start.isOk then
      match ← captureClient
          (Nats.Transport.LeanIn.Client.request caller duplicateSubject duplicatePayload
            duplicateRequestTimeoutMs) with
      | .ok result => pure (some result)
      | .error error =>
        throw (IO.userError s!"the request did not settle: {error.message}")
    else pure none
  match ← captureClient (Nats.Transport.LeanIn.Client.close caller) with
  | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
  | .ok () => pure ()
  match ← captureClient (Nats.Transport.LeanIn.Client.close responder) with
  | .error error =>
    throw (IO.userError s!"the responder client did not close: {error.message}")
  | .ok () => pure ()
  return { start, request }

/-- The duplicate-key relations: one answer, produced by one handler run, on the
request's own parsed reply field. -/
private def duplicateRelations (observation : DuplicateObservation) (calls : Nat)
    (rows : List TraceRow) : List Relation :=
  let publications : List Publication := rows.filterMap TraceRow.publication
  let requestRow : Option Publication :=
    publications.find? (fun (publication : Publication) =>
      publication.subject == duplicateSubject && publication.reply.isSome)
  let responses : List Publication := match requestRow with
    | some request =>
      publications.filter (fun (publication : Publication) =>
        publication.reply.isNone && some publication.subject == request.reply &&
          publication.cid != request.cid)
    | none => []
  let answered := match observation.request with
    | some (.ok message) => message.payload.toByteArray == duplicateExpectedAnswer
    | _ => false
  [ { name := "duplicate-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "duplicate-answered", holds := answered,
      detail := s!"{renderRequest observation.request}; the handler's answer for this request \
is {duplicateExpectedAnswer.size} bytes" },
    { name := "duplicate-one-answer", holds := calls == 1 && responses.length == 1,
      detail := s!"the core handler ran {calls} time(s); the broker parsed \
{responses.length} response(s) on the request's parsed reply field" } ]

/-- Run the duplicate-key scenario against one real broker. -/
private def runDuplicate (broker : Broker) : IO (List Relation) := do
  let calls ← Std.Mutex.new (0 : Nat)
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (duplicateBody broker.port calls)
    finally stopRuntime "SERVICE"
  let count ← calls.atomically do return (← get)
  match outcome with
  | .error error =>
    throw (IO.userError s!"the duplicate scenario did not complete: {error}")
  | .ok observation =>
    let rows ← pollTrace broker duplicateSubject 3000
    pure (duplicateRelations observation count rows)

/-! ## The refusal and rollback scenarios (C5–C6)

These scenarios use one controlled loopback peer, never a broker. The peer
records every `SUB` and `UNSUB` with the accepted-connection id it arrived on,
and can withhold or fatally reject later flush `PING`s.

C5 supplies a wildcard and malformed subject to public `Service.start`: each
must be refused before its `SUB`, while the same peer run's exact-subject
control must produce its `SUB`. C6 first establishes an exact-subject control,
then checks rollback after a valid key followed by a wildcard and after a
withheld flush; each rollback start is held at the service's private withdrawal
gate after its `UNSUB` write, so the peer's matching `UNSUB` is observed before
the start returns and before the driver's return marker. A final fatal-flush
case checks that the closed-client cleanup error takes precedence over the
initiating protocol error. -/

private def wildcardSubject : String := "transport.leanin.service.c5.*"
private def malformedSubject : String := "transport..leanin.service.c5.malformed"

private def exactControlSubject : String := "transport.leanin.service.c5.control"

private def rollbackSubject : String := "transport.leanin.service.c6"

private def peerStartBound : Std.Time.Millisecond.Offset := 10000

private def peerEventBound : Nat := 5000

/-- Forget the responder a start returned, keeping its typed refusal or success
for the scenario's relations. -/
private def unitStart (result : Except Nats.Transport.LeanIn.ClientError
    Nats.Transport.LeanIn.Service.Responder) :
    Except Nats.Transport.LeanIn.ClientError Unit :=
  match result with
  | .ok _ => .ok ()
  | .error error => .error error

/-- A service with no handlers: the setup scenarios issue no requests, so only
the start route's subscription behaviour is exercised. -/
private def emptyService : Nats.Service.Service where
  handlerFor := fun _ => none
  handlerFor_is_keyed := by
    intro subject handler h
    simp at h

/-- Poll the peer's event log until `ready` holds or the deadline passes.

The wait yields on the run's own clock rather than blocking a carrier in `IO`:
the peer's in-process reader runs on this executor, so a blocking poll can keep
the very event it is waiting for from being scheduled. -/
private partial def awaitPeerEvents (live : Runtime.Clock) (events : IO (List String))
    (ready : List String → Bool) (deadline : Nat) :
    Task.EAsync IO.Error (List String) := do
  let snapshot ← liftIO events
  if ready snapshot then return snapshot
  let now ← liftIO IO.monoMsNow
  if now ≥ deadline then return snapshot
  let _ ← liftA (live.sleep 10)
  awaitPeerEvents live events ready deadline

/-- The index of the first event with `prefix`, when one exists. -/
private def firstIndexWithPrefix (events : List String) (wanted : String) : Option Nat :=
  match events with
  | [] => none
  | event :: rest =>
    if event.startsWith wanted then some 0
    else (firstIndexWithPrefix rest wanted).map (fun index => index + 1)

/- Prefix identifying a `SUB` and its exact subject on one peer connection. -/
private def subPrefix (cid : Nat) (subject : String) : String :=
  s!"SUB|{cid}|{subject}|"

private def hasSubscription (events : List String) (subject : String) : Bool :=
  events.any (fun event =>
    match event.splitOn "|" with
    | ["SUB", _, actual, _sid] => actual == subject
    | _ => false)

private def hasSubscriptionOn (events : List String) (cid : Nat) (subject : String) : Bool :=
  events.any (fun event => event.startsWith (subPrefix cid subject))

private def subscriptionIdOf (event : String) : Option String :=
  match event.splitOn "|" with
  | ["SUB", _, _, sid] => some sid
  | _ => none

private def firstIndexEqual (events : List String) (wanted : String) : Option Nat :=
  go events 0
where
  go : List String → Nat → Option Nat
  | [], _ => none
  | event :: rest, index =>
    if event == wanted then some index else go rest (index + 1)

private def matchingUnsubscribe (events : List String) (cid : Nat)
    (subject : String) : Option (Nat × Nat) := do
  let subIndex ← firstIndexWithPrefix events (subPrefix cid subject)
  let subLine ← (events.drop subIndex).head?
  let sid ← subscriptionIdOf subLine
  let unsubIndex ← firstIndexEqual events s!"UNSUB|{cid}|{sid}"
  pure (subIndex, unsubIndex)

/-- Append the driver-observed start-return marker to the same ordered log the
peer appends its parsed commands to. A start that did not settle within its
bound leaves no marker, so a timeout is never read as a return. -/
private def noteStartReturned {α : Type}
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (cid : Nat)
    (result : Option α) : IO Unit :=
  match result with
  | some _ => peer.note s!"START_RETURNED|{cid}"
  | none => pure ()

/-- The index of one connection's driver-observed start-return marker. -/
private def startReturnedIndex (events : List String) (cid : Nat) : Option Nat :=
  firstIndexEqual events s!"START_RETURNED|{cid}"

/-- Whether one connection's exact-key `SUB` precedes its start-return marker. -/
private def subscribedBeforeStartReturn (events : List String) (cid : Nat)
    (subject : String) : Bool :=
  match firstIndexWithPrefix events (subPrefix cid subject), startReturnedIndex events cid with
  | some sub, some returned => sub < returned
  | _, _ => false

/-- Whether one connection's matching `SUB`, its matching `UNSUB`, and its
start-return marker occur in exactly that order. -/
private def rollbackBeforeStartReturn (events : List String) (cid : Nat)
    (subject : String) : Bool :=
  match matchingUnsubscribe events cid subject, startReturnedIndex events cid with
  | some (sub, unsub), some returned => sub < unsub && unsub < returned
  | _, _ => false

/-- The withdrawal-hold seam's mode, entry, and release environment names. -/
private def withdrawSeamMode : String := "NATS_LEANIN_SERVICE_WITHDRAW_TEST_MODE"
private def withdrawSeamEntered : String := "NATS_LEANIN_SERVICE_WITHDRAW_TEST_ENTERED"
private def withdrawSeamReleased : String := "NATS_LEANIN_SERVICE_WITHDRAW_TEST_RELEASED"

/-- The gate-entry bound in milliseconds, equal to the existing `peerStartBound`.
The flush-failure start must first wait out its own 5,000 ms setup flush before
its withdrawal can reach the gate, so the gate wait starts before the start is
spawned and must outlast that flush deadline. -/
private def withdrawGateBound : Nat := 10000

/-- Set one withdrawal seam environment variable. -/
private def setWithdrawSeam (name value : String) : IO Unit :=
  Std.Async.System.setEnvVar name value

/-- Clear the withdrawal seam so no later scenario inherits a gate value. -/
private def clearWithdrawSeam : IO Unit := do
  setWithdrawSeam withdrawSeamMode ""
  setWithdrawSeam withdrawSeamEntered ""
  setWithdrawSeam withdrawSeamReleased ""

/-- Write the terminal release. The driver owns this key and sets it on every
path, including a cut that never reaches the gate, so a delayed entry observes
it and proceeds instead of waiting. -/
private def releaseWithdrawSeam : IO Unit :=
  setWithdrawSeam withdrawSeamReleased "released"

/-- The held start's spawned value: the bounded start's error channel layered
over its own optional settlement. -/
private abbrev HeldStartValue :=
  Except IO.Error (Option (Except Nats.Transport.LeanIn.ClientError
    Nats.Transport.LeanIn.Service.Responder))

/-- What the gate probe observed while the start was held. -/
private inductive HoldProbe where
  /-- The withdrawal gate signalled that the start is held there. -/
  | held
  /-- The start settled before the gate signalled. -/
  | settled (value : HeldStartValue)
  /-- The bound expired before either. -/
  | expired

/-- Probe the armed withdrawal gate and the spawned start until the gate names
`entered`, the start settles, or the bound expires. Gate entry wins over a
simultaneous settlement, because only the held state supports the ordered
observation; a start that settles first is reported so the driver does not wait
out the bound. -/
private partial def awaitWithdrawHold (live : Runtime.Clock)
    (startTask : LeanIn.Task.Task HeldStartValue) (deadline : Nat) :
    Task.EAsync IO.Error HoldProbe := do
  if (← liftIO (IO.getEnv withdrawSeamEntered)) == some "entered" then return .held
  match ← liftIO (LeanIn.Task.Join.value? startTask.cell) with
  | some value => return .settled value
  | none =>
    let now ← liftIO IO.monoMsNow
    if now ≥ deadline then return .expired
    let _ ← liftA (live.sleep 5)
    awaitWithdrawHold live startTask deadline

/-- Interpret one spawned bounded start's value for the relation. -/
private def heldStartResult (value : HeldStartValue) :
    Task.EAsync IO.Error (Option (Except Nats.Transport.LeanIn.ClientError Unit)) := do
  match value with
  | .ok (some result) =>
    match result with
    | .ok _ => pure (some (.ok ()))
    | .error error => pure (some (.error error))
  | .ok none => pure none
  | .error error => throw (IO.userError s!"the held start failed: {error}")

/-- Run one setup start whose successful subscription withdrawal is armed at a
private gate inside the public start, and observe the gate-controlled order.

The gate is armed before the start is spawned, with both one-way keys cleared.
The driver waits for the one-shot entry or an early start settlement; after
entry it waits, within one peer-event bound, for the peer's ordered log to carry
the matching parsed `UNSUB`, then writes the terminal release and keeps it set
until the bounded start is observed settled. Only a start observed at the gate
can support the ordered `SUB < UNSUB < START_RETURNED` claim; the returned
boolean records that observation. The start-return marker is appended
immediately after the held start settles, and omitted when a bound expires.
Every path, including an early settlement with no entry, writes the release
before cleanup, then clears both keys so a cut settles at its named relation
rather than hanging. -/
private def heldRollbackStart
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (live : Runtime.Clock)
    (client : Nats.Transport.LeanIn.Client) (subjects : List String) (cid : Nat) :
    Task.EAsync IO.Error
      (Option (Except Nats.Transport.LeanIn.ClientError Unit) × Bool) := do
  liftIO (setWithdrawSeam withdrawSeamMode "hold")
  liftIO (setWithdrawSeam withdrawSeamEntered "")
  liftIO (setWithdrawSeam withdrawSeamReleased "")
  let now ← liftIO IO.monoMsNow
  let startTask ← liftA (LeanIn.Task.Async.spawn
    (waitBounded live peerStartBound
      (Nats.Transport.LeanIn.Service.start client emptyService subjects)))
  match ← awaitWithdrawHold live startTask (now + withdrawGateBound) with
  | .settled value => do
    liftIO releaseWithdrawSeam
    let start ← heldStartResult value
    liftIO (noteStartReturned peer cid start)
    liftIO clearWithdrawSeam
    pure (start, false)
  | .held => do
    let now ← liftIO IO.monoMsNow
    let _ ← awaitPeerEvents live peer.events
      (fun events => (matchingUnsubscribe events cid rollbackSubject).isSome)
      (now + peerEventBound)
    liftIO releaseWithdrawSeam
    let observed ← waitBounded live (Std.Time.Millisecond.Offset.ofNat peerEventBound)
        (LeanIn.Task.Async.await startTask)
    let start ← match observed with
      | some value => heldStartResult value
      | none => pure none
    liftIO (noteStartReturned peer cid start)
    liftIO clearWithdrawSeam
    pure (start, true)
  | .expired => do
    liftIO releaseWithdrawSeam
    let observed ← waitBounded live (Std.Time.Millisecond.Offset.ofNat peerEventBound)
        (LeanIn.Task.Async.await startTask)
    let start ← match observed with
      | some value => heldStartResult value
      | none => pure none
    liftIO (noteStartReturned peer cid start)
    liftIO clearWithdrawSeam
    pure (start, false)

/-- What the refusal scenario observed. -/
private structure RefusalObservation where
  /-- The wildcard start's settlement. -/
  wildcardStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The malformed-subject start's settlement. -/
  malformedStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The exact-subject control start's settlement. -/
  controlStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The peer's ordered events. -/
  events : List String

/-- The C5 scenario: refuse wildcard and malformed keys before their `SUB`,
then run the exact-subject control on the same peer. -/
private def refusalBody (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (live : Runtime.Clock) : Task.EAsync IO.Error RefusalObservation := do
  let hooks ← liftIO Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  let startFor (subject : String) :
      Task.EAsync IO.Error
        (Option (Except Nats.Transport.LeanIn.ClientError Unit)) := do
    let client ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
      | .error error =>
        throw (IO.userError s!"the {subject} client did not start: {error.message}")
      | .ok client => pure client
    let result ← waitBounded live peerStartBound
      (Nats.Transport.LeanIn.Service.start client emptyService [subject])
    match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
    | .error error =>
      throw (IO.userError s!"the {subject} client did not close: {error.message}")
    | .ok () => pure ()
    pure (result.map unitStart)
  let wildcardStart ← startFor wildcardSubject
  let malformedStart ← startFor malformedSubject
  let controlStart ← startFor exactControlSubject
  let now ← liftIO IO.monoMsNow
  let deadline := now + peerEventBound
  let events ← awaitPeerEvents live peer.events
    (fun events => hasSubscriptionOn events 5 exactControlSubject) deadline
  return { wildcardStart, malformedStart, controlStart, events }

/-- Whether a public start refused this exact invalid subject before subscribing. -/
private def refusedSubject
    (result : Option (Except Nats.Transport.LeanIn.ClientError Unit))
    (subject : String) : Bool :=
  match result with
  | some (.error (.command (.subscribeSubject refused))) => refused == subject
  | _ => false

/-- The C5 relations: both invalid keys are refused on accepted connections
without a `SUB`, and the same run's exact control subscribes. -/
private def refusalRelations (observation : RefusalObservation) : List Relation :=
  let wildcardRefused := refusedSubject observation.wildcardStart wildcardSubject
  let malformedRefused := refusedSubject observation.malformedStart malformedSubject
  let wildcardSubscribed := hasSubscription observation.events wildcardSubject
  let malformedSubscribed := hasSubscription observation.events malformedSubject
  let connectionCount := (observation.events.filter
    (fun event => event.startsWith "CONNECT|")).length
  let controlSubscribed := hasSubscriptionOn observation.events 5 exactControlSubject
  let controlOk := match observation.controlStart with
    | some (.ok ()) => true
    | _ => false
  let renderStartOption :
      Option (Except Nats.Transport.LeanIn.ClientError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  [ { name := "wildcard-refused",
      holds := wildcardRefused && !wildcardSubscribed && connectionCount == 6,
      detail := s!"{renderStartOption observation.wildcardStart}; peer connections = \
{connectionCount}; a SUB for {repr wildcardSubject} = {wildcardSubscribed}" },
    { name := "malformed-refused",
      holds := malformedRefused && !malformedSubscribed && connectionCount == 6,
      detail := s!"{renderStartOption observation.malformedStart}; peer connections = \
{connectionCount}; a SUB for {repr malformedSubject} = {malformedSubscribed}" },
    { name := "refusal-control-subscribed",
      holds := controlOk && controlSubscribed,
      detail := s!"{renderStartOption observation.controlStart}; the peer parsed \
the exact control SUB = {controlSubscribed}" } ]

/-- Run the C5 scenario against one controlled peer. -/
private def runRefusal : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "SERVICE" executor
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.start
    (fun peer => refusalBody peer live)
  match outcome with
  | .error error => throw (IO.userError s!"the refusal scenario did not complete: {error}")
  | .ok observation => pure (refusalRelations observation)

/-- What the rollback scenario observed. -/
private structure RollbackObservation where
  /-- The control start whose flush is acknowledged. -/
  controlStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The setup rollback start: a valid key followed by a wildcard. -/
  setupStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- Whether the setup start's withdrawal hold was observed. -/
  setupHeld : Bool
  /-- The withheld-flush rollback start. -/
  flushStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- Whether the flush start's withdrawal hold was observed. -/
  flushHeld : Bool
  /-- A fatal flush whose cleanup error should supersede the protocol error. -/
  precedenceStart : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The peer's ordered events. -/
  events : List String

/-- The C6 scenario exercises a successful control, setup refusal and rollback,
a withheld flush and matching withdrawal, then a fatal flush whose closed-client
cleanup error must take precedence over the initiating protocol error. -/
private def rollbackBody (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (live : Runtime.Clock) : Task.EAsync IO.Error RollbackObservation := do
  let hooks ← liftIO Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  -- Control: the peer answers the setup flush, so the start succeeds.
  liftIO (peer.setWithhold false)
  let controlClient ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the control client did not start: {error.message}")
    | .ok client => pure client
  let controlResult ← waitBounded live peerStartBound
    (Nats.Transport.LeanIn.Service.start controlClient emptyService [rollbackSubject])
  liftIO (noteStartReturned peer 1 controlResult)
  let controlStart := controlResult.map unitStart
  match ← captureClient (Nats.Transport.LeanIn.Client.close controlClient) with
  | .error error =>
    throw (IO.userError s!"the control client did not close: {error.message}")
  | .ok () => pure ()
  -- Setup rollback: the exact key is subscribed, then the wildcard is refused.
  let setupClient ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the setup client did not start: {error.message}")
    | .ok client => pure client
  let (setupStart, setupHeld) ← heldRollbackStart peer live setupClient
    [rollbackSubject, wildcardSubject] 3
  match ← captureClient (Nats.Transport.LeanIn.Client.close setupClient) with
  | .error error =>
    throw (IO.userError s!"the setup client did not close: {error.message}")
  | .ok () => pure ()
  -- Withheld flush: the start times out and withdraws its exact subscription.
  liftIO (peer.setWithhold true)
  let flushClient ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the flush client did not start: {error.message}")
    | .ok client => pure client
  let (flushStart, flushHeld) ← heldRollbackStart peer live flushClient
    [rollbackSubject] 5
  match ← captureClient (Nats.Transport.LeanIn.Client.close flushClient) with
  | .error error =>
    throw (IO.userError s!"the flush client did not close: {error.message}")
  | .ok () => pure ()
  -- Fatal flush: once the server ends the session, cleanup's closed-phase
  -- refusal takes precedence over the fatal protocol error.
  liftIO (peer.setWithhold false)
  liftIO (peer.setFatalFlush true)
  let precedenceClient ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the precedence client did not start: {error.message}")
    | .ok client => pure client
  let precedenceResult ← waitBounded live peerStartBound
    (Nats.Transport.LeanIn.Service.start precedenceClient emptyService [rollbackSubject])
  liftIO (noteStartReturned peer 7 precedenceResult)
  let precedenceStart := precedenceResult.map unitStart
  let now ← liftIO IO.monoMsNow
  let deadline := now + peerEventBound * 2
  let events ← awaitPeerEvents live peer.events (fun events =>
    (matchingUnsubscribe events 3 rollbackSubject).isSome &&
      (matchingUnsubscribe events 5 rollbackSubject).isSome &&
      hasSubscriptionOn events 7 rollbackSubject && events.contains "FATAL|7") deadline
  return { controlStart, setupStart, setupHeld, flushStart, flushHeld, precedenceStart, events }

/-- The C6 relations: successful control, typed setup/flush failures with each
withdrawal ordered before its observed start return, and cleanup-error
precedence after the fatal flush. -/
private def rollbackRelations (observation : RollbackObservation) : List Relation :=
  let controlOk := match observation.controlStart with
    | some (.ok ()) => true
    | _ => false
  let setupRefused := match observation.setupStart with
    | some (.error (.command (.subscribeSubject subject))) => subject == wildcardSubject
    | _ => false
  let flushRefused := match observation.flushStart with
    | some (.error (.flushTimeout timeout)) => timeout == 5000
    | _ => false
  let cleanupErrorWon := match observation.precedenceStart with
    | some (.error (.command (.phase (.closed _)))) => true
    | _ => false
  let wildcardSubscribed := hasSubscription observation.events wildcardSubject
  let controlSubscribed := hasSubscriptionOn observation.events 1 rollbackSubject
  let controlBeforeReturn := subscribedBeforeStartReturn observation.events 1 rollbackSubject
  let setupOrdered := rollbackBeforeStartReturn observation.events 3 rollbackSubject
  let flushOrdered := rollbackBeforeStartReturn observation.events 5 rollbackSubject
  let precedenceSubscribed := hasSubscriptionOn observation.events 7 rollbackSubject
  let fatalSent := observation.events.contains "FATAL|7"
  let precedenceUnsubscribed := observation.events.any
    (fun event => event.startsWith "UNSUB|7|")
  let renderStartOption :
      Option (Except Nats.Transport.LeanIn.ClientError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  [ { name := "rollback-control-subscribed",
      holds := controlOk && controlSubscribed && controlBeforeReturn,
      detail := s!"{renderStartOption observation.controlStart}; the peer parsed \
the control SUB = {controlSubscribed}; the control SUB precedes its START_RETURNED \
marker = {controlBeforeReturn}" },
    { name := "setup-refusal-rollback",
      holds := setupRefused && observation.setupHeld && setupOrdered && !wildcardSubscribed,
      detail := s!"{renderStartOption observation.setupStart}; the withdrawal hold was \
observed = {observation.setupHeld}; valid-key SUB < matching UNSUB < START_RETURNED \
order = {setupOrdered}; wildcard SUB = {wildcardSubscribed}" },
    { name := "flush-failure-rollback",
      holds := flushRefused && observation.flushHeld && flushOrdered,
      detail := s!"{renderStartOption observation.flushStart}; the withdrawal hold was \
observed = {observation.flushHeld}; exact-key SUB < matching UNSUB < START_RETURNED \
order = {flushOrdered}" },
    { name := "cleanup-error-precedence",
      holds := cleanupErrorWon && precedenceSubscribed && fatalSent && !precedenceUnsubscribed,
      detail := s!"{renderStartOption observation.precedenceStart}; fatal peer error sent = \
{fatalSent}; precedence subscription seen = {precedenceSubscribed}; cleanup returned the \
closed-phase error before an UNSUB reached the peer = {!precedenceUnsubscribed}" } ]

/-- Run the C6 scenario against one controlled peer. -/
private def runRollback : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "SERVICE" executor
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.start
    (fun peer => rollbackBody peer live)
  match outcome with
  | .error error => throw (IO.userError s!"the rollback scenario did not complete: {error}")
  | .ok observation => pure (rollbackRelations observation)

/-! ## The wildcard route scenarios (C7, C8)

The wildcard route serves a `Nats.Service.Wildcard.Service` over the same
connection model as the exact route. In both scenarios the actor is an
application that starts one public TCP client and calls public
`Service.startWildcard`; a controlled loopback peer records the client's `SUB`s
and its own response publications, and delivers each requested message through
the subscription the peer recorded for that pattern with a concrete arrival
subject, so a pattern's own sid and connection carry a subject the pattern
matches rather than an exact key.

C7 delivers one control and one target arrival to a service whose patterns
`a.*` and `b.*` do not overlap. Its two handlers answer with distinct,
headerless byte strings, so the target's answer must be the `a.*` handler's
bytes on the target message's own reply field and the `b.*` handler's bytes must
be absent there; the same-run positive control shows the same detector finding
the `b.*` bytes on its own reply. The responder is retained and its public drain
is required to settle before the final log is read, so absence is established by
the drained responder rather than by elapsed quiet time.

C8 delivers one logical arrival twice, once on each of two overlapping
registrations `a.*` and `a.>` that both match it, and counts the responses
published on that arrival's shared reply for each matching handler. A third,
nonmatching `b.*` registration answers the control arrival on its own reply. -/

/-- The registered pattern of the handler that must answer the target. -/
private def wildcardPatternA : String := "a.*"

/-- The registered pattern of the handler that must not answer the target. -/
private def wildcardPatternB : String := "b.*"

/-- The target message's concrete arrival subject, matched by `a.*`. -/
private def wildcardTargetSubject : String := "a.example"

/-- The positive-control message's concrete arrival subject, matched by `b.*`. -/
private def wildcardControlSubject : String := "b.example"

/-- The target message's reply field. -/
private def wildcardReplyA : String := "replyA"

/-- The positive-control message's reply field. -/
private def wildcardReplyB : String := "replyB"

/-- The target message's payload. -/
private def wildcardTargetPayload : ByteArray := "one request for the a.* handler".toUTF8

/-- The positive-control message's payload. -/
private def wildcardControlPayload : ByteArray := "one request for the b.* handler".toUTF8

/-- The bytes the `a.*` handler answers. -/
private def wildcardMatchedResponse : ByteArray := "the a.* handler answered".toUTF8

/-- The bytes the `b.*` handler answers; distinct from `wildcardMatchedResponse`. -/
private def wildcardNonmatchingResponse : ByteArray := "the b.* handler answered".toUTF8

/-- The bound on the wildcard start's settlement. -/
private def wildcardStartBound : Std.Time.Millisecond.Offset := 10000

/-- The bound on a peer-event observation. -/
private def wildcardEventBound : Nat := 5000

/-- The bound on the retained responder's public drain: the watchdog that turns
a drain which never settles into a reported observation instead of waiting
forever. The drain itself, not this bound, is what establishes that the
responder finished its accepted work. -/
private def wildcardDrainBound : Std.Time.Millisecond.Offset := 10000

/-- The bound on the scenario client's own flush after the drain: the watchdog
that turns a flush whose acknowledgement never arrives into a reported
observation. It is the flush's own `PONG`, not this bound, that establishes the
peer's reader had processed the publications written before it. -/
private def wildcardFlushBound : Std.Time.Millisecond.Offset := 10000

/-- A wildcard contract whose reply-bearing answer is exactly one headerless
response with this handler's fixed bytes. -/
private def wildcardResponseContract (response : ByteArray) :
    Nats.Service.Wildcard.Contract where
  accepts := fun _ _ => true
  relates := fun reply _ _ responses =>
    match reply with
    | some _ => responses = [{ headers := none, bytes := response }]
    | none => responses = []

/-- One wildcard handler: its pattern, the fixed reply-bearing response, and the
proof that the pattern is a valid subscription subject. -/
private def wildcardHandler (pattern : String) (response : ByteArray)
    (valid : Nats.isSubscribeSubject pattern = true) :
    Nats.Service.Wildcard.Handler where
  subject := pattern
  subject_valid := valid
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replyBearingOnly
  contract := wildcardResponseContract response
  respond := fun reply _ _ _ =>
    match reply with
    | some _ => [{ headers := none, bytes := response }]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ _ _
    cases reply <;> rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ h _
    simp [Nats.Service.Wildcard.ReplyPolicy.permits] at h

/-- The two-handler wildcard service the route serves. -/
private def wildcardService : Nats.Service.Wildcard.Service where
  handlers :=
    [ wildcardHandler wildcardPatternA wildcardMatchedResponse (by decide),
      wildcardHandler wildcardPatternB wildcardNonmatchingResponse (by decide) ]

/-- The `SUB` row the peer parsed for one registered pattern: the connection
that owns it and the sid the client allocated. -/
private def wildcardSubscriptionRow (events : List String) (pattern : String) :
    Option (Nat × String) :=
  (events.filterMap fun event =>
    match event.splitOn "|" with
    | ["SUB", cidText, subject, sid] =>
      match cidText.toNat? with
      | some cid => if subject == pattern then some (cid, sid) else none
      | none => none
    | _ => none).head?

/-- The `a.*` registration of the overlap service. -/
private def overlapPatternA : String := "a.*"

/-- The `a.>` registration of the overlap service; it also matches the target
arrival, so the target matches two registrations at once. -/
private def overlapPatternDeep : String := "a.>"

/-- The nonmatching control registration of the overlap service. -/
private def overlapPatternB : String := "b.*"

/-- The target arrival's concrete subject, matched by both `a.*` and `a.>`. -/
private def overlapTargetSubject : String := "a.example"

/-- The control arrival's concrete subject, matched only by `b.*`. -/
private def overlapControlSubject : String := "b.example"

/-- The reply field shared by the one logical target arrival, delivered on each
of the two matching registrations. -/
private def overlapReply : String := "overlap-reply"

/-- The control arrival's own reply field. -/
private def overlapControlReply : String := "overlap-control-reply"

/-- The payload both target deliveries carry: the same logical arrival arrives
on both matching subscriptions. -/
private def overlapTargetPayload : ByteArray :=
  "one request for the overlapping a.* and a.> handlers".toUTF8

/-- The control arrival's payload. -/
private def overlapControlPayload : ByteArray :=
  "one request for the b.* control handler".toUTF8

/-- The bytes the `a.*` handler answers the target with. -/
private def overlapResponseA : ByteArray := "the a.* handler answered the overlap".toUTF8

/-- The bytes the `a.>` handler answers the target with. -/
private def overlapResponseDeep : ByteArray := "the a.> handler answered the overlap".toUTF8

/-- The bytes the `b.*` control handler answers with. -/
private def overlapResponseB : ByteArray :=
  "the b.* handler answered the overlap control".toUTF8

/-- The three-handler wildcard service the overlap scenario serves: two
registrations whose patterns both match the target arrival, and one
nonmatching control. -/
private def overlapService : Nats.Service.Wildcard.Service where
  handlers :=
    [ wildcardHandler overlapPatternA overlapResponseA (by decide),
      wildcardHandler overlapPatternDeep overlapResponseDeep (by decide),
      wildcardHandler overlapPatternB overlapResponseB (by decide) ]

/-- The recorded body of every parsed publication the peer logged on `reply`,
as the hex the peer wrote. This is the one publication reader behind the
presence, absence and per-body count checks in both wildcard scenarios. -/
private def publicationBodyHexes (events : List String) (reply : String) : List String :=
  events.filterMap fun event =>
    match event.splitOn "|" with
    | ["PUB", _, subject, _size, recorded] =>
      if subject == reply then some recorded else none
    | ["PUB", _, subject, _actual, _size, recorded] =>
      if subject == reply then some recorded else none
    | ["HPUB", _, subject, _headerSize, _total, recorded] =>
      if subject == reply then some recorded else none
    | ["HPUB", _, subject, _actual, _headerSize, _total, recorded] =>
      if subject == reply then some recorded else none
    | _ => none

/-- Whether the peer parsed a publication on `reply` whose recorded body bytes
are exactly `body`. This is the same detector for the target's answer, for the
absent nonmatching body, and for the positive control. -/
private def publicationCarriesBody (events : List String) (reply : String)
    (body : ByteArray) : Bool :=
  let rendered := Nats.Wire.hexOf body
  (publicationBodyHexes events reply).any fun recorded => recorded == rendered

/-- How many parsed publications on `reply` carry exactly `body`: the number of
answers one handler's own response bytes produced for that shared reply. -/
private def publicationCountWithBody (events : List String) (reply : String)
    (body : ByteArray) : Nat :=
  let rendered := Nats.Wire.hexOf body
  ((publicationBodyHexes events reply).filter fun recorded => recorded == rendered).length

/-- Whether a pattern-aware delivery selected its own pattern's parsed `SUB` row
and carried the intended concrete subject and reply field. -/
private def wildcardDeliveryBound
    (delivery : Option NatsTransportLeanInTest.ServicePeers.Delivery)
    (sub : Option (Nat × String)) (pattern subject reply : String) : Bool :=
  match delivery, sub with
  | some actual, some (cid, sid) =>
    actual.pattern == pattern && actual.subject == subject &&
      actual.reply == reply && actual.sid == sid && actual.cid == cid
  | _, _ => false

/-- What the wildcard scenario observed through the public routes and the peer. -/
private structure WildcardObservation where
  /-- The public `Service.startWildcard` result; `none` is the expired bound. -/
  start : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The positive-control delivery, when it was made. -/
  control : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The target delivery, when it was made. -/
  target : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The retained responder's public drain; `none` is the expired bound. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The same still-open client's own flush after the drain; `none` is the
  expired bound. -/
  flush : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The peer's ordered events, read after the drain and that flush settled. -/
  events : List String

/-- Render one settlement of the public drain or flush routes for a detail line. -/
private def renderSettlement (label : String) :
    Option (Except Nats.Transport.LeanIn.ClientError Unit) → String
  | none => s!"the {label} did not settle within the observation bound"
  | some (.ok ()) => s!"the {label} settled"
  | some (.error error) => s!"the {label} failed: {error.message}"

/-- Render the retained responder's public drain for a detail line. -/
private def renderWildcardDrain :
    Option (Except Nats.Transport.LeanIn.ClientError Unit) → String :=
  renderSettlement "public responder drain"

/-- Render the scenario client's public flush for a detail line. -/
private def renderScenarioFlush :
    Option (Except Nats.Transport.LeanIn.ClientError Unit) → String :=
  renderSettlement "public client flush"

/-- Close the scenario's client, reporting a close failure as a setup failure. -/
private def closeScenarioClient (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
  | .error error =>
    throw (IO.userError s!"the scenario client did not close: {error.message}")
  | .ok () => pure ()

/-- The wildcard scenario on the executor: start the public wildcard route, wait
for the peer to parse both pattern `SUB`s, deliver the positive-control message
through the `b.*` subscription, then deliver the target through the `a.*`
subscription. The bounded response observations after those deliveries are
watchdogs that may expire, and neither gates what follows: the retained
responder's public drain and the same still-open client's public flush run
unconditionally, and the peer's log is read once after both settled. The drain
and the flush's own `PONG`, not elapsed time, are what establish that the
responder finished its accepted work and that the peer's reader logged it. -/
private def wildcardBody
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (live : Runtime.Clock) : Task.EAsync IO.Error WildcardObservation := do
  let hooks ← liftIO Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  let client ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the wildcard client did not start: {error.message}")
    | .ok client => pure client
  let startOutcome ← waitBounded live wildcardStartBound
    (Nats.Transport.LeanIn.Service.startWildcard client wildcardService
      [wildcardPatternA, wildcardPatternB])
  match startOutcome with
  | none =>
    let events ← liftIO peer.events
    closeScenarioClient client
    let observation : WildcardObservation :=
      { start := none, control := none, target := none, drain := none, flush := none,
        events }
    pure observation
  | some (.error error) =>
    let events ← liftIO peer.events
    closeScenarioClient client
    let observation : WildcardObservation :=
      { start := some (.error error), control := none, target := none, drain := none,
        flush := none, events }
    pure observation
  | some (.ok responder) =>
    let _ ← awaitPeerEvents live peer.events
      (fun events => (wildcardSubscriptionRow events wildcardPatternA).isSome &&
        (wildcardSubscriptionRow events wildcardPatternB).isSome)
      ((← liftIO IO.monoMsNow) + wildcardEventBound)
    let control ←
      NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
        wildcardPatternB wildcardControlSubject wildcardReplyB wildcardControlPayload
    let _ ← awaitPeerEvents live peer.events
      (fun events =>
        publicationCarriesBody events wildcardReplyB wildcardNonmatchingResponse)
      ((← liftIO IO.monoMsNow) + wildcardEventBound)
    let target ←
      NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
        wildcardPatternA wildcardTargetSubject wildcardReplyA wildcardTargetPayload
    let _ ← awaitPeerEvents live peer.events
      (fun events =>
        publicationCarriesBody events wildcardReplyA wildcardMatchedResponse)
      ((← liftIO IO.monoMsNow) + wildcardEventBound)
    let drain ← waitBounded live wildcardDrainBound
      (Nats.Transport.LeanIn.Service.Responder.drain responder)
    let flush ← waitBounded live wildcardFlushBound
      (Nats.Transport.LeanIn.Client.flush client)
    let events ← liftIO peer.events
    closeScenarioClient client
    let observation : WildcardObservation :=
      { start := some (.ok ()), control, target, drain, flush, events }
    pure observation

/-- The C7 relations: the route starts, each pattern is bound to its own parsed
`SUB`, the target `MSG` is bound to the `a.*` row and its reply, the retained
responder's drain and the same client's flush both settle, the target's answer
is the `a.*` handler's bytes on that reply with no `b.*` bytes there after both
settled, and the same detector finds the `b.*` bytes on the control's reply. -/
private def wildcardRelations (observation : WildcardObservation) : List Relation :=
  let subA := wildcardSubscriptionRow observation.events wildcardPatternA
  let subB := wildcardSubscriptionRow observation.events wildcardPatternB
  let subscriptionsBound := match subA, subB with
    | some (cidA, sidA), some (cidB, sidB) => cidA == cidB && sidA != sidB
    | _, _ => false
  let targetBound := wildcardDeliveryBound observation.target subA
    wildcardPatternA wildcardTargetSubject wildcardReplyA
  let controlBound := wildcardDeliveryBound observation.control subB
    wildcardPatternB wildcardControlSubject wildcardReplyB
  let matchedAnswered := match observation.target with
    | some delivery =>
      publicationCarriesBody observation.events delivery.reply wildcardMatchedResponse
    | none => false
  let nonmatchingOnTarget := match observation.target with
    | some delivery =>
      publicationCarriesBody observation.events delivery.reply
        wildcardNonmatchingResponse
    | none => false
  let nonmatchingOnControl := match observation.control with
    | some delivery =>
      publicationCarriesBody observation.events delivery.reply
        wildcardNonmatchingResponse
    | none => false
  let drainOk := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  let flushOk := match observation.flush with
    | some (.ok ()) => true
    | _ => false
  let startOk := match observation.start with
    | some (.ok ()) => true
    | _ => false
  let renderStartOption :
      Option (Except Nats.Transport.LeanIn.ClientError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  [ { name := "wildcard-start", holds := startOk,
      detail := renderStartOption observation.start },
    { name := "wildcard-subscriptions",
      holds := subscriptionsBound,
      detail := s!"the parsed SUB rows bind {repr wildcardPatternA} and \
{repr wildcardPatternB} to {repr subA} and {repr subB} (own sid, same responder \
connection)" },
    { name := "wildcard-target-bound",
      holds := targetBound,
      detail := s!"the target delivery is {repr observation.target}; the parsed \
{repr wildcardPatternA} SUB is {repr subA}" },
    { name := "wildcard-drain-settled",
      holds := drainOk,
      detail := renderWildcardDrain observation.drain },
    { name := "wildcard-flush-settled",
      holds := flushOk,
      detail := renderScenarioFlush observation.flush },
    { name := "wildcard-target-answered",
      holds := targetBound && matchedAnswered,
      detail := s!"the target's own reply carries body {repr wildcardMatchedResponse} = \
{matchedAnswered}; target binding = {targetBound}; drain = \
{renderWildcardDrain observation.drain}; flush = {renderScenarioFlush observation.flush}" },
    { name := "wildcard-target-no-nonmatching",
      holds := targetBound && drainOk && flushOk && !nonmatchingOnTarget,
      detail := s!"after the drained responder settled and the same client's flush \
settled, the target's own reply carries body {repr wildcardNonmatchingResponse} = \
{nonmatchingOnTarget}; target binding = {targetBound}; drain = \
{renderWildcardDrain observation.drain}; flush = {renderScenarioFlush observation.flush}" },
    { name := "wildcard-control-answered",
      holds := controlBound && nonmatchingOnControl,
      detail := s!"the control delivery is {repr observation.control}; the parsed \
{repr wildcardPatternB} SUB is {repr subB}; the control's own reply carries body \
{repr wildcardNonmatchingResponse} = {nonmatchingOnControl}" } ]

/-- Run the C7 scenario against one controlled peer. -/
private def runWildcard : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "SERVICE" executor
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.start
    (fun peer => wildcardBody peer live)
  match outcome with
  | .error error => throw (IO.userError s!"the wildcard scenario did not complete: {error}")
  | .ok observation => pure (wildcardRelations observation)

/-- Run only the C7 scenario and report its relations. -/
private def runWildcardSelector : IO UInt32 := do
  try
    let allRelations ← runWildcard
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|wildcard"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"wildcard: {error}"

/-! ## The overlapping wildcard registrations scenario (C8)

One logical arrival matches two registrations at once. The service registers
handlers and subscriptions for `a.*`, `a.>` and the nonmatching control `b.*`,
each with its own fixed response bytes. The peer delivers the same concrete
`a.example` message — the same subject, reply field and payload — once on the
`a.*` subscription's recorded sid and once on the `a.>` subscription's, then
delivers `b.example` on the `b.*` sid with its own reply. The retained responder
is drained before the final log is read.

Counting the publications on the shared reply by each handler's own response
bytes is therefore the number of times that handler produced an answer for one
logical arrival: exactly once per matching handler, and none from the
nonmatching control on that reply. The `b.*` control shows the same counter
finding exactly one answer on its own reply, so a zero on the shared reply means
the control handler did not run for the target arrival. -/

/-- The bound on the overlap service start's settlement. -/
private def overlapStartBound : Std.Time.Millisecond.Offset := 10000

/-- The bound on the retained responder's public drain in the overlap scenario. -/
private def overlapDrainBound : Std.Time.Millisecond.Offset := 10000

/-- The bound on the overlap scenario client's own flush after the drain; the
flush's own `PONG` is what establishes the peer's reader processed the counted
publications. -/
private def overlapFlushBound : Std.Time.Millisecond.Offset := 10000

/-- The bound on a peer-event observation in the overlap scenario. -/
private def overlapEventBound : Nat := 5000

/-- What the overlap scenario observed through the public routes and the peer. -/
private structure OverlapObservation where
  /-- The public `Service.startWildcard` result; `none` is the expired bound. -/
  start : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The `a.*` delivery of the one logical target arrival, when it was made. -/
  shallow : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The `a.>` delivery of the same logical target arrival, when it was made. -/
  deep : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The nonmatching `b.*` control delivery, when it was made. -/
  control : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The retained responder's public drain; `none` is the expired bound. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The same still-open client's own flush after the drain; `none` is the
  expired bound. -/
  flush : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The peer's ordered events, read after the drain and that flush settled. -/
  events : List String

/-- The overlap scenario on the executor: start the public wildcard route, wait
for the peer to parse all three pattern `SUB`s, deliver the same logical target
arrival on both matching registrations, deliver the nonmatching control, drain
the retained responder, flush the same still-open client, and read the peer's
log once after both settled. The bounded waits are watchdogs; the drain and the
flush's own `PONG`, not elapsed time, are what establish that the counted
publications are the responder's complete answer as the peer logged it. -/
private def overlapBody
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (live : Runtime.Clock) : Task.EAsync IO.Error OverlapObservation := do
  let hooks ← liftIO Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  let client ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the overlap client did not start: {error.message}")
    | .ok client => pure client
  let startOutcome ← waitBounded live overlapStartBound
    (Nats.Transport.LeanIn.Service.startWildcard client overlapService
      [overlapPatternA, overlapPatternDeep, overlapPatternB])
  match startOutcome with
  | none =>
    let events ← liftIO peer.events
    closeScenarioClient client
    let observation : OverlapObservation :=
      { start := none, shallow := none, deep := none, control := none, drain := none,
        flush := none, events }
    pure observation
  | some (.error error) =>
    let events ← liftIO peer.events
    closeScenarioClient client
    let observation : OverlapObservation :=
      { start := some (.error error), shallow := none, deep := none, control := none,
        drain := none, flush := none, events }
    pure observation
  | some (.ok responder) =>
    let _ ← awaitPeerEvents live peer.events
      (fun events => (wildcardSubscriptionRow events overlapPatternA).isSome &&
        (wildcardSubscriptionRow events overlapPatternDeep).isSome &&
          (wildcardSubscriptionRow events overlapPatternB).isSome)
      ((← liftIO IO.monoMsNow) + overlapEventBound)
    let shallow ←
      NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
        overlapPatternA overlapTargetSubject overlapReply overlapTargetPayload
    let deep ←
      NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
        overlapPatternDeep overlapTargetSubject overlapReply overlapTargetPayload
    let _ ← awaitPeerEvents live peer.events
      (fun events =>
        publicationCountWithBody events overlapReply overlapResponseA ≥ 1 &&
          publicationCountWithBody events overlapReply overlapResponseDeep ≥ 1)
      ((← liftIO IO.monoMsNow) + overlapEventBound)
    let control ←
      NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
        overlapPatternB overlapControlSubject overlapControlReply overlapControlPayload
    let _ ← awaitPeerEvents live peer.events
      (fun events =>
        publicationCountWithBody events overlapControlReply overlapResponseB ≥ 1)
      ((← liftIO IO.monoMsNow) + overlapEventBound)
    let drain ← waitBounded live overlapDrainBound
      (Nats.Transport.LeanIn.Service.Responder.drain responder)
    let flush ← waitBounded live overlapFlushBound
      (Nats.Transport.LeanIn.Client.flush client)
    let events ← liftIO peer.events
    closeScenarioClient client
    let observation : OverlapObservation :=
      { start := some (.ok ()), shallow, deep, control, drain, flush, events }
    pure observation

/-- The C8 relations: the route starts, all three patterns are bound to their own
parsed `SUB` rows, each delivery is bound to its intended row, subject and reply,
the retained responder's drain and the same client's flush both settle, and on
the shared target reply the `a.*` and `a.>` handler bodies each appear exactly
once with no `b.*` body, while the same counter finds exactly one `b.*` body on
the control's own reply. -/
private def overlapRelations (observation : OverlapObservation) : List Relation :=
  let subA := wildcardSubscriptionRow observation.events overlapPatternA
  let subDeep := wildcardSubscriptionRow observation.events overlapPatternDeep
  let subB := wildcardSubscriptionRow observation.events overlapPatternB
  let subscriptionsBound := match subA, subDeep, subB with
    | some (cidA, sidA), some (cidDeep, sidDeep), some (cidB, sidB) =>
      cidA == cidDeep && cidA == cidB &&
        sidA != sidDeep && sidA != sidB && sidDeep != sidB
    | _, _, _ => false
  let shallowBound := wildcardDeliveryBound observation.shallow subA
    overlapPatternA overlapTargetSubject overlapReply
  let deepBound := wildcardDeliveryBound observation.deep subDeep
    overlapPatternDeep overlapTargetSubject overlapReply
  let controlBound := wildcardDeliveryBound observation.control subB
    overlapPatternB overlapControlSubject overlapControlReply
  let sameArrival := match observation.shallow, observation.deep with
    | some first, some second =>
      first.subject == second.subject && first.reply == second.reply
    | _, _ => false
  let reply := match observation.shallow with
    | some delivery => delivery.reply
    | none => overlapReply
  let countA := publicationCountWithBody observation.events reply overlapResponseA
  let countDeep := publicationCountWithBody observation.events reply overlapResponseDeep
  let countBOnTarget :=
    publicationCountWithBody observation.events reply overlapResponseB
  let controlReply := match observation.control with
    | some delivery => delivery.reply
    | none => overlapControlReply
  let countBOnControl :=
    publicationCountWithBody observation.events controlReply overlapResponseB
  let drainOk := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  let flushOk := match observation.flush with
    | some (.ok ()) => true
    | _ => false
  let startOk := match observation.start with
    | some (.ok ()) => true
    | _ => false
  let renderStartOption :
      Option (Except Nats.Transport.LeanIn.ClientError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  let targetsBound := shallowBound && deepBound && sameArrival
  [ { name := "overlap-start", holds := startOk,
      detail := renderStartOption observation.start },
    { name := "overlap-subscriptions",
      holds := subscriptionsBound,
      detail := s!"the parsed SUB rows bind {repr overlapPatternA}, \
{repr overlapPatternDeep} and {repr overlapPatternB} to {repr subA}, {repr subDeep} and \
{repr subB} (own sid, same responder connection)" },
    { name := "overlap-deliveries-bound",
      holds := shallowBound && deepBound && controlBound && sameArrival,
      detail := s!"the a.* delivery is {repr observation.shallow} bound = {shallowBound}; \
the a.> delivery is {repr observation.deep} bound = {deepBound}; the control delivery is \
{repr observation.control} bound = {controlBound}; both target deliveries were issued with \
subject {repr overlapTargetSubject}, reply {repr overlapReply} and the same \
{overlapTargetPayload.size}-byte payload argument, and their records agree on subject and \
reply = {sameArrival}" },
    { name := "overlap-drain-settled",
      holds := drainOk,
      detail := renderWildcardDrain observation.drain },
    { name := "overlap-flush-settled",
      holds := flushOk,
      detail := renderScenarioFlush observation.flush },
    { name := "overlap-exactly-once",
      holds := targetsBound && drainOk && flushOk && countA == 1 && countDeep == 1,
      detail := s!"after the drained responder settled and the same client's flush \
settled, reply {repr reply} carries the a.* body {countA} time(s) and the a.> body \
{countDeep} time(s); both target deliveries bound = {targetsBound}; drain = \
{renderWildcardDrain observation.drain}; flush = {renderScenarioFlush observation.flush}" },
    { name := "overlap-target-no-b",
      holds := targetsBound && drainOk && flushOk && countBOnTarget == 0,
      detail := s!"the shared target reply {repr reply} carries the b.* body \
{countBOnTarget} time(s); both target deliveries bound = {targetsBound}; drain = \
{renderWildcardDrain observation.drain}; flush = {renderScenarioFlush observation.flush}" },
    { name := "overlap-control-answered",
      holds := controlBound && countBOnControl == 1,
      detail := s!"the control delivery is {repr observation.control}; the parsed \
{repr overlapPatternB} SUB is {repr subB}; the control's own reply {repr controlReply} \
carries the b.* body {countBOnControl} time(s)" } ]

/-- Run the C8 scenario against one controlled peer. -/
private def runOverlap : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "SERVICE" executor
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.start
    (fun peer => overlapBody peer live)
  match outcome with
  | .error error => throw (IO.userError s!"the overlap scenario did not complete: {error}")
  | .ok observation => pure (overlapRelations observation)

/-- Run only the C8 scenario and report its relations. -/
private def runOverlapSelector : IO UInt32 := do
  try
    let allRelations ← runOverlap
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|overlap"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"overlap: {error}"

/-! ## The drain and cancellation scenarios (C7–C10, C15)

The first scenario uses a real loopback broker and the public request, service
and drain actions; it holds the counted publication callback at the service's
own test seam after the handler gate is released. The second and third use one
controlled loopback peer: the peer delivers requests to the recorded
subscription with a driver-chosen reply subject and records every publication
the responder sends, so a response for a particular request is identified by
that request's own reply field.

The three scenarios separate the observations: the first holds the handler and
then the publication callback; the second issues a request while the drain is
pending; the third closes the client while a handler is held and checks that a
later drain returns and that the cancelled request never publishes. -/

/-- The bound on a fixture gate or entry signal. -/
private def drainHandlerBound : Std.Time.Millisecond.Offset := 10000

/-- The bound on each drain, flush or close observation. -/
private def drainIoBound : Std.Time.Millisecond.Offset := 5000

/-- The bound on the final drain wait after an abrupt close. -/
private def drainAbruptBound : Std.Time.Millisecond.Offset := 5000

/-- The settled-probe window: drain still unresolved after this long. -/
private def drainPendingProbe : Std.Time.Millisecond.Offset := 200

/-- The peer-event bound. -/
private def drainEventBound : Nat := 5000

/-- The drain request's distinct late reply subject. -/
private def drainLateReply : String := "transport.leanin.service.drain.late.reply"

/-- The late request's payload. -/
private def drainLatePayload : ByteArray := "transport-leanin late request".toUTF8

/-- The fast control request's reply subject in the close scenario. -/
private def drainControlReply : String := "transport.leanin.service.drain.control.reply"

/-- The slow request's reply subject in the close scenario. -/
private def drainSlowReply : String := "transport.leanin.service.drain.slow.reply"

/-- Spawn a client computation on the driver's error channel, keeping its
handle so the driver can observe whether it has settled. -/
private def spawnClient {α : Type} (a : Task.EAsync Nats.Transport.LeanIn.ClientError α) :
    Task.EAsync IO.Error (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ClientError α)) :=
  liftA (LeanIn.Task.Async.spawn a)

/-- Whether a computation's handle is still unsettled. -/
private def taskPending {α : Type} (task : LeanIn.Task.Task α) :
    Task.EAsync IO.Error Bool := do
  let value ← liftIO (LeanIn.Task.Join.value? task.cell)
  return value.isNone

/-- Whether the peer recorded a publication on one exact reply subject. This is
the same detector for an accepted answer and for the absence of a refused
request's answer; the reply is the publication's subject or one of its later
fields, so a publication whose event carries its payload bytes is still read by
the same rule. -/
private def hasPublicationOnReply (events : List String) (reply : String) : Bool :=
  events.any fun event =>
    match event.splitOn "|" with
    | "PUB" :: _cid :: subject :: rest => subject == reply || rest.contains reply
    | "HPUB" :: _cid :: subject :: rest => subject == reply || rest.contains reply
    | _ => false

/-- The service's admitted-to-shell handoff gate names. -/
private def handoffSeamMode : String := "NATS_LEANIN_SERVICE_HANDOFF_TEST_MODE"

/-- The handoff gate's value. -/
private def handoffSeamGate : String := "NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE"

/-- Whether one seam currently holds the computation it guards. -/
private partial def awaitSeam (live : Runtime.Clock) (name : String) (value : String)
    (deadline : Nat) : Task.EAsync IO.Error Bool := do
  let current ← liftIO (IO.getEnv name)
  if current == some value then return true
  let now ← liftIO IO.monoMsNow
  if now ≥ deadline then return false
  let _ ← liftA (live.sleep 5)
  awaitSeam live name value deadline

/-- Await one gate cell's entry signal, bounded. -/
private def gateEntered (live : Runtime.Clock) (bound : Std.Time.Millisecond.Offset)
    (cell : LeanIn.Task.Sync.Semaphore) : Task.EAsync IO.Error Bool := do
  match ← waitBounded live bound (LeanIn.Task.Sync.Semaphore.acquire cell) with
  | some () => pure true
  | none => pure false

/-- Release both gate cells and clear any gate the service did not consume, so
no later scenario inherits a parked publication or fault callback. -/
private def clearGate (executor : Runtime.Executor 1024)
    (holder : IO.Ref (Option NatsTransport.Gate)) : IO Unit := do
  let release (gate : NatsTransport.Gate) : IO Unit := do
    LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
      (Runtime.sharedPush executor)
    LeanIn.Task.Sync.Semaphore.release gate.faultRelease
      (Runtime.sharedPush executor)
  match ← holder.get with
  | some gate => release gate
  | none => pure ()
  match ← NatsTransport.take with
  | some gate => release gate
  | none => pure ()

/-- Clear the handoff seam so no later scenario inherits the hold. -/
private def clearHandoffSeam : IO Unit := do
  Std.Async.System.setEnvVar handoffSeamMode ""
  Std.Async.System.setEnvVar handoffSeamGate ""

/-- What the handler-and-publication drain scenario observed. -/
private structure DrainGateObservation where
  /-- The public machine service's start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the public request was issued. -/
  requestIssued : Bool
  /-- Whether the drain machine entered. -/
  entered : Bool
  /-- Whether drain was still pending while the handler was held. -/
  pendingWhileHandler : Bool
  /-- Whether the publication seam reported its held callback. -/
  publicationHeld : Bool
  /-- Whether drain was still pending while the publication callback was held. -/
  pendingWhilePublication : Bool
  /-- Whether the request received this drain machine's answer. -/
  requestAnswered : Bool
  /-- The drain's settlement, `none` if it never returned. -/
  drainResult : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The public flush after drain. -/
  flush : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The public close after flush. -/
  close : Option (Except Nats.Transport.LeanIn.ClientError Unit)

/-- The handler-and-publication drain scenario on the executor. The request and
the drain are public actions against the loopback broker; the publication
callback is held by the service's own test seam, not by network backpressure. -/
private def drainGateBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (controls : NatsTransportLeanInTest.ServicePeers.DrainControls)
    (gateHolder : IO.Ref (Option NatsTransport.Gate)) (port : UInt16) :
    Task.EAsync IO.Error DrainGateObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the drain responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the drain caller client did not start: {error.message}")
    | .ok client => pure client
  let gate ← liftIO NatsTransport.arm
  liftIO (gateHolder.set (some gate))
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.startMachine responder controls
      [NatsTransportLeanInTest.ServicePeers.drainBundle]
      [NatsTransportLeanInTest.ServicePeers.drainSubject])
  match startResult with
  | .error error =>
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, requestIssued := false, entered := false,
             pendingWhileHandler := false, publicationHeld := false,
             pendingWhilePublication := false, requestAnswered := false,
             drainResult := none, flush := none, close := none }
  | .ok running =>
    let requestTask ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller
        NatsTransportLeanInTest.ServicePeers.drainSubject
        NatsTransportLeanInTest.ServicePeers.drainPayload
        concurrencySlowRequestTimeoutMs)
    let entered ← match ← waitBounded live drainHandlerBound
        (LeanIn.Task.Async.await controls.entered) with
      | some () => pure true
      | none => pure false
    let drainTask ← spawnClient (Nats.Transport.LeanIn.Service.Responder.drain running)
    let _ ← liftA (live.sleep 50)
    let pendingWhileHandler ← taskPending drainTask
    liftIO (LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush executor) ())
    let publicationHeld ← gateEntered live drainHandlerBound gate.publicationEntered
    unless publicationHeld do
      throw (IO.userError "the publication gate did not report entry")
    let pendingWhilePublication ← taskPending drainTask
    liftIO (LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
      (Runtime.sharedPush executor))
    let requestResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await requestTask)
    let drainResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await drainTask)
    let requestAnswered := match requestResult with
      | some (.ok (.ok message)) =>
        message.payload.toByteArray ==
          NatsTransportLeanInTest.ServicePeers.drainPayload ++
            NatsTransportLeanInTest.ServicePeers.drainAnswerSuffix
      | _ => false
    let flush ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.flush responder)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let close ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .ok (), requestIssued := true, entered, pendingWhileHandler,
             publicationHeld, pendingWhilePublication, requestAnswered, drainResult,
             flush, close }

/-- The handler-and-publication relations. -/
private def drainGateRelations (observation : DrainGateObservation) : List Relation :=
  let drainOk := match observation.drainResult with
    | some (.ok ()) => true
    | _ => false
  let flushOk := match observation.flush with
    | some (.ok ()) => true
    | _ => false
  let closeOk := match observation.close with
    | some (.ok ()) => true
    | _ => false
  [ { name := "drain-start",
      holds := observation.start.isOk && observation.requestIssued,
      detail := s!"{renderStart observation.start}; the public request was issued = \
{observation.requestIssued}" },
    { name := "drain-pending-handler",
      holds := observation.entered && observation.pendingWhileHandler,
      detail := s!"the drain machine entered = {observation.entered}; the drain was still \
pending while the handler was held = {observation.pendingWhileHandler}" },
    { name := "drain-pending-publication",
      holds := observation.publicationHeld && observation.pendingWhilePublication,
      detail := s!"the counted publication callback signalled its hold = \
{observation.publicationHeld}; the drain was still pending with that callback held = \
{observation.pendingWhilePublication}" },
    { name := "drain-returns-after-release", holds := drainOk && observation.requestAnswered,
      detail := s!"the drain returned without error = {drainOk}; the request received this \
machine's answer = {observation.requestAnswered}" },
    { name := "drain-post-flush", holds := flushOk,
      detail := s!"the public flush after drain succeeded = {flushOk}" },
    { name := "drain-post-close", holds := closeOk,
      detail := s!"the caller closed that same client after the flush = {closeOk}" } ]

/-- Run the handler-and-publication drain scenario against one real broker. -/
private def runDrainGate : IO (List Relation) := do
  let gate ← newTask Unit
  let entered ← newTask Unit
  let entries ← IO.mkRef 0
  let gateHolder ← IO.mkRef (none : Option NatsTransport.Gate)
  let controls : NatsTransportLeanInTest.ServicePeers.DrainControls :=
    { gate := gate, entered := entered, entries := entries }
  let outcome ←
    withBroker fun broker => do
      let hooks ← Runtime.Hooks.new
      let live := Runtime.Clock.live hooks
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      try Runtime.run executor (drainGateBody executor live controls gateHolder broker.port)
      finally
        clearGate executor gateHolder
        stopRuntime "SERVICE"
  match outcome with
  | .error error => throw (IO.userError s!"the drain gate scenario did not complete: {error}")
  | .ok observation => pure (drainGateRelations observation)

/-- What the admitted-to-shell handoff scenario observed. -/
private structure DrainHandoffObservation where
  /-- The public machine service's start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the public request was issued. -/
  requestIssued : Bool
  /-- Whether the handoff gate signalled its hold. -/
  gateEntered : Bool
  /-- Whether drain was still pending while the admitted request waited before
  the shell accepted it. -/
  pendingWhileHandoff : Bool
  /-- Whether the request received the drain machine's answer. -/
  requestAnswered : Bool
  /-- The drain's settlement, `none` if it never returned. -/
  drainResult : Option (Except Nats.Transport.LeanIn.ClientError Unit)

/-- The admitted-to-shell handoff scenario on the executor. The service starts
with the handoff seam set to `hold`, so the serving loop holds the entry the
core session scheduled before the shell accepts it. The driver calls the public
drain in that window, releases the gate, and observes the answer and the drain's
return. The machine's own gate is resolved before the request, so the handler
and its publication proceed normally once the handoff opens. -/
private def drainHandoffBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (controls : NatsTransportLeanInTest.ServicePeers.DrainControls) (port : UInt16) :
    Task.EAsync IO.Error DrainHandoffObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain-handoff" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the handoff responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the handoff caller client did not start: {error.message}")
    | .ok client => pure client
  liftIO (Std.Async.System.setEnvVar handoffSeamMode "hold")
  liftIO (Std.Async.System.setEnvVar handoffSeamGate "")
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.startMachine responder controls
      [NatsTransportLeanInTest.ServicePeers.drainBundle]
      [NatsTransportLeanInTest.ServicePeers.drainSubject])
  match startResult with
  | .error error =>
    liftIO clearHandoffSeam
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, requestIssued := false, gateEntered := false,
             pendingWhileHandoff := false, requestAnswered := false, drainResult := none }
  | .ok running =>
    liftIO (LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush executor) ())
    let requestTask ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller
        NatsTransportLeanInTest.ServicePeers.drainSubject
        NatsTransportLeanInTest.ServicePeers.drainPayload
        concurrencySlowRequestTimeoutMs)
    let gateEntered ← awaitSeam live handoffSeamGate "entered"
      ((← liftIO IO.monoMsNow) + drainEventBound * 2)
    let drainTask ← spawnClient (Nats.Transport.LeanIn.Service.Responder.drain running)
    let _ ← liftA (live.sleep drainPendingProbe)
    let pendingWhileHandoff ← taskPending drainTask
    liftIO (Std.Async.System.setEnvVar handoffSeamGate "released")
    let requestResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await requestTask)
    let drainResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await drainTask)
    let requestAnswered := match requestResult with
      | some (.ok (.ok message)) =>
        message.payload.toByteArray ==
          NatsTransportLeanInTest.ServicePeers.drainPayload ++
            NatsTransportLeanInTest.ServicePeers.drainAnswerSuffix
      | _ => false
    liftIO clearHandoffSeam
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .ok (), requestIssued := true, gateEntered, pendingWhileHandoff,
             requestAnswered, drainResult }

/-- The admitted-to-shell handoff relations: the drain was pending while the
scheduled entry waited for the shell, and after the gate released the request
was answered and the drain returned. -/
private def drainHandoffRelations (observation : DrainHandoffObservation) : List Relation :=
  let drainOk := match observation.drainResult with
    | some (.ok ()) => true
    | _ => false
  [ { name := "handoff-start",
      holds := observation.start.isOk && observation.requestIssued,
      detail := s!"{renderStart observation.start}; the public request was issued = \
{observation.requestIssued}" },
    { name := "handoff-gate-entered", holds := observation.gateEntered,
      detail := s!"the admitted-to-shell handoff gate reported its hold = \
{observation.gateEntered}" },
    { name := "drain-pending-handoff",
      holds := observation.gateEntered && observation.pendingWhileHandoff,
      detail := s!"the handoff gate held = {observation.gateEntered}; the drain was still \
pending before the shell accepted the entry = {observation.pendingWhileHandoff}" },
    { name := "handoff-request-answered", holds := observation.requestAnswered,
      detail := s!"the request received this machine's answer after the handoff opened = \
{observation.requestAnswered}" },
    { name := "handoff-drain-returns", holds := drainOk,
      detail := s!"the responder drain returned without error = \
{drainOk}" } ]
/-- Run the admitted-to-shell handoff scenario against one real broker. -/
private def runDrainHandoff : IO (List Relation) := do
  let gate ← newTask Unit
  let entered ← newTask Unit
  let entries ← IO.mkRef 0
  let controls : NatsTransportLeanInTest.ServicePeers.DrainControls :=
    { gate := gate, entered := entered, entries := entries }
  let outcome ← try
    withBroker fun broker => do
      let hooks ← Runtime.Hooks.new
      let live := Runtime.Clock.live hooks
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      try Runtime.run executor (drainHandoffBody executor live controls broker.port)
      finally stopRuntime "SERVICE"
  finally
    clearHandoffSeam
  match outcome with
  | .error error => throw (IO.userError s!"the drain handoff scenario did not complete: {error}")
  | .ok observation => pure (drainHandoffRelations observation)

/-- What the late-request drain scenario observed. -/
private structure DrainLateObservation where
  start : Except Nats.Transport.LeanIn.ClientError Unit
  firstDelivered : Bool
  entered : Bool
  pendingBeforeLate : Bool
  lateDelivered : Bool
  /-- The handler entries the drain machine took after the late request arrived. -/
  entriesAfterLate : Nat
  /-- The late request's own reply received no publication. -/
  lateAnswered : Bool
  /-- The accepted request's publication, the same detector's control. -/
  controlAnswered : Bool
  drainResult : Option (Except Nats.Transport.LeanIn.ClientError Unit)

/-- The late-request scenario on the executor. -/
private def drainLateBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (hooks : Runtime.Hooks)
    (controls : NatsTransportLeanInTest.ServicePeers.DrainControls) (port : UInt16) :
    Task.EAsync IO.Error DrainLateObservation := do
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain-late" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the late-request responder client did not start: {error.message}")
    | .ok client => pure client
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.startMachine responder controls
      [NatsTransportLeanInTest.ServicePeers.drainBundle]
      [NatsTransportLeanInTest.ServicePeers.drainSubject])
  match startResult with
  | .error error =>
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, firstDelivered := false, entered := false,
             pendingBeforeLate := false, lateDelivered := false,
             entriesAfterLate := 0, lateAnswered := false,
             controlAnswered := false, drainResult := none }
  | .ok running =>
    let _ ← awaitPeerEvents live peer.events
      (fun events => hasSubscription events
        NatsTransportLeanInTest.ServicePeers.drainSubject)
      ((← liftIO IO.monoMsNow) + drainEventBound)
    let firstDelivered ← NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
      NatsTransportLeanInTest.ServicePeers.drainSubject
      NatsTransportLeanInTest.ServicePeers.drainReply
      NatsTransportLeanInTest.ServicePeers.drainPayload
    let entered ← match ← waitBounded live drainHandlerBound
        (LeanIn.Task.Async.await controls.entered) with
      | some () => pure true
      | none => pure false
    let drainTask ← spawnClient (Nats.Transport.LeanIn.Service.Responder.drain running)
    let _ ← liftA (live.sleep 50)
    let pendingBeforeLate ← taskPending drainTask
    let lateDelivered ← NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
      NatsTransportLeanInTest.ServicePeers.drainSubject drainLateReply drainLatePayload
    let _ ← liftA (live.sleep drainPendingProbe)
    let entriesAfterLate ← liftIO (controls.entries.get)
    liftIO (LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush executor) ())
    let drainResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await drainTask)
    let events ← awaitPeerEvents live peer.events
      (fun events => hasPublicationOnReply events
          NatsTransportLeanInTest.ServicePeers.drainReply &&
        hasPublicationOnReply events drainLateReply)
      ((← liftIO IO.monoMsNow) + drainEventBound * 2)
    let lateAnswered := hasPublicationOnReply events drainLateReply
    let controlAnswered := hasPublicationOnReply events
      NatsTransportLeanInTest.ServicePeers.drainReply
    match ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder) with
    | _ => pure ()
    return { start := .ok (), firstDelivered, entered, pendingBeforeLate,
             lateDelivered, entriesAfterLate, lateAnswered, controlAnswered, drainResult }

/-- The late-request relations: the drain was pending, the late request did not
enter the handler or publish, and the same-run publication detector fired for
the accepted request. -/
private def drainLateRelations (observation : DrainLateObservation) : List Relation :=
  [ { name := "late-start", holds := observation.start.isOk && observation.firstDelivered,
      detail := s!"{renderStart observation.start}; the accepted request was delivered = \
{observation.firstDelivered}" },
    { name := "late-drain-pending",
      holds := observation.entered && observation.pendingBeforeLate,
      detail := s!"the accepted request entered its handler = {observation.entered}; the drain \
was still pending before the late request = {observation.pendingBeforeLate}" },
    { name := "late-request-not-handled",
      holds := observation.lateDelivered && observation.entriesAfterLate == 1,
      detail := s!"the late request was delivered = {observation.lateDelivered}; the drain \
machine took {observation.entriesAfterLate} handler entr(y/ies), so only the accepted \
request entered a handler" },
    { name := "late-request-no-response",
      holds := observation.lateDelivered && !observation.lateAnswered,
      detail := s!"the late request's own reply field received a publication = \
{observation.lateAnswered}" },
    { name := "late-request-control-published",
      holds := observation.controlAnswered,
      detail := s!"the same publication detector fired for the accepted request's reply = \
{observation.controlAnswered}" },
    { name := "late-drain-returns",
      holds := match observation.drainResult with
        | some (.ok ()) => true
        | _ => false,
      detail := "the drain returns after the accepted work releases" } ]

/-- Run the late-request drain scenario against one controlled peer. -/
private def runDrainLate : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let gate ← newTask Unit
  let entered ← newTask Unit
  let entries ← IO.mkRef 0
  let controls : NatsTransportLeanInTest.ServicePeers.DrainControls :=
    { gate := gate, entered := entered, entries := entries }
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "SERVICE" executor
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.start
    (fun peer => drainLateBody executor live peer hooks controls peer.port)
  match outcome with
  | .error error => throw (IO.userError s!"the late-request drain scenario did not complete: {error}")
  | .ok observation => pure (drainLateRelations observation)

/-- What the abrupt-close cancellation scenario observed. -/
private structure DrainCancelObservation where
  start : Except Nats.Transport.LeanIn.ClientError Unit
  controlDelivered : Bool
  controlPublished : Bool
  slowDelivered : Bool
  entered : Bool
  /-- The public close while the slow handler is still held. -/
  closeResult : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The drain after the close. -/
  drainResult : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- Whether the drain was still pending when the driver's bound expired. -/
  drainPending : Bool
  /-- The cancelled request's reply received no publication. -/
  slowPublished : Bool

/-- The abrupt-close scenario on the executor. -/
private def drainCancelBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (hooks : Runtime.Hooks)
    (controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls) (port : UInt16) :
    Task.EAsync IO.Error DrainCancelObservation := do
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain-cancel" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the cancellation responder client did not start: {error.message}")
    | .ok client => pure client
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.startMachine responder controls
      [NatsTransportLeanInTest.ServicePeers.fastBundle,
       NatsTransportLeanInTest.ServicePeers.slowBundle]
      [NatsTransportLeanInTest.ServicePeers.fastSubject,
       NatsTransportLeanInTest.ServicePeers.slowSubject])
  match startResult with
  | .error error =>
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, controlDelivered := false, controlPublished := false,
             slowDelivered := false, entered := false, closeResult := none,
             drainResult := none, drainPending := false, slowPublished := false }
  | .ok running =>
    let _ ← awaitPeerEvents live peer.events
      (fun events =>
        hasSubscription events NatsTransportLeanInTest.ServicePeers.fastSubject &&
        hasSubscription events NatsTransportLeanInTest.ServicePeers.slowSubject)
      ((← liftIO IO.monoMsNow) + drainEventBound)
    let controlDelivered ← NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
      NatsTransportLeanInTest.ServicePeers.fastSubject drainControlReply
      NatsTransportLeanInTest.ServicePeers.fastRequestPayload
    let controlEvents ← awaitPeerEvents live peer.events
      (fun events => hasPublicationOnReply events drainControlReply)
      ((← liftIO IO.monoMsNow) + drainEventBound)
    let controlPublished := hasPublicationOnReply controlEvents drainControlReply
    let slowDelivered ← NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
      NatsTransportLeanInTest.ServicePeers.slowSubject drainSlowReply
      NatsTransportLeanInTest.ServicePeers.slowRequestPayload
    let entered ← match ← waitBounded live drainHandlerBound
        (LeanIn.Task.Async.await controls.entered) with
      | some () => pure true
      | none => pure false
    let closeResult ← waitBounded live drainIoBound
      (Nats.Transport.LeanIn.Client.close responder)
    let drainTask ← spawnClient (Nats.Transport.LeanIn.Service.Responder.drain running)
    let drainResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await drainTask)
    let drainPending := drainResult.isNone
    -- Only release the held handler after the drain bound expires, so a drain
    -- that returned did so because cancellation settled the accepted unit.
    liftIO (LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush executor) ())
    -- Observe the cancelled request's own reply field for the whole post-release
    -- bound: the control publication is already logged, so waiting on it would
    -- sample the log before a late slow reply could arrive.
    let events ← awaitPeerEvents live peer.events
      (fun events => hasPublicationOnReply events drainSlowReply)
      ((← liftIO IO.monoMsNow) + drainEventBound)
    let slowPublished := hasPublicationOnReply events drainSlowReply
    return { start := .ok (), controlDelivered, controlPublished,
             slowDelivered, entered, closeResult, drainResult, drainPending, slowPublished }

/-- The abrupt-close relations: the control published, close returned while the
slow handler was held, the later drain returned with the handler still held,
and the cancelled request never published. -/
private def drainCancelRelations (observation : DrainCancelObservation) : List Relation :=
  let closeOk := match observation.closeResult with
    | some (.ok ()) => true
    | _ => false
  let drainOk := match observation.drainResult with
    | some (.ok ()) => true
    | _ => false
  [ { name := "cancel-start",
      holds := observation.start.isOk && observation.controlDelivered &&
        observation.slowDelivered,
      detail := s!"{renderStart observation.start}; the control and slow requests were \
delivered = {observation.controlDelivered}/{observation.slowDelivered}" },
    { name := "cancel-control-published",
      holds := observation.controlPublished,
      detail := s!"the non-cancelled control request was published = \
{observation.controlPublished}" },
    { name := "close-returns-while-handler-held",
      holds := observation.entered && closeOk,
      detail := s!"the slow handler entered = {observation.entered}; the public close \
returned before the handler's gate was released = {closeOk}" },
    { name := "cancel-drain-returns-while-held",
      holds := drainOk && !observation.drainPending,
      detail := s!"the drain after close returned while the handler was still held = {drainOk}" },
    { name := "cancel-no-answer",
      holds := !observation.slowPublished,
      detail := s!"the cancelled request's own reply field received a publication = \
{observation.slowPublished}" } ]

/-- Run the abrupt-close cancellation scenario against one controlled peer. -/
private def runDrainCancel : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let gate ← newTask Unit
  let entered ← newTask Unit
  let controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls :=
    { gate := gate, entered := entered }
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runPeerOnOwnerLoop "SERVICE" executor
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.start
    (fun peer => drainCancelBody executor live peer hooks controls peer.port)
  match outcome with
  | .error error => throw (IO.userError s!"the cancellation scenario did not complete: {error}")
  | .ok observation => pure (drainCancelRelations observation)

/-! ## D5: same-Episode progress during a held owner-batch publication

The responder serves two exact subjects on one `Service.start` responder
episode. The first request's handler queues two side publications and returns
its answer; with the publication gate armed, the owner return-batch computation
parks before the first queued publication. While that gate is held, the driver
issues a second request on the caller to the same responder episode. The second
handler signals a test-owned entry and completion cell and returns an immediate
distinct answer. Before the second request the driver arms public
`Responder.nextFault` with one step on its own context, requiring that step to
park on the open empty fault queue and retaining its exact handle, then races
the second handler's entry cell against that same handle's completion: on a
live owner the entry cell wins while the armed read remains parked; a
connection stopped by the owner closes the fault queue and resolves the same
handle `none` first, which fails the relation deterministically. After handler
completion and held trace polling the driver samples the same handle's
`Task.Join.value?` at the release checkpoint immediately before releasing the
publication gate, requiring it still unresolved; it also samples that the
second request remains unanswered and that no responder publication appears
while held, then releases one permit per publication attempt and observes both
answers in wire order on the responder connection. This scenario claims same-Episode read and owner-lane
handler-admission progress while the batch is held, not that the second
handler's return submission had already queued before release; queued-return
admission is pinned by the `return-queued` contract. -/

/-- The exact subject the held-batch handler serves. -/
private def drainBatchSubject : String := "transport.leanin.service.drain.batch"

/-- The second subject served by the same responder episode for the held-batch
case. -/
private def drainBatchSecondSubject : String :=
  "transport.leanin.service.drain.batch.second"

/-- The first queued side publication's subject. -/
private def drainBatchSideA : String := "transport.leanin.service.drain.batch.side.a"

/-- The second queued side publication's subject. -/
private def drainBatchSideB : String := "transport.leanin.service.drain.batch.side.b"

/-- The held-batch request's payload. -/
private def drainBatchPayload : ByteArray := "transport-leanin held batch request".toUTF8

/-- The second request's payload. -/
private def drainBatchSecondPayload : ByteArray :=
  "transport-leanin held batch second request".toUTF8

/-- The answer's added bytes. -/
private def drainBatchSuffix : ByteArray := " | batch".toUTF8

/-- The second answer's added bytes. -/
private def drainBatchSecondSuffix : ByteArray := " | batch second".toUTF8

/-- The first queued side publication's bytes. -/
private def drainBatchSidePayloadA : ByteArray := "transport-leanin held batch side a".toUTF8

/-- The second queued side publication's bytes. -/
private def drainBatchSidePayloadB : ByteArray := "transport-leanin held batch side b".toUTF8

/-- The held-batch handler's contract: every payload is taken and the answer is
this request's bytes plus the batch suffix. -/
private def drainBatchContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ drainBatchSuffix

/-- The second handler's contract: every payload is taken and the answer is this
request's bytes plus the second suffix. -/
private def drainBatchSecondContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ drainBatchSecondSuffix

/-- The held-batch handler: queue two side publications, then answer. -/
private def drainBatchHandler : Nats.Service.Handler where
  subject := drainBatchSubject
  contract := drainBatchContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ drainBatchSuffix }, rfl⟩
  respondWithPublish := fun publish payload _ _ => do
    publish drainBatchSideA drainBatchSidePayloadA
    publish drainBatchSideB drainBatchSidePayloadB
    pure ⟨{ headers := none, bytes := payload ++ drainBatchSuffix }, rfl⟩

/-- The second handler on the same responder episode: signal entry and
completion cells, then return an immediate distinct answer. -/
private def drainBatchSecondHandler
    (push : LeanIn.Task.Item → BaseIO Unit)
    (entered completed : LeanIn.Task.Join Unit) :
    Nats.Service.Handler where
  subject := drainBatchSecondSubject
  contract := drainBatchSecondContract
  respond := fun payload _ _ => do
    let _ ← LeanIn.Task.Join.resolveFirst? entered push ()
    let response := payload ++ drainBatchSecondSuffix
    let _ ← LeanIn.Task.Join.resolveFirst? completed push ()
    pure ⟨{ headers := none, bytes := response }, by
      simp [drainBatchSecondContract, response]⟩

/-- The service routing the two held-batch subjects to their handlers on one
responder episode. -/
private def drainBatchService
    (push : LeanIn.Task.Item → BaseIO Unit)
    (secondEntered secondCompleted : LeanIn.Task.Join Unit) :
    Nats.Service.Service where
  handlerFor := fun key =>
    if key = drainBatchSubject then some drainBatchHandler
    else if key = drainBatchSecondSubject then
      some (drainBatchSecondHandler push secondEntered secondCompleted)
    else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases h1 : key = drainBatchSubject
    · simp [h1] at h
      cases h
      rw [h1]
      rfl
    · by_cases h2 : key = drainBatchSecondSubject
      · simp [h2] at h
        cases h
        rw [h2]
        rfl
      · simp [h1, h2] at h

/-- The two caller request rows when the held trace carries both requests on the
same accepted connection and no responder publication. -/
private def drainBatchHeldRequests (rows : List TraceRow) :
    Option (Publication × Publication) :=
  let publications := rows.filterMap TraceRow.publication
  match publications.find? (fun publication =>
      publication.subject == drainBatchSubject && publication.reply.isSome) with
  | none => none
  | some first =>
    match publications.find? (fun publication =>
        publication.subject == drainBatchSecondSubject && publication.reply.isSome) with
    | none => none
    | some second =>
      let callerCid := first.cid
      let onlyRequests := publications.all fun publication =>
        publication.cid == callerCid && publication.reply.isSome &&
          ((publication.subject == drainBatchSubject &&
              publication.reply == first.reply) ||
            (publication.subject == drainBatchSecondSubject &&
              publication.reply == second.reply))
      if first.cid == second.cid && onlyRequests then some (first, second) else none

/-- Whether the post-release trace carries the two queued side publications in
order before the first answer, and the second answer afterwards, all on the
responder's distinct episode connection. -/
private def drainBatchOrdered (heldRows rows : List TraceRow) : Bool :=
  match drainBatchHeldRequests heldRows with
  | none => false
  | some (firstReq, secondReq) =>
    match firstReq.reply, secondReq.reply with
    | some reply1, some reply2 =>
      let heldPubs := heldRows.filterMap TraceRow.publication
      let publications := rows.filterMap TraceRow.publication
      let answerRows1 := publications.filter (fun publication =>
        publication.subject == reply1)
      let answerRows2 := publications.filter (fun publication =>
        publication.subject == reply2)
      match answerRows1, answerRows2 with
      | [answer1], [answer2] =>
        let episodeConnection := answer1.cid
        let sideRowsA := publications.filter (fun publication =>
          publication.subject == drainBatchSideA && publication.reply.isNone &&
            publication.size == drainBatchSidePayloadA.size &&
            publication.cid == episodeConnection)
        let sideRowsB := publications.filter (fun publication =>
          publication.subject == drainBatchSideB && publication.reply.isNone &&
            publication.size == drainBatchSidePayloadB.size &&
            publication.cid == episodeConnection)
        let firstAnswerOk := answer1.reply.isNone && answer1.headerSize == 0 &&
          answer1.size == (drainBatchPayload ++ drainBatchSuffix).size &&
          episodeConnection != firstReq.cid
        let secondAnswerOk := answer2.reply.isNone && answer2.headerSize == 0 &&
          answer2.size == (drainBatchSecondPayload ++ drainBatchSecondSuffix).size &&
          answer2.cid == episodeConnection
        let request1Index := publications.findIdx? (fun publication =>
          publication.subject == drainBatchSubject && publication.reply == some reply1)
        let request2Index := publications.findIdx? (fun publication =>
          publication.subject == drainBatchSecondSubject &&
            publication.reply == some reply2)
        let sideIndexA := publications.findIdx? (fun publication =>
          publication.subject == drainBatchSideA && publication.reply.isNone &&
            publication.size == drainBatchSidePayloadA.size &&
            publication.cid == episodeConnection)
        let sideIndexB := publications.findIdx? (fun publication =>
          publication.subject == drainBatchSideB && publication.reply.isNone &&
            publication.size == drainBatchSidePayloadB.size &&
            publication.cid == episodeConnection)
        let answerIndex1 := publications.findIdx? (fun publication =>
          publication.subject == reply1)
        let answerIndex2 := publications.findIdx? (fun publication =>
          publication.subject == reply2)
        let secondAnswerAbsentWhileHeld :=
          !(heldPubs.any fun publication => publication.subject == reply2)
        let ordered := match request1Index, request2Index, sideIndexA, sideIndexB,
            answerIndex1, answerIndex2 with
          | some request1At, some request2At, some firstAt, some secondAt,
              some answer1At, some answer2At =>
            request1At < request2At && request2At < firstAt && firstAt < secondAt &&
              secondAt < answer1At && answer1At < answer2At
          | _, _, _, _, _, _ => false
        sideRowsA.length == 1 && sideRowsB.length == 1 &&
          answerRows1.length == 1 && answerRows2.length == 1 &&
          episodeConnection != firstReq.cid && firstAnswerOk && secondAnswerOk &&
          secondAnswerAbsentWhileHeld && ordered
      | _, _ => false
    | _, _ => false

/-- Start a real `Responder.nextFault` read and execute exactly one of its steps
on the driver's own context, returning the handle its continuation resolves and
whether that step parked.

`nextFault` calls its continuation only when it has a fault or the queue's end,
so a step that returns without delivering inspected the queue, found it open and
empty, and registered the reader as a waiter. No producer exists at this point
(the failing requests are issued only afterwards), so the registration is
observed by the step's return alone, with no sleep and no scheduler assumption.

The reader registers under the driver's own cancellation token and the returned
handle carries that same token, so the parked reader stays live until the
driver's run ends while the earlier bounded read's waiter, dead once its
deadline fired, is pruned by the queue before any later fault is scheduled. -/
private def parkFaultRead
    (responder : Nats.Transport.LeanIn.Service.Responder) :
    LeanIn.Task.Async (LeanIn.Task.Task (Option String) × Bool) :=
  ⟨fun k ctx => do
    let cell ← LeanIn.Task.Join.new
    let delivered ← IO.mkRef false
    (Nats.Transport.LeanIn.Service.Responder.nextFault responder).step
      (fun result ctx' => do
        delivered.set true
        LeanIn.Task.Join.resolve cell ctx'.resume result)
      ctx
    let ran ← delivered.get
    k (⟨cell, ctx.cancel⟩, !ran) ctx⟩

/-- What the held-batch scenario observed through the public routes. -/
private structure DrainBatchObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the publication gate reported its hold. -/
  gateEntered : Bool
  /-- Which side of the entry/nextFault liveness race resolved first while held:
  `"entered"`, `"none"` from `Responder.nextFault`, or `"fault"`. -/
  raceWinner : String
  /-- Whether the armed `nextFault` read handle was still unresolved at the
  release checkpoint after handler completion and held trace polling. -/
  nextFaultPendingWhileHeld : Bool
  /-- Whether the second handler entered while the gate was held. -/
  secondEnteredWhileHeld : Bool
  /-- Whether the second handler completed while the gate was held. -/
  secondCompletedWhileHeld : Bool
  /-- Whether the second request was still unanswered while the gate was held. -/
  secondPendingWhileHeld : Bool
  /-- The broker trace read while the gate was still held. -/
  heldRows : List TraceRow
  /-- The first request's settlement after the gate was released. -/
  firstResult : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The second request's settlement after the gate was released. -/
  secondResult : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The broker trace read after the release and both answers. -/
  rows : List TraceRow

/-- The held-batch scenario on the executor: one responder episode serves two
subjects; the first request's owner-batch publication gate is held while the
second request is admitted on the same episode, signals entry/completion and
returns its distinct answer; then the gate releases one permit per publication
attempt and both answers preserve the queued-before-answer order. -/
private def drainBatchBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (gateHolder : IO.Ref (Option NatsTransport.Gate)) (broker : Broker) :
    Task.EAsync IO.Error DrainBatchObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000,
      inboxId := "drain-batch" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the held-batch responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the held-batch caller client did not start: {error.message}")
    | .ok client => pure client
  let gate ← liftIO NatsTransport.arm
  liftIO (gateHolder.set (some gate))
  let secondEntered ← liftIO (LeanIn.Task.Join.new (α := Unit))
  let secondCompleted ← liftIO (LeanIn.Task.Join.new (α := Unit))
  let push := Runtime.sharedPush executor
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.start responder
      (drainBatchService push secondEntered secondCompleted)
      [drainBatchSubject, drainBatchSecondSubject])
  match startResult with
  | .error error =>
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, gateEntered := false, raceWinner := "",
             nextFaultPendingWhileHeld := false,
             secondEnteredWhileHeld := false, secondCompletedWhileHeld := false,
             secondPendingWhileHeld := false, heldRows := [], firstResult := none,
             secondResult := none, rows := [] }
  | .ok running =>
    let firstTask ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller drainBatchSubject drainBatchPayload
        concurrencySlowRequestTimeoutMs)
    let holdEntered ← gateEntered live drainHandlerBound gate.publicationEntered
    unless holdEntered do
      throw (IO.userError "the publication gate did not report entry")
    let raceWinner ← liftIO (LeanIn.Task.Join.new (α := String))
    let (nextFaultTask, nextFaultParked) ← liftA (parkFaultRead running)
    unless nextFaultParked do
      throw (IO.userError
        "the armed nextFault read did not park on the open fault queue")
    let enteredWatcher : LeanIn.Task.Async Unit :=
      show LeanIn.Task.Async Unit from
        ⟨fun k ctx => LeanIn.Task.Join.onReady secondEntered ctx fun _ ctx' => do
          let _ ← LeanIn.Task.Join.resolveFirst? raceWinner push "entered"
          k () ctx'⟩
    let nextFaultWatcher : LeanIn.Task.Async Unit :=
      show LeanIn.Task.Async Unit from
        ⟨fun k ctx => LeanIn.Task.Join.onReady nextFaultTask.cell ctx fun outcome ctx' => do
          let tag := match outcome with
            | some _ => "fault"
            | none => "none"
          let _ ← LeanIn.Task.Join.resolveFirst? raceWinner push tag
          k () ctx'⟩
    let _ ← liftA (LeanIn.Task.Async.spawn enteredWatcher)
    let _ ← liftA (LeanIn.Task.Async.spawn nextFaultWatcher)
    let secondTask ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller drainBatchSecondSubject
        drainBatchSecondPayload concurrencySlowRequestTimeoutMs)
    let raceWinnerValue ← liftA
      (show LeanIn.Task.Async String from
        ⟨fun k ctx => LeanIn.Task.Join.onReady raceWinner ctx k⟩)
    let secondEnteredWhileHeld := raceWinnerValue == "entered"
    let secondCompletedWhileHeld ← if secondEnteredWhileHeld then do
        let _ ← liftA
          (show LeanIn.Task.Async Unit from
            ⟨fun k ctx => LeanIn.Task.Join.onReady secondCompleted ctx k⟩)
        pure true
      else pure false
    let heldRows ← liftIO do
      pollTraceUntil broker ((← IO.monoMsNow) + drainEventBound)
        (fun rows => (drainBatchHeldRequests rows).isSome)
    let nextFaultValueAtRelease ← liftIO
      (LeanIn.Task.Join.value? nextFaultTask.cell)
    let nextFaultPendingWhileHeld := nextFaultValueAtRelease.isNone
    let secondPendingWhileHeld ← taskPending secondTask
    -- One permit per publication attempt: the two queued side publications and
    -- the first answer for the held batch, then the second answer.
    liftIO (LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
      (Runtime.sharedPush executor))
    liftIO (LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
      (Runtime.sharedPush executor))
    liftIO (LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
      (Runtime.sharedPush executor))
    liftIO (LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
      (Runtime.sharedPush executor))
    let firstResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await firstTask)
    let secondResult ← waitBounded live drainAbruptBound (LeanIn.Task.Async.await secondTask)
    let rows ← liftIO do
      match drainBatchHeldRequests heldRows with
      | none => pure heldRows
      | some (firstReq, secondReq) =>
        match firstReq.reply, secondReq.reply with
        | some reply1, some reply2 =>
          pollTraceUntil broker ((← IO.monoMsNow) + drainEventBound * 2)
            (fun rows =>
              let publications := rows.filterMap TraceRow.publication
              publications.any (fun publication => publication.subject == drainBatchSideA) &&
              publications.any (fun publication => publication.subject == drainBatchSideB) &&
              publications.any (fun publication => publication.subject == reply1) &&
              publications.any (fun publication => publication.subject == reply2))
        | _, _ => pure heldRows
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .ok (), gateEntered := holdEntered, raceWinner := raceWinnerValue,
             nextFaultPendingWhileHeld, secondEnteredWhileHeld, secondCompletedWhileHeld,
             secondPendingWhileHeld, heldRows, firstResult, secondResult, rows }

/-- The held-batch relations: same-episode read and owner-lane handler-admission
progress while the batch is held, and queued-before-answer followed by the
second answer after release. -/
private def drainBatchRelations (observation : DrainBatchObservation) :
    List Relation :=
  let heldAbsent := (drainBatchHeldRequests observation.heldRows).isSome
  let ordered := drainBatchOrdered observation.heldRows observation.rows
  let firstAnswered := match observation.firstResult with
    | some (.ok (.ok message)) =>
      message.payload.toByteArray == drainBatchPayload ++ drainBatchSuffix &&
        message.headers == none
    | _ => false
  let secondAnswered := match observation.secondResult with
    | some (.ok (.ok message)) =>
      message.payload.toByteArray == drainBatchSecondPayload ++ drainBatchSecondSuffix &&
        message.headers == none
    | _ => false
  [ { name := "same-episode-progress-while-batch-held",
      holds := observation.gateEntered && observation.raceWinner == "entered" &&
        observation.nextFaultPendingWhileHeld && observation.secondEnteredWhileHeld &&
        observation.secondCompletedWhileHeld && observation.secondPendingWhileHeld &&
        heldAbsent,
      detail := s!"{renderStart observation.start}; the publication gate held = \
{observation.gateEntered}; liveness race winner = {repr observation.raceWinner} (expected \
\"entered\"), armed nextFault read unresolved at release checkpoint = \
{observation.nextFaultPendingWhileHeld}; while held \
the second handler entered = {observation.secondEnteredWhileHeld} and completed = \
{observation.secondCompletedWhileHeld}; the second request remained unanswered = \
{observation.secondPendingWhileHeld}; the held trace carried both caller requests and no \
responder publication = {heldAbsent}" },
    { name := "queued-before-answer-after-release",
      holds := observation.gateEntered && observation.secondEnteredWhileHeld &&
        observation.secondPendingWhileHeld && heldAbsent && firstAnswered &&
        secondAnswered && ordered,
      detail := s!"the second handler entered while held = \
{observation.secondEnteredWhileHeld} and its request remained unanswered = \
{observation.secondPendingWhileHeld} with no held responder publication = {heldAbsent}; after \
release the first request received this handler's answer = {firstAnswered}, the second request \
received its distinct answer = {secondAnswered}; the parsed trace carried both queued side \
publications in order before the first answer and the second answer after release on the \
responder's distinct connection = {ordered}" } ]

/-- Run the held-batch scenario against one real broker. -/
private def runDrainBatch : IO (List Relation) := do
  let gateHolder ← IO.mkRef (none : Option NatsTransport.Gate)
  let outcome ← withBroker fun broker => do
    let hooks ← Runtime.Hooks.new
    let live := Runtime.Clock.live hooks
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    try Runtime.run executor (drainBatchBody executor live gateHolder broker)
    finally
      clearGate executor gateHolder
      stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the held-batch drain scenario did not complete: {error}")
  | .ok observation => pure (drainBatchRelations observation)

/-! ## D6: a blocking handler body keeps the sibling and owner loop live

The public `Service.start` route runs `IO` handler bodies off the responder's
owner lane. With two exact subjects on one service, the first request's handler
body announces entry on a driver-controlled gate and busy-waits there; while it
is held, the second request is issued and must receive its own sibling answer.
The driver samples that the first request is still pending and the gate is not
released, releases the gate, and observes the first request complete with its
own answer. The service route's owner thread is internal to the responder, so
the offload is pinned through the sibling-progress pair rather than a
thread-identity relation. -/

/-- The core service routing the two offload subjects to their handlers. -/
private def offloadService
    (gate : NatsTransportLeanInTest.ServicePeers.SpinGate)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (answers : Std.Mutex (List ByteArray)) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject then
      some (NatsTransportLeanInTest.ServicePeers.offloadBlockingHandler gate push)
    else if key = NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject then
      some (NatsTransportLeanInTest.ServicePeers.offloadSiblingHandler answers)
    else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases blocking : key = NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject
    · simp [blocking] at h
      cases h
      rw [blocking]
      rfl
    · by_cases sibling : key = NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject
      · simp [blocking, sibling] at h
        cases h
        rw [sibling]
        rfl
      · simp [blocking, sibling] at h

/-- What the offload scenario observed through the public service route. -/
private structure OffloadObservation where
  /-- The public service `start` result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the first (blocking) request was issued. -/
  firstIssued : Bool
  /-- Whether the blocking handler announced entry on the gate. -/
  entered : Bool
  /-- Whether the second (sibling) request was issued. -/
  secondIssued : Bool
  /-- Whether the first request was still pending when the sibling was sampled. -/
  firstPendingAtSample : Bool
  /-- Whether the blocking gate was still unreleased at that sample. -/
  gateReleasedAtSample : Bool
  /-- The sibling request's settlement, when it settled within the bound. -/
  siblingResult : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The answers the sibling handler recorded before returning them. -/
  siblingRecorded : List ByteArray
  /-- The first request's settlement after the gate release. -/
  firstResult : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)

/-- Whether a request settled with exactly the expected answer bytes. -/
private def offloadResultMatches
    (result : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) => message.payload.toByteArray == expected
  | _ => false

/-- Render one request settlement for a relation detail. -/
private def renderOffloadResult
    (result : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)) : String :=
  match result with
  | some (.ok request) => renderRequest (some request)
  | some (.error error) => s!"the request client failed: {error.message}"
  | none => "the request did not settle within the bound"

/-- The offload scenario on the executor: start the two-handler service, issue
the blocking request, wait for gate entry, issue the sibling request while the
blocking handler is held, sample the first request and gate before release,
release the gate, and observe the first request's answer. -/
private def offloadBody (executor : Runtime.Executor 1024) (live : Runtime.Clock)
    (gate : NatsTransportLeanInTest.ServicePeers.SpinGate)
    (siblingAnswers : Std.Mutex (List ByteArray)) (port : UInt16) :
    Task.EAsync IO.Error OffloadObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "offload" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the offload responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the offload caller client did not start: {error.message}")
    | .ok client => pure client
  let push := Runtime.sharedPush executor
  let service := offloadService gate push siblingAnswers
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.start responder service
      [NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject,
       NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject])
  match startResult with
  | .error error =>
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, firstIssued := false, entered := false,
             secondIssued := false, firstPendingAtSample := false,
             gateReleasedAtSample := false, siblingResult := none,
             siblingRecorded := [], firstResult := none }
  | .ok _ =>
    let firstTask ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller
        NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject
        NatsTransportLeanInTest.ServicePeers.offloadBlockingPayload
        concurrencySlowRequestTimeoutMs)
    let entered ← match ← waitBounded live drainHandlerBound
        (LeanIn.Task.Async.await gate.entered) with
      | some () => pure true
      | none => pure false
    let secondTask ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller
        NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject
        NatsTransportLeanInTest.ServicePeers.offloadSiblingPayload
        concurrencySlowRequestTimeoutMs)
    let siblingResult ← waitBounded live drainAbruptBound
      (LeanIn.Task.Async.await secondTask)
    let firstPendingAtSample ← taskPending firstTask
    let gateReleasedAtSample ← liftIO
      (NatsTransportLeanInTest.ServicePeers.SpinGate.isReleased gate)
    let siblingRecorded ← liftIO
      (siblingAnswers.atomically do return (← get))
    liftIO (NatsTransportLeanInTest.ServicePeers.SpinGate.release gate)
    let firstResult ← waitBounded live drainAbruptBound
      (LeanIn.Task.Async.await firstTask)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live drainIoBound (Nats.Transport.LeanIn.Client.close responder)
    return { start := .ok (), firstIssued := true, entered, secondIssued := true,
             firstPendingAtSample, gateReleasedAtSample, siblingResult,
             siblingRecorded, firstResult }

/-- The offload relations: while the blocking handler is held, the sibling
request receives its own answer; after release the blocking request receives
its own answer. -/
private def offloadRelations (observation : OffloadObservation) : List Relation :=
  let siblingOk :=
    offloadResultMatches observation.siblingResult
      NatsTransportLeanInTest.ServicePeers.offloadSiblingExpected
  let siblingRecordedMatch :=
    match observation.siblingResult with
    | some (.ok (.ok message)) =>
      observation.siblingRecorded.any (fun answer =>
        answer == message.payload.toByteArray)
    | _ => false
  let firstOk :=
    offloadResultMatches observation.firstResult
      NatsTransportLeanInTest.ServicePeers.offloadBlockingExpected
  [ { name := "sibling-progress-during-block",
      holds := observation.start.isOk && observation.firstIssued &&
        observation.secondIssued && observation.entered &&
        observation.firstPendingAtSample && !observation.gateReleasedAtSample &&
        siblingOk && siblingRecordedMatch,
      detail := s!"{renderStart observation.start}; the blocking handler entered = \
{observation.entered}; the first request was still pending at the sample = \
{observation.firstPendingAtSample}; the gate was released at the sample = \
{observation.gateReleasedAtSample}; the sibling request received this sibling handler's \
answer = {siblingOk} and the sibling handler recorded that answer = \
{siblingRecordedMatch}; recorded sibling answers = {repr observation.siblingRecorded}; \
sibling result: {renderOffloadResult observation.siblingResult}" },
    { name := "blocked-request-completes-after-release",
      holds := observation.start.isOk && observation.firstIssued &&
        observation.entered && observation.firstPendingAtSample && firstOk,
      detail := s!"the blocking request was still pending before the gate release = \
{observation.firstPendingAtSample}; after release it received this blocking handler's \
answer = {firstOk}; first result: {renderOffloadResult observation.firstResult}" } ]

/-- Run the blocking-handler offload scenario against one real broker. -/
private def runOffload : IO (List Relation) := do
  let gate ← NatsTransportLeanInTest.ServicePeers.SpinGate.new
  let siblingAnswers ← Std.Mutex.new ([] : List ByteArray)
  let outcome ← withBroker fun broker => do
    let hooks ← Runtime.Hooks.new
    let live := Runtime.Clock.live hooks
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    try Runtime.run executor (offloadBody executor live gate siblingAnswers broker.port)
    finally
      NatsTransportLeanInTest.ServicePeers.SpinGate.release gate
      stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the offload scenario did not complete: {error}")
  | .ok observation => pure (offloadRelations observation)

/-- Run the drain, late-request, cancellation, held-batch and offload scenarios
and report every relation. -/
private def runDrain : IO UInt32 := do
  try
    let allRelations :=
      (← runDrainGate) ++ (← runDrainHandoff) ++ (← runDrainLate) ++ (← runDrainCancel) ++
        (← runDrainBatch) ++ (← runOffload)
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|drain"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"drain: {error}"

/-! ## The failure scenarios (C11–C12)

Both scenarios share one service that answers one exact subject with this
request's own bytes plus a suffix, and fails on a second exact subject. The
`failure` handler raises a controlled `IO` error; the publication handler
returns an answer larger than the payload limit a limited broker advertises, so
the client session refuses the response before any byte. The control request in
each scenario runs through the same trace detector first, so an absent response
on the failing request is evidence rather than silence.

The broker's trace is the publication surface: the request `PUB` on the caller's
accepted connection carries the reply field, and a response is a `PUB` whose
subject is that parsed reply field. The fault is read through the public
`Responder.nextFault`; a bounded reader keeps a missing fault an observed
failure instead of a hung run. The handler-failure scenario first observes a
bounded read expire while the queue is empty and then verifies, by executing one
step of a second real read, that its waiter is registered before the two
concurrent failures are issued. One exact fault reaches that reader through its
wake; after the public drain and the responder close, the other exact fault is
still queued, and the final bounded read observes the queue's end. The
publication-failure scenario reads with the client open. The drain after each
failure is bounded the same way. -/

/-- The control subject of the handler-failure scenario. -/
private def failureControlSubject : String := "transport.leanin.service.failure.control"

/-- The exact subject whose handler raises. -/
private def failureHandlerSubject : String := "transport.leanin.service.failure.handler"

/-- The second exact subject whose handler raises, so two concurrent failures
have distinct subscriptions and distinct faults. -/
private def failureHandlerSubjectB : String := "transport.leanin.service.failure.handler.b"

/-- The control subject of the publication-failure scenario. -/
private def publicationControlSubject : String := "transport.leanin.service.failure.publication.control"

/-- The exact subject whose answer exceeds the broker's advertised limit. -/
private def publicationFailureSubject : String := "transport.leanin.service.failure.publication"

/-- The control request's payload. -/
private def failureControlPayload : ByteArray := "control".toUTF8

/-- The handler-failure control answer's suffix. -/
private def failureControlSuffix : ByteArray := " | control".toUTF8

/-- The handler-failure control answer this request must receive. -/
private def failureControlAnswer : ByteArray := failureControlPayload ++ failureControlSuffix

/-- The publication control request's payload. -/
private def publicationControlPayload : ByteArray := "small".toUTF8

/-- The publication control answer's suffix. -/
private def publicationControlSuffix : ByteArray := " | small".toUTF8

/-- The publication control answer this request must receive. -/
private def publicationControlAnswer : ByteArray :=
  publicationControlPayload ++ publicationControlSuffix

/-- The handler-failure request's payload. -/
private def failureRequestPayload : ByteArray := "failure".toUTF8

/-- The second handler-failure request's payload, distinct from the first so the
two request publications are distinguishable on their own subjects. -/
private def failureRequestPayloadB : ByteArray := "failure-b".toUTF8

/-- The publication-failure request's payload, kept within the advertised limit. -/
private def publicationRequestPayload : ByteArray := "oversize".toUTF8

/-- The payload limit the publication-failure broker advertises. -/
private def publicationLimit : Nat := 128

/-- The answer the publication handler returns: larger than the advertised
limit, so the client session refuses it before any byte reaches the wire. -/
private def oversizedAnswer : ByteArray := (String.ofList (List.replicate 512 'x')).toUTF8

/-- The controlled error the first failing handler raises. -/
private def controlledHandlerFailure : String := "transport-leanin controlled handler failure"

/-- The second controlled handler error, distinct from the first so each exact
fault text names the handler that produced it. -/
private def controlledHandlerFailureB : String :=
  "transport-leanin controlled handler failure b"

/-- The caller's deadline on both failure scenarios. -/
private def failureRequestTimeoutMs : Nat := 5000

/-- The driver's bound on each fault read, including the terminal read after
the responder close. -/
private def faultObservationBound : Std.Time.Millisecond.Offset := 3000

/-- The driver's bound on a drain after a failure. -/
private def failureObservationBound : Std.Time.Millisecond.Offset := 15000

/-- How long the driver waits for the request publications to appear in the
broker trace. -/
private def failureTraceBoundMs : Nat := 3000

/-- The quiet window in which a response on the failing reply field would be
observed. -/
private def failureQuietWindowMs : Nat := 500

/-- The control handler: it accepts every payload and answers with this request's
bytes plus the scenario's control suffix. -/
private def failureControlHandler (subject : String) (suffix : ByteArray) :
    Nats.Service.Handler where
  subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ suffix }
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ suffix }, rfl⟩

/-- One failing handler: it owns one exact subject, records that it was entered,
then raises its own controlled error instead of returning an answer. Two of
these, with distinct subjects and error texts, make the two concurrent failures
bear distinct faults. -/
private def handlerFailureHandler (subject errorText : String)
    (entered : IO.Ref Nat) : Nats.Service.Handler where
  subject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => do
    entered.modify fun count => count + 1
    throw (IO.userError errorText)

/-- The publication handler: it accepts every payload and returns an answer the
limited broker's greeting makes the client refuse to publish. -/
private def publicationFailureHandler : Nats.Service.Handler where
  subject := publicationFailureSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ =>
    pure ⟨{ headers := none, bytes := oversizedAnswer }, trivial⟩

/-- The three handlers the handler-failure service routes: the control subject
and the two distinct failing subjects, each failing handler with its own entry
counter and error text. -/
private def handlerFailureService (enteredA enteredB : IO.Ref Nat) :
    Nats.Service.Service where
  handlerFor := fun key =>
    if key = failureControlSubject then some (failureControlHandler failureControlSubject
      failureControlSuffix)
    else if key = failureHandlerSubject then
      some (handlerFailureHandler failureHandlerSubject controlledHandlerFailure enteredA)
    else if key = failureHandlerSubjectB then
      some (handlerFailureHandler failureHandlerSubjectB controlledHandlerFailureB enteredB)
    else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hc : key = failureControlSubject
    · simp [hc] at h
      cases h
      rw [hc]
      rfl
    · by_cases ha : key = failureHandlerSubject
      · simp [ha] at h
        cases h
        rw [ha]
        rfl
      · by_cases hb : key = failureHandlerSubjectB
        · simp [hb] at h
          cases h
          rw [hb]
          rfl
        · simp [hc, ha, hb] at h

/-- The two handlers the publication-failure service routes. -/
private def publicationFailureService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publicationControlSubject then some (failureControlHandler
      publicationControlSubject publicationControlSuffix)
    else if key = publicationFailureSubject then some publicationFailureHandler
    else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hc : key = publicationControlSubject
    · simp [hc] at h
      cases h
      rw [hc]
      rfl
    · by_cases hh : key = publicationFailureSubject
      · simp [hh] at h
        cases h
        rw [hh]
        rfl
      · simp [hc, hh] at h

/-- Read the responder's next fault within the driver's bound. The second
component records whether a report arrived; the first is its text. -/
private def nextFaultWithin (live : Runtime.Clock)
    (responder : Nats.Transport.LeanIn.Service.Responder) :
    Task.EAsync IO.Error (Option String × Bool) := do
  let read ← waitBounded live faultObservationBound
    (Nats.Transport.LeanIn.Service.Responder.nextFault responder)
  match read with
  | some fault => pure (fault, true)
  | none => pure (none, false)

/-- What the publication-failure scenario observed through the public routes. -/
private structure PublicationFailureObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The failing request's settlement. -/
  failing : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The fault text `Responder.nextFault` reported, when one arrived. -/
  fault : Option String
  /-- Whether a fault arrived within the driver's bound. -/
  faultObserved : Bool
  /-- The drain's settlement after the failed work. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)

/-- The publication-failure scenario on the executor: start both clients and the
service, issue the control request, issue the failing request, read the fault
with the client open, and drain the responder. -/
private def publicationFailureBody (live : Runtime.Clock)
    (service : Nats.Service.Service) (controlSubject failingSubject : String)
    (controlPayload failingPayload : ByteArray) (port : UInt16) :
    Task.EAsync IO.Error PublicationFailureObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "failure" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the failure responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the failure caller client did not start: {error.message}")
    | .ok client => pure client
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.start responder service [controlSubject, failingSubject])
  match startResult with
  | .error error =>
    let _ ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Client.close responder)
    pure { start := .error error, control := none, failing := none,
           fault := none, faultObserved := false, drain := none }
  | .ok running =>
    let control ← captureClient
      (Nats.Transport.LeanIn.Client.request caller controlSubject controlPayload
        failureRequestTimeoutMs)
    let failing ← captureClient
      (Nats.Transport.LeanIn.Client.request caller failingSubject failingPayload
        failureRequestTimeoutMs)
    let (fault, faultObserved) ← nextFaultWithin live running
    let drain ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Service.Responder.drain running)
    match ← captureClient (Nats.Transport.LeanIn.Client.close caller) with
    | .error error =>
      throw (IO.userError s!"the failure caller client did not close: {error.message}")
    | .ok () => pure ()
    let _ ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Client.close responder)
    pure { start := .ok (), control := some control, failing := some failing,
           fault, faultObserved, drain }

/-- What the handler-failure scenario observed through the public routes. -/
private structure HandlerFailureObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The first failing request's settlement. -/
  failingA : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The second failing request's settlement. -/
  failingB : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The first failing handler's entry count. -/
  enteredA : Nat
  /-- The second failing handler's entry count. -/
  enteredB : Nat
  /-- The value the pre-request bounded read returned, if it returned at all. -/
  firstRead : Option String
  /-- Whether the pre-request bounded read returned inside its bound. -/
  firstReadObserved : Bool
  /-- Whether the parked read's one executed step registered a waiter. -/
  parked : Bool
  /-- The fault the parked reader received through its wake. -/
  activeFault : Option String
  /-- Whether the parked reader settled inside the driver's bound. -/
  activeFaultObserved : Bool
  /-- The fault the post-close read received from the queue. -/
  queuedFault : Option String
  /-- Whether the post-close read returned inside its bound. -/
  queuedFaultObserved : Bool
  /-- The final read's value. -/
  finalFault : Option String
  /-- Whether the final read returned inside its bound. -/
  finalFaultObserved : Bool
  /-- The drain's settlement after both failures. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)

/-- The handler-failure scenario on the executor.

Before any failing request exists the driver performs one bounded fault read and
requires it to expire, then starts a second real read and executes exactly one
of its steps to observe that its waiter is registered. Only then are the two
failing requests issued, concurrently, on distinct subjects with distinct
controlled errors. The parked reader supplies one exact fault through its wake;
the driver waits both callbacks through the public drain, closes the responder,
and reads the other exact fault retained in the FIFO before the final bounded
read observes the queue's end. -/
private def handlerFailureBody (live : Runtime.Clock)
    (service : Nats.Service.Service) (enteredA enteredB : IO.Ref Nat) (port : UInt16) :
    Task.EAsync IO.Error HandlerFailureObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "failure" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the failure responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the failure caller client did not start: {error.message}")
    | .ok client => pure client
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.start responder service
      [failureControlSubject, failureHandlerSubject, failureHandlerSubjectB])
  match startResult with
  | .error error =>
    let _ ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Client.close caller)
    let _ ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Client.close responder)
    pure { start := .error error, control := none, failingA := none, failingB := none,
           enteredA := 0, enteredB := 0, firstRead := none, firstReadObserved := false,
           parked := false, activeFault := none, activeFaultObserved := false,
           queuedFault := none, queuedFaultObserved := false, finalFault := none,
           finalFaultObserved := false, drain := none }
  | .ok running =>
    let control ← captureClient
      (Nats.Transport.LeanIn.Client.request caller failureControlSubject
        failureControlPayload failureRequestTimeoutMs)
    let (firstRead, firstReadObserved) ← nextFaultWithin live running
    let (activeTask, parked) ← liftA (parkFaultRead running)
    let requestA ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller failureHandlerSubject
        failureRequestPayload failureRequestTimeoutMs)
    let requestB ← spawnClient
      (Nats.Transport.LeanIn.Client.request caller failureHandlerSubjectB
        failureRequestPayloadB failureRequestTimeoutMs)
    let failingA ← waitBounded live failureObservationBound
      (LeanIn.Task.Async.await requestA)
    let failingB ← waitBounded live failureObservationBound
      (LeanIn.Task.Async.await requestB)
    let enteredCountA ← liftIO enteredA.get
    let enteredCountB ← liftIO enteredB.get
    let active ← waitBounded live failureObservationBound
      (LeanIn.Task.Async.await activeTask)
    let (activeFault, activeFaultObserved) :=
      match active with
      | some fault => (fault, true)
      | none => (none, false)
    let drain ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Service.Responder.drain running)
    let _ ← waitBounded live failureObservationBound
      (Nats.Transport.LeanIn.Client.close responder)
    let (queuedFault, queuedFaultObserved) ← nextFaultWithin live running
    let (finalFault, finalFaultObserved) ← nextFaultWithin live running
    match ← captureClient (Nats.Transport.LeanIn.Client.close caller) with
    | .error error =>
      throw (IO.userError s!"the failure caller client did not close: {error.message}")
    | .ok () => pure ()
    pure { start := .ok (), control := some control, failingA, failingB,
           enteredA := enteredCountA, enteredB := enteredCountB,
           firstRead, firstReadObserved, parked, activeFault, activeFaultObserved,
           queuedFault, queuedFaultObserved, finalFault, finalFaultObserved, drain }

/-- The publications the broker trace parsed. -/
private def publicationsOf (rows : List TraceRow) : List Publication :=
  rows.filterMap TraceRow.publication

/-- The request publication on an exact subject, with its parsed reply field. -/
private def requestRowOn (rows : List TraceRow) (subject : String) : Option Publication :=
  (publicationsOf rows).find? (fun publication =>
    publication.subject == subject && publication.reply.isSome)

/-- The response publication whose subject is a request's parsed reply field, on
the responder's distinct connection, with the declared block and body sizes. -/
private def responseRowFor (rows : List TraceRow) (request : Publication)
    (answerSize : Nat) : Option Publication :=
  (publicationsOf rows).find? (fun publication =>
    publication.reply.isNone && publication.cid != request.cid &&
      some publication.subject == request.reply &&
        publication.headerSize == 0 && publication.size == answerSize)

/-- Whether any publication appeared on a request's parsed reply field. -/
private def publishedOnReply (rows : List TraceRow) (request : Publication) : Bool :=
  (publicationsOf rows).any (fun publication =>
    some publication.subject == request.reply)

/-- Render a failure scenario's request settlement. -/
private def renderFailureRequest :
    Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult) → String
  | none => "no request was issued"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request was refused: {error.message}"

/-- The exact fault a handler failure with `errorText` reports. -/
private def handlerFaultText (errorText : String) : String :=
  s!"the service handler failed: {errorText}"

/-- Whether the two observed faults are exactly the two expected fault texts,
once each and in either order. The comparison is a set, not a first/second
mapping: which handler's failure the parked reader is woken by is a scheduling
outcome, and neither request owns the first fault. -/
private def faultsObservedOnce (first second : Option String)
    (expectedA expectedB : String) : Bool :=
  match first, second with
  | some a, some b =>
    a != b && (a == expectedA || a == expectedB) &&
      (b == expectedA || b == expectedB) &&
      (a == expectedA || b == expectedA) &&
      (a == expectedB || b == expectedB)
  | _, _ => false

/-- The handler-failure relations. The control request must publish through the
same trace detector both failing requests are observed against; the bounded read
before either failure must expire empty; the second read's one step must
register a waiter; both failing handlers must be entered; both requests must
settle unanswered and carry no publication; the wake and the retained queue
must supply the two exact faults once each; and the final read must observe the
queue's end before the drain. -/
private def handlerFailureRelations (observation : HandlerFailureObservation)
    (rows : List TraceRow) : List Relation :=
  let controlRequest := requestRowOn rows failureControlSubject
  let requestA := requestRowOn rows failureHandlerSubject
  let requestB := requestRowOn rows failureHandlerSubjectB
  let controlResponse := match controlRequest with
    | some request => responseRowFor rows request failureControlAnswer.size
    | none => none
  let publishedA := match requestA with
    | some request => publishedOnReply rows request
    | none => false
  let publishedB := match requestB with
    | some request => publishedOnReply rows request
    | none => false
  let controlAnswered := match observation.control with
    | some (.ok (.ok message)) => message.payload.toByteArray == failureControlAnswer
    | _ => false
  let timedOutA := match observation.failingA with
    | some (.ok (.error .timeout)) => true
    | _ => false
  let timedOutB := match observation.failingB with
    | some (.ok (.error .timeout)) => true
    | _ => false
  let exactA := handlerFaultText controlledHandlerFailure
  let exactB := handlerFaultText controlledHandlerFailureB
  let pairHolds := faultsObservedOnce observation.activeFault observation.queuedFault
    exactA exactB
  let drainFinished := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  [ { name := "failure-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "control-answered", holds := controlAnswered,
      detail := s!"{renderFailureRequest observation.control}; the control answer is \
{failureControlAnswer.size} bytes" },
    { name := "control-published", holds := controlResponse.isSome,
      detail := match controlRequest, controlResponse with
        | some request, some response =>
          s!"the server parsed the control response PUB subject {repr response.subject} on \
connection {response.cid} for the request reply {repr (request.reply.getD "")} with a \
{response.size}-byte body"
        | _, _ => "the server's trace carries no control response on the control request's \
parsed reply field" },
    { name := "fault-queue-empty", holds := !observation.firstReadObserved,
      detail := s!"the bounded read before any failing request returned \
{repr observation.firstRead} inside its bound = {observation.firstReadObserved}; it must \
expire without a value" },
    { name := "fault-reader-parked", holds := observation.parked,
      detail := s!"the second read's single executed step delivered no value and so \
registered a waiter = {observation.parked}" },
    { name := "failing-handlers-entered",
      holds := observation.enteredA == 1 && observation.enteredB == 1,
      detail := s!"the failing handlers under {repr failureHandlerSubject} and \
{repr failureHandlerSubjectB} were entered {observation.enteredA} and \
{observation.enteredB} time(s)" },
    { name := "failing-requests-unanswered", holds := timedOutA && timedOutB,
      detail := s!"{renderFailureRequest observation.failingA}; \
{renderFailureRequest observation.failingB}" },
    { name := "failing-no-publication",
      holds := requestA.isSome && requestB.isSome && !publishedA && !publishedB,
      detail := match requestA, requestB with
        | some first, some second =>
          s!"the server parsed the failing request PUBs with replies \
{repr (first.reply.getD "")} and {repr (second.reply.getD "")}; a publication appeared on \
the first reply field = {publishedA} and on the second = {publishedB}"
        | _, _ => "the server's trace does not carry both failing request PUBs" },
    { name := "faults-observed-once",
      holds := observation.activeFaultObserved && observation.queuedFaultObserved &&
        pairHolds,
      detail := s!"the parked reader received {repr observation.activeFault} through its \
wake and the post-close read returned {repr observation.queuedFault}; the pair must be \
{repr exactA} and {repr exactB}, once each, in either order" },
    { name := "fault-channel-closed",
      holds := observation.finalFaultObserved && observation.finalFault.isNone,
      detail := s!"after the retained queued fault, the final bounded read returned \
{repr observation.finalFault} inside its bound = {observation.finalFaultObserved}; the \
queue's end must be observed as none" },
    { name := "drain-returns", holds := drainFinished,
      detail := s!"the drain after both handler failures returned without error = \
{drainFinished}" } ]

/-- The publication-failure relations. The in-limit control publication proves
the same trace detector; the fault string is anchored to the publication
refusal and its exact payload/limit; and drain must finish after the failed attempt. -/
private def publicationFailureRelations (observation : PublicationFailureObservation)
    (rows : List TraceRow) : List Relation :=
  let controlRequest := requestRowOn rows publicationControlSubject
  let failingRequest := requestRowOn rows publicationFailureSubject
  let controlResponse := match controlRequest with
    | some request => responseRowFor rows request publicationControlAnswer.size
    | none => none
  let failingPublished := match failingRequest with
    | some request => publishedOnReply rows request
    | none => false
  let controlAnswered := match observation.control with
    | some (.ok (.ok message)) => message.payload.toByteArray == publicationControlAnswer
    | _ => false
  let failingTimedOut := match observation.failing with
    | some (.ok (.error .timeout)) => true
    | _ => false
  let limitText := s!"the payload is {oversizedAnswer.size} bytes and the server accepts at most {publicationLimit}\""
  let faultNamesPublication := match observation.fault with
    | some text =>
      text.startsWith "the service publication failed: " && text.endsWith limitText
    | none => false
  let drainFinished := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  [ { name := "failure-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "control-answered", holds := controlAnswered,
      detail := s!"{renderFailureRequest observation.control}; the in-limit control answer is \
{publicationControlAnswer.size} bytes" },
    { name := "control-published", holds := controlResponse.isSome,
      detail := match controlRequest, controlResponse with
        | some request, some response =>
          s!"the server parsed the control response PUB subject {repr response.subject} on \
connection {response.cid} for the request reply {repr (request.reply.getD "")} with a \
{response.size}-byte body"
        | _, _ => "the server's trace carries no control response on the control request's \
parsed reply field" },
    { name := "failing-request-unanswered", holds := failingTimedOut,
      detail := renderFailureRequest observation.failing },
    { name := "publication-fault",
      holds := observation.faultObserved && faultNamesPublication,
      detail := match observation.fault with
        | some fault => s!"the fault arrived within the bound = {observation.faultObserved}; \
text {repr fault}"
        | none => "no fault arrived within the 3,000-ms bound" },
    { name := "failing-no-publication",
      holds := failingRequest.isSome && !failingPublished,
      detail := match failingRequest with
        | some request =>
          s!"the server parsed the failing request PUB with reply \
{repr (request.reply.getD "")}; a publication on that reply field appeared = {failingPublished}"
        | none => "the server's trace carries no failing request PUB" },
    { name := "drain-returns", holds := drainFinished,
      detail := s!"the drain after the refused publication returned without error = \
{drainFinished}" } ]

/-- Poll the broker's trace until the control request publication and every
failing subject's request publication are present, then hold a quiet window in
which a response on a failing reply field would appear. -/
private def pollFailureTrace (broker : Broker) (control : String) (failing : List String) :
    IO (List TraceRow) := do
  let ready : List TraceRow → Bool := fun rows =>
    let publications := publicationsOf rows
    (publications.any (fun publication =>
      publication.subject == control && publication.reply.isSome)) &&
      failing.all (fun subject =>
        publications.any (fun publication =>
          publication.subject == subject && publication.reply.isSome))
  let rows ← pollTraceUntil broker ((← IO.monoMsNow) + failureTraceBoundMs) ready
  if ready rows then
    pollTraceUntil broker ((← IO.monoMsNow) + failureQuietWindowMs) (fun _ => false)
  else
    pure rows

/-- Run the publication-failure scenario on a fresh executor and read its trace
while the broker is still running. -/
private def runPublicationFailureScenario (broker : Broker) (service : Nats.Service.Service)
    (control failing : String) (controlPayload failingPayload : ByteArray)
    (relations : PublicationFailureObservation → List TraceRow → List Relation) :
    IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (publicationFailureBody live service control failing
      controlPayload failingPayload broker.port)
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error => throw (IO.userError s!"the failure scenario did not complete: {error}")
  | .ok observation =>
    let rows ← pollFailureTrace broker control [failing]
    pure (relations observation rows)

/-- Run the handler-failure scenario on a fresh executor and read its trace
while the broker is still running. -/
private def runHandlerFailureScenario (broker : Broker) (service : Nats.Service.Service)
    (enteredA enteredB : IO.Ref Nat) : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (handlerFailureBody live service enteredA enteredB
      broker.port)
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the handler-failure scenario did not complete: {error}")
  | .ok observation =>
    let rows ← pollFailureTrace broker failureControlSubject
      [failureHandlerSubject, failureHandlerSubjectB]
    pure (handlerFailureRelations observation rows)

/-- Run the handler-failure scenario against one real broker. -/
private def runHandlerFailure : IO (List Relation) := do
  let enteredA ← IO.mkRef 0
  let enteredB ← IO.mkRef 0
  withBroker fun broker =>
    runHandlerFailureScenario broker (handlerFailureService enteredA enteredB) enteredA enteredB

/-- Run the publication-failure scenario against one broker whose greeting
advertises the payload limit the failing answer exceeds. -/
private def runPublicationFailure : IO (List Relation) := do
  withBrokerConfig (some publicationLimit) fun broker =>
    runPublicationFailureScenario broker publicationFailureService
      publicationControlSubject publicationFailureSubject publicationControlPayload
      publicationRequestPayload publicationFailureRelations

/-! ## The ws/wss scheme refusal (C13)

The service routes serve `tcp://` and `tls://` endpoints; a client configured
for `ws://` or `wss://` is refused at the public service route with the typed
`ClientError.unsupportedScheme` naming that scheme, before anything is resolved
or connected. Each sub-run obtains a live client configured for its scheme
through public `Client.start` with initial retry enabled against an OS-selected
loopback port whose listener was closed, so the client is in its reconnecting
state with no established connection and no broker or peer exists to observe a
dial. The relation binds the typed constructor and its scheme payload to the
absence of a responder start result. -/

/-- The subject handed to the refused service start. It is never subscribed:
the route refuses the scheme before touching the client. -/
private def schemeRefusalSubject : String := "transport.leanin.service.scheme-refusal"

/-- What one scheme-refusal sub-run observed through the public routes. -/
private structure SchemeRefusalObservation where
  /-- The public service start result, with its responder reduced to unit. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit

/-- Whether the observation is exactly the typed `unsupportedScheme` refusal
naming `scheme`, with no responder returned. -/
private def schemeRefusalHolds (observation : SchemeRefusalObservation)
    (scheme : String) : Bool :=
  match observation.start with
  | .error (.unsupportedScheme refused) => refused == scheme
  | _ => false

/-- Render a scheme-refusal observation for its detail line. -/
private def renderSchemeRefusal (observation : SchemeRefusalObservation) : String :=
  match observation.start with
  | .ok () => "the public service start returned a responder instead of a typed refusal"
  | .error (.unsupportedScheme refused) =>
    s!"the public service start was refused with ClientError.unsupportedScheme {repr refused}"
  | .error error =>
    s!"the public service start was refused with another ClientError: {error.message}"

/-- One scheme-refusal sub-run on the executor: start a retry-enabled public
client for `endpoint` against the reserved closed loopback port, call public
`Service.start` for the empty service, and close the client. The retry-enabled
start returns a live reconnecting client with no established connection; the
reserved port has no listener, so no server or peer exists for a dial to reach. -/
private def schemeRefusalBody (scheme : String)
    (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Task.EAsync IO.Error SchemeRefusalObservation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint
      connectTimeoutMs := 5000
      retryOnFailedConnect := true
      reconnectWaitMs := 60000
      reconnectJitterMs := 0
      inboxId := s!"scheme-refusal-{scheme}" }
  match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
  | .error error =>
    throw (IO.userError s!"the {scheme} client did not start: {error.message}")
  | .ok client => do
    let startResult ← captureClient
      (Nats.Transport.LeanIn.Service.start client emptyService [schemeRefusalSubject])
    let start := unitStart startResult
    match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
    | .ok () => pure ()
    | .error error =>
      match error with
      | .command (.phase (.closed _)) => pure ()
      | .peerClosed => pure ()
      | .noServers => pure ()
      | _ => throw (IO.userError s!"the {scheme} client did not close: {error.message}")
    pure { start }

/-- Run one scheme-refusal sub-run against its own reserved closed loopback
port and return its relation. -/
private def runSchemeRefusal (scheme : String) (relationName : String)
    (endpointOf : UInt16 → Nats.Transport.LeanIn.Endpoint) : IO (List Relation) := do
  let port ← NatsTransportLeanInTest.ClientPeers.reserveClosedLoopbackPort
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (schemeRefusalBody scheme (endpointOf port))
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the {scheme} scheme-refusal scenario did not complete: {error}")
  | .ok observation =>
    pure [ { name := relationName,
             holds := schemeRefusalHolds observation scheme,
             detail := s!"configured for {scheme}://; {renderSchemeRefusal observation}" } ]

/-- Run the handler-failure and publication-failure scenarios and the ws/wss
scheme-refusal sub-runs, and report every relation. -/
private def runFailure : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let allRelations := (← runHandlerFailure) ++ (← runPublicationFailure) ++
      (← runSchemeRefusal "ws" "ws-scheme-refused-typed"
        (fun port => .ws "127.0.0.1" port)) ++
      (← runSchemeRefusal "wss" "wss-scheme-refused-typed"
        (fun port => .wss "127.0.0.1" port { caFile := none }))
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|failure"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"failure: {error}"

/-! ## Handler-issued publications (HP1–HP4)

The publisher-aware `IO` route runs the handler's `respondWithPublish` with an
invocation-local `publish(subject, payload)` action. The handler's calls append
while it runs; after it returns its one ordinary `Answer`, the adapter sends the
appended messages in append order on the responder connection before completing
the entry and publishing the answer.

These scenarios drive that route through public clients only. Each one first
establishes its publication detector with a marker published through the
responder client's own public connection and consumed on the caller's exact
subscription, so an absent handler message is evidence about the handler rather
than about the detector. The broker trace supplies the accepted connection, the
subject and reply relation, the body sizes and the publication order; a trace
size is never read as byte equality. -/

/-- The exact subject the queued-publication scenarios serve. -/
private def publishSubject : String := "transport.leanin.service.publish"

/-- The control subject of the limited-broker scenarios. -/
private def publishControlSubject : String := "transport.leanin.service.publish.control"

/-- The first side subject a handler queues. -/
private def publishSideA : String := "transport.leanin.service.publish.side.a"

/-- The second side subject a handler queues. -/
private def publishSideB : String := "transport.leanin.service.publish.side.b"

/-- The side subject the refused first queued message names. -/
private def publishOversizeSide : String := "transport.leanin.service.publish.side.oversize"

/-- The tail side subject the refused flush must not reach. -/
private def publishTail : String := "transport.leanin.service.publish.side.tail"

/-- The queue-group scenario's own request subject. -/
private def publishGroupSubject : String := "transport.leanin.service.publish.group"

/-- The held-failing scenario's control subject. -/
private def publishGateControlSubject : String := "transport.leanin.service.publish.gate.control"

/-- The held-failing scenario's request subject. -/
private def publishGateSubject : String := "transport.leanin.service.publish.gate"

/-- The one explicit queue group of the queue-group scenario. -/
private def publishQueueGroup : String := "transport-leanin-publish-group"

/-- The caller's request payload. -/
private def publishRequestPayload : ByteArray := "transport-leanin publish request".toUTF8

/-- The suffix the handler appends to its answer. -/
private def publishSuffix : ByteArray := " | published".toUTF8

/-- The answer the request must receive. -/
private def publishAnswerBytes : ByteArray := publishRequestPayload ++ publishSuffix

/-- The first queued side payload. -/
private def publishSidePayloadA : ByteArray := "transport-leanin handler side A".toUTF8

/-- The second queued side payload. -/
private def publishSidePayloadB : ByteArray := "transport-leanin handler side B".toUTF8

/-- The in-limit marker published on each side subject before the request. -/
private def publishMarkerPayload : ByteArray := "transport-leanin side marker".toUTF8

/-- The 512-byte first queued payload the 128-byte broker refuses. -/
private def publishOversizePayload : ByteArray :=
  (String.ofList (List.replicate 512 'p')).toUTF8

/-- The small otherwise publishable tail payload. -/
private def publishTailPayload : ByteArray := "transport-leanin tail payload".toUTF8

/-- The in-limit marker on the tail subject; its size differs from the tail's. -/
private def publishMarkerTailPayload : ByteArray := "transport-leanin tail marker".toUTF8

/-- The control request's in-limit payload. -/
private def publishControlPayload : ByteArray := "control".toUTF8

/-- The control answer's suffix. -/
private def publishControlSuffix : ByteArray := " | control".toUTF8

/-- The control answer this request must receive. -/
private def publishControlAnswer : ByteArray :=
  publishControlPayload ++ publishControlSuffix

/-- The payload limit the limited broker advertises. -/
private def publishLimit : Nat := 128

/-- The caller's request deadline. -/
private def publishRequestTimeoutMs : Nat := 5000

/-- The driver's bound on a drain or request observation. -/
private def publishObservationBound : Std.Time.Millisecond.Offset := 15000

/-- The bound on a delivery that must follow the settled request. -/
private def publishDeliveryBound : Std.Time.Millisecond.Offset := 2000

/-- The bound on a side reader's registration signal. -/
private def publishReadyBound : Std.Time.Millisecond.Offset := 5000

/-- The bound on the broker trace poll. -/
private def publishTraceBoundMs : Nat := 3000

/-- The quiet window in which an absent publication would be observed. -/
private def publishQuietWindowMs : Nat := 500

/-- The exact public fault text a payload over the advertised limit renders,
taken from the client's own `ClientError.message` rather than retyped. -/
private def publishLimitFault : String :=
  "the service publication failed: " ++
    Nats.Transport.LeanIn.ClientError.message
      (.command (.connection
        s!"publish: the payload is {publishOversizePayload.size} bytes and the server accepts at most \
{publishLimit}"))

/-- A contract binding the answer to this request's payload plus a suffix. -/
private def publishContract (suffix : ByteArray) : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ suffix

/-- A handler that queues its side messages through the publisher it is given
and returns its one ordinary answer. -/
private def publishQueuedHandler (subject : String) (suffix : ByteArray)
    (first second : Option (String × ByteArray)) : Nats.Service.Handler where
  subject
  contract := publishContract suffix
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ suffix }, rfl⟩
  respondWithPublish := fun publish payload _ _ => do
    match first with
    | some (side, bytes) => publish side bytes
    | none => pure ()
    match second with
    | some (side, bytes) => publish side bytes
    | none => pure ()
    pure ⟨{ headers := none, bytes := payload ++ suffix }, rfl⟩

/-- The two-pair handler of the plaintext-broker scenarios. -/
private def publishQueuedSideHandler : Nats.Service.Handler :=
  publishQueuedHandler publishSubject publishSuffix
    (some (publishSideA, publishSidePayloadA))
    (some (publishSideB, publishSidePayloadB))

/-- The in-limit control handler. -/
private def publishControlHandler : Nats.Service.Handler :=
  publishQueuedHandler publishControlSubject publishControlSuffix none none

/-- The queue-group scenario's two-pair handler, on its own request key. -/
private def publishGroupHandler : Nats.Service.Handler :=
  publishQueuedHandler publishGroupSubject publishSuffix
    (some (publishSideA, publishSidePayloadA))
    (some (publishSideB, publishSidePayloadB))

/-- The held-failing scenario's control handler. -/
private def publishGateControlHandler : Nats.Service.Handler :=
  publishQueuedHandler publishGateControlSubject publishControlSuffix none none

/-- The held-failing scenario's refused handler, on its own request key. -/
private def publishGateHandler : Nats.Service.Handler :=
  publishQueuedHandler publishGateSubject publishSuffix
    (some (publishOversizeSide, publishOversizePayload))
    (some (publishTail, publishTailPayload))

/-- The handler whose first queued publication the limited broker refuses. -/
private def publishRefusedHandler : Nats.Service.Handler :=
  publishQueuedHandler publishSubject publishSuffix
    (some (publishOversizeSide, publishOversizePayload))
    (some (publishTail, publishTailPayload))

/-- The service routing the exact key to the two-pair handler. -/
private def publishQueuedService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publishSubject then some publishQueuedSideHandler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = publishSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The control service whose answer is an ordinary unheld publication. -/
private def publishControlService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publishControlSubject then some publishControlHandler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = publishControlSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The service routing the queue-group key to its two-pair handler. -/
private def publishGroupService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publishGroupSubject then some publishGroupHandler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = publishGroupSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The held-failing scenario's unarmed control service. -/
private def publishGateControlService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publishGateControlSubject then some publishGateControlHandler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = publishGateControlSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The held-failing scenario's armed service on its own request key. -/
private def publishGateService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publishGateSubject then some publishGateHandler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = publishGateSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The service routing the control key and the refused-flush key. -/
private def publishFailureService : Nats.Service.Service where
  handlerFor := fun key =>
    if key = publishControlSubject then some publishControlHandler
    else if key = publishSubject then some publishRefusedHandler
    else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hc : key = publishControlSubject
    · simp [hc] at h
      cases h
      rw [hc]
      rfl
    · by_cases hf : key = publishSubject
      · simp [hf] at h
        cases h
        rw [hf]
        rfl
      · simp [hc, hf] at h

/-- Open the responder and caller clients on the broker's loopback endpoint. -/
private def openPublishClients (tag : String) (port : UInt16) :
    Task.EAsync IO.Error (Nats.Transport.LeanIn.Client × Nats.Transport.LeanIn.Client) := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := tag }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the {tag} responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the {tag} caller client did not start: {error.message}")
    | .ok client => pure client
  pure (responder, caller)

/-- Subscribe the caller to one exact side subject. -/
private def subscribePublishSubject (caller : Nats.Transport.LeanIn.Client) (subject : String) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Subscription := do
  match ← captureClient (Nats.Transport.LeanIn.Client.subscribe caller subject) with
    | .error error =>
      throw (IO.userError s!"the caller could not subscribe on {repr subject}: {error.message}")
    | .ok subscription => pure subscription

/-- Await one delivery on a subscription, bounded. -/
private def deliveryWithin (live : Runtime.Clock) (bound : Std.Time.Millisecond.Offset)
    (subscription : Nats.Transport.LeanIn.Subscription) :
    Task.EAsync IO.Error (Option Nats.Msg) := do
  match ← waitBounded live bound
      (Nats.Transport.LeanIn.Subscription.next subscription) with
  | some (.ok message) => pure message
  | some (.error _) => pure none
  | none => pure none

/-- Whether one read delivered exactly the expected bytes. -/
private def deliveredExactly (read : Option Nats.Msg) (expected : ByteArray) : Bool :=
  match read with
  | some message => message.payload.toByteArray == expected
  | none => false

/-- The delivery a bounded, spawned subscription read carried. -/
private def readDelivery
    (read : Option (Except Nats.Transport.LeanIn.ClientError (Option Nats.Msg))) :
    Option Nats.Msg :=
  match read with
  | some (.ok message) => message
  | _ => none

/-- A side reader armed before the request. It resolves `ready` once its
`Subscription.next` step has registered a waiter (or completed synchronously),
and returns the delivery it received. -/
private def sideReader (subscription : Nats.Transport.LeanIn.Subscription)
    (ready : LeanIn.Task.Join Unit) :
    Task.EAsync Nats.Transport.LeanIn.ClientError (Option Nats.Msg) :=
  ⟨fun k ctx => do
    (Nats.Transport.LeanIn.Subscription.next subscription).step
      (fun result ctx' => do
        let message := match result with
          | .ok message => message
          | .error _ => none
        k (.ok message) ctx') ctx
    LeanIn.Task.Join.resolve ready ctx.resume ()⟩

/-- Whether the caller's request settled with exactly the expected bytes and no
header block. -/
private def requestAnsweredExactly
    (result : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) =>
    message.payload.toByteArray == expected && message.headers == none
  | _ => false

/-- Publish one in-limit marker through the responder's public connection and
consume its exact bytes on the caller's subscription. -/
private def publishMarkerWithin (live : Runtime.Clock)
    (running : Nats.Transport.LeanIn.Service.Responder)
    (subscription : Nats.Transport.LeanIn.Subscription)
    (subject : String) (payload : ByteArray) : Task.EAsync IO.Error Bool := do
  match ← captureClient (Nats.Transport.LeanIn.Client.publish
      (Nats.Transport.LeanIn.Service.Responder.client running) subject payload) with
  | .error _ => pure false
  | .ok () =>
    pure (deliveredExactly (← deliveryWithin live publishDeliveryBound subscription) payload)

/-- The publication rows on one subject and body size on one accepted
connection. -/
private def rowsOnConnection (publications : List Publication) (subject : String)
    (size : Nat) (cid : Nat) : List Publication :=
  publications.filter (fun (publication : Publication) =>
    publication.subject == subject && publication.reply.isNone &&
      publication.size == size && publication.cid == cid)

/-- Every publication on one subject on one accepted connection, whatever its
body size or reply field. -/
private def publicationsOnConnection (publications : List Publication) (subject : String)
    (cid : Nat) : List Publication :=
  publications.filter (fun (publication : Publication) =>
    publication.subject == subject && publication.cid == cid)

/-! ### HP1 and HP2: the queued pairs precede the answer -/

/-- What one queued-publication scenario observed through the public routes. -/
private structure QueuedPublishObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the request was issued. -/
  requestIssued : Bool
  /-- Whether both markers were delivered with their exact bytes. -/
  markers : Bool
  /-- Whether both side readers registered before the request was issued. -/
  readersArmed : Bool
  /-- Whether each side subscription yielded its own queued payload. -/
  sides : Bool
  /-- The request's settlement. -/
  answer : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The responder's drain. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)

/-- Drive one request through the publisher-aware route, with the queue-group
entry point when a group is supplied. -/
private def queuedPublishBody (live : Runtime.Clock) (tag requestSubject : String)
    (service : Nats.Service.Service) (queueGroup : Option String)
    (port : UInt16) : Task.EAsync IO.Error QueuedPublishObservation := do
  let (responder, caller) ← openPublishClients tag port
  let sideA ← subscribePublishSubject caller publishSideA
  let sideB ← subscribePublishSubject caller publishSideB
  let startResult ← match queueGroup with
    | some group =>
      captureClient (Nats.Transport.LeanIn.Service.startQueueGroup responder
        service [requestSubject] group)
    | none =>
      captureClient (Nats.Transport.LeanIn.Service.start responder service
        [requestSubject])
  match startResult with
  | .error error => do
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, requestIssued := false, markers := false,
             readersArmed := false, sides := false, answer := none, drain := none }
  | .ok running => do
    let markerA ← publishMarkerWithin live running sideA publishSideA publishMarkerPayload
    let markerB ← publishMarkerWithin live running sideB publishSideB publishMarkerPayload
    let requestCell ← liftIO (LeanIn.Task.Join.new
      (α := Except Nats.Transport.LeanIn.ClientError Nats.RequestResult))
    let requestToken ← liftIO LeanIn.Task.Cancel.new
    let requestTask : LeanIn.Task.Task
        (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult) :=
      ⟨requestCell, requestToken⟩
    let readyCellA ← liftIO (LeanIn.Task.Join.new (α := Unit))
    let readyCellB ← liftIO (LeanIn.Task.Join.new (α := Unit))
    let readyTokenA ← liftIO LeanIn.Task.Cancel.new
    let readyTokenB ← liftIO LeanIn.Task.Cancel.new
    let readyTaskA : LeanIn.Task.Task Unit := ⟨readyCellA, readyTokenA⟩
    let readyTaskB : LeanIn.Task.Task Unit := ⟨readyCellB, readyTokenB⟩
    let sideATask ← spawnClient (sideReader sideA readyCellA)
    let sideBTask ← spawnClient (sideReader sideB readyCellB)
    let armedA ← waitBounded live publishReadyBound
      (LeanIn.Task.Async.await readyTaskA)
    let armedB ← waitBounded live publishReadyBound
      (LeanIn.Task.Async.await readyTaskB)
    unless armedA.isSome && armedB.isSome do
      throw (IO.userError "the side readers did not register before the request")
    let readersArmed := armedA.isSome && armedB.isSome
    let issue : LeanIn.Task.Async Unit :=
      ⟨fun k ctx =>
        (Nats.Transport.LeanIn.Client.request caller requestSubject publishRequestPayload
          publishRequestTimeoutMs).step
          (fun result ctx' => do
            LeanIn.Task.Join.resolve requestCell ctx'.resume result
            k () ctx') ctx⟩
    let _ ← Task.EAsync.ofAsync (Task.Async.spawn issue)
    let sideARead ← waitBounded live publishDeliveryBound
      (LeanIn.Task.Async.await sideATask)
    let sideBRead ← waitBounded live publishDeliveryBound
      (LeanIn.Task.Async.await sideBTask)
    let sideADelivery := readDelivery sideARead
    let sideBDelivery := readDelivery sideBRead
    let sides := deliveredExactly sideADelivery publishSidePayloadA &&
      deliveredExactly sideBDelivery publishSidePayloadB
    let answer ← waitBounded live publishObservationBound
      (LeanIn.Task.Async.await requestTask)
    let drain ← waitBounded live publishObservationBound
      (Nats.Transport.LeanIn.Service.Responder.drain running)
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    return { start := .ok (), requestIssued := true,
             markers := markerA && markerB, readersArmed, sides, answer, drain }

/-- The HP1/HP2 relations: the markers prove the detector and the responder
connection; the two side publications are on that connection in append order
before exactly one answer on the request's parsed reply field. -/
private def queuedPublishRelations (relationPrefix route requestSubject : String)
    (observation : QueuedPublishObservation) (rows : List TraceRow) : List Relation :=
  let publications := publicationsOf rows
  let requestRows := publications.filter (fun (publication : Publication) =>
    publication.subject == requestSubject && publication.reply.isSome)
  let requestRow := requestRows.head?
  let answerRows := match requestRow with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply)
      | none => []
    | none => []
  let episodeConnection : Option Nat := answerRows.head?.map
    (fun (publication : Publication) => publication.cid)
  -- The caller-supplied client starts before the requesting client, so its
  -- accepted connection is the one before the request's on the broker.
  let markerConnection : Option Nat := match requestRow with
    | some request => if request.cid > 0 then some (request.cid - 1) else none
    | none => none
  let markerDistinct := match markerConnection, episodeConnection, requestRow with
    | some marker, some episode, some request =>
      marker != episode && marker != request.cid
    | _, _, _ => false
  let markerRowsA := match markerConnection with
    | some cid => rowsOnConnection publications publishSideA publishMarkerPayload.size cid
    | none => []
  let markerRowsB := match markerConnection with
    | some cid => rowsOnConnection publications publishSideB publishMarkerPayload.size cid
    | none => []
  let sideRowsA := match episodeConnection with
    | some cid => rowsOnConnection publications publishSideA publishSidePayloadA.size cid
    | none => []
  let sideRowsB := match episodeConnection with
    | some cid => rowsOnConnection publications publishSideB publishSidePayloadB.size cid
    | none => []
  let requestIndex := publications.findIdx? (fun (publication : Publication) =>
    publication.subject == requestSubject && publication.reply.isSome)
  let markerIndexA := match markerConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishSideA && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size && publication.cid == cid)
    | none => none
  let markerIndexB := match markerConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishSideB && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size && publication.cid == cid)
    | none => none
  let sideIndexA := match episodeConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishSideA && publication.reply.isNone &&
          publication.size == publishSidePayloadA.size && publication.cid == cid)
    | none => none
  let sideIndexB := match episodeConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishSideB && publication.reply.isNone &&
          publication.size == publishSidePayloadB.size && publication.cid == cid)
    | none => none
  let answerIndex := match requestRow with
    | some request => match request.reply with
      | some reply => publications.findIdx? (fun (publication : Publication) =>
          publication.subject == reply)
      | none => none
    | none => none
  let markersBeforeRequest := match markerIndexA, markerIndexB, requestIndex with
    | some first, some second, some request =>
      first < request && second < request
    | _, _, _ => false
  let fifo := match requestIndex, sideIndexA, sideIndexB, answerIndex with
    | some request, some first, some second, some answer =>
      request < first && first < second && second < answer
    | _, _, _, _ => false
  let answerBound := match requestRow, answerRows.head? with
    | some request, some answer =>
      answer.reply.isNone && answer.headerSize == 0 &&
        answer.size == publishAnswerBytes.size &&
        some answer.cid == episodeConnection && answer.cid != request.cid
    | _, _ => false
  let answered := requestAnsweredExactly observation.answer publishAnswerBytes
  [ { name := s!"{relationPrefix}-start",
      holds := observation.start.isOk && observation.requestIssued,
      detail := s!"{route}: {renderStart observation.start}; the public request was \
issued = {observation.requestIssued}" },
    { name := s!"{relationPrefix}-marker",
      holds := observation.markers && markerRowsA.length == 1 &&
        markerRowsB.length == 1 && markerDistinct && markersBeforeRequest,
      detail := s!"the markers were delivered with their exact bytes = \
{observation.markers}; the parsed trace carries {markerRowsA.length} marker PUB(s) on \
{repr publishSideA} and {markerRowsB.length} on {repr publishSideB} on the \
caller-supplied client connection {repr markerConnection}, distinct from the request \
connection and the episode connection {repr episodeConnection} = {markerDistinct}, \
before the request PUB = {markersBeforeRequest}" },
    { name := s!"{relationPrefix}-side-deliveries",
      holds := observation.readersArmed && observation.sides,
      detail := s!"both side readers registered before the request = \
{observation.readersArmed}; each of the caller's two side subscriptions yielded its own \
queued payload = {observation.sides}" },
    { name := s!"{relationPrefix}-responder-publications",
      holds := sideRowsA.length == 1 && sideRowsB.length == 1,
      detail := s!"on the episode connection {repr episodeConnection} that published the answer \
the parsed trace carries {sideRowsA.length} PUB(s) on {repr publishSideA} with the first \
payload's body size and {sideRowsB.length} on {repr publishSideB} with the second's" },
    { name := s!"{relationPrefix}-fifo-before-answer",
      holds := requestRows.length == 1 && fifo && answerBound && answerRows.length == 1,
      detail := s!"the parsed trace carries {requestRows.length} request PUB(s) on \
{repr requestSubject} with a reply field; the request PUB index {repr requestIndex} precedes \
the side PUB indexes {repr sideIndexA}/{repr sideIndexB}, which precede the answer index \
{repr answerIndex} = {fifo}; exactly one answer publication on the request's parsed reply \
field with the answer's body size, no header block and on the episode connection that \
carried the handler's queued publications = {answerBound}; the reply field carried \
{answerRows.length} publication(s)" },
    { name := s!"{relationPrefix}-answer-once",
      holds := answered && answerRows.length == 1,
      detail := s!"{renderFailureRequest observation.answer}; the request's parsed reply \
field carried {answerRows.length} publication(s)" } ]

/-! ### HP3: the refused first publication faults once and drops the tail -/

/-- What the refused-flush scenario observed through the public routes. -/
private structure PublishFailureObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The in-limit control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The failing request's settlement. -/
  failing : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- Whether the marker on the refused message's subject was delivered. -/
  oversizeMarker : Bool
  /-- Whether the marker on the tail subject was delivered. -/
  tailMarker : Bool
  /-- Whether a later delivery appeared on the refused message's subject. -/
  oversizeAfterRequest : Bool
  /-- Whether a later delivery appeared on the tail subject. -/
  tailAfterRequest : Bool
  /-- The fault `nextFault` reported. -/
  fault : Option String
  /-- Whether a fault arrived inside the bound. -/
  faultObserved : Bool
  /-- The responder's drain. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The post-close fault read. -/
  finalFault : Option String
  /-- Whether the post-close read returned inside the bound. -/
  finalFaultObserved : Bool

/-- Drive the control request and the refused-flush request on one limited
broker. -/
private def publishFailureBody (live : Runtime.Clock) (port : UInt16) :
    Task.EAsync IO.Error PublishFailureObservation := do
  let (responder, caller) ← openPublishClients "publish-failure" port
  let oversizeSub ← subscribePublishSubject caller publishOversizeSide
  let tailSub ← subscribePublishSubject caller publishTail
  let startResult ← captureClient
    (Nats.Transport.LeanIn.Service.start responder publishFailureService
      [publishControlSubject, publishSubject])
  match startResult with
  | .error error => do
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    return { start := .error error, control := none, failing := none,
             oversizeMarker := false, tailMarker := false,
             oversizeAfterRequest := false, tailAfterRequest := false,
             fault := none, faultObserved := false, drain := none,
             finalFault := none, finalFaultObserved := false }
  | .ok running => do
    let oversizeMarker ← publishMarkerWithin live running oversizeSub
      publishOversizeSide publishMarkerPayload
    let tailMarker ← publishMarkerWithin live running tailSub
      publishTail publishMarkerTailPayload
    let control ← captureClient
      (Nats.Transport.LeanIn.Client.request caller publishControlSubject publishControlPayload
        publishRequestTimeoutMs)
    let failing ← captureClient
      (Nats.Transport.LeanIn.Client.request caller publishSubject publishRequestPayload
        publishRequestTimeoutMs)
    let oversizeRead ← deliveryWithin live publishDeliveryBound oversizeSub
    let tailRead ← deliveryWithin live publishDeliveryBound tailSub
    let (fault, faultObserved) ← nextFaultWithin live running
    let drain ← waitBounded live publishObservationBound
      (Nats.Transport.LeanIn.Service.Responder.drain running)
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    let (finalFault, finalFaultObserved) ← nextFaultWithin live running
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    return { start := .ok (), control := some control, failing := some failing,
             oversizeMarker, tailMarker,
             oversizeAfterRequest := oversizeRead.isSome,
             tailAfterRequest := tailRead.isSome,
             fault, faultObserved, drain, finalFault, finalFaultObserved }

/-- The HP3 relations: the control answer and the two markers prove both
detectors; the failing request is unanswered and unanswered on the wire; one
exact typed fault arrives and the queue then ends; no tail or answer
publication appears. -/
private def publishFailureRelations (observation : PublishFailureObservation)
    (rows : List TraceRow) : List Relation :=
  let publications := publicationsOf rows
  let controlRequest := requestRowOn rows publishControlSubject
  let failingRequest := requestRowOn rows publishSubject
  let controlAnswerRows := match controlRequest with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply)
      | none => []
    | none => []
  let responderConnection : Option Nat := controlAnswerRows.head?.map
    (fun (publication : Publication) => publication.cid)
  let markerConnection : Option Nat := match failingRequest with
    | some request => if request.cid > 0 then some (request.cid - 1) else none
    | none => none
  let markerDistinct := match markerConnection, responderConnection, failingRequest with
    | some marker, some episode, some request =>
      marker != episode && marker != request.cid
    | _, _, _ => false
  let oversizeRows := match markerConnection with
    | some cid => rowsOnConnection publications publishOversizeSide
        publishMarkerPayload.size cid
    | none => []
  let tailRows := match markerConnection with
    | some cid => rowsOnConnection publications publishTail
        publishMarkerTailPayload.size cid
    | none => []
  let scenarioConnections : List Nat :=
    (match markerConnection with | some cid => [cid] | none => []) ++
    (match responderConnection with | some cid => [cid] | none => []) ++
    (match controlRequest with | some request => [request.cid] | none => []) ++
    (match failingRequest with | some request => [request.cid] | none => [])
  let oversizePublications := publications.filter (fun (publication : Publication) =>
    publication.subject == publishOversizeSide &&
      scenarioConnections.contains publication.cid)
  let tailPublications := publications.filter (fun (publication : Publication) =>
    publication.subject == publishTail && scenarioConnections.contains publication.cid)
  let failingPublished := match failingRequest with
    | some request => publishedOnReply rows request
    | none => false
  let controlAnswered := requestAnsweredExactly observation.control publishControlAnswer
  let controlBound := match controlRequest, controlAnswerRows.head? with
    | some request, some answer =>
      controlAnswerRows.length == 1 && answer.reply.isNone && answer.headerSize == 0 &&
        answer.size == publishControlAnswer.size && answer.cid != request.cid
    | _, _ => false
  let oversizeIndex := match markerConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishOversizeSide && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size && publication.cid == cid)
    | none => none
  let tailIndex := match markerConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishTail && publication.reply.isNone &&
          publication.size == publishMarkerTailPayload.size && publication.cid == cid)
    | none => none
  let failingIndex := publications.findIdx? (fun (publication : Publication) =>
    publication.subject == publishSubject && publication.reply.isSome)
  let markersBeforeFailing := match oversizeIndex, tailIndex, failingIndex with
    | some oversize, some tail, some failing => oversize < failing && tail < failing
    | _, _, _ => false
  let failingTimedOut := match observation.failing with
    | some (.ok (.error .timeout)) => true
    | _ => false
  let faultHolds := observation.faultObserved && observation.fault == some publishLimitFault
  let oneFault := observation.faultObserved && observation.finalFaultObserved &&
    observation.finalFault.isNone
  let drainFinished := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  [ { name := "hp3-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "hp3-control-answered", holds := controlAnswered && controlBound,
      detail := s!"{renderFailureRequest observation.control}; the parsed trace carries \
{controlAnswerRows.length} control answer publication(s) on the control request's parsed \
reply field, on the responder connection and distinct from the caller = {controlBound}" },
    { name := "hp3-markers",
      holds := observation.oversizeMarker && observation.tailMarker &&
        oversizeRows.length == 1 && tailRows.length == 1 && markerDistinct &&
        markersBeforeFailing,
      detail := s!"the markers were delivered with their exact bytes = \
{observation.oversizeMarker}/{observation.tailMarker}; the parsed trace carries \
{oversizeRows.length} marker PUB(s) on {repr publishOversizeSide} and {tailRows.length} on \
{repr publishTail} on the caller-supplied client connection {repr markerConnection}, \
distinct from the request connection and the episode connection {repr responderConnection} \
= {markerDistinct}, before the failing request PUB = {markersBeforeFailing}" },
    { name := "hp3-failing-request-unanswered",
      holds := failingTimedOut && failingRequest.isSome && !failingPublished,
      detail := s!"{renderFailureRequest observation.failing}; the failing request PUB was \
parsed = {failingRequest.isSome}; a publication appeared on its parsed reply field = \
{failingPublished}" },
    { name := "hp3-publication-fault", holds := faultHolds,
      detail := match observation.fault with
        | some fault => s!"the fault arrived inside the bound = {observation.faultObserved}; \
text {repr fault}; the typed payload-limit text is {repr publishLimitFault}"
        | none => "no fault arrived inside the bound" },
    { name := "hp3-one-fault", holds := oneFault,
      detail := s!"a fault arrived = {observation.faultObserved}; after the drain and close \
the next bounded read returned {repr observation.finalFault} inside its bound = \
{observation.finalFaultObserved}, so the queue ended" },
    { name := "hp3-no-tail-publication",
      holds := !observation.oversizeAfterRequest && !observation.tailAfterRequest &&
        oversizePublications.length == 1 && tailPublications.length == 1,
      detail := s!"after the failing request the caller received a delivery on the refused \
message's subject = {observation.oversizeAfterRequest} and on the tail subject = \
{observation.tailAfterRequest}; the parsed trace carries \
{oversizePublications.length} publication(s) on {repr publishOversizeSide} and \
{tailPublications.length} on {repr publishTail} on this scenario's connections, so only \
the markers are there" },
    { name := "hp3-drain-returns", holds := drainFinished,
      detail := s!"the drain after the refused publication returned without error = \
{drainFinished}" } ]

/-! ### HP4: drain waits for the held failing publication -/

/-- What the held-failing-publication scenario observed. -/
private structure PublishHeldFailureObservation where
  /-- The control service's start result. -/
  controlStart : Except Nats.Transport.LeanIn.ClientError Unit
  /-- The control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The failing service's start result. -/
  start : Except Nats.Transport.LeanIn.ClientError Unit
  /-- Whether the failing request was issued. -/
  requestIssued : Bool
  /-- Whether the marker on the refused message's subject was delivered. -/
  oversizeMarker : Bool
  /-- Whether the marker on the tail subject was delivered. -/
  tailMarker : Bool
  /-- Whether the gate reported its entry before release. -/
  flushHeld : Bool
  /-- Whether the drain's continuation had not fired while held. -/
  pendingWhileHeld : Bool
  /-- Whether the fault callback's gate reported its hold. -/
  faultHeld : Bool
  /-- Whether the drain's continuation had not fired while that callback was
  held. -/
  pendingDuringFault : Bool
  /-- Whether a later delivery appeared on the refused message's subject. -/
  oversizeAfterRequest : Bool
  /-- Whether a later delivery appeared on the tail subject. -/
  tailAfterRequest : Bool
  /-- The failing request's settlement. -/
  answer : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  /-- The fault `nextFault` reported. -/
  fault : Option String
  /-- Whether a fault arrived inside the bound. -/
  faultObserved : Bool
  /-- The drain's settlement. -/
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  /-- The post-close fault read. -/
  finalFault : Option String
  /-- Whether the post-close read returned inside the bound. -/
  finalFaultObserved : Bool

/-- Start one computation and execute exactly one of its steps, returning the
handle its continuation resolves and whether that continuation fired. This is
the driver's single-step control-signal observation: a computation that parks
returns from the step without resolving its handle. -/
private def singleStepContinuation {α : Type} (a : LeanIn.Task.Async α) :
    LeanIn.Task.Async (LeanIn.Task.Task α × Bool) :=
  ⟨fun k ctx => do
    let cell ← LeanIn.Task.Join.new (α := α)
    let fired ← IO.mkRef false
    a.step (fun result ctx' => do
      fired.set true
      LeanIn.Task.Join.resolve cell ctx'.resume result) ctx
    let completed ← fired.get
    k (⟨cell, ctx.cancel⟩, !completed) ctx⟩

/-- The isolated staged-cut run's drain-completion control. Only that run sets
it: while the fault callback is held, the driver awaits the same drain handle
so a drain the cut has already released is observed before the fixed-path
probe. With it unset, the fixed tree takes only the one-step probe. -/
private def completionSeamMode : String := "NATS_LEANIN_SERVICE_HP4_COMPLETION_TEST_MODE"

/-- Drive the held failing publication: one unarmed control answer, then the
armed service whose first queued send is held before its client write. -/
private def publishHeldFailureBody (executor : Runtime.Executor 1024)
    (live : Runtime.Clock) (gateHolder : IO.Ref (Option NatsTransport.Gate))
    (port : UInt16) : Task.EAsync IO.Error PublishHeldFailureObservation := do
  let (responder, caller) ← openPublishClients "publish-held-failure" port
  let oversizeSub ← subscribePublishSubject caller publishOversizeSide
  let tailSub ← subscribePublishSubject caller publishTail
  let controlStart ← captureClient
    (Nats.Transport.LeanIn.Service.start responder publishGateControlService
      [publishGateControlSubject])
  match controlStart with
  | .error error => do
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    return { controlStart := .error error, control := none, start := .error error,
             requestIssued := false, oversizeMarker := false, tailMarker := false,
             flushHeld := false, pendingWhileHeld := false,
             faultHeld := false, pendingDuringFault := false,
             oversizeAfterRequest := false, tailAfterRequest := false, answer := none,
             fault := none, faultObserved := false, drain := none,
             finalFault := none, finalFaultObserved := false }
  | .ok _ => do
    let control ← captureClient
      (Nats.Transport.LeanIn.Client.request caller publishGateControlSubject
        publishControlPayload publishRequestTimeoutMs)
    let gate ← liftIO NatsTransport.arm
    liftIO (gateHolder.set (some gate))
    let startResult ← captureClient
      (Nats.Transport.LeanIn.Service.start responder publishGateService [publishGateSubject])
    match startResult with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      return { controlStart := .ok (), control := some control, start := .error error,
               requestIssued := false, oversizeMarker := false, tailMarker := false,
               flushHeld := false, pendingWhileHeld := false,
               faultHeld := false, pendingDuringFault := false,
               oversizeAfterRequest := false, tailAfterRequest := false, answer := none,
               fault := none, faultObserved := false, drain := none,
               finalFault := none, finalFaultObserved := false }
    | .ok running => do
      let oversizeMarker ← publishMarkerWithin live running oversizeSub
        publishOversizeSide publishMarkerPayload
      let tailMarker ← publishMarkerWithin live running tailSub
        publishTail publishMarkerTailPayload
      let requestTask ← spawnClient
        (Nats.Transport.LeanIn.Client.request caller publishGateSubject publishRequestPayload
          publishRequestTimeoutMs)
      let flushHeld ← gateEntered live publishReadyBound gate.publicationEntered
      unless flushHeld do
        throw (IO.userError "the publication gate did not report entry")
      let (drainTask, pendingWhileHeld) ← liftA
        (singleStepContinuation (Nats.Transport.LeanIn.Service.Responder.drain running))
      liftIO (LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
        (Runtime.sharedPush executor))
      let faultHeld ← gateEntered live publishReadyBound gate.faultEntered
      unless faultHeld do
        throw (IO.userError "the fault callback gate did not report entry")
      let (fault, faultObserved) ← nextFaultWithin live running
      let completionMode ← liftIO (IO.getEnv completionSeamMode)
      match completionMode with
      | some "complete" =>
        match ← waitBounded live publishReadyBound
            (LeanIn.Task.Async.await drainTask) with
        | some _ => pure ()
        | none => throw (IO.userError
            "the staged-cut drain did not settle before the callback release")
      | _ => pure ()
      let (_drainWait, pendingDuringFault) ← liftA
        (singleStepContinuation (LeanIn.Task.Async.await drainTask))
      liftIO (LeanIn.Task.Sync.Semaphore.release gate.faultRelease
        (Runtime.sharedPush executor))
      let answer ← waitBounded live publishObservationBound
        (LeanIn.Task.Async.await requestTask)
      let oversizeRead ← deliveryWithin live publishDeliveryBound oversizeSub
      let tailRead ← deliveryWithin live publishDeliveryBound tailSub
      let drain ← waitBounded live publishObservationBound
        (LeanIn.Task.Async.await drainTask)
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      let (finalFault, finalFaultObserved) ← nextFaultWithin live running
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close caller)
      return { controlStart := .ok (), control := some control, start := .ok (),
               requestIssued := true, oversizeMarker, tailMarker, flushHeld,
               pendingWhileHeld, faultHeld, pendingDuringFault,
               oversizeAfterRequest := oversizeRead.isSome,
               tailAfterRequest := tailRead.isSome, answer := answer,
               fault, faultObserved, drain, finalFault, finalFaultObserved }

/-- The HP4 relations: a control answer proves the parsed-reply detector; the
two markers prove the side detectors; the drain's continuation had not fired
while the first queued send was held; after release exactly one typed fault
arrives and the same drain is still pending while the fault callback is held;
after the callback releases, the queue ends, no tail or answer publication
appears, and the drain returns. -/
private def publishHeldFailureRelations (observation : PublishHeldFailureObservation)
    (rows : List TraceRow) : List Relation :=
  let publications := publicationsOf rows
  let controlRequest := requestRowOn rows publishGateControlSubject
  let controlAnswerRows := match controlRequest with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply)
      | none => []
    | none => []
  let responderConnection : Option Nat := controlAnswerRows.head?.map
    (fun (publication : Publication) => publication.cid)
  let failingRequest := requestRowOn rows publishGateSubject
  let failingPublished := match failingRequest with
    | some request => publishedOnReply rows request
    | none => false
  let failingConnection : Option Nat :=
    ((rows.filterMap TraceRow.subscription).find? (fun (row : SubscribeRow) =>
      row.subject == publishGateSubject)).map (fun row => row.cid)
  -- The caller-supplied client starts before the requesting client, so its
  -- accepted connection is the one before the request's on the broker.
  let markerConnection : Option Nat := match failingRequest with
    | some request => if request.cid > 0 then some (request.cid - 1) else none
    | none => none
  let markerDistinct := match markerConnection, responderConnection, failingConnection,
      failingRequest with
    | some marker, some controlEpisode, some failingEpisode, some request =>
      marker != controlEpisode && marker != failingEpisode && marker != request.cid
    | _, _, _, _ => false
  let markerRowsOversize := match markerConnection with
    | some cid => rowsOnConnection publications publishOversizeSide
        publishMarkerPayload.size cid
    | none => []
  let markerRowsTail := match markerConnection with
    | some cid => rowsOnConnection publications publishTail
        publishMarkerTailPayload.size cid
    | none => []
  let scenarioConnections : List Nat :=
    (match markerConnection with | some cid => [cid] | none => []) ++
    (match responderConnection with | some cid => [cid] | none => []) ++
    (match failingConnection with | some cid => [cid] | none => []) ++
    (match controlRequest with | some request => [request.cid] | none => []) ++
    (match failingRequest with | some request => [request.cid] | none => [])
  let oversizePublications := publications.filter (fun (publication : Publication) =>
    publication.subject == publishOversizeSide &&
      scenarioConnections.contains publication.cid)
  let tailPublications := publications.filter (fun (publication : Publication) =>
    publication.subject == publishTail && scenarioConnections.contains publication.cid)
  let controlAnswered := requestAnsweredExactly observation.control publishControlAnswer
  let controlBound := match controlRequest, controlAnswerRows.head? with
    | some request, some answer =>
      controlAnswerRows.length == 1 && answer.reply.isNone && answer.headerSize == 0 &&
        answer.size == publishControlAnswer.size && answer.cid != request.cid
    | _, _ => false
  let oversizeIndex := match markerConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishOversizeSide && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size && publication.cid == cid)
    | none => none
  let tailIndex := match markerConnection with
    | some cid => publications.findIdx? (fun (publication : Publication) =>
        publication.subject == publishTail && publication.reply.isNone &&
          publication.size == publishMarkerTailPayload.size && publication.cid == cid)
    | none => none
  let failingIndex := publications.findIdx? (fun (publication : Publication) =>
    publication.subject == publishGateSubject && publication.reply.isSome)
  let markersBeforeRequest := match oversizeIndex, tailIndex, failingIndex with
    | some oversize, some tail, some failing => oversize < failing && tail < failing
    | _, _, _ => false
  let faultHolds := observation.faultObserved && observation.fault == some publishLimitFault
  let oneFault := observation.faultObserved && observation.finalFaultObserved &&
    observation.finalFault.isNone
  let drainFinished := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  [ { name := "hp4-start",
      holds := observation.controlStart.isOk && observation.start.isOk &&
        observation.requestIssued,
      detail := s!"the control service start {renderStart observation.controlStart}; the \
failing service start {renderStart observation.start}; the public request was issued = \
{observation.requestIssued}" },
    { name := "hp4-control-answered", holds := controlAnswered && controlBound,
      detail := s!"{renderFailureRequest observation.control}; the parsed trace carries \
{controlAnswerRows.length} control answer publication(s) on the control request's parsed \
reply field, on the responder connection and distinct from the caller = {controlBound}" },
    { name := "hp4-markers",
      holds := observation.oversizeMarker && observation.tailMarker &&
        markerRowsOversize.length == 1 && markerRowsTail.length == 1 &&
        markerDistinct && markersBeforeRequest,
      detail := s!"the markers were delivered with their exact bytes = \
{observation.oversizeMarker}/{observation.tailMarker}; the parsed trace carries \
{markerRowsOversize.length} marker PUB(s) on {repr publishOversizeSide} and \
{markerRowsTail.length} on {repr publishTail} on the caller-supplied client connection \
{repr markerConnection}, distinct from the request connection, the control episode \
connection {repr responderConnection} and the failing episode connection \
{repr failingConnection} = {markerDistinct}, before the request PUB = \
{markersBeforeRequest}" },
    { name := "hp4-flush-held", holds := observation.flushHeld,
      detail := s!"the publication gate reported its entry before release = \
{observation.flushHeld}" },
    { name := "hp4-drain-still-pending",
      holds := observation.flushHeld && observation.pendingWhileHeld,
      detail := s!"the publication gate held = {observation.flushHeld}; the drain's \
continuation had not fired while that held send awaited release = \
{observation.pendingWhileHeld}" },
    { name := "hp4-publication-fault", holds := faultHolds,
      detail := match observation.fault with
        | some fault => s!"the fault arrived inside the bound = {observation.faultObserved}; \
text {repr fault}; the typed payload-limit text is {repr publishLimitFault}"
        | none => "no fault arrived inside the bound" },
    { name := "hp4-fault-callback-held", holds := observation.faultHeld,
      detail := s!"the fault callback's gate reported its hold after the fault was reported \
and before it left the fence = {observation.faultHeld}" },
    { name := "hp4-drain-pending-during-fault",
      holds := observation.faultHeld && observation.pendingDuringFault,
      detail := s!"the fault callback's gate held = {observation.faultHeld}; the same \
drain's continuation had not fired while that callback awaited release = \
{observation.pendingDuringFault}" },
    { name := "hp4-one-fault", holds := oneFault,
      detail := s!"a fault arrived = {observation.faultObserved}; after the drain and close \
the next bounded read returned {repr observation.finalFault} inside its bound = \
{observation.finalFaultObserved}, so the queue ended" },
    { name := "hp4-no-tail-or-answer",
      holds := failingRequest.isSome && !failingPublished &&
        !observation.oversizeAfterRequest && !observation.tailAfterRequest &&
        oversizePublications.length == 1 && tailPublications.length == 1,
      detail := s!"the failing request PUB was parsed = {failingRequest.isSome}; a \
publication appeared on its parsed reply field = {failingPublished}; after the request the \
caller received a delivery on the refused message's subject = \
{observation.oversizeAfterRequest} and on the tail subject = \
{observation.tailAfterRequest}; the parsed trace carries \
{oversizePublications.length} publication(s) on {repr publishOversizeSide} and \
{tailPublications.length} on {repr publishTail} on this scenario's connections, so only \
the markers are there" },
    { name := "hp4-drain-returns", holds := drainFinished,
      detail := s!"the drain returned without error only after the release and the failed \
flush = {drainFinished}" } ]

/-- Poll the broker's trace until the predicate holds, then hold one quiet window
in which a further publication would appear. -/
private def pollPublicationTrace (broker : Broker) (ready : List TraceRow → Bool) :
    IO (List TraceRow) := do
  let _ ← pollTraceUntil broker ((← IO.monoMsNow) + publishTraceBoundMs) ready
  pollTraceUntil broker ((← IO.monoMsNow) + publishQuietWindowMs) (fun _ => false)

/-- Readiness for the HP1/HP2 trace: the request PUB and one answer publication
on its reply field. -/
private def queuedPublishTraceReady (requestSubject : String) (rows : List TraceRow) : Bool :=
  let publications := publicationsOf rows
  match publications.find? (fun (publication : Publication) =>
      publication.subject == requestSubject && publication.reply.isSome) with
  | some request => match request.reply with
    | some reply => publications.any (fun (publication : Publication) =>
        publication.subject == reply)
    | none => false
  | none => false

/-- Readiness for the HP4 trace: the control answer and the request PUB. -/
private def heldFailureTraceReady (rows : List TraceRow) : Bool :=
  let publications := publicationsOf rows
  publications.any (fun (publication : Publication) =>
      publication.subject == publishGateControlSubject && publication.reply.isSome) &&
    publications.any (fun (publication : Publication) =>
      publication.subject == publishGateSubject && publication.reply.isSome)

/-- Run HP1 on one broker. -/
private def runQueuedPublish (broker : Broker) : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (queuedPublishBody live "publish-queued"
      publishSubject publishQueuedService none broker.port)
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the queued-publish scenario did not complete: {error}")
  | .ok observation => do
    let rows ← pollPublicationTrace broker (queuedPublishTraceReady publishSubject)
    pure (queuedPublishRelations "hp1" "Service.start" publishSubject observation rows)

/-- Run HP2 on one broker. -/
private def runQueuedPublishGroup (broker : Broker) : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (queuedPublishBody live "publish-group"
      publishGroupSubject publishGroupService (some publishQueueGroup) broker.port)
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the queue-group publication scenario did not complete: {error}")
  | .ok observation => do
    let rows ← pollPublicationTrace broker (queuedPublishTraceReady publishGroupSubject)
    pure (queuedPublishRelations "hp2" "Service.startQueueGroup" publishGroupSubject
      observation rows)

/-- Run HP3 on one limited broker. -/
private def runPublishFailure (broker : Broker) : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (publishFailureBody live broker.port)
    finally stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the refused-publication scenario did not complete: {error}")
  | .ok observation => do
    let rows ← pollFailureTrace broker publishControlSubject [publishSubject]
    pure (publishFailureRelations observation rows)

/-- Run HP4 on one limited broker. -/
private def runPublishHeldFailure (broker : Broker) : IO (List Relation) := do
  let hooks ← Runtime.Hooks.new
  let live := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let gateHolder ← IO.mkRef (none : Option NatsTransport.Gate)
  let outcome ← try Runtime.run executor (publishHeldFailureBody executor live gateHolder broker.port)
    finally
      clearGate executor gateHolder
      stopRuntime "SERVICE"
  match outcome with
  | .error error =>
    throw (IO.userError s!"the held-publication scenario did not complete: {error}")
  | .ok observation => do
    let rows ← pollPublicationTrace broker heldFailureTraceReady
    pure (publishHeldFailureRelations observation rows)

/-- Run the C1 and C3–C6 scenarios, the handler-publish scenarios and the
refused-publication scenarios, and report every relation. -/
private def runService : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let plain ← withBroker fun broker => do
      pure ((← runC1 broker) ++ (← runConcurrency broker) ++
        (← runDuplicate broker) ++ (← runRefusal) ++ (← runRollback) ++
        (← runQueuedPublish broker) ++ (← runQueuedPublishGroup broker))
    let limited ← withBrokerConfig (some publishLimit) fun broker => do
      pure ((← runPublishHeldFailure broker) ++ (← runPublishFailure broker))
    let allRelations := plain ++ limited
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|service"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"service: {error}"

/-- Run every pre-existing service scenario plus HP1–HP3, excluding HP4. This is
the driver-only reconstruction selector: the no-flush base has no failing
publication path to observe. -/
private def runServiceWithoutHp4 : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let plain ← withBroker fun broker => do
      pure ((← runC1 broker) ++ (← runConcurrency broker) ++
        (← runDuplicate broker) ++ (← runRefusal) ++ (← runRollback) ++
        (← runQueuedPublish broker) ++ (← runQueuedPublishGroup broker))
    let limited ← withBrokerConfig (some publishLimit) fun broker => do
      pure (← runPublishFailure broker)
    let allRelations := plain ++ limited
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|service-without-hp4"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"service-without-hp4: {error}"

/-! ## The `tls` selector (TLS7)

The direct-TLS service scenario starts a responder and a caller client over
`Endpoint.tls` against a real TLS-required loopback broker whose certificate the
run generated. The responder serves one exact subject key over public
`Service.start`; the caller issues two distinct requests over the verified
connection; the handler answers each with its own payload plus a fixed suffix.
The relations bind each answer to the request's bytes, the handler's observation
to the exact subject key and both payloads, drain and both client closes to
their successes, and the broker's trace to a TLS handshake before the parsed
commands on at least the two connections. -/

private def tls7Subject : String := "tls7.contract"
private def tls7Suffix : ByteArray := " | tls7".toUTF8
private def tls7PayloadA : ByteArray := "tls7-request-a".toUTF8
private def tls7PayloadB : ByteArray := "tls7-request-b".toUTF8
private def tls7RequestTimeoutMs : Nat := 8000
private def tls7ObservationBound : Std.Time.Millisecond.Offset := 15000

private structure Tls7Observation where
  start : Except Nats.Transport.LeanIn.ClientError Unit
  requestA : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  requestB : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)
  drain : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  closeCaller : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  closeResponder : Option (Except Nats.Transport.LeanIn.ClientError Unit)
  categories : List (String × ByteArray)

private def tls7Handler (key : String)
    (recorded : Std.Mutex (List (String × ByteArray))) : Nats.Service.Handler where
  subject := key
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ tls7Suffix }
  respond := fun payload _ _ => do
    recorded.atomically do set ((← get) ++ [(key, payload)])
    pure ⟨{ headers := none, bytes := payload ++ tls7Suffix }, rfl⟩

private def tls7Service (recorded : Std.Mutex (List (String × ByteArray))) :
    Nats.Service.Service where
  handlerFor := fun key =>
    if key = tls7Subject then some (tls7Handler key recorded) else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hk : key = tls7Subject
    · simp [hk] at h
      cases h
      rw [hk]
      rfl
    · simp [hk] at h

private def tls7Body (live : Runtime.Clock) (port : UInt16) (caFile : System.FilePath) :
    Task.EAsync IO.Error Tls7Observation := do
  let config : Nats.Transport.LeanIn.Config :=
    { endpoint := .tls "127.0.0.1" port { caFile := some caFile } 65536,
      connectTimeoutMs := 5000, inboxId := "tls7" }
  let responder ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error =>
      throw (IO.userError s!"the TLS7 responder client did not start: {error.message}")
    | .ok client => pure client
  let caller ← match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close responder)
      throw (IO.userError s!"the TLS7 caller client did not start: {error.message}")
    | .ok client => pure client
  let recorded ← Task.EAsync.ofAsync
    (Task.Async.ofIO (Std.Mutex.new ([] : List (String × ByteArray))))
  let start ← captureClient
    (Nats.Transport.LeanIn.Service.start responder (tls7Service recorded) [tls7Subject])
  match start with
  | .error error => do
    let closeCaller ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    let closeResponder ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    pure { start := .error error, requestA := none, requestB := none, drain := none,
           closeCaller := some closeCaller, closeResponder := some closeResponder,
           categories := [] }
  | .ok running => do
    let requestA ← captureClient
      (Nats.Transport.LeanIn.Client.request caller tls7Subject tls7PayloadA
        tls7RequestTimeoutMs)
    let requestB ← captureClient
      (Nats.Transport.LeanIn.Client.request caller tls7Subject tls7PayloadB
        tls7RequestTimeoutMs)
    let drain ← waitBounded live tls7ObservationBound
      (Nats.Transport.LeanIn.Service.Responder.drain running)
    let closeCaller ← captureClient (Nats.Transport.LeanIn.Client.close caller)
    let closeResponder ← captureClient (Nats.Transport.LeanIn.Client.close responder)
    let categories ← Task.EAsync.ofAsync (Task.Async.ofIO
      (recorded.atomically do return (← get)))
    pure { start := .ok (), requestA := some requestA, requestB := some requestB,
           drain, closeCaller := some closeCaller, closeResponder := some closeResponder,
           categories }

private def tls7Answered
    (result : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) =>
    message.payload.toByteArray == expected && message.headers == none
  | _ => false

private def tls7RenderRequest
    (result : Option (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)) : String :=
  match result with
  | none => "no request was issued"
  | some (.error error) => s!"the request was refused: {error.message}"
  | some (.ok (.error .timeout)) => "the request timed out"
  | some (.ok (.error .noResponders)) => "the request found no responders"
  | some (.ok (.error (.closed cause))) =>
    s!"the request was closed before an answer ({repr cause})"
  | some (.ok (.ok message)) =>
    s!"the request answered {message.payload.toByteArray.size} bytes"

private def tls7Relations (observation : Tls7Observation) (connectRows : Nat)
    (tlsHandshakes : Nat) : List Relation :=
  let expectedA := tls7PayloadA ++ tls7Suffix
  let expectedB := tls7PayloadB ++ tls7Suffix
  let drainOk := match observation.drain with
    | some (.ok ()) => true
    | _ => false
  let closeCallerOk := match observation.closeCaller with
    | some (.ok ()) => true
    | _ => false
  let closeResponderOk := match observation.closeResponder with
    | some (.ok ()) => true
    | _ => false
  let observedOk :=
    observation.categories.map (fun entry => entry.1) == [tls7Subject, tls7Subject] &&
      observation.categories.map (fun entry => entry.2) == [tls7PayloadA, tls7PayloadB]
  [ { name := "tls7-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "tls7-request-a-answered",
      holds := tls7Answered observation.requestA expectedA,
      detail := s!"{tls7RenderRequest observation.requestA}; the handler's answer for request A \
is {expectedA.size} bytes" },
    { name := "tls7-request-b-answered",
      holds := tls7Answered observation.requestB expectedB,
      detail := s!"{tls7RenderRequest observation.requestB}; the handler's answer for request B \
is {expectedB.size} bytes" },
    { name := "tls7-handler-observed",
      holds := observedOk,
      detail := s!"the handler was selected for {repr (observation.categories.map (fun entry => entry.1))} \
and accepted {observation.categories.map (fun entry => entry.2.size)} payload byte(s)" },
    { name := "tls7-tls-connection",
      holds := connectRows >= 2 && tlsHandshakes >= 2,
      detail := s!"the broker's trace carried {tlsHandshakes} TLS handshake completion(s) and \
{connectRows} parsed CONNECT command(s) on the TLS listener" },
    { name := "tls7-drain-returns", holds := drainOk,
      detail := match observation.drain with
        | some (.ok ()) => "the responder drain returned success"
        | some (.error error) => s!"the responder drain failed: {error.message}"
        | none => "the responder drain did not return within the bound" },
    { name := "tls7-close-returns", holds := closeCallerOk && closeResponderOk,
      detail := s!"the caller close succeeded = {closeCallerOk}; the responder close succeeded \
= {closeResponderOk}" } ]

private def runTls7 : IO (List Relation) := do
  withTlsBroker fun broker caFile => do
    let hooks ← Runtime.Hooks.new
    let live := Runtime.Clock.live hooks
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    let outcome ← try Runtime.run executor (tls7Body live broker.port caFile)
      finally stopRuntime "TLS7"
    match outcome with
    | .error error => throw (IO.userError s!"the TLS7 scenario did not complete: {error}")
    | .ok observation => do
      let deadline ← IO.monoMsNow
      let rows ← pollTraceUntil broker (deadline + 3000) (fun rows =>
        (rows.filter (fun row => row.text.startsWith "<<- [CONNECT ")).length >= 2)
      let connectRows := (rows.filter (fun row => row.text.startsWith "<<- [CONNECT ")).length
      let raw ← broker.log
      let tlsHandshakes := (raw.splitOn "TLS handshake complete").length - 1
      pure (tls7Relations observation connectRows tlsHandshakes)

/-- Run the TLS7 scenario and report every relation. -/
private def runTlsSelector : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let allRelations ← runTls7
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|tls"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"tls: {error}"

/-! ## The `c2` selector (C2 source conformance)

The `c2` selector reads the package's own `Handler.lean` and `Service.lean`
source bytes and checks the source-level conformance relations to the core
service session: the owner-loop admission and completion sites apply
`Nats.Service.Session.step` and `Nats.Service.Session.completeWith`, and the
removed shell leaves no service-state mutex, no `LeanIn.Async.Service`
occurrence, no shell identifier and no per-subscription serving loop. The type
identity of `Reply.answer` and the unchanged core session remain anchored
review readings in the contract text. No runtime or network is reached. -/

/-- Whether `needle` occurs in `text`. -/
private def c2Contains (text needle : String) : Bool :=
  !needle.isEmpty && (text.splitOn needle).length > 1

/-- How many times `needle` occurs in `text`. -/
private def c2Occurrences (text needle : String) : Nat :=
  if needle.isEmpty then 0 else (text.splitOn needle).length - 1

/-- The patterns from `patterns` that occur in `text`. -/
private def c2Present (text : String) (patterns : List String) : List String :=
  patterns.filter (fun pattern => c2Contains text pattern)

/-- Render a list of present patterns for a relation detail. -/
private def c2RenderList (items : List String) : String :=
  if items.isEmpty then "none"
  else String.intercalate ", " (items.map (fun item => s!"{repr item}"))

/-- Render one C2 relation line. -/
private def renderC2 (relation : Relation) : String :=
  s!"C2|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- The owner delivery hook's admission call. -/
private def c2OwnerAdmissionHook : String :=
  "let (next, admitted) :=\n          spec.admit patternsList current registration message"

/-- The exact admission site applying the core session's step. -/
private def c2ExactAdmitSite : String :=
  "  fun _ current _ message =>\n    match Nats.Wire.viewText? message.subject with\n    | none => (current, [])\n    | some subject =>\n      let request := requestFor current message subject\n      let advanced : RouteState Nats.Service.State :=\n        { current with nextId := current.nextId + 1 }\n      let outcome := Nats.Service.Session.step service current.state (.request request)"

/-- The exact completion site applying the core session's completeWith. -/
private def c2ExactCompleteSite : String :=
  "  fun current reply =>\n    let completed :=\n      Nats.Service.Session.completeWith service current.state reply.pending reply.answer"

/-- The exact route binding its completion to the shared complete site. -/
private def c2ExactRouteComplete : String :=
  "complete := fun current reply =>\n    exactComplete service current { pending := reply.pending, answer := reply.answer }"

/-- Read one source file, turning an IO failure into a setup message. -/
private def c2ReadSource (path : String) : IO (Except String String) := do
  try
    pure (.ok (← IO.FS.readFile path))
  catch error =>
    pure (.error s!"cannot read {path}: {error}")

/-- Run the C2 source-conformance relations and print their lines. -/
private def runC2 : IO UInt32 := do
  let handlerResult ← c2ReadSource "NatsTransport/LeanIn/Handler.lean"
  let serviceResult ← c2ReadSource "NatsTransport/LeanIn/Service.lean"
  match handlerResult, serviceResult with
  | .ok handler, .ok service => do
    let hookPresent := c2Contains service c2OwnerAdmissionHook
    let admitSitePresent := c2Contains service c2ExactAdmitSite
    let admitRoutePresent := c2Contains service "admit := exactAdmit service"
    let ownerCompletePresent := c2Contains service "private def completeOwner"
    let ownerApplyPresent :=
      c2Contains service "let (next, publications) := spec.complete current res"
    let completeSitePresent := c2Contains service c2ExactCompleteSite
    let completeRoutePresent := c2Contains service c2ExactRouteComplete
    let mutexPatterns :=
      ["Std.Mutex (Model", "Std.Mutex AcceptedEntries", "model : Std.Mutex", "model.atomically"]
    let presentMutex := c2Present service mutexPatterns
    let handlerAsync := c2Occurrences handler "LeanIn.Async.Service"
    let serviceAsync := c2Occurrences service "LeanIn.Async.Service"
    let shellIdentifiers :=
      ["AcceptedEntries", "Entry.cancel", "fencedHandler", "dispatchCapacity"]
    let handlerShell := c2Present handler shellIdentifiers
    let serviceShell := c2Present service shellIdentifiers
    let loopPatterns := ["def serve", "serveGuarded"]
    let presentLoops := c2Present service loopPatterns
    let relations : List Relation :=
      [ { name := "r2-owner-admission",
          holds := hookPresent && admitSitePresent && admitRoutePresent,
          detail := s!"the owner delivery hook's `spec.admit` call present = {hookPresent}; \
the `exactAdmit` site's exact `Nats.Service.Session.step service current.state \
(.request request)` block present = {admitSitePresent}; the exact route binds \
`admit := exactAdmit service` = {admitRoutePresent}" },
        { name := "r2-owner-completion",
          holds := ownerCompletePresent && ownerApplyPresent && completeSitePresent &&
            completeRoutePresent,
          detail := s!"the owner completion site `completeOwner` present = \
{ownerCompletePresent}; it applies `spec.complete current res` = {ownerApplyPresent}; the \
exact completion site's `Nats.Service.Session.completeWith service current.state \
reply.pending reply.answer` block present = {completeSitePresent}; the exact route binds \
its completion to `exactComplete` = {completeRoutePresent}" },
        { name := "r3-no-service-mutex", holds := presentMutex.isEmpty,
          detail := s!"service-state mutex forms present in Service.lean = \
{c2RenderList presentMutex}; expected none" },
        { name := "r3-no-async-service", holds := handlerAsync == 0 && serviceAsync == 0,
          detail := s!"`LeanIn.Async.Service` occurrences in Handler.lean = {handlerAsync}, \
in Service.lean = {serviceAsync}; expected none" },
        { name := "r3-shell-identifiers-absent",
          holds := handlerShell.isEmpty && serviceShell.isEmpty,
          detail := s!"removed shell identifiers present in Handler.lean = \
{c2RenderList handlerShell}, in Service.lean = {c2RenderList serviceShell}; expected none" },
        { name := "r3-no-per-subscription-loops", holds := presentLoops.isEmpty,
          detail := s!"per-subscription serving loop definitions present in Service.lean = \
{c2RenderList presentLoops}; expected none" } ]
    for relation in relations do IO.println (renderC2 relation)
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"C2|result|{if ok then "PASS" else "FAIL"}|c2"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  | .error message, _ => do
    IO.eprintln s!"C2|setup|{message}"
    return 2
  | _, .error message => do
    IO.eprintln s!"C2|setup|{message}"
    return 2

end NatsTransportLeanInTest.ContractService

open NatsTransportLeanInTest.ContractService

/-- The driver's entry point: `service` is the `IO` route, `machine` is the
compiled-machine route, `drain` covers the graceful and abrupt ends, `failure`
covers handler and publication fault reporting and the ws/wss scheme refusal,
`wildcard` covers the pattern-aware wildcard route, and `overlap` covers one
arrival matching two registrations; no argument runs the `service` scenario.
`service-without-hp4` runs every pre-existing service scenario plus HP1–HP3 and
excludes HP4 for the driver-only reconstruction. `c2` runs the source-level
conformance check of `Handler.lean` and `Service.lean` to the core service
session. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] => runService
  | ["service"] => runService
  | ["service-without-hp4"] => runServiceWithoutHp4
  | ["machine"] => runMachine
  | ["drain"] => runDrain
  | ["failure"] => runFailure
  | ["wildcard"] => runWildcardSelector
  | ["overlap"] => runOverlapSelector
  | ["tls"] => runTlsSelector
  | ["c2"] => runC2
  | selector => do
    IO.eprintln s!"service-contract|setup|unknown selector {selector}"
    return 2
