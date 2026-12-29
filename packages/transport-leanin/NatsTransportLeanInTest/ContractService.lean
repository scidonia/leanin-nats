import Http.H1
import Http.Wire
import Std.Sync.Mutex
import LeanIn.Task.Sync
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

The actor is a NATS application that starts two worker-bound LeanIn
connections — a responder connection and a caller connection — creates a
`Service` handle over the responder connection with `Connection.service` on
that worker lane, starts the public `Nats.Transport.LeanIn.Service.start`
route on that handle for one exact subject key, and then issues a public
request on that key over the caller. Both connections and their client handles
start before the Service handle and route, and the request follows
`Service.start` immediately with no wait; because LeanIn connections disable
echo, a request on the responder connection would never reach its own
subscription. The service's
handler is the core handler's existing `IO` callback; the driver counts its
invocations and it answers with the request payload plus a fixed suffix. The
relation is therefore bound to this request's own bytes rather than to a constant
some other responder could also send.

The `machine` selector drives the same public boundary with the compiled
machine fixture: a `Service` handle is created over the responder connection
and the service is started through public `Service.startMachine` on that
handle over the fixture's bound bundle, the caller's request is spawned so the driver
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
dedicated carrier threads each host one public responder connection whose
`Service` handle starts the machine service on a single-worker
`Sched.Executor` and a persistent `Runtime.withCarrierLoop`, and a third hosts
the caller. Each machine's awaits use an application-supplied
`Service.Capability.push` from its `Env`, built from that carrier's own pinned
route for worker `0`; the relations require that capability to deliver the
handler's awaited continuation and the caller to receive that request's own
bytes. Each carrier creates a `Service` handle over its own connection and
starts through `Service.startMachineQueueGroup` on that handle with one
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

The `handler-publish` selector drives the compiled machine's capability publish
path: the responder carrier builds a `Capability` from its `Service` handle with
`Service.capability` and starts the machine service with `Service.startMachine`,
the caller issues three public requests, and an observer client subscribes with
public `Client.subscribe` to the side subject. The handler awaits
`Capability.publish` through the capability's own push, publishes the marker
while held on a driver gate, answers with the success suffix on the publish
result, matches the typed refusal when publishing on a malformed subject and
answers with its error-branch suffix, and serves a following request on the same
connection. The relations bind the observer's exact marker bytes and the
broker's parsed side `PUB` on the responder connection before the answer `HPUB`
while the request is unresolved, require no traced publication for the malformed
subject, and state the near-miss controls.

The `drain` selector drives the graceful and abrupt ends over the public
`Responder.drain` and `Connection.close` routes. The `failure` selector drives a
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
drains. Each drain is bounded. The same selector drives the C13 ws service
route scenario: each of the five public service route entries starts over
`Endpoint.ws` against a loopback websocket broker, receives one public request
and answers it with its handler fixture's exact bytes and headers, and none of
the five typed start results is `ConnectionError.unsupportedScheme`. The `tls`
selector additionally drives WS2, the same five route entries over
`Endpoint.wss` against a loopback TLS websocket broker whose generated
certificate the connections trust.

The `wildcard` selector drives the public `Service.startWildcard` route over a
`Service` handle created over the scenario worker connection on the same
controlled loopback peer. The service's handlers are `a.*` and `b.*` with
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

/-- Poll the broker's exit at 50 ms intervals for at most `fuel` steps. -/
private partial def brokerAwaitExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (fuel : Nat) : IO Bool := do
  match ← child.tryWait with
  | some _ => pure true
  | none =>
    if fuel == 0 then pure false
    else do
      IO.sleep 50
      brokerAwaitExit child (fuel - 1)

/-- The broker log content for a timeout diagnostic; unreadable logs are named. -/
private def readLogForTimeout (logFile : System.FilePath) : IO String := do
  try
    IO.FS.readFile logFile
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ""
    | _ => pure s!"<cannot read broker log {logFile}: {error}>"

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
`marker`. A present-but-partial ports file is retried until the deadline; a
timeout reports the ports file content and the broker log. -/
private partial def waitForPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (logFile : System.FilePath) (child : IO.Process.Child cfg) (marker : String) :
    Nat → IO UInt16
  | 0 => do
    let logText ← readLogForTimeout logFile
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      throw (IO.userError s!"nats-server wrote a ports file with no {marker} URL within the \
deadline: {ports}\nbroker log:\n{logText}")
    | none =>
      throw (IO.userError s!"nats-server did not write a ports file within the deadline\n\
broker log:\n{logText}")
  | fuel + 1 => do
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match portAfter ports marker with
      | some port => return port
      | none =>
        match ← child.tryWait with
        | some code =>
          throw (IO.userError s!"nats-server exited with status {code} before writing a \
{marker} URL in its ports file: {ports}")
        | none =>
          IO.sleep 20
          waitForPort directory logFile child marker fuel
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        IO.sleep 20
        waitForPort directory logFile child marker fuel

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
        unless ← brokerAwaitExit child 40 do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          unless ← brokerAwaitExit child 100 do
            throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child "nats://127.0.0.1:" 1500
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
        unless ← brokerAwaitExit child 40 do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          unless ← brokerAwaitExit child 100 do
            throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child "tls://127.0.0.1:" 1500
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

/-- The accepted client connections the broker's trace names. -/
private def connectRows (rows : List TraceRow) : List TraceRow :=
  rows.filter fun row => row.text.startsWith "<<- [CONNECT "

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

/-- The publications the broker trace parsed. -/
private def publicationsOf (rows : List TraceRow) : List Publication :=
  rows.filterMap TraceRow.publication

/-- The request publication on an exact subject, with its parsed reply field. -/
private def requestRowOn (rows : List TraceRow) (subject : String) : Option Publication :=
  (publicationsOf rows).find? (fun publication =>
    publication.subject == subject && publication.reply.isSome)

/-- The accepted connection the broker traced for one worker's marker `PUB`. -/
private def traceMarkerCid (rows : List TraceRow) (subject : String) : Option Nat :=
  (publicationsOf rows).find? (fun publication =>
    publication.subject == subject && publication.reply.isNone) |>.map (fun p => p.cid)

/-- The subscription rows for one exact subject. -/
private def subscriptionRowsFor (rows : List TraceRow) (subject : String) :
    List SubscribeRow :=
  (rows.filterMap TraceRow.subscription).filter (fun row => row.subject == subject)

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
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- A worker-bound connection and its short-lived client handle. -/
private structure ClientSession where
  connection : Nats.Transport.LeanIn.Connection
  client : Nats.Transport.LeanIn.Client

private instance : Coe ClientSession Nats.Transport.LeanIn.Client :=
  ⟨fun session => session.client⟩

private instance : Coe ClientSession Nats.Transport.LeanIn.Connection :=
  ⟨fun session => session.connection⟩

private def startSession {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config := {}) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession := do
  let connection ← Nats.Transport.LeanIn.Connection.startOn executor config
  let client ← Nats.Transport.LeanIn.Connection.client connection {}
  pure { connection, client }

/-- Run `action` with a Service handle created over `connection` on its owning
worker lane with the default `Service.Config`. -/
private def withService {α : Type}
    (connection : Nats.Transport.LeanIn.Connection)
    (action : Nats.Transport.LeanIn.Service →
      Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError α := do
  let handle ← Nats.Transport.LeanIn.Connection.service connection
  action handle

/-! ## Worker lanes and the controlled peer host

Each public client lives on one worker lane: a dedicated OS thread with its own
`Sched.Executor`, a persistent `Runtime.withCarrierLoop`, and a server task that
keeps the executor driven for the lane's whole lifetime while submitted actions
run as tasks on that executor. A client start and every public operation on that
client run on its owning lane; two live clients therefore never share an
executor. -/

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

private structure LaneJob where
  run : Runtime.Executor 1024 → Task.EAsync IO.Error Unit

private structure LaneState where
  jobs : List LaneJob := []
  stopping : Bool := false

private structure WorkerLane where
  tag : String
  state : Std.Mutex LaneState
  wake : LeanIn.Task.Sync.Semaphore
  task : _root_.Task (Except IO.Error Unit)
  executor : Runtime.Executor 1024

private partial def laneServer (state : Std.Mutex LaneState)
    (wake : LeanIn.Task.Sync.Semaphore)
    (executor : Runtime.Executor 1024) : Task.Async Unit := do
  let _ ← LeanIn.Task.Sync.Semaphore.acquire wake
  let (jobs, stopping) ← Task.Async.ofIO (state.atomically do
    let current ← get
    set { current with jobs := [] }
    pure (current.jobs, current.stopping))
  for job in jobs do
    let _ ← LeanIn.Task.Async.spawn (job.run executor)
    pure ()
  if stopping then pure ()
  else laneServer state wake executor

private def laneProgram (state : Std.Mutex LaneState)
    (wake : LeanIn.Task.Sync.Semaphore)
    (ready : IO.Promise (Except IO.Error (Runtime.Executor 1024))) : IO Unit := do
  try
    Runtime.withCarrierLoop fun loop => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      IO.Promise.resolve (.ok executor) ready
      Runtime.runOn loop executor (laneServer state wake executor)
  catch error =>
    IO.Promise.resolve (.error error) ready
    pure ()

private def WorkerLane.start (tag : String) : IO WorkerLane := do
  let state ← Std.Mutex.new ({} : LaneState)
  let wake ← LeanIn.Task.Sync.Semaphore.new 0
  let ready ← IO.Promise.new (α := Except IO.Error (Runtime.Executor 1024))
  let task ← IO.asTask (laneProgram state wake ready) _root_.Task.Priority.dedicated
  match ← IO.wait ready.result? with
  | some (.ok executor) => pure { tag, state, wake, task, executor }
  | some (.error error) =>
    throw (IO.userError s!"{tag}: the worker lane could not start: {error}")
  | none => throw (IO.userError s!"{tag}: the worker lane published no readiness")

/-- Wake a worker lane's root step. A live executor admits the shared route,
which wakes the lane driver; after `Sched.Executor.stop` that route is refused,
so the wake goes to worker `0`'s pinned lane, whose owner stop admission keeps
serving the lane root while its carrier loop stays driven. -/
private def WorkerLane.releaseWake (lane : WorkerLane) : IO Unit := do
  if ← LeanIn.Sched.Executor.isStopping lane.executor then
    LeanIn.Task.Sync.Semaphore.release lane.wake
      (fun item => LeanIn.Sched.Executor.pushPinnedOwnerRaw lane.executor 0 item)
  else
    LeanIn.Task.Sync.Semaphore.release lane.wake (Runtime.sharedPush lane.executor)

private def captureLane {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

private def WorkerLane.submit {α : Type} (lane : WorkerLane)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let promise ← IO.Promise.new (α := Except IO.Error α)
  let job : LaneJob :=
    { run := fun executor => do
        let result ← captureLane (action executor)
        liftIO (IO.Promise.resolve result promise) }
  lane.state.atomically do
    let current ← get
    set { current with jobs := current.jobs ++ [job] }
  lane.releaseWake
  match ← IO.wait promise.result? with
  | some result => pure result
  | none => pure (.error (IO.userError "a worker lane job completed without a result"))

/-- Stop the lane's executor from the driver thread while leaving its root
driven, so the executor's stop drain and post-stop observations complete. -/
private def WorkerLane.stopExecutor (lane : WorkerLane) : IO Unit := do
  unless ← LeanIn.Sched.Executor.isStopping lane.executor do
    LeanIn.Sched.Executor.stop lane.executor

/-- Stop a worker lane's root; an already-requested stop waits for the same
root task and sends no further wake. -/
private def WorkerLane.stop (lane : WorkerLane) : IO Unit := do
  let first ← lane.state.atomically do
    let current ← get
    if current.stopping then pure false
    else
      set { current with stopping := true }
      pure true
  if first then lane.releaseWake
  match ← IO.wait lane.task with
  | .ok () => pure ()
  | .error error => throw error

/-- Stop every named worker lane in order, attempting each stop even after an
earlier failure and reporting each failure with its lane tag. -/
private def stopWorkerLanes (lanes : List WorkerLane) : IO (List String) := do
  let rec go : List WorkerLane → List String → IO (List String)
    | [], failures => pure failures.reverse
    | lane :: rest, failures => do
      let failure ← try
          WorkerLane.stop lane
          pure (none : Option String)
        catch error => pure (some s!"{lane.tag}: {error}")
      go rest (match failure with
        | some text => text :: failures
        | none => failures)
  go lanes []

/-- Run a scenario body and then stop every worker lane. Each stop is attempted
in order; a body failure stays first with any cleanup failure appended after
it, and a cleanup failure alone is raised with its lane context. -/
private def withWorkerCleanup {α : Type} (tag : String) (lanes : List WorkerLane)
    (body : IO α) : IO α := do
  let outcome : Except IO.Error α ← try
      pure (.ok (← body))
    catch error => pure (.error error)
  let failures ← stopWorkerLanes lanes
  match outcome, failures with
  | .ok value, [] => pure value
  | .ok _, _ =>
    throw (IO.userError s!"{tag}: cleanup failed stopping worker lanes: \
{String.intercalate "; " failures}")
  | .error primary, [] => throw primary
  | .error primary, _ =>
    throw (IO.userError s!"{primary}; cleanup also failed stopping worker lanes: \
{String.intercalate "; " failures}")

/-- Run one action on a worker lane, reporting a raised driver failure as a setup
exception with the tag. -/
private def laneRun {α : Type} (lane : WorkerLane) (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) : IO α := do
  match ← lane.submit action with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error}")

/-- Run one public client operation on a worker lane and reveal its typed
result. -/
private def laneOpResult {α : Type} (lane : WorkerLane) (tag : String)
    (action : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    IO (Except Nats.Transport.LeanIn.ConnectionError α) :=
  laneRun lane tag (fun _ => captureClient action)

/-- Run one public operation on a worker lane, reporting a typed refusal as a
setup exception. -/
private def laneOp {α : Type} (lane : WorkerLane) (tag : String)
    (action : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) : IO α := do
  match ← laneOpResult lane tag action with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error.message}")

/-- Start one public connection and client handle on a worker lane with that
lane's executor. -/
private def laneStart (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config) : IO ClientSession := do
  match ← laneOpResult lane tag
      (startSession lane.executor config) with
  | .ok session => pure session
  | .error error =>
    throw (IO.userError s!"the {tag} connection did not start: {error.message}")

/-- Start one public connection on a worker lane and return its typed result. -/
private def laneStartResult (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    IO (Except Nats.Transport.LeanIn.ConnectionError ClientSession) := do
  laneRun lane tag (fun executor =>
    captureClient (startSession executor config))

/-- Spawn one public operation on its owning lane, returning its handle. -/
private def laneSpawnOp {α : Type} (lane : WorkerLane) (tag : String)
    (action : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    IO (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError α)) :=
  laneRun lane tag (fun _ => liftA (LeanIn.Task.Async.spawn action))

/-- Spawn one request on the caller's lane. -/
private abbrev RequestHandle :=
  LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)

private def laneSpawnRequest (lane : WorkerLane) (tag : String)
    (client : Nats.Transport.LeanIn.Client) (subject : String)
    (payload : ByteArray) (timeoutMs : Nat) : IO RequestHandle :=
  laneSpawnOp lane tag
    (Nats.Transport.LeanIn.Client.request client subject payload (some timeoutMs))

/-- Submit one action and return the task handle the lane resolved it to. -/
private def laneSpawn {α : Type} (lane : WorkerLane) (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) :
    IO (LeanIn.Task.Task (Except IO.Error α)) :=
  laneRun lane tag (fun executor =>
    liftA (LeanIn.Task.Async.spawn (action executor)))

/-- Run one setup action, tagging any raised driver failure with its scenario
name. -/
private def withSetupTag {α : Type} (message : String) (action : IO α) : IO α := do
  try action
  catch error => throw (IO.userError s!"{message}: {error}")

/-- Sleep for a number of milliseconds. -/
private def sleepMs (milliseconds : Nat) : IO Unit :=
  IO.sleep milliseconds.toUInt32

/-- Poll a `Join` cell until it holds a value or the monotone deadline passes. -/
private partial def awaitCellBefore {α : Type} (deadline : Nat)
    (cell : LeanIn.Task.Join α) : IO (Option α) := do
  match ← LeanIn.Task.Join.value? cell with
  | some value => pure (some value)
  | none =>
    if (← IO.monoMsNow) ≥ deadline then pure none
    else do
      IO.sleep 5
      awaitCellBefore deadline cell

/-- Poll a task handle until it settles or the monotone deadline passes. -/
private def awaitTaskBefore {α : Type} (milliseconds : Nat)
    (task : LeanIn.Task.Task α) : IO (Option α) := do
  awaitCellBefore ((← IO.monoMsNow) + milliseconds) task.cell

/-- Await a `Join` cell's value without a per-event timeout. -/
private partial def awaitJoinValue {α : Type} (cell : LeanIn.Task.Join α) : IO α := do
  match ← LeanIn.Task.Join.value? cell with
  | some value => pure value
  | none =>
    IO.sleep 1
    awaitJoinValue cell

/-- A millisecond bound as a `Nat`. -/
private def offsetMs (offset : Std.Time.Millisecond.Offset) : Nat :=
  offset.toInt.toNat

/-- Poll a semaphore's permit until one is taken or the monotone deadline passes. -/
private partial def semaphoreEnteredBefore (sem : LeanIn.Task.Sync.Semaphore) (deadline : Nat) :
    IO Bool := do
  if ← LeanIn.Task.Sync.Semaphore.tryAcquire sem then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  IO.sleep 5
  semaphoreEnteredBefore sem deadline

/-- Poll an environment value until it equals `value` or the monotone deadline
passes. -/
private partial def awaitEnvBefore (name value : String) (deadline : Nat) : IO Bool := do
  if (← IO.getEnv name) == some value then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  IO.sleep 5
  awaitEnvBefore name value deadline

/-- The accepted connection ids the controlled peer recorded. -/
private def peerConnectCids (events : List String) : List Nat :=
  events.filterMap fun event =>
    match event.splitOn "|" with
    | ["CONNECT", cidText] => cidText.toNat?
    | _ => none

/-- The accepted connection ids that published on one exact subject in the
controlled peer's log. -/
private def peerPublicationCidsOnSubject (events : List String) (subject : String) : List Nat :=
  events.filterMap fun event =>
    match event.splitOn "|" with
    | "PUB" :: cidText :: actual :: _ => if actual == subject then cidText.toNat? else none
    | "HPUB" :: cidText :: actual :: _ => if actual == subject then cidText.toNat? else none
    | _ => none

/-- Run one scenario body with `count` distinct worker lanes, each on its own
executor, carrier loop and dedicated OS thread, and stop every lane afterwards. -/
private def withWorkerLanes {α : Type} (tag : String) (count : Nat)
    (body : List WorkerLane → IO α) : IO α := do
  let rec startLanes : Nat → List WorkerLane → IO (List WorkerLane)
    | 0, lanes => pure lanes.reverse
    | n + 1, lanes => do
      let lane ← WorkerLane.start s!"{tag} worker {n + 1}"
      startLanes n (lane :: lanes)
  let lanes ← startLanes count []
  withWorkerCleanup tag lanes (body lanes)

/-- Run a scenario against the controlled loopback peer, whose listener and
connection reader stay on a dedicated peer-host lane while the driver's plain
`IO` body acts on the peer and the client workers. -/
private def withPeerHost {α : Type} (tag : String)
    (body : Runtime.Hooks → WorkerLane → NatsTransportLeanInTest.ServicePeers.RecordingPeer →
      IO α) : IO α := do
  let host ← WorkerLane.start s!"{tag} peer host"
  withWorkerCleanup tag [host] do
    let hooks ← Runtime.Hooks.new
    let peer ← laneRun host tag (fun _ =>
      liftIO NatsTransportLeanInTest.ServicePeers.RecordingPeer.start)
    let _ ← laneRun host tag (fun _ =>
      liftA (LeanIn.Task.Async.spawn (peer.serve hooks)))
    body hooks host peer

/-- Run a peer fixture action on the peer host lane. -/
private def peerRun {α : Type} (host : WorkerLane) (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) : IO α :=
  laneRun host tag action

/-- Poll the peer's ordered log until `ready` holds or the monotone deadline
passes; the bound is a setup watchdog, never an observation. -/
private partial def awaitPeerEventsUntil
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (deadline : Nat) (ready : List String → Bool) : IO (List String) := do
  let events ← peer.events
  if ready events then return events
  if (← IO.monoMsNow) ≥ deadline then return events
  IO.sleep 5
  awaitPeerEventsUntil peer deadline ready

/-- Poll the broker's trace until `ready` holds, bounded by `milliseconds`. -/
private def awaitTraceUntil (broker : Broker) (milliseconds : Nat)
    (ready : List TraceRow → Bool) : IO (List TraceRow) := do
  pollTraceUntil broker ((← IO.monoMsNow) + milliseconds) ready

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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The public request's settlement, when the service started. -/
  request : Option Nats.RequestResult

/-- The scenario on the executor: start the responder and caller connections
with their client handles, create a `Service` handle over the responder
connection and start the public service route on it for the exact key, issue
one public request on the caller immediately after `Service.start` with no
wait, and close both connections. The handler callback and the service run on
the responder connection; the request travels on the caller's own connection
because echo is disabled. -/
private def scenarioBody (port : UInt16) (calls : Std.Mutex Nat) : IO Observation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000 }
  withWorkerLanes "C1" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "responder" config
      let caller ← laneStart callerLane "caller" config
      let start ← match ← laneOpResult responderLane "responder"
          (withService responder fun handle =>
            Nats.Transport.LeanIn.Service.start handle (service calls) [serviceSubject]) with
        | .ok _responder => pure (.ok ())
        | .error error => pure (.error error)
      let request ←
        if start.isOk then
          match ← laneOpResult callerLane "caller"
              (Nats.Transport.LeanIn.Client.request caller serviceSubject requestPayload
                (some requestTimeoutMs)) with
            | .ok result => pure (some result)
            | .error error =>
              throw (IO.userError s!"the request did not settle: {error.message}")
        else pure none
      match ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller) with
      | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
      | .ok () => pure ()
      match ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder) with
      | .error error =>
        throw (IO.userError s!"the responder client did not close: {error.message}")
      | .ok () => pure ()
      pure { start, request }
    | _ => throw (IO.userError "C1: expected two worker lanes")

/-- Run the scenario on two fresh worker lanes and read the callback count
afterwards. -/
private def runScenario (port : UInt16) : IO (Except IO.Error Observation × Nat) := do
  let calls ← Std.Mutex.new (0 : Nat)
  let outcome ← try
      pure (.ok (← scenarioBody port calls))
    catch error => pure (.error error)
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
private def renderStart : Except Nats.Transport.LeanIn.ConnectionError Unit → String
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
    (rows : List TraceRow) (baseConnections : Nat) : List Relation :=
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
    { name := "reply-subject",
      holds := bound.isSome &&
        ((connectRows rows).drop baseConnections).length == 2,
      detail := s!"{requestDetail}; {boundDetail}; accepted client connections = \
{((connectRows rows).drop baseConnections).length}" } ]

/-! ## The `service` selector

The `service` selector runs the C1 request/reply scenario, the concurrency,
duplicate-key, refusal and rollback scenarios for C3–C6, and the HP1–HP4
handler-publish and refused-publication scenarios. Each scenario returns its
relations; the selector prints them in order and reports one result line. -/

/-- Run the C1 request/reply scenario against one real broker and read its
trace while the broker is still running. -/
private def runC1 (broker : Broker) : IO (List Relation) := do
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let (outcome, calls) ← runScenario broker.port
  match outcome with
  | .error error => throw (IO.userError s!"the scenario did not complete: {error}")
  | .ok observation =>
    let rows ← pollTrace broker serviceSubject 3000
    pure (relations observation calls rows baseConnections)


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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The spawned request's settlement; `none` is the expired observation bound. -/
  request : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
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
private def machineScenarioBody (hc : Runtime.HarnessClock)
    (controls : MachineHandler.Controls) (armed : LeanIn.Task.Task Unit)
    (responderLane callerLane : WorkerLane) (port : UInt16) :
    IO MachineObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000 }
  let responder ← laneStart responderLane "responder" config
  let caller ← laneStart callerLane "caller" config
  let start ← match ← laneOpResult responderLane "responder"
      (withService responder fun handle =>
        Nats.Transport.LeanIn.Service.startMachine handle controls
          [MachineHandler.bundle] [MachineHandler.subject]) with
    | .ok _responder => pure (.ok ())
    | .error error => pure (.error error)
  let requestTask ←
    if start.isOk then
      let task ← laneSpawnOp callerLane "caller"
        (Nats.Transport.LeanIn.Client.request caller MachineHandler.subject
          MachineHandler.requestPayload (some machineRequestTimeoutMs))
      pure (some task)
    else pure none
  let (timerArmed, unansweredTimer) ← match requestTask with
    | none => pure (false, false)
    | some task =>
      match ← awaitTaskBefore (offsetMs machineBound) armed with
      | some () =>
        let value ← LeanIn.Task.Join.value? task.cell
        pure (true, value.isNone)
      | none => pure (false, false)
  let timerFired ←
    if timerArmed then Runtime.HarnessClock.advance hc else pure false
  let gateAcknowledged ←
    if timerFired then
      match ← awaitTaskBefore (offsetMs machineBound) controls.gateReached with
      | some () => pure true
      | none => pure false
    else pure false
  let unansweredGate ← match requestTask with
    | none => pure false
    | some task =>
      if gateAcknowledged then do
        let value ← LeanIn.Task.Join.value? task.cell
        pure value.isNone
      else pure false
  LeanIn.Task.Join.resolve controls.gate.cell
    (Runtime.sharedPush responderLane.executor) ()
  let requestResult ← match requestTask with
    | none => pure none
    | some task => awaitTaskBefore (offsetMs machineBound) task
  match ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller) with
  | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
  | .ok () => pure ()
  match ← laneOpResult responderLane "responder"
      (Nats.Transport.LeanIn.Connection.close responder) with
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
  let outcome ← try
      pure (.ok (← withWorkerLanes "C13" 2 fun lanes => match lanes with
        | [responderLane, callerLane] =>
          let controls : MachineHandler.Controls :=
            { clock := localHarnessClock hc
                (Runtime.sharedPush responderLane.executor) armed
              gate := gate
              gateReached := gateReached }
          machineScenarioBody hc controls armed responderLane callerLane port
        | _ => throw (IO.userError "C13: expected two worker lanes")))
    catch error => pure (.error error)
  return outcome

/-- Render the machine scenario's request result for a detail line. -/
private def renderMachineRequest :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) → String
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
    { name := "reply-subject",
      holds := bound.isSome && (connectRows rows).length == 2,
      detail := match requestRow, bound with
        | some request, some response =>
          s!"the server parsed the request PUB on {repr MachineHandler.subject} on connection \
{request.cid} and the response HPUB subject {repr response.subject} on connection \
{response.cid} with a {response.headerSize}-byte block and {response.size}-byte body; \
accepted client connections = {(connectRows rows).length}"
        | _, _ =>
          s!"the server's trace does not hold the request PUB and the response HPUB on that \
request's parsed reply field with the answer's declared sizes; accepted client connections = \
{(connectRows rows).length}" } ]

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

/-- The marker subject one carrier or caller publishes on its own connection. -/
private def capabilityMarkerSubject (tag : String) : String :=
  s!"transport.leanin.service.capability.{tag}.marker"

/-- The bytes that marker carries. -/
private def capabilityMarkerPayload : ByteArray :=
  "transport-leanin capability marker".toUTF8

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

/-- What one carrier's machine may use and report. `push` is the
application-supplied push the handler's awaits use and the value packed into
that carrier's `Service.capability`. `gate` is the pending operation the driver
releases through that same push, and `awaiting` is resolved after the handler
registers its continuation on the still-unresolved gate cell. `deliveries`
counts the capability's own pushes, and `resumedAt` is the count the handler's
continuation observed when it resumed. `entries` counts the entries the machine
took. `drainStart` is the driver's signal to begin this carrier's responder
drain; `drainStarted` is resolved with the drain handle once it is launched on
that carrier's loop, `drainSettled` with the drain's result once it returns,
and `closed` with the client-close outcome after that. -/
private structure CapabilityControls where
  /-- The application-supplied push the handler's awaits use. -/
  push : LeanIn.Task.Item → BaseIO Unit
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
    IO.Promise (Except String (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))
  /-- The drain's settlement once it returned. -/
  drainSettled : IO.Promise (Except String Unit)
  /-- The client-close outcome after the drain returned. -/
  closed : IO.Promise (Except String Unit)

/-- The machine's environment: the driver's controls and the capability built
from the carrier's own `Service` handle, so the handler's awaits use the
carrier's `Service.client`-backed capability. -/
private structure CapabilityEnv where
  /-- The driver's observation and release controls. -/
  controls : CapabilityControls
  /-- The capability environment packed from the carrier's Service handle. -/
  capability : Nats.Transport.LeanIn.Service.Capability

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
    (env : CapabilityEnv) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : capabilityContract.accepts payload = true) :
    Nats.Service.Answer capabilityContract payload := do
  let _entry : Unit := await (LeanIn.Async.awaitOp env.capability.push
    (LeanIn.Task.Async.ofIO (capabilityIncrement env.controls.entries)))
  let _awaited : Unit := await (LeanIn.Async.awaitOp env.capability.push
    (capabilityRunOn env.controls))
  let _resumed : Unit := await (LeanIn.Async.awaitOp env.capability.push
    (LeanIn.Task.Async.ofIO (do
      let count ← capabilityCountOf env.controls.deliveries
      capabilitySet env.controls.resumedAt count
      IO.Promise.resolve () env.controls.resumed)))
  return ⟨{ headers := none, bytes := payload ++ capabilityAnswerSuffix }, rfl⟩

/-- One carrier's bundle: the capability machine bound to its own core handler. -/
private def capabilityBundleFor (subject : String) :
    Nats.Transport.LeanIn.Service.MachineHandler CapabilityEnv :=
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
      (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))
  let drainSettled ← IO.Promise.new (α := Except String Unit)
  let closed ← IO.Promise.new (α := Except String Unit)
  let push : LeanIn.Task.Item → BaseIO Unit := fun item => do
    (deliveries.atomically do modify (fun count => count + 1))
    Sched.Executor.pushPinnedRaw executor 0 (LeanIn.Task.Item.sendable item).val
  pure { push := push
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
  /-- The accepted connection that carried carrier A's marker. -/
  aMarker : Option Nat
  /-- The accepted connection that carried carrier B's marker. -/
  bMarker : Option Nat
  /-- The accepted connection that carried the caller's marker. -/
  callerMarker : Option Nat
  /-- The number of accepted client connections the broker traced. -/
  accepted : Nat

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
  answer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)

/-- Render a carrier's request settlement for a detail line. -/
private def renderCapabilityAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) → String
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
  match topology.a, topology.b, topology.aMarker, topology.bMarker,
      topology.callerMarker with
  | [rowA], [rowB], some markerA, some markerB, some markerCaller =>
    rowA.subject == capabilitySubjectA &&
      rowA.queueGroup == some capabilityQueueGroup &&
        rowB.subject == capabilitySubjectB &&
          rowB.queueGroup == some capabilityQueueGroup &&
            rowA.cid == markerA && rowB.cid == markerB &&
              markerA != markerB && markerA != markerCaller &&
                markerB != markerCaller && topology.accepted == 3
  | _, _, _, _, _ => false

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
{repr capabilityQueueGroup}, each on its carrier's own marker connection \
({repr (topology.aMarker, topology.bMarker)}, caller {repr topology.callerMarker}), and the \
three accepted connections are distinct; accepted client connections = \
{topology.accepted}" },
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
      (List (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) := do
  let handles ← [(capabilitySubjectA, capabilityRequestA),
                 (capabilitySubjectB, capabilityRequestB)].mapM fun request => do
    let handle ← liftA (LeanIn.Task.Async.spawn
      (Nats.Transport.LeanIn.Client.request client request.1 request.2
        (some capabilityRequestTimeoutMs)))
    pure handle
  handles.mapM fun handle => liftA (LeanIn.Task.Async.await handle)

/-- Run the caller carrier: start one public client inside the caller's own
persistent loop, issue every request concurrently, await all of them, close the
client, and report the settlements. -/
private def capabilityCallerRun (port : UInt16) (executor : Runtime.Executor 1024)
    (started : IO.Promise Unit)
    (done : IO.Promise
      (Except String
        (List (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)))) : IO Unit := do
  let outcome ← try
      let answers ← Runtime.withCarrierLoop fun lp => do
        let config : Nats.Transport.LeanIn.Connection.Config :=
          { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
            inboxId := "capability-caller" }
        let client ← capabilityRunStep "the caller" (Runtime.runOn lp executor
          (captureClient (startSession executor config)))
        let client ← match client with
          | .ok client => pure client
          | .error error =>
            throw (IO.userError s!"the caller client did not start: {error.message}")
        let _ ← capabilityRunStep "the caller" (Runtime.runOn lp executor
          (captureClient (Nats.Transport.LeanIn.Client.publish client
            (capabilityMarkerSubject "caller") capabilityMarkerPayload)))
        IO.Promise.resolve () started
        let answers ← capabilityRunStep "the caller"
          (Runtime.runOn lp executor (capabilityRequests client))
        match ← capabilityRunStep "the caller" (Runtime.runOn lp executor
            (captureClient (Nats.Transport.LeanIn.Connection.close client))) with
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
    (bundle : Nats.Transport.LeanIn.Service.MachineHandler CapabilityEnv)
    (executor : Runtime.Executor 1024) (controls : CapabilityControls)
    (ready : IO.Promise (Except String Unit)) : IO Unit := do
  Runtime.withCarrierLoop fun lp => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
        inboxId := s!"capability-{tag}" }
    let hooks ← Runtime.Hooks.new
    let capabilityClock : LeanIn.Runtime.Clock := LeanIn.Runtime.Clock.live hooks
    let started ← try
        let client ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (startSession executor config)))
        let client ← match client with
          | .ok client => pure client
          | .error error =>
            throw (IO.userError s!"the responder client did not start: {error.message}")
        let _ ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (Nats.Transport.LeanIn.Client.publish client
            (capabilityMarkerSubject tag) capabilityMarkerPayload)))
        let start ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (withService client fun handle => do
            let capability ← Nats.Transport.LeanIn.Service.capability
              handle controls.push capabilityClock
            Nats.Transport.LeanIn.Service.startMachineQueueGroup handle
              { controls := controls, capability := capability }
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
          (captureClient (Nats.Transport.LeanIn.Connection.close client))) with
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
      (List (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)))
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
        (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))) :
      Option (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)) :=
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
        (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))) :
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
  LeanIn.Task.Join.resolve controlsA.gate.cell controlsA.push ()
  LeanIn.Task.Join.resolve controlsB.gate.cell controlsB.push ()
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
      b := subscriptions.filter (fun row => row.subject == capabilitySubjectB)
      aMarker := traceMarkerCid rows (capabilityMarkerSubject "A")
      bMarker := traceMarkerCid rows (capabilityMarkerSubject "B")
      callerMarker := traceMarkerCid rows (capabilityMarkerSubject "caller")
      accepted := (connectRows rows).length }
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

/-! ## The handler publish scenario (C14)

The actor is a NATS application with a responder worker lane, a caller worker
lane and an observer client. The responder runs on a dedicated single-worker
carrier executor, creates a `Service` handle with `Connection.service`, builds a
`Capability` with `Service.capability` from that handle's `Service.client`, its
own handler-local push, `HttpPool.unavailable` and a live clock, and starts the
machine service with `Service.startMachine` for one exact subject. The observer
subscribes with public `Client.subscribe`; the caller issues public
`Client.request` for one of three request payloads. The first path publishes a
marker with `Capability.publish` to a side subject, signals the driver and waits
on a driver gate; the driver observes the observer's exact marker bytes and the
broker trace's side `PUB` on the responder connection before any answer `HPUB`,
while the request is unresolved, then releases the gate and binds the answer to
the request bytes plus the success suffix. The second path publishes on a
malformed subject, matches the typed refusal, reports its classification and
answers with the error-branch suffix, with no traced publication on that
malformed subject. The third path answers after the refusal on the same
connection. The relation rows also state the near-miss controls: a deferred
publication would leave the observer without bytes while the handler is held,
and a swallowed refusal would not produce the error-branch answer. -/

/-- The publish machine's exact service subject. -/
private def handlerPublishSubject : String :=
  NatsTransportLeanInTest.ServicePeers.publishSubject

/-- The side subject the handler publishes its marker to. -/
private def handlerPublishSideSubject : String :=
  NatsTransportLeanInTest.ServicePeers.publishSideSubject

/-- The malformed subject the second request path publishes to. -/
private def handlerPublishMalformedSubject : String :=
  NatsTransportLeanInTest.ServicePeers.publishMalformedSubject

/-- The first request's payload. -/
private def handlerPublishRequestPayload : ByteArray :=
  NatsTransportLeanInTest.ServicePeers.publishRequestPayload

/-- The second request's payload. -/
private def handlerPublishRefusedRequestPayload : ByteArray :=
  NatsTransportLeanInTest.ServicePeers.publishRefusedRequestPayload

/-- The third request's payload. -/
private def handlerPublishAfterRequestPayload : ByteArray :=
  NatsTransportLeanInTest.ServicePeers.publishAfterRequestPayload

/-- The marker bytes the handler publishes to the side subject. -/
private def handlerPublishMarkerPayload : ByteArray :=
  NatsTransportLeanInTest.ServicePeers.publishMarkerPayload

/-- The first request's expected answer bytes. -/
private def handlerPublishExpectedAnswer : ByteArray :=
  handlerPublishRequestPayload ++
    NatsTransportLeanInTest.ServicePeers.publishAnswerSuffix

/-- The second request's expected error-branch answer bytes. -/
private def handlerPublishRefusedExpectedAnswer : ByteArray :=
  handlerPublishRefusedRequestPayload ++
    NatsTransportLeanInTest.ServicePeers.publishRefusedAnswerSuffix

/-- The third request's expected answer bytes. -/
private def handlerPublishAfterExpectedAnswer : ByteArray :=
  handlerPublishAfterRequestPayload ++
    NatsTransportLeanInTest.ServicePeers.publishAfterAnswerSuffix

/-- The caller's request deadline. -/
private def handlerPublishRequestTimeoutMs : Nat := 15000

/-- The driver's bound on each observation. -/
private def handlerPublishBound : Std.Time.Millisecond.Offset := 15000

/-- The observer delivery bound. -/
private def handlerPublishDeliveryBound : Std.Time.Millisecond.Offset := 5000

/-- The held-trace poll bound. -/
private def handlerPublishTraceBoundMs : Nat := 3000

/-- The responder worker's handler-local push: worker `0` of the dedicated
single-worker executor whose carrier loop drives the responder. -/
private def handlerPublishPush (executor : Runtime.Executor 1024) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => Sched.Executor.pushPinnedRaw executor 0 (LeanIn.Task.Item.sendable item).val

/-- Run the responder carrier: start its public connection, create the `Service`
handle and `Capability` on that worker lane, start the machine service with
`Service.startMachine`, keep the carrier loop driving the service until the
driver's stop signal, then close the connection and report. -/
private def handlerPublishResponderRun (port : UInt16)
    (controls : NatsTransportLeanInTest.ServicePeers.PublishControls)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (executor : Runtime.Executor 1024)
    (ready : IO.Promise (Except String Unit))
    (stop : LeanIn.Task.Task Unit)
    (closed : IO.Promise (Except String Unit)) : IO Unit := do
  Runtime.withCarrierLoop fun lp => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
        inboxId := "handler-publish-responder" }
    let hooks ← Runtime.Hooks.new
    let clock : LeanIn.Runtime.Clock := LeanIn.Runtime.Clock.live hooks
    let started ← try
        let session ← capabilityRunStep "handler-publish responder"
          (Runtime.runOn lp executor (captureClient (startSession executor config)))
        let connection ← match session with
          | .ok session => pure session
          | .error error =>
            throw (IO.userError s!"the responder connection did not start: {error.message}")
        let start ← capabilityRunStep "handler-publish responder"
          (Runtime.runOn lp executor
            (captureClient (withService connection fun handle => do
              let capability ← Nats.Transport.LeanIn.Service.capability
                handle push clock Nats.Transport.LeanIn.Service.HttpPool.unavailable
              let env : NatsTransportLeanInTest.ServicePeers.PublishEnv :=
                { capability := capability, controls := controls }
              Nats.Transport.LeanIn.Service.startMachine handle env
                [NatsTransportLeanInTest.ServicePeers.publishBundle]
                [NatsTransportLeanInTest.ServicePeers.publishSubject])))
        pure (Except.ok (connection, start))
      catch error => pure (Except.error s!"{error}")
    match started with
    | .error message =>
      IO.Promise.resolve (.error message) ready
      IO.Promise.resolve (.error message) closed
    | .ok (connection, start) =>
      IO.Promise.resolve
        (match start with
         | .ok _ => .ok ()
         | .error error => .error error.message) ready
      match start with
      | .error error =>
        match ← capabilityRunStep "handler-publish responder"
            (Runtime.runOn lp executor
              (captureClient (Nats.Transport.LeanIn.Connection.close connection))) with
        | .ok () => IO.Promise.resolve (.error error.message) closed
        | .error closeError =>
          IO.Promise.resolve
            (.error s!"{error.message}; close also failed: {closeError.message}") closed
      | .ok _responder =>
        Runtime.runOn lp executor (LeanIn.Task.Async.await stop)
        match ← capabilityRunStep "handler-publish responder"
            (Runtime.runOn lp executor
              (captureClient (Nats.Transport.LeanIn.Connection.close connection))) with
        | .ok () => IO.Promise.resolve (.ok ()) closed
        | .error error =>
          IO.Promise.resolve (.error error.message) closed

/-- What the handler-publish scenario observed through the public routes and
the broker trace. -/
private structure HandlerPublishObservation where
  /-- The responder carrier's start outcome. -/
  start : Option (Except String Unit) := none
  /-- The responder connection's close outcome after the stop signal. -/
  closed : Option (Except String Unit) := none
  /-- Whether the handler's publish await returned and signalled the driver. -/
  published : Bool := false
  /-- Whether the handler acknowledged its registered gate wait. -/
  gateReached : Bool := false
  /-- Whether the public request was still unresolved while the handler was held. -/
  requestUnresolvedHeld : Bool := false
  /-- The observer's delivered message, if any. -/
  observerMessage : Option Nats.Msg := none
  /-- The broker trace as read while the handler was held. -/
  heldRows : List TraceRow := []
  /-- The first request's settlement. -/
  firstAnswer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  /-- The second request's settlement. -/
  refusedAnswer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  /-- The refusal classification the handler reported. -/
  refusalKind : Option String := none
  /-- The third request's settlement. -/
  afterAnswer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  /-- The broker trace read once after all requests settled. -/
  finalRows : List TraceRow := []

/-- Render a request settlement for a detail line. -/
private def handlerPublishRenderAnswer
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) : String :=
  match result with
  | none => "no request settled within the observation bound"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request failed: {error.message}"

/-- Whether a request settled with exactly the expected bytes and no header
block. -/
private def handlerPublishAnswerOk
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) =>
    message.payload.toByteArray == expected && message.headers == none
  | _ => false

/-- Await one delivery on a subscription on its owning worker lane, bounded. -/
private def handlerPublishDeliveryWithin (lane : WorkerLane) (tag : String)
    (bound : Std.Time.Millisecond.Offset)
    (subscription : Nats.Transport.LeanIn.Subscription) : IO (Option Nats.Msg) := do
  let task ← laneSpawnOp lane tag
    (Nats.Transport.LeanIn.Subscription.next subscription)
  match ← awaitTaskBefore (offsetMs bound) task with
  | some (.ok message) => pure message
  | some (.error _) => pure none
  | none => pure none

/-- The index of the first publication in the trace matching `predicate`. -/
private def handlerPublishPublicationIndex (publications : List Publication)
    (predicate : Publication → Bool) : Option Nat :=
  let rec go : List Publication → Nat → Option Nat
    | [], _ => none
    | publication :: rest, index =>
      if predicate publication then some index else go rest (index + 1)
  go publications 0

/-- The relations the handler-publish scenario states. -/
private def handlerPublishRelations (observation : HandlerPublishObservation) : List Relation :=
  let publications := publicationsOf observation.finalRows
  let heldPublications := publicationsOf observation.heldRows
  let responderSubs := subscriptionRowsFor observation.finalRows handlerPublishSubject
  let observerSubs := subscriptionRowsFor observation.finalRows handlerPublishSideSubject
  let responderCid : Option Nat := match responderSubs with
    | [row] => some row.cid
    | _ => none
  let observerCid : Option Nat := match observerSubs with
    | [row] => some row.cid
    | _ => none
  let requests := publications.filter (fun publication =>
    publication.subject == handlerPublishSubject && publication.reply.isSome)
  let request1 := requests.head?
  let request2 := (requests.drop 1).head?
  let request3 := (requests.drop 2).head?
  let callerCid : Option Nat := match request1 with
    | some request => some request.cid
    | none => none
  let sidePublications := publications.filter (fun publication =>
    publication.subject == handlerPublishSideSubject)
  let malformedPublications := publications.filter (fun publication =>
    publication.subject == handlerPublishMalformedSubject)
  let answerOnReply (request : Publication) (size : Nat) : Bool :=
    match responderCid, request.reply with
    | some cid, some reply =>
      let onReply := publications.filter (fun publication =>
        publication.subject == reply)
      onReply.length == 1 &&
        match onReply.head? with
        | some publication =>
          publication.reply.isNone && publication.cid == cid &&
            publication.headerSize == 0 && publication.size == size
        | none => false
    | _, _ => false
  let replyDistinct : Bool := match request1, request2, request3 with
    | some r1, some r2, some r3 =>
      r1.reply.isSome && r2.reply.isSome && r3.reply.isSome &&
        r1.reply != r2.reply && r2.reply != r3.reply && r1.reply != r3.reply
    | _, _, _ => false
  let requestRowsBound : Bool := match request1, request2, request3, callerCid with
    | some r1, some r2, some r3, some clr =>
      r1.cid == clr && r2.cid == clr && r3.cid == clr &&
        r1.size == handlerPublishRequestPayload.size &&
          r2.size == handlerPublishRefusedRequestPayload.size &&
            r3.size == handlerPublishAfterRequestPayload.size &&
              replyDistinct
    | _, _, _, _ => false
  let accepted := (connectRows observation.finalRows).length
  let connectionsBound : Bool := match responderCid, observerCid, callerCid with
    | some rsp, some obs, some clr =>
      accepted == 3 && rsp != obs && rsp != clr && obs != clr &&
        responderSubs.length == 1 && observerSubs.length == 1 &&
          publications.all (fun publication =>
            publication.cid == rsp || publication.cid == clr || publication.cid == obs)
    | _, _, _ => false
  let sideBound : Bool := match sidePublications, responderCid with
    | [publication], some cid =>
      publication.reply.isNone && publication.cid == cid &&
        publication.headerSize == 0 &&
          publication.size == handlerPublishMarkerPayload.size
    | _, _ => false
  let heldSidePub : Bool := match responderCid with
    | some cid =>
      heldPublications.any (fun publication =>
        publication.subject == handlerPublishSideSubject &&
          publication.reply.isNone && publication.cid == cid &&
            publication.headerSize == 0 &&
              publication.size == handlerPublishMarkerPayload.size)
    | none => false
  let heldAnswerAbsent : Bool := match request1 with
    | some request =>
      match request.reply with
      | some reply =>
        !(heldPublications.any (fun publication =>
          publication.subject == reply))
      | none => false
    | none => false
  let request1Index := match request1 with
    | some request =>
      handlerPublishPublicationIndex publications (fun publication =>
        publication.subject == handlerPublishSubject &&
          publication.reply.isSome && publication.reply == request.reply)
    | none => none
  let sideIndex := handlerPublishPublicationIndex publications (fun publication =>
    publication.subject == handlerPublishSideSubject)
  let answer1Index := match request1, responderCid with
    | some request, some cid =>
      match request.reply with
      | some reply =>
        handlerPublishPublicationIndex publications (fun publication =>
          publication.subject == reply && publication.reply.isNone &&
            publication.cid == cid && publication.headerSize == 0 &&
              publication.size == handlerPublishExpectedAnswer.size)
      | none => none
    | _, _ => none
  let ordered : Bool := match request1Index, sideIndex, answer1Index with
    | some r, some s, some a => r < s && s < a
    | _, _, _ => false
  let observerMatches :=
    NatsTransportLeanInTest.ServicePeers.publishObserverMessageMatches
      observation.observerMessage
  let firstBound := match request1 with
    | some request => answerOnReply request handlerPublishExpectedAnswer.size
    | none => false
  let refusedBound := match request2 with
    | some request => answerOnReply request handlerPublishRefusedExpectedAnswer.size
    | none => false
  let afterBound := match request3 with
    | some request => answerOnReply request handlerPublishAfterExpectedAnswer.size
    | none => false
  let firstAnswered := handlerPublishAnswerOk observation.firstAnswer
    handlerPublishExpectedAnswer
  let refusedAnswered := handlerPublishAnswerOk observation.refusedAnswer
    handlerPublishRefusedExpectedAnswer
  let afterAnswered := handlerPublishAnswerOk observation.afterAnswer
    handlerPublishAfterExpectedAnswer
  let refusalTyped := observation.refusalKind ==
    some NatsTransportLeanInTest.ServicePeers.publishRefusalCommandKind
  let malformedAbsent := malformedPublications.length == 0
  let totalPublications := publications.length == 7
  let startHolds := match observation.start, observation.closed with
    | some (.ok ()), some (.ok ()) => true
    | _, _ => false
  let startDetail := match observation.start with
    | some (.ok ()) => "the public Service.startMachine returned a responder"
    | some (.error message) => s!"the public Service.startMachine failed: {message}"
    | none => "the responder carrier reported no start outcome"
  let closedDetail := match observation.closed with
    | some (.ok ()) => "the responder connection closed after the driver's stop signal"
    | some (.error message) => s!"the responder connection close failed: {message}"
    | none => "the responder carrier reported no close outcome"
  let heldHolds := observation.published && observation.gateReached &&
    observation.requestUnresolvedHeld && observerMatches && heldSidePub &&
      heldAnswerAbsent
  let trueDuringHolds := ordered && sideBound && firstBound && firstAnswered
  let refusedHolds := refusedAnswered && refusalTyped && malformedAbsent &&
    totalPublications && refusedBound
  let keepsServingHolds := afterAnswered && afterBound && requestRowsBound &&
    connectionsBound && sideBound && firstBound && refusedBound
  let deferredRejected := observation.published && observation.gateReached &&
    observation.requestUnresolvedHeld && observerMatches && heldSidePub &&
      heldAnswerAbsent
  let swallowedRejected := refusedAnswered && refusalTyped
  [ { name := "handler-publish-start", holds := startHolds,
      detail := s!"{startDetail}; {closedDetail}" },
    { name := "publish-held-marker", holds := heldHolds,
      detail := s!"the handler's publish returned and signalled the driver = \
{observation.published}; the handler acknowledged its gate wait = {observation.gateReached}; \
the public request was unanswered while held = {observation.requestUnresolvedHeld}; the observer \
received exactly the marker bytes on {repr handlerPublishSideSubject} with no reply field and no \
header block = {observerMatches}; the broker traced the side PUB on the responder connection \
while held = {heldSidePub}; no answer publication appeared on the request's reply while held = \
{heldAnswerAbsent}" },
    { name := "publish-true-during", holds := trueDuringHolds,
      detail := s!"the broker traced the first request PUB before the side PUB, and the side PUB \
before the first answer HPUB on the responder connection = {ordered}; exactly one side PUB on \
{repr handlerPublishSideSubject} with the marker byte size and on the responder connection = \
{sideBound}; the first answer settled with exactly its request bytes plus the success suffix and \
no header block = {firstAnswered}; its broker HPUB is on the request's parsed reply subject with \
the answer's declared body size on the responder connection = {firstBound}; the first request \
settled as {handlerPublishRenderAnswer observation.firstAnswer}" },
    { name := "publish-refused-typed", holds := refusedHolds,
      detail := s!"the handler matched the typed ConnectionError.command naming the malformed \
subject = {refusalTyped} (classification {repr observation.refusalKind}); the second answer \
carried exactly its request bytes plus the error-branch suffix and no header block = \
{refusedAnswered}; its broker HPUB is on the request's parsed reply subject with the answer's \
declared body size = {refusedBound}; the broker trace parsed no publication on the malformed \
subject {repr handlerPublishMalformedSubject} = {malformedAbsent} ({malformedPublications.length} \
malformed rows); total traced publications = {publications.length} (exactly seven expected) = \
{totalPublications}; the second request settled as \
{handlerPublishRenderAnswer observation.refusedAnswer}" },
    { name := "publish-connection-keeps-serving", holds := keepsServingHolds,
      detail := s!"the third request settled after the refusal with exactly its request bytes \
plus the after suffix and no header block = {afterAnswered}; its broker HPUB is on the request's \
parsed reply subject with the answer's declared body size on the responder connection = \
{afterBound}; all three request PUBs are on the caller connection with their own payload sizes \
and distinct reply subjects = {requestRowsBound}; the responder service, observer and caller \
are three distinct accepted connections, and every answer and the side PUB use the responder \
connection = {connectionsBound} (accepted client connections = {accepted}); the first two \
answers are bound on that same responder connection = {firstBound && refusedBound}; the third \
request settled as {handlerPublishRenderAnswer observation.afterAnswer}" },
    { name := "publish-near-miss-control", holds := deferredRejected && swallowedRejected,
      detail := s!"a deferred publication would leave the observer without bytes while the \
handler is held: the observer received the exact marker bytes while held = {observerMatches}, the \
request was unresolved while held = {observation.requestUnresolvedHeld}, the broker traced the \
side PUB on the responder connection while held = {heldSidePub}, and no answer publication \
appeared while held = {heldAnswerAbsent}; a swallowed refusal would not produce the error-branch \
answer: the typed command refusal was matched = {refusalTyped}, the error-branch answer was \
returned = {refusedAnswered}, and no malformed-subject publication appeared = {malformedAbsent}" } ]

/-- Run the handler-publish scenario against one real broker and return its
relations. -/
private def handlerPublishScenario (broker : Broker) : IO (List Relation) := do
  withWorkerLanes "C14" 2 fun lanes => match lanes with
    | [observerLane, callerLane] => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 1
      let push := handlerPublishPush executor
      let gate ← newTask Unit
      let gateReached ← newTask Unit
      let published ← IO.Promise.new (α := Unit)
      let refusal ← IO.Promise.new (α := String)
      let controls : NatsTransportLeanInTest.ServicePeers.PublishControls :=
        { gate := gate, gateReached := gateReached, published := published,
          refusal := refusal }
      let ready ← IO.Promise.new (α := Except String Unit)
      let stop ← newTask Unit
      let closed ← IO.Promise.new (α := Except String Unit)
      let responderTask ← IO.asTask
        (handlerPublishResponderRun broker.port controls push executor ready stop closed)
        _root_.Task.Priority.dedicated
      let observerConfig : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000
          inboxId := "handler-publish-observer" }
      let observer ← laneStart observerLane "handler-publish observer" observerConfig
      let subscription ←
        match ← laneOpResult observerLane "handler-publish observer"
            (Nats.Transport.LeanIn.Client.subscribe observer handlerPublishSideSubject) with
        | .ok subscription => pure subscription
        | .error error =>
          throw (IO.userError s!"the observer could not subscribe: {error.message}")
      match ← laneOpResult observerLane "handler-publish observer"
          (Nats.Transport.LeanIn.Connection.flush observer 5000) with
        | .ok () => pure ()
        | .error error =>
          throw (IO.userError s!"the observer could not flush: {error.message}")
      let callerConfig : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000
          inboxId := "handler-publish-caller" }
      let caller ← laneStart callerLane "handler-publish caller" callerConfig
      let startOutcome ← awaitPromiseBefore
        ((← IO.monoMsNow) + offsetMs handlerPublishBound) ready
      let startOk := match startOutcome with
        | some (.ok ()) => true
        | _ => false
      let run ← if startOk then do
          let subscribedReady : List TraceRow → Bool := fun rows =>
            (subscriptionRowsFor rows handlerPublishSubject).length == 1 &&
              (subscriptionRowsFor rows handlerPublishSideSubject).length == 1
          let _ ← pollTraceUntil broker
            ((← IO.monoMsNow) + offsetMs handlerPublishBound) subscribedReady
          let firstRequest ← laneSpawnRequest callerLane "handler-publish caller"
            caller handlerPublishSubject handlerPublishRequestPayload
            handlerPublishRequestTimeoutMs
          let publishedWait ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerPublishBound) controls.published
          let gateReachedWait ←
            if publishedWait.isSome then
              awaitTaskBefore (offsetMs handlerPublishBound) controls.gateReached
            else pure none
          let observerMessage ←
            if gateReachedWait.isSome then
              handlerPublishDeliveryWithin observerLane "handler-publish observer"
                handlerPublishDeliveryBound subscription
            else pure none
          let heldReady : List TraceRow → Bool := fun rows =>
            (publicationsOf rows).any (fun publication =>
              publication.subject == handlerPublishSideSubject &&
                publication.reply.isNone &&
                  publication.headerSize == 0 &&
                    publication.size == handlerPublishMarkerPayload.size)
          let heldRows ←
            if gateReachedWait.isSome then
              pollTraceUntil broker
                ((← IO.monoMsNow) + handlerPublishTraceBoundMs) heldReady
            else pure (traceRows (← broker.log))
          let requestUnresolvedHeld ←
            if gateReachedWait.isSome then
              match ← LeanIn.Task.Join.value? firstRequest.cell with
              | some _ => pure false
              | none => pure true
            else pure false
          LeanIn.Task.Join.resolve controls.gate.cell push ()
          let firstAnswer ← awaitTaskBefore (offsetMs handlerPublishBound) firstRequest
          let refusedRequest ← laneSpawnRequest callerLane "handler-publish caller"
            caller handlerPublishSubject handlerPublishRefusedRequestPayload
            handlerPublishRequestTimeoutMs
          let refusedAnswer ← awaitTaskBefore (offsetMs handlerPublishBound) refusedRequest
          let refusalKind ←
            if refusedAnswer.isSome then
              awaitPromiseBefore ((← IO.monoMsNow) + offsetMs handlerPublishBound)
                controls.refusal
            else pure none
          let afterRequest ← laneSpawnRequest callerLane "handler-publish caller"
            caller handlerPublishSubject handlerPublishAfterRequestPayload
            handlerPublishRequestTimeoutMs
          let afterAnswer ← awaitTaskBefore (offsetMs handlerPublishBound) afterRequest
          let finalRows ← machineTrace broker
          pure { published := publishedWait.isSome
                 gateReached := gateReachedWait.isSome
                 requestUnresolvedHeld := requestUnresolvedHeld
                 observerMessage := observerMessage
                 heldRows := heldRows
                 firstAnswer := firstAnswer
                 refusedAnswer := refusedAnswer
                 refusalKind := refusalKind
                 afterAnswer := afterAnswer
                 finalRows := finalRows }
        else pure ({} : HandlerPublishObservation)
      LeanIn.Task.Join.resolve stop.cell push ()
      let closedOutcome ← awaitPromiseBefore
        ((← IO.monoMsNow) + offsetMs handlerPublishBound) closed
      match ← IO.wait responderTask with
      | .error error =>
        throw (IO.userError s!"the handler-publish responder carrier failed: {error}")
      | .ok () => pure ()
      match ← laneOpResult callerLane "handler-publish caller"
          (Nats.Transport.LeanIn.Connection.close caller) with
      | .error error =>
        throw (IO.userError s!"the handler-publish caller did not close: {error.message}")
      | .ok () => pure ()
      match ← laneOpResult observerLane "handler-publish observer"
          (Nats.Transport.LeanIn.Connection.close observer) with
      | .error error =>
        throw (IO.userError s!"the handler-publish observer did not close: {error.message}")
      | .ok () => pure ()
      let observation : HandlerPublishObservation :=
        { run with start := startOutcome, closed := closedOutcome }
      return handlerPublishRelations observation
    | _ => throw (IO.userError "C14: expected two worker lanes")

/-- Run the handler-publish selector and report every relation. -/
private def runHandlerPublish : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let relations ← withBroker fun broker => handlerPublishScenario broker
    for relation in relations do IO.println relation.render
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|handler-publish"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"handler-publish: {error}"

/-! ## The handler await scenario (C15)

The actor is a NATS application with two dedicated responder worker carriers,
each on its own single-worker executor and persistent carrier loop, and caller
and peer clients on distinct worker lanes. Each responder awaits the effectful
`Service.capability` on its own worker lane over its own `Connection.service`
handle, starts a machine service with `Service.startMachineQueueGroup` (worker
A, one explicit group) or `Service.startMachine` (worker B), and serves its own
exact subject with the fixture's request machine. The peer client subscribes to
the peer responder subject with `Client.subscribe` and answers the handlers'
`Capability.request` messages on its own connection.

The driver issues a no-responder caller request first, whose handler awaits
`Capability.request` to a subject with no subscriber, matches the broker's
typed no-responders outcome, and answers with that branch's bytes; it then
issues a following request on the same caller connection and requires its
answer. Finally it issues the two main requests concurrently: each handler
awaits `Capability.currentOwnerLane?` before and after its peer request, awaits
the peer request, waits on a driver gate, observes its lane at resume, and
answers with its own request bytes plus the returned peer reply bytes. While
both handlers are held the driver launches each responder's `Responder.drain`,
observes both drains pending, releases both gates through each carrier's
capability push, and requires both drains to settle and both carriers to close
their own connections. The broker trace binds each service `SUB`, the handler's
peer request `PUB`, the peer's answer `PUB` and the handler's answer `HPUB` to
those same responder connections, distinct from the caller and peer
connections, with exactly four accepted connections. -/

/-- The explicit queue group worker A's service subscription names. -/
private def handlerAwaitGroup : String := "transport-leanin-handler-await"

/-- The caller's request deadline. -/
private def handlerAwaitRequestTimeoutMs : Nat := 15000

/-- The caller's request deadline on the failing handler path. -/
private def handlerAwaitFaultRequestTimeoutMs : Nat := 1500

/-- The driver's bound on each observation. -/
private def handlerAwaitBound : Std.Time.Millisecond.Offset := 15000

/-- The responder worker's handler-local push: worker `0` of the dedicated
single-worker executor whose carrier loop drives the responder. -/
private def handlerAwaitPush (executor : Runtime.Executor 1024) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => Sched.Executor.pushPinnedRaw executor 0 (LeanIn.Task.Item.sendable item).val

/-- Create the driver controls and promises for one request machine carrier. -/
private def handlerAwaitControls :
    IO NatsTransportLeanInTest.ServicePeers.RequestControls := do
  let gate ← newTask Unit
  let gateReached ← newTask Unit
  let drainStart ← newTask Unit
  let laneBefore ← IO.Promise.new
    (α := NatsTransportLeanInTest.ServicePeers.RequestLane)
  let laneAfterRequest ← IO.Promise.new
    (α := NatsTransportLeanInTest.ServicePeers.RequestLane)
  let laneAtResume ← IO.Promise.new
    (α := NatsTransportLeanInTest.ServicePeers.RequestLane)
  let peerOutcome ← IO.Promise.new (α := String)
  let noResponderOutcome ← IO.Promise.new (α := String)
  let fault ← IO.Promise.new (α := Option String)
  let started ← IO.Promise.new (α := Except String Unit)
  let drainStarted ← IO.Promise.new
    (α := Except String
      (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))
  let drainSettled ← IO.Promise.new (α := Except String Unit)
  let closed ← IO.Promise.new (α := Except String Unit)
  pure { gate := gate
         gateReached := gateReached
         drainStart := drainStart
         laneBefore := laneBefore
         laneAfterRequest := laneAfterRequest
         laneAtResume := laneAtResume
         peerOutcome := peerOutcome
         noResponderOutcome := noResponderOutcome
         fault := fault
         started := started
         drainStarted := drainStarted
         drainSettled := drainSettled
         closed := closed }

/-- Run one responder carrier: start its public connection, create the `Service`
handle and effectful `Capability` on its worker lane, start the machine service
with `Service.startMachineQueueGroup` or `Service.startMachine`, wait for the
driver's drain signal, run that responder's `drain` on the same carrier loop,
and close the connection only after the drain returned. -/
private def handlerAwaitCarrierRun (tag : String) (port : UInt16)
    (subject : String) (queueGroup : Option String)
    (executor : Runtime.Executor 1024)
    (controls : NatsTransportLeanInTest.ServicePeers.RequestControls)
    (push : LeanIn.Task.Item → BaseIO Unit) (readFault : Bool) : IO Unit := do
  Runtime.withCarrierLoop fun lp => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
        inboxId := s!"handler-await-{tag}" }
    let hooks ← Runtime.Hooks.new
    let clock : LeanIn.Runtime.Clock := LeanIn.Runtime.Clock.live hooks
    let started ← try
        let session ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (startSession executor config)))
        let connection ← match session with
          | .ok session => pure session
          | .error error =>
            throw (IO.userError s!"the responder connection did not start: {error.message}")
        let start ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (withService connection fun handle => do
            let capability ← Nats.Transport.LeanIn.Service.capability
              handle push clock Nats.Transport.LeanIn.Service.HttpPool.unavailable
            let env : NatsTransportLeanInTest.ServicePeers.RequestEnv :=
              { capability := capability, controls := controls }
            match queueGroup with
            | some group =>
              Nats.Transport.LeanIn.Service.startMachineQueueGroup handle env
                [NatsTransportLeanInTest.ServicePeers.requestBundleFor subject]
                [subject] group
            | none =>
              Nats.Transport.LeanIn.Service.startMachine handle env
                [NatsTransportLeanInTest.ServicePeers.requestBundleFor subject]
                [subject])))
        pure (Except.ok (connection, start))
      catch error => pure (Except.error s!"{tag}: {error}")
    match started with
    | .error message =>
      IO.Promise.resolve (.error message) controls.started
      IO.Promise.resolve (.error message) controls.drainStarted
      IO.Promise.resolve (.error message) controls.drainSettled
      IO.Promise.resolve (.error message) controls.closed
    | .ok (connection, start) =>
      IO.Promise.resolve
        (match start with
         | .ok _ => .ok ()
         | .error error => .error error.message) controls.started
      let closeReport : IO Unit := do
        match ← capabilityRunStep tag (Runtime.runOn lp executor
            (captureClient (Nats.Transport.LeanIn.Connection.close connection))) with
        | .ok () => IO.Promise.resolve (.ok ()) controls.closed
        | .error error =>
          IO.Promise.resolve
            (.error s!"the client did not close: {error.message}") controls.closed
      match start with
      | .error error =>
        IO.Promise.resolve (.error error.message) controls.drainStarted
        IO.Promise.resolve (.error error.message) controls.drainSettled
        closeReport
      | .ok responder =>
        if readFault then do
          let faultWatcher : LeanIn.Task.Async Unit := do
            let fault ← Nats.Transport.LeanIn.Service.Responder.nextFault responder
            LeanIn.Task.Async.ofIO (IO.Promise.resolve fault controls.fault)
          let _ ← Runtime.runOn lp executor (LeanIn.Task.Async.spawn faultWatcher)
          pure ()
        Runtime.runOn lp executor (LeanIn.Task.Async.await controls.drainStart)
        let drain ← Runtime.runOn lp executor
          (LeanIn.Task.Async.spawn
            (Nats.Transport.LeanIn.Service.Responder.drain responder))
        IO.Promise.resolve (.ok drain) controls.drainStarted
        match ← Runtime.runOn lp executor (LeanIn.Task.Async.await drain) with
        | .ok () => IO.Promise.resolve (.ok ()) controls.drainSettled
        | .error error =>
          IO.Promise.resolve
            (.error s!"the drain stopped with {error.message}") controls.drainSettled
        closeReport

/-- The peer responder's subscription loop: answer the next `remaining`
messages that carry a reply subject, publishing the received payload plus the
peer answer suffix on the peer's own connection. -/
private partial def handlerAwaitPeerLoop (peer : ClientSession)
    (subscription : Nats.Transport.LeanIn.Subscription) (remaining : Nat) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError Unit := do
  match remaining with
  | 0 => pure ()
  | fuel + 1 =>
    match ← Nats.Transport.LeanIn.Subscription.next subscription with
    | none => pure ()
    | some message =>
      match message.reply with
      | some replyView =>
        let reply := (String.fromUTF8? replyView.toByteArray).getD ""
        let replyBytes := message.payload.toByteArray ++
          NatsTransportLeanInTest.ServicePeers.requestPeerAnswerSuffix
        let _ ← Nats.Transport.LeanIn.Client.publish peer reply replyBytes
        handlerAwaitPeerLoop peer subscription fuel
      | none => handlerAwaitPeerLoop peer subscription (fuel + 1)

/-- What the handler-await scenario observed through the public routes and the
broker trace. -/
private structure HandlerAwaitObservation where
  startA : Option (Except String Unit) := none
  startB : Option (Except String Unit) := none
  closedA : Option (Except String Unit) := none
  closedB : Option (Except String Unit) := none
  callerClosed : Option (Except Nats.Transport.LeanIn.ConnectionError Unit) := none
  peerClosed : Option (Except Nats.Transport.LeanIn.ConnectionError Unit) := none
  peerLoop : Option (Except Nats.Transport.LeanIn.ConnectionError Unit) := none
  noResponderAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  noResponderOutcome : Option String := none
  afterAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  mainAnswerA :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  mainAnswerB :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  peerOutcomeA : Option String := none
  peerOutcomeB : Option String := none
  faultRead : Option (Option String) := none
  faultRequestAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  faultAfterAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  laneBeforeA : Option NatsTransportLeanInTest.ServicePeers.RequestLane := none
  laneAfterRequestA : Option NatsTransportLeanInTest.ServicePeers.RequestLane := none
  laneAtResumeA : Option NatsTransportLeanInTest.ServicePeers.RequestLane := none
  laneBeforeB : Option NatsTransportLeanInTest.ServicePeers.RequestLane := none
  laneAfterRequestB : Option NatsTransportLeanInTest.ServicePeers.RequestLane := none
  laneAtResumeB : Option NatsTransportLeanInTest.ServicePeers.RequestLane := none
  gateReachedA : Bool := false
  gateReachedB : Bool := false
  mainUnresolvedHeld : Bool := false
  handlerHeldA : Bool := false
  handlerHeldB : Bool := false
  drainLaunchedA : Bool := false
  drainLaunchedB : Bool := false
  drainPendingA : Bool := false
  drainPendingB : Bool := false
  drainSettledA : Option (Except String Unit) := none
  drainSettledB : Option (Except String Unit) := none
  workerCountA : Nat := 0
  workerCountB : Nat := 0
  finalRows : List TraceRow := []

/-- Render a request settlement for a detail line. -/
private def handlerAwaitRenderAnswer
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    String :=
  match result with
  | none => "no request settled within the observation bound"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request failed: {error.message}"

/-- Whether a request settled with exactly the expected bytes and no header
block. -/
private def handlerAwaitAnswerOk
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) =>
    message.payload.toByteArray == expected && message.headers == none
  | _ => false

/-- Whether two lane observations name the same executor token and worker. -/
private def handlerAwaitLaneEq
    (left right : NatsTransportLeanInTest.ServicePeers.RequestLane) : Bool :=
  match left, right with
  | some (leftToken, leftWorker), some (rightToken, rightWorker) =>
    Sched.Executor.OwnerToken.same leftToken rightToken && leftWorker == rightWorker
  | none, none => true
  | _, _ => false

/-- Read an awaited lane promise's lane, treating an unresolved promise as no
lane. -/
private def handlerAwaitLaneOf
    (reported : Option NatsTransportLeanInTest.ServicePeers.RequestLane) :
    NatsTransportLeanInTest.ServicePeers.RequestLane :=
  match reported with
  | some lane => lane
  | none => none

/-- Render a lane observation without exposing the opaque token. -/
private def handlerAwaitRenderLane
    (lane : NatsTransportLeanInTest.ServicePeers.RequestLane) : String :=
  match lane with
  | none => "no lane"
  | some (_, worker) => s!"lane worker {worker}"

/-- Whether a list has no repeated element. -/
private def handlerAwaitAllDistinct : List Nat → Bool
  | [] => true
  | first :: rest => !(rest.contains first) && handlerAwaitAllDistinct rest

/-- Whether a drain's settlement was a clean return. -/
private def handlerAwaitDrainOk (result : Option (Except String Unit)) : Bool :=
  match result with
  | some (.ok ()) => true
  | _ => false

/-- Whether a carrier's connection close was clean. -/
private def handlerAwaitCloseOk
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)) : Bool :=
  match result with
  | some (.ok ()) => true
  | _ => false

/-- The expected main answer for one responder worker: its own request payload
plus the peer prefix and the peer's exact reply bytes. -/
private def handlerAwaitExpectedMain (payload : ByteArray) : ByteArray :=
  payload ++ NatsTransportLeanInTest.ServicePeers.requestPeerPrefixSuffix ++
    NatsTransportLeanInTest.ServicePeers.requestPeerReplyBytes

/-- The relations the handler-await scenario states. -/
private def handlerAwaitRelations (observation : HandlerAwaitObservation)
    (executorA executorB : Runtime.Executor 1024) : List Relation :=
  let rows := observation.finalRows
  let publications := publicationsOf rows
  let accepted := connectRows rows
  let subsA := subscriptionRowsFor rows
    NatsTransportLeanInTest.ServicePeers.requestSubjectA
  let subsB := subscriptionRowsFor rows
    NatsTransportLeanInTest.ServicePeers.requestSubjectB
  let peerSubs := subscriptionRowsFor rows
    NatsTransportLeanInTest.ServicePeers.requestPeerSubject
  let singleCid (subs : List SubscribeRow) : Option Nat :=
    match subs with
    | [row] => some row.cid
    | _ => none
  let responderCidA := singleCid subsA
  let responderCidB := singleCid subsB
  let peerCid := singleCid peerSubs
  let requestOn (subject : String) (payload : ByteArray) : Option Publication :=
    match publications.filter (fun publication =>
        publication.subject == subject && publication.reply.isSome &&
          publication.size == payload.size) with
    | [request] => some request
    | _ => none
  let callerReqA := requestOn
    NatsTransportLeanInTest.ServicePeers.requestSubjectA
    NatsTransportLeanInTest.ServicePeers.requestPayloadA
  let callerReqB := requestOn
    NatsTransportLeanInTest.ServicePeers.requestSubjectB
    NatsTransportLeanInTest.ServicePeers.requestPayloadB
  let callerReqNo := requestOn
    NatsTransportLeanInTest.ServicePeers.requestSubjectA
    NatsTransportLeanInTest.ServicePeers.requestNoResponderCallerPayload
  let callerReqAfter := requestOn
    NatsTransportLeanInTest.ServicePeers.requestSubjectA
    NatsTransportLeanInTest.ServicePeers.requestAfterPayload
  let callerCid : Option Nat := match callerReqA with
    | some request => some request.cid
    | none => none
  let callerBound : Bool := match callerReqA, callerReqB, callerReqNo, callerReqAfter with
    | some rA, some rB, some rN, some rF =>
      rA.cid == rB.cid && rB.cid == rN.cid && rN.cid == rF.cid
    | _, _, _, _ => false
  let peerReqs := publications.filter (fun publication =>
    publication.subject == NatsTransportLeanInTest.ServicePeers.requestPeerSubject &&
      publication.reply.isSome)
  let peerReqOn (cid? : Option Nat) : Option Publication :=
    match cid? with
    | some cid =>
      match publications.filter (fun publication =>
          publication.subject ==
              NatsTransportLeanInTest.ServicePeers.requestPeerSubject &&
            publication.reply.isSome && publication.cid == cid &&
              publication.size ==
                NatsTransportLeanInTest.ServicePeers.requestPeerPayload.size) with
      | [request] => some request
      | _ => none
    | none => none
  let peerReqA := peerReqOn responderCidA
  let peerReqB := peerReqOn responderCidB
  let answerOn (reply? : Option String) (cid? : Option Nat) (expectedSize : Nat) : Bool :=
    match reply?, cid? with
    | some reply, some cid =>
      (publications.filter (fun publication =>
        publication.subject == reply && publication.reply.isNone &&
          publication.cid == cid && publication.headerSize == 0 &&
            publication.size == expectedSize)).length == 1
    | _, _ => false
  let peerReplyBound (request? : Option Publication) : Bool :=
    match request? with
    | some request =>
      answerOn request.reply peerCid
        NatsTransportLeanInTest.ServicePeers.requestPeerReplyBytes.size
    | none => false
  let expectedMainA := handlerAwaitExpectedMain
    NatsTransportLeanInTest.ServicePeers.requestPayloadA
  let expectedMainB := handlerAwaitExpectedMain
    NatsTransportLeanInTest.ServicePeers.requestPayloadB
  let mainAnswerBound (request? : Option Publication) (cid? : Option Nat)
      (expected : ByteArray) : Bool :=
    match request?, cid? with
    | some request, some cid => answerOn request.reply (some cid) expected.size
    | _, _ => false
  let expectedNoResponder :=
    NatsTransportLeanInTest.ServicePeers.requestNoResponderCallerPayload ++
      NatsTransportLeanInTest.ServicePeers.requestNoRespondersSuffix
  let expectedAfter :=
    NatsTransportLeanInTest.ServicePeers.requestAfterPayload ++
      NatsTransportLeanInTest.ServicePeers.requestAfterSuffix
  let noResponderRequests := publications.filter (fun publication =>
    publication.subject ==
        NatsTransportLeanInTest.ServicePeers.requestNoResponderSubject &&
      publication.reply.isSome &&
        publication.size ==
          NatsTransportLeanInTest.ServicePeers.requestNoResponderInnerPayload.size)
  let noResponderInnerBound : Bool := match noResponderRequests, responderCidA with
    | [request], some cidA =>
      request.cid == cidA &&
        match request.reply with
        | some reply => !(publications.any (fun publication =>
            publication.subject == reply))
        | none => false
    | _, _ => false
  let subsBound : Bool := match subsA, subsB, peerSubs with
    | [subA], [subB], [subP] =>
      subA.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
        subA.queueGroup == some handlerAwaitGroup &&
          subB.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectB &&
            subB.queueGroup == none &&
              subP.subject ==
                  NatsTransportLeanInTest.ServicePeers.requestPeerSubject &&
                subP.queueGroup == none
    | _, _, _ => false
  let cids : List Nat := match responderCidA, responderCidB, callerCid, peerCid with
    | some cidA, some cidB, some cidCaller, some cidPeer =>
      [cidA, cidB, cidCaller, cidPeer]
    | _, _, _, _ => []
  let distinctCids := cids.length == 4 && handlerAwaitAllDistinct cids
  let publicationsBound : Bool :=
    match responderCidA, responderCidB, callerCid, peerCid with
    | some cidA, some cidB, some cidCaller, some cidPeer =>
      publications.all (fun publication =>
        publication.cid == cidA || publication.cid == cidB ||
          publication.cid == cidCaller || publication.cid == cidPeer)
    | _, _, _, _ => false
  let peerReqABound := peerReqA.isSome && peerReplyBound peerReqA &&
    mainAnswerBound callerReqA responderCidA expectedMainA
  let peerReqBBound := peerReqB.isSome && peerReplyBound peerReqB &&
    mainAnswerBound callerReqB responderCidB expectedMainB
  let topologyHolds := subsBound && callerBound && accepted.length == 4 &&
    peerReqs.length == 2 && peerReqABound && peerReqBBound &&
      distinctCids && publicationsBound
  let answeredA := handlerAwaitAnswerOk observation.mainAnswerA expectedMainA
  let answeredB := handlerAwaitAnswerOk observation.mainAnswerB expectedMainB
  let peerOutcomesBound := observation.peerOutcomeA == some "answer" &&
    observation.peerOutcomeB == some "answer"
  let peerLoopOk := match observation.peerLoop with
    | some (.ok ()) => true
    | _ => false
  let answeredHolds := answeredA && answeredB && peerOutcomesBound && peerLoopOk
  let expectedLaneA : NatsTransportLeanInTest.ServicePeers.RequestLane :=
    some (Sched.Executor.ownerToken executorA, 0)
  let expectedLaneB : NatsTransportLeanInTest.ServicePeers.RequestLane :=
    some (Sched.Executor.ownerToken executorB, 0)
  let laneBeforeA := handlerAwaitLaneOf observation.laneBeforeA
  let laneAfterRequestA := handlerAwaitLaneOf observation.laneAfterRequestA
  let laneAtResumeA := handlerAwaitLaneOf observation.laneAtResumeA
  let laneBeforeB := handlerAwaitLaneOf observation.laneBeforeB
  let laneAfterRequestB := handlerAwaitLaneOf observation.laneAfterRequestB
  let laneAtResumeB := handlerAwaitLaneOf observation.laneAtResumeB
  let sameLaneA := handlerAwaitLaneEq laneBeforeA laneAfterRequestA &&
    handlerAwaitLaneEq laneAfterRequestA laneAtResumeA
  let sameLaneB := handlerAwaitLaneEq laneBeforeB laneAfterRequestB &&
    handlerAwaitLaneEq laneAfterRequestB laneAtResumeB
  let ownLaneA := handlerAwaitLaneEq laneBeforeA expectedLaneA &&
    handlerAwaitLaneEq laneAfterRequestA expectedLaneA &&
      handlerAwaitLaneEq laneAtResumeA expectedLaneA
  let ownLaneB := handlerAwaitLaneEq laneBeforeB expectedLaneB &&
    handlerAwaitLaneEq laneAfterRequestB expectedLaneB &&
      handlerAwaitLaneEq laneAtResumeB expectedLaneB
  let lanesDiffer := !handlerAwaitLaneEq laneBeforeA laneBeforeB &&
    !handlerAwaitLaneEq laneAfterRequestA laneAfterRequestB &&
      !handlerAwaitLaneEq laneAtResumeA laneAtResumeB
  let workerCountsBound := observation.workerCountA == 1 &&
    observation.workerCountB == 1
  let laneHolds := sameLaneA && sameLaneB && ownLaneA && ownLaneB &&
    lanesDiffer && workerCountsBound
  let drainHolds := observation.gateReachedA && observation.gateReachedB &&
    observation.mainUnresolvedHeld && observation.handlerHeldA &&
      observation.handlerHeldB && observation.drainLaunchedA &&
        observation.drainLaunchedB && observation.drainPendingA &&
          observation.drainPendingB &&
            handlerAwaitDrainOk observation.drainSettledA &&
              handlerAwaitDrainOk observation.drainSettledB
  let startOk (result : Option (Except String Unit)) : Bool :=
    match result with
    | some (.ok ()) => true
    | _ => false
  let startHolds := startOk observation.startA && startOk observation.startB &&
    handlerAwaitDrainOk observation.drainSettledA &&
      handlerAwaitDrainOk observation.drainSettledB &&
        startOk observation.closedA && startOk observation.closedB &&
          handlerAwaitCloseOk observation.callerClosed &&
            handlerAwaitCloseOk observation.peerClosed
  let noResponderHolds :=
    handlerAwaitAnswerOk observation.noResponderAnswer expectedNoResponder &&
      observation.noResponderOutcome == some "no-responders" &&
        handlerAwaitAnswerOk observation.afterAnswer expectedAfter &&
          noResponderInnerBound && callerBound &&
            mainAnswerBound callerReqNo responderCidA expectedNoResponder &&
              mainAnswerBound callerReqAfter responderCidA expectedAfter
  let noAnswerIndex := match callerReqNo, responderCidA with
    | some request, some cid =>
      match request.reply with
      | some reply =>
        handlerPublishPublicationIndex publications (fun publication =>
          publication.subject == reply && publication.reply.isNone &&
            publication.cid == cid && publication.headerSize == 0 &&
              publication.size == expectedNoResponder.size)
      | none => none
    | _, _ => none
  let afterRequestIndex := match callerReqAfter with
    | some request =>
      handlerPublishPublicationIndex publications (fun publication =>
        publication.subject ==
            NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
          publication.reply.isSome && publication.cid == request.cid &&
            publication.size ==
              NatsTransportLeanInTest.ServicePeers.requestAfterPayload.size)
    | none => none
  let keepsServingOrdered := match noAnswerIndex, afterRequestIndex with
    | some answerIndex, some requestIndex => answerIndex < requestIndex
    | _, _ => false
  let noResponderAndServing := noResponderHolds && keepsServingOrdered
  let expectedFault := s!"the service handler failed: \
{NatsTransportLeanInTest.ServicePeers.requestControlledFailure}"
  let renderFaultRead (read : Option (Option String)) : String :=
    match read with
    | none => "no fault read returned within the observation bound"
    | some none => "the fault read returned none"
    | some (some text) => s!"the fault read returned {repr text}"
  let faultReadExact := observation.faultRead == some (some expectedFault)
  let faultRequestTimedOut := match observation.faultRequestAnswer with
    | some (.ok (.error .timeout)) => true
    | _ => false
  let faultCallerReq : Option Publication :=
    match publications.filter (fun publication =>
        publication.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
          publication.reply.isSome &&
            publication.size ==
              NatsTransportLeanInTest.ServicePeers.requestFaultPayload.size) with
    | [request] => some request
    | _ => none
  let faultCallerBound := match faultCallerReq, callerCid with
    | some request, some cid => request.cid == cid
    | _, _ => false
  let faultRequestUnanswered := match faultCallerReq with
    | some request => !(publications.any (fun publication =>
        some publication.subject == request.reply))
    | none => false
  let faultInnerReqs := publications.filter (fun publication =>
    publication.subject ==
        NatsTransportLeanInTest.ServicePeers.requestFaultSubject &&
      publication.reply.isSome &&
        publication.size ==
          NatsTransportLeanInTest.ServicePeers.requestFaultInnerPayload.size)
  let faultInnerBound : Bool := match faultInnerReqs, responderCidA with
    | [request], some cidA =>
      request.cid == cidA &&
        match request.reply with
        | some reply => !(publications.any (fun publication =>
            publication.subject == reply))
        | none => false
    | _, _ => false
  let faultHolds := faultReadExact && faultRequestTimedOut &&
    faultCallerBound && faultRequestUnanswered && faultInnerBound
  let expectedFaultAfter :=
    NatsTransportLeanInTest.ServicePeers.requestFaultAfterPayload ++
      NatsTransportLeanInTest.ServicePeers.requestFaultAfterSuffix
  let faultAfterReq : Option Publication :=
    match publications.filter (fun publication =>
      publication.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
        publication.reply.isSome &&
          publication.size ==
            NatsTransportLeanInTest.ServicePeers.requestFaultAfterPayload.size) with
    | [request] => some request
    | _ => none
  let faultCallerSame := match faultCallerReq, faultAfterReq, callerCid with
    | some failed, some following, some cid =>
      failed.cid == cid && following.cid == cid
    | _, _, _ => false
  let faultAfterAnswerBound := match faultAfterReq, responderCidA with
    | some request, some cidA => answerOn request.reply (some cidA) expectedFaultAfter.size
    | _, _ => false
  let faultSubKept := match subsA, responderCidA with
    | [subA], some cidA =>
      subA.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
        subA.queueGroup == some handlerAwaitGroup && subA.cid == cidA
    | _, _ => false
  let faultRequestIndex := handlerPublishPublicationIndex publications
    (fun publication =>
      publication.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
        publication.reply.isSome &&
          publication.size ==
            NatsTransportLeanInTest.ServicePeers.requestFaultPayload.size)
  let faultAfterIndex := handlerPublishPublicationIndex publications
    (fun publication =>
      publication.subject == NatsTransportLeanInTest.ServicePeers.requestSubjectA &&
        publication.reply.isSome &&
          publication.size ==
            NatsTransportLeanInTest.ServicePeers.requestFaultAfterPayload.size)
  let faultOrdered := match faultRequestIndex, faultAfterIndex with
    | some before, some after => before < after
    | _, _ => false
  let faultServingHolds :=
    handlerAwaitAnswerOk observation.faultAfterAnswer expectedFaultAfter &&
      faultCallerSame && faultAfterAnswerBound && faultSubKept && faultOrdered
  let cannedRejected := answeredA && answeredB && expectedMainA != expectedMainB
  let constantLaneRejected := sameLaneA && sameLaneB && ownLaneA && ownLaneB &&
    lanesDiffer && workerCountsBound
  let extraConnectionRejected := topologyHolds
  let failureBranchRejected := faultHolds && faultServingHolds
  let nearMissHolds := cannedRejected && constantLaneRejected &&
    extraConnectionRejected && failureBranchRejected
  let renderDrain (result : Option (Except String Unit)) : String :=
    match result with
    | some (.ok ()) => "the drain returned without error"
    | some (.error message) => s!"the drain failed: {message}"
    | none => "the drain never returned within the observation bound"
  let renderClose (result : Option (Except String Unit)) : String :=
    match result with
    | some (.ok ()) => "the connection closed"
    | some (.error message) => s!"the connection close failed: {message}"
    | none => "no connection-close outcome was reported"
  let renderTransportClose
      (result : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)) : String :=
    match result with
    | some (.ok ()) => "the connection closed"
    | some (.error error) => s!"the connection close failed: {error.message}"
    | none => "no connection-close outcome was reported"
  [ { name := "handler-await-start", holds := startHolds,
      detail := s!"worker A start = {startOk observation.startA} \
({renderClose observation.startA}), worker B start = {startOk observation.startB} \
({renderClose observation.startB}); the carriers closed only after their drains returned: A = \
{renderClose observation.closedA}, B = {renderClose observation.closedB}; the caller close = \
{renderTransportClose observation.callerClosed}; the peer close = \
{renderTransportClose observation.peerClosed}" },
    { name := "handler-await-answered", holds := answeredHolds,
      detail := s!"worker A's handler awaited its peer request and answered with its own request \
bytes plus the returned peer reply bytes = {answeredA} (settled as \
{handlerAwaitRenderAnswer observation.mainAnswerA}); worker B likewise = {answeredB} (settled as \
{handlerAwaitRenderAnswer observation.mainAnswerB}); the handlers' matched peer-request outcome \
was the answer branch for both = {peerOutcomesBound} (outcomes {repr observation.peerOutcomeA} \
and {repr observation.peerOutcomeB}); the peer answer loop completed = {peerLoopOk}" },
    { name := "handler-await-topology", holds := topologyHolds,
      detail := s!"each service subscription and its handler's peer request PUB, peer answer PUB, \
and answer HPUB share that responder connection and are distinct from the caller and peer \
connections: subscriptions bound = {subsBound} (A {renderSubscribes subsA}, B \
{renderSubscribes subsB}, peer {renderSubscribes peerSubs}); caller requests share one caller \
connection = {callerBound} (caller cid \
{repr callerCid}, responder A cid {repr responderCidA}, responder B cid {repr responderCidB}, \
peer cid {repr peerCid}); exactly two peer-request publications = {peerReqs.length}; worker A's \
peer request, peer answer and answer bind = {peerReqABound}; worker B's bind = \
{peerReqBBound}; four distinct accepted connections = {distinctCids} (accepted = \
{accepted.length}); every traced publication is on one of those four connections = \
{publicationsBound}" },
    { name := "handler-await-lane-locality", holds := laneHolds,
      detail := s!"worker A observed {handlerAwaitRenderLane laneBeforeA} before the request, \
{handlerAwaitRenderLane laneAfterRequestA} after it, and {handlerAwaitRenderLane laneAtResumeA} \
at resume; worker B observed {handlerAwaitRenderLane laneBeforeB}, \
{handlerAwaitRenderLane laneAfterRequestB}, and {handlerAwaitRenderLane laneAtResumeB}; each \
before/after/resume value equals its own service worker lane (worker 0 of its own carrier \
executor) = {ownLaneA} and {ownLaneB}; each worker's three values agree = {sameLaneA} and \
{sameLaneB}; the two workers' lanes differ at every observation = {lanesDiffer}; each \
dedicated executor has one worker = {workerCountsBound} ({observation.workerCountA}, \
{observation.workerCountB})" },
    { name := "handler-await-drain", holds := drainHolds,
      detail := s!"both handlers acknowledged their held gate = {observation.gateReachedA} and \
{observation.gateReachedB}; both main requests were unresolved while held = \
{observation.mainUnresolvedHeld}; each responder's drain was launched on its own carrier = \
{observation.drainLaunchedA} and {observation.drainLaunchedB}; each accepted handler was still \
held when the drain was observed = {observation.handlerHeldA} and \
{observation.handlerHeldB}; each drain was still pending while its handler was held = \
{observation.drainPendingA} and {observation.drainPendingB}; after both gates were released \
through their carrier capability pushes, worker A: {renderDrain observation.drainSettledA}, \
worker B: {renderDrain observation.drainSettledB}" },
    { name := "handler-await-no-responders", holds := noResponderAndServing,
      detail := s!"the handler's request to the no-responder subject returned the broker's typed \
no-responders outcome to the handler = {observation.noResponderOutcome == some "no-responders"} \
(observed classification {repr observation.noResponderOutcome}); its answer carried exactly its \
request bytes plus the no-responders suffix = \
{handlerAwaitAnswerOk observation.noResponderAnswer expectedNoResponder} (settled as \
{handlerAwaitRenderAnswer observation.noResponderAnswer}); the broker traced the handler's \
no-responder request PUB on worker A's service connection with no publication on its reply inbox \
= {noResponderInnerBound}; the following request on the same connection settled with exactly its \
request bytes plus the after suffix = {handlerAwaitAnswerOk observation.afterAnswer expectedAfter} \
(settled as {handlerAwaitRenderAnswer observation.afterAnswer}); the no-responders answer HPUB \
precedes the following request PUB on the same caller and responder connections = \
{keepsServingOrdered}" },
    { name := "handler-await-fault", holds := faultHolds,
      detail := s!"the failing handler awaited Capability.request to the no-subscriber subject \
{repr NatsTransportLeanInTest.ServicePeers.requestFaultSubject} and then raised the controlled \
error; exactly one fault read through Responder.nextFault returned the exact controlled fault \
text {repr expectedFault} = {faultReadExact} ({renderFaultRead observation.faultRead}); the \
failing caller request settled unanswered as a timeout = {faultRequestTimedOut} (settled as \
{handlerAwaitRenderAnswer observation.faultRequestAnswer}); its PUB lies on the caller \
connection = {faultCallerBound} with no publication on its reply field = \
{faultRequestUnanswered}; the broker traced the awaited fault-await request PUB on worker A's \
service connection with no publication on its reply inbox = {faultInnerBound}" },
    { name := "handler-await-fault-keeps-serving", holds := faultServingHolds,
      detail := s!"the following request on the same caller connection settled with exactly its \
request bytes plus the fault-after suffix = \
{handlerAwaitAnswerOk observation.faultAfterAnswer expectedFaultAfter} (settled as \
{handlerAwaitRenderAnswer observation.faultAfterAnswer}); the failing and following request \
PUBs lie on the same caller connection = {faultCallerSame}; the following answer HPUB is on \
worker A's service connection = {faultAfterAnswerBound}; the service subscription remained \
registered on that connection = {faultSubKept}; and the failing request PUB precedes the \
following request PUB = {faultOrdered}" },
    { name := "handler-await-near-miss-control", holds := nearMissHolds,
      detail := s!"a canned constant answer is rejected because both answers equal their distinct \
per-request expected bytes incorporating their own payload and the peer reply bytes = \
{cannedRejected}; a constant worker lane is rejected because each worker's three observations \
equal its own executor's worker 0 lane and the two workers' lanes differ = \
{constantLaneRejected}; an extra connection or a cross-worker hop is rejected because each \
service SUB, handler peer request PUB and answer HPUB share the responder's own connection, the \
four accepted connections are distinct and every traced publication lies on them = \
{extraConnectionRejected}; a route that swallowed the handler's raised error or dropped the \
subscription or connection after the failure is rejected because exactly one controlled fault \
must be read through Responder.nextFault and the following request on the same connection must \
settle with its exact bytes = {failureBranchRejected}" } ]

/-- Run the handler-await scenario against one real broker and return its
relations. -/
private def handlerAwaitScenario (broker : Broker) : IO (List Relation) := do
  withWorkerLanes "C15" 2 fun lanes => match lanes with
    | [callerLane, peerLane] => do
      let executorA ← Sched.Executor.new LeanIn.Task.Item 1024 1
      let executorB ← Sched.Executor.new LeanIn.Task.Item 1024 1
      let controlsA ← handlerAwaitControls
      let controlsB ← handlerAwaitControls
      let pushA := handlerAwaitPush executorA
      let pushB := handlerAwaitPush executorB
      let carrierA ← IO.asTask
        (handlerAwaitCarrierRun "A" broker.port
          NatsTransportLeanInTest.ServicePeers.requestSubjectA
          (some handlerAwaitGroup) executorA controlsA pushA true)
        _root_.Task.Priority.dedicated
      let carrierB ← IO.asTask
        (handlerAwaitCarrierRun "B" broker.port
          NatsTransportLeanInTest.ServicePeers.requestSubjectB
          none executorB controlsB pushB false)
        _root_.Task.Priority.dedicated
      let startA ← awaitPromiseBefore
        ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.started
      let startB ← awaitPromiseBefore
        ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.started
      let startOk := match startA, startB with
        | some (.ok ()), some (.ok ()) => true
        | _, _ => false
      let peerConfig : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000
          inboxId := "handler-await-peer" }
      let peer ← laneStart peerLane "handler-await peer" peerConfig
      let peerSubscription ←
        match ← laneOpResult peerLane "handler-await peer"
            (Nats.Transport.LeanIn.Client.subscribe peer
              NatsTransportLeanInTest.ServicePeers.requestPeerSubject) with
        | .ok subscription => pure subscription
        | .error error =>
          throw (IO.userError s!"the peer could not subscribe: {error.message}")
      match ← laneOpResult peerLane "handler-await peer"
          (Nats.Transport.LeanIn.Connection.flush peer 5000) with
        | .ok () => pure ()
        | .error error =>
          throw (IO.userError s!"the peer could not flush: {error.message}")
      let peerLoop ← laneSpawnOp peerLane "handler-await peer"
        (handlerAwaitPeerLoop peer peerSubscription 2)
      let callerConfig : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000
          inboxId := "handler-await-caller" }
      let caller ← laneStart callerLane "handler-await caller" callerConfig
      let run ← if startOk then do
          let subscribed : List TraceRow → Bool := fun rows =>
            (subscriptionRowsFor rows
              NatsTransportLeanInTest.ServicePeers.requestSubjectA).length == 1 &&
            (subscriptionRowsFor rows
              NatsTransportLeanInTest.ServicePeers.requestSubjectB).length == 1 &&
            (subscriptionRowsFor rows
              NatsTransportLeanInTest.ServicePeers.requestPeerSubject).length == 1
          let _ ← pollTraceUntil broker
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) subscribed
          let noResponderRequest ← laneSpawnRequest callerLane "handler-await caller"
            caller NatsTransportLeanInTest.ServicePeers.requestSubjectA
            NatsTransportLeanInTest.ServicePeers.requestNoResponderCallerPayload
            handlerAwaitRequestTimeoutMs
          let noResponderAnswer ← awaitTaskBefore
            (offsetMs handlerAwaitBound) noResponderRequest
          let noResponderOutcome ←
            if noResponderAnswer.isSome then
              awaitPromiseBefore
                ((← IO.monoMsNow) + offsetMs handlerAwaitBound)
                controlsA.noResponderOutcome
            else pure none
          let afterRequest ← laneSpawnRequest callerLane "handler-await caller"
            caller NatsTransportLeanInTest.ServicePeers.requestSubjectA
            NatsTransportLeanInTest.ServicePeers.requestAfterPayload
            handlerAwaitRequestTimeoutMs
          let afterAnswer ← awaitTaskBefore
            (offsetMs handlerAwaitBound) afterRequest
          let faultRequest ← laneSpawnRequest callerLane "handler-await caller"
            caller NatsTransportLeanInTest.ServicePeers.requestSubjectA
            NatsTransportLeanInTest.ServicePeers.requestFaultPayload
            handlerAwaitFaultRequestTimeoutMs
          let faultRead ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.fault
          let faultRequestAnswer ← awaitTaskBefore
            (offsetMs handlerAwaitBound) faultRequest
          let faultAfterRequest ← laneSpawnRequest callerLane "handler-await caller"
            caller NatsTransportLeanInTest.ServicePeers.requestSubjectA
            NatsTransportLeanInTest.ServicePeers.requestFaultAfterPayload
            handlerAwaitRequestTimeoutMs
          let faultAfterAnswer ← awaitTaskBefore
            (offsetMs handlerAwaitBound) faultAfterRequest
          let mainA ← laneSpawnRequest callerLane "handler-await caller"
            caller NatsTransportLeanInTest.ServicePeers.requestSubjectA
            NatsTransportLeanInTest.ServicePeers.requestPayloadA
            handlerAwaitRequestTimeoutMs
          let mainB ← laneSpawnRequest callerLane "handler-await caller"
            caller NatsTransportLeanInTest.ServicePeers.requestSubjectB
            NatsTransportLeanInTest.ServicePeers.requestPayloadB
            handlerAwaitRequestTimeoutMs
          let gateReachedA ← awaitTaskBefore
            (offsetMs handlerAwaitBound) controlsA.gateReached
          let gateReachedB ← awaitTaskBefore
            (offsetMs handlerAwaitBound) controlsB.gateReached
          let laneBeforeA ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.laneBefore
          let laneAfterRequestA ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound)
            controlsA.laneAfterRequest
          let laneBeforeB ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.laneBefore
          let laneAfterRequestB ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound)
            controlsB.laneAfterRequest
          let peerOutcomeA ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.peerOutcome
          let peerOutcomeB ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.peerOutcome
          let mainUnresolvedHeld ← do
            let valueA ← LeanIn.Task.Join.value? mainA.cell
            let valueB ← LeanIn.Task.Join.value? mainB.cell
            pure (valueA.isNone && valueB.isNone)
          LeanIn.Task.Join.resolve controlsA.drainStart.cell
            (Runtime.sharedPush executorA) ()
          LeanIn.Task.Join.resolve controlsB.drainStart.cell
            (Runtime.sharedPush executorB) ()
          let drainStartedA ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.drainStarted
          let drainStartedB ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.drainStarted
          let drainHandle
              (reported : Option (Except String
                (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))) :
              Option (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)) :=
            match reported with
            | some (.ok handle) => some handle
            | _ => none
          let drainLaunchedA := (drainHandle drainStartedA).isSome
          let drainLaunchedB := (drainHandle drainStartedB).isSome
          let heldGateA ← LeanIn.Task.Join.value? controlsA.gate.cell
          let heldGateB ← LeanIn.Task.Join.value? controlsB.gate.cell
          let drainPending
              (reported : Option (Except String
                (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))) :
              IO Bool := do
            match drainHandle reported with
            | some handle =>
              let value ← LeanIn.Task.Join.value? handle.cell
              pure value.isNone
            | none => pure false
          let drainPendingA ← drainPending drainStartedA
          let drainPendingB ← drainPending drainStartedB
          LeanIn.Task.Join.resolve controlsA.gate.cell pushA ()
          LeanIn.Task.Join.resolve controlsB.gate.cell pushB ()
          let mainAnswerA ← awaitTaskBefore
            (offsetMs handlerAwaitBound) mainA
          let mainAnswerB ← awaitTaskBefore
            (offsetMs handlerAwaitBound) mainB
          let laneAtResumeA ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.laneAtResume
          let laneAtResumeB ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.laneAtResume
          let drainSettledA ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.drainSettled
          let drainSettledB ← awaitPromiseBefore
            ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.drainSettled
          let peerLoopOutcome ← awaitTaskBefore
            (offsetMs handlerAwaitBound) peerLoop
          let finalRows ← machineTrace broker
          pure { noResponderAnswer := noResponderAnswer
                 noResponderOutcome := noResponderOutcome
                 afterAnswer := afterAnswer
                 mainAnswerA := mainAnswerA
                 mainAnswerB := mainAnswerB
                 peerOutcomeA := peerOutcomeA
                 peerOutcomeB := peerOutcomeB
                 faultRead := faultRead
                 faultRequestAnswer := faultRequestAnswer
                 faultAfterAnswer := faultAfterAnswer
                 laneBeforeA := laneBeforeA
                 laneAfterRequestA := laneAfterRequestA
                 laneAtResumeA := laneAtResumeA
                 laneBeforeB := laneBeforeB
                 laneAfterRequestB := laneAfterRequestB
                 laneAtResumeB := laneAtResumeB
                 gateReachedA := gateReachedA.isSome
                 gateReachedB := gateReachedB.isSome
                 mainUnresolvedHeld := mainUnresolvedHeld
                 handlerHeldA := heldGateA.isNone
                 handlerHeldB := heldGateB.isNone
                 drainLaunchedA := drainLaunchedA
                 drainLaunchedB := drainLaunchedB
                 drainPendingA := drainPendingA
                 drainPendingB := drainPendingB
                 drainSettledA := drainSettledA
                 drainSettledB := drainSettledB
                 peerLoop := peerLoopOutcome
                 finalRows := finalRows }
        else pure ({} : HandlerAwaitObservation)
      if !startOk then do
        LeanIn.Task.Join.resolve controlsA.drainStart.cell
          (Runtime.sharedPush executorA) ()
        LeanIn.Task.Join.resolve controlsB.drainStart.cell
          (Runtime.sharedPush executorB) ()
      match ← IO.wait carrierA with
      | .error error =>
        throw (IO.userError s!"the handler-await A carrier failed: {error}")
      | .ok () => pure ()
      match ← IO.wait carrierB with
      | .error error =>
        throw (IO.userError s!"the handler-await B carrier failed: {error}")
      | .ok () => pure ()
      let closedA ← awaitPromiseBefore
        ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsA.closed
      let closedB ← awaitPromiseBefore
        ((← IO.monoMsNow) + offsetMs handlerAwaitBound) controlsB.closed
      let callerClosed ← laneOpResult callerLane "handler-await caller"
        (Nats.Transport.LeanIn.Connection.close caller)
      let peerClosed ← laneOpResult peerLane "handler-await peer"
        (Nats.Transport.LeanIn.Connection.close peer)
      let observation : HandlerAwaitObservation :=
        { run with startA := startA
                   startB := startB
                   closedA := closedA
                   closedB := closedB
                   callerClosed := some callerClosed
                   peerClosed := some peerClosed
                   workerCountA := executorA.workerCount
                   workerCountB := executorB.workerCount }
      return handlerAwaitRelations observation executorA executorB
    | _ => throw (IO.userError "C15: expected two worker lanes")

/-- Run the handler-await selector and report every relation. -/
private def runHandlerAwait : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let relations ← withBroker fun broker => handlerAwaitScenario broker
    for relation in relations do IO.println relation.render
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|handler-await"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"handler-await: {error}"

/-! ## The handler HTTP scenario (C16)

The actor is a NATS application with two dedicated responder worker carriers,
each on its own single-worker executor and persistent carrier loop, and caller
and HTTP peer hosts on their own worker lanes. Each responder awaits the
effectful `Service.capability` on its own worker lane over its own
`Connection.service` handle with a real supplied `HttpPool` over LeanIn TCP and
a loopback HTTP/1.1 peer on its own listener, and starts a machine service with
`Service.startMachine`. The handlers await `Capability.httpSend` with exact
`Http.Request` values; the independent peer parses the rendered HTTP/1.1
request bytes with `Http.H1`/`Http.Wire` and answers from those observed bytes
and nonces. A supplied pool whose peer closes without a response or emits a
malformed response returns a typed `HttpExchangeError` branch that the handler
encodes in its answer while the NATS connection keeps serving. Both workers'
handlers observe their own lane before and after the HTTP await, complete with
their own request-bound answers, and their drains stay pending while held and
settle only after release. -/

/-- The driver's bound on each HTTP observation. -/
private def handlerHttpBound : Std.Time.Millisecond.Offset := 15000

/-- The caller's request deadline. -/
private def handlerHttpRequestTimeoutMs : Nat := 15000

/-- The responder worker's handler-local push: worker `0` of the dedicated
single-worker executor whose carrier loop drives the responder. -/
private def handlerHttpPush (executor : Runtime.Executor 1024) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => Sched.Executor.pushPinnedRaw executor 0 (LeanIn.Task.Item.sendable item).val

/-- Create the driver controls and promises for one HTTP machine carrier. -/
private def handlerHttpControls :
    IO NatsTransportLeanInTest.ServicePeers.HttpControls := do
  let gate ← newTask Unit
  let gateReached ← newTask Unit
  let drainStart ← newTask Unit
  let laneBefore ← IO.Promise.new (α := NatsTransportLeanInTest.ServicePeers.HttpLane)
  let laneAfter ← IO.Promise.new (α := NatsTransportLeanInTest.ServicePeers.HttpLane)
  let started ← IO.Promise.new (α := Except String Unit)
  let drainStarted ← IO.Promise.new
    (α := Except String
      (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))
  let drainSettled ← IO.Promise.new (α := Except String Unit)
  let closed ← IO.Promise.new (α := Except String Unit)
  pure { gate := gate
         gateReached := gateReached
         drainStart := drainStart
         laneBefore := laneBefore
         laneAfter := laneAfter
         started := started
         drainStarted := drainStarted
         drainSettled := drainSettled
         closed := closed }

/-- Run one responder carrier: start its public connection, create the `Service`
handle and effectful `Capability` with the supplied loopback `HttpPool` on its
worker lane, start the machine service with `Service.startMachine`, wait for
the driver's drain signal, run that responder's `drain` on the same carrier
loop, and close the connection only after the drain returned. -/
private def handlerHttpCarrierRun (tag : String) (port : UInt16) (httpPort : UInt16)
    (subject : String) (executor : Runtime.Executor 1024)
    (controls : NatsTransportLeanInTest.ServicePeers.HttpControls)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  Runtime.withCarrierLoop fun lp => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000
        inboxId := s!"handler-http-{tag}" }
    let hooks ← Runtime.Hooks.new
    let clock : LeanIn.Runtime.Clock := LeanIn.Runtime.Clock.live hooks
    let httpPool := NatsTransportLeanInTest.ServicePeers.httpPoolFor httpPort hooks
    let started ← try
        let session ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (startSession executor config)))
        let connection ← match session with
          | .ok session => pure session
          | .error error =>
            throw (IO.userError s!"the responder connection did not start: {error.message}")
        let start ← capabilityRunStep tag (Runtime.runOn lp executor
          (captureClient (withService connection fun handle => do
            let capability ← Nats.Transport.LeanIn.Service.capability
              handle push clock httpPool
            let env : NatsTransportLeanInTest.ServicePeers.HttpEnv :=
              { capability := capability, controls := controls }
            Nats.Transport.LeanIn.Service.startMachine handle env
              [NatsTransportLeanInTest.ServicePeers.httpBundleFor subject] [subject])))
        pure (Except.ok (connection, start))
      catch error => pure (Except.error s!"{tag}: {error}")
    match started with
    | .error message =>
      IO.Promise.resolve (.error message) controls.started
      IO.Promise.resolve (.error message) controls.drainStarted
      IO.Promise.resolve (.error message) controls.drainSettled
      IO.Promise.resolve (.error message) controls.closed
    | .ok (connection, start) =>
      IO.Promise.resolve
        (match start with
         | .ok _ => .ok ()
         | .error error => .error error.message) controls.started
      let closeReport : IO Unit := do
        match ← capabilityRunStep tag (Runtime.runOn lp executor
            (captureClient (Nats.Transport.LeanIn.Connection.close connection))) with
        | .ok () => IO.Promise.resolve (.ok ()) controls.closed
        | .error error =>
          IO.Promise.resolve
            (.error s!"the client did not close: {error.message}") controls.closed
      match start with
      | .error error =>
        IO.Promise.resolve (.error error.message) controls.drainStarted
        IO.Promise.resolve (.error error.message) controls.drainSettled
        closeReport
      | .ok responder =>
        Runtime.runOn lp executor (LeanIn.Task.Async.await controls.drainStart)
        let drain ← Runtime.runOn lp executor
          (LeanIn.Task.Async.spawn
            (Nats.Transport.LeanIn.Service.Responder.drain responder))
        IO.Promise.resolve (.ok drain) controls.drainStarted
        match ← Runtime.runOn lp executor (LeanIn.Task.Async.await drain) with
        | .ok () => IO.Promise.resolve (.ok ()) controls.drainSettled
        | .error error =>
          IO.Promise.resolve
            (.error s!"the drain stopped with {error.message}") controls.drainSettled
        closeReport

/-- Run a scenario body with a loopback HTTP peer listener served on its own
worker lane. -/
private def withHttpPeerHost {α : Type} (tag : String)
    (body : Runtime.Hooks → WorkerLane →
      NatsTransportLeanInTest.ServicePeers.HttpPeer → IO α) : IO α := do
  let host ← WorkerLane.start s!"{tag} http peer host"
  withWorkerCleanup tag [host] do
    let hooks ← Runtime.Hooks.new
    let peer ← laneRun host tag (fun _ =>
      liftIO NatsTransportLeanInTest.ServicePeers.HttpPeer.start)
    let _ ← laneRun host tag (fun _ =>
      liftA (LeanIn.Task.Async.spawn
        (NatsTransportLeanInTest.ServicePeers.HttpPeer.serve peer hooks)))
    body hooks host peer

/-- What the handler-http scenario observed through the public routes, the
loopback HTTP peer and the broker trace. -/
private structure HandlerHttpObservation where
  startA : Option (Except String Unit) := none
  startB : Option (Except String Unit) := none
  closedA : Option (Except String Unit) := none
  closedB : Option (Except String Unit) := none
  callerClosed : Option (Except Nats.Transport.LeanIn.ConnectionError Unit) := none
  transportAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  protocolAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  afterAnswer :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  mainAnswerA :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  mainAnswerB :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) := none
  laneBeforeA : Option NatsTransportLeanInTest.ServicePeers.HttpLane := none
  laneAfterA : Option NatsTransportLeanInTest.ServicePeers.HttpLane := none
  laneBeforeB : Option NatsTransportLeanInTest.ServicePeers.HttpLane := none
  laneAfterB : Option NatsTransportLeanInTest.ServicePeers.HttpLane := none
  gateReachedA : Bool := false
  gateReachedB : Bool := false
  mainUnresolvedHeld : Bool := false
  handlerHeldA : Bool := false
  handlerHeldB : Bool := false
  drainLaunchedA : Bool := false
  drainLaunchedB : Bool := false
  drainPendingA : Bool := false
  drainPendingB : Bool := false
  drainSettledA : Option (Except String Unit) := none
  drainSettledB : Option (Except String Unit) := none
  workerCountA : Nat := 0
  workerCountB : Nat := 0
  peerPort : UInt16 := 0
  brokerPort : UInt16 := 0
  peerEvents : List NatsTransportLeanInTest.ServicePeers.HttpPeerObservation := []
  finalRows : List TraceRow := []

/-- Render an HTTP request with the `sc-http-lean` codec, or `none` when the
request is invalid. -/
private def handlerHttpRendered (request : Http.Request) : Option ByteArray :=
  match NatsTransportLeanInTest.ServicePeers.httpRenderRequestBytes request with
  | .ok bytes => some bytes
  | .error _ => none

/-- Find the one peer observation for an exact target and request body. -/
private def handlerHttpEventFor
    (events : List NatsTransportLeanInTest.ServicePeers.HttpPeerObservation)
    (target : String) (body : ByteArray) :
    Option NatsTransportLeanInTest.ServicePeers.HttpPeerObservation :=
  match events.filter (fun event => event.target == target && event.requestBody == body) with
  | [event] => some event
  | _ => none

/-- Whether one normal HTTP exchange is bound across the rendered request bytes,
the peer's observed request and encoded response bytes, the handler's answer,
and the response's parsed status, body and echoed nonce. -/
private def handlerHttpNormalBound (request : Http.Request) (payload : ByteArray)
    (event? : Option NatsTransportLeanInTest.ServicePeers.HttpPeerObservation)
    (answer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    Bool :=
  match event? with
  | none => false
  | some event =>
    let rendered := handlerHttpRendered request
    let nonce := (request.header? "x-c16-nonce").getD ""
    let statusCode :=
      match (request.header? "x-c16-status").bind String.toNat? with
      | some code => code
      | none => 0
    let target := Http.Wire.requestTarget request.url
    let expectedBody := payload ++
      NatsTransportLeanInTest.ServicePeers.httpPeerResponseSuffix ++
      nonce.toUTF8 ++ "|".toUTF8 ++ target.toUTF8
    let parsed :=
      match event.responseBytes with
      | some bytes =>
        match NatsTransportLeanInTest.ServicePeers.httpDecodeResponse request.method bytes with
        | .ok response => some response
        | .error _ => none
      | none => none
    match rendered, parsed with
    | some expectedRequest, some response =>
      event.mode == "respond" &&
        event.requestBytes == expectedRequest &&
        event.method == request.method.toString &&
        event.target == target &&
        event.nonce == nonce &&
        event.requestBody == payload &&
        event.status == some statusCode &&
        response.status.code == statusCode &&
        response.body == expectedBody &&
        response.header? "X-C16-Echo-Nonce" == some nonce &&
        event.responseNonce == some nonce &&
        event.responseBody == some response.body &&
        event.responseHeaders.any (fun entry =>
          entry.1 == "X-C16-Echo-Target" && entry.2 == target) &&
        handlerAwaitAnswerOk answer
          (payload ++ NatsTransportLeanInTest.ServicePeers.httpResponsePrefix ++
            NatsTransportLeanInTest.ServicePeers.httpResponseTail response)
    | _, _ => false

/-- The expected normal answer computed from the peer's recorded status and
body, or `none` when there is no normal observation. -/
private def handlerHttpExpectedNormalAnswer (payload : ByteArray)
    (event? : Option NatsTransportLeanInTest.ServicePeers.HttpPeerObservation) :
    Option ByteArray :=
  match event? with
  | some event =>
    match event.status, event.responseBody with
    | some status, some body =>
      some (payload ++ NatsTransportLeanInTest.ServicePeers.httpResponsePrefix ++
        (toString status).toUTF8 ++ ":".toUTF8 ++ body)
    | _, _ => none
  | none => none

/-- Whether the transport failure exchange is bound: the peer observed the exact
rendered request on its mode-close connection, sent no response, and the handler
encoded the exact transport branch and detail. -/
private def handlerHttpTransportBound
    (events : List NatsTransportLeanInTest.ServicePeers.HttpPeerObservation)
    (answer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    Bool :=
  let request := NatsTransportLeanInTest.ServicePeers.httpCloseRequest
  let payload := NatsTransportLeanInTest.ServicePeers.httpTransportRequestPayload
  match handlerHttpEventFor events "/c16/close" payload, handlerHttpRendered request with
  | some event, some expectedRequest =>
    event.mode == "close" &&
      event.requestBytes == expectedRequest &&
      event.method == request.method.toString &&
      event.nonce == ((request.header? "x-c16-nonce").getD "") &&
      event.requestBody == payload &&
      event.responseBytes == none &&
      event.responseBody == none &&
      event.status == none &&
      handlerAwaitAnswerOk answer
        (payload ++ NatsTransportLeanInTest.ServicePeers.httpTransportAnswerPrefix ++
          NatsTransportLeanInTest.ServicePeers.httpTransportDetail.toUTF8)
  | _, _ => false

/-- Whether the protocol failure exchange is bound: the peer observed the exact
rendered request, emitted its malformed bytes that the codec refuses, and the
handler encoded the exact protocol branch and detail. -/
private def handlerHttpProtocolBound
    (events : List NatsTransportLeanInTest.ServicePeers.HttpPeerObservation)
    (answer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    Bool :=
  let request := NatsTransportLeanInTest.ServicePeers.httpMalformedRequest
  let payload := NatsTransportLeanInTest.ServicePeers.httpProtocolRequestPayload
  let malformed := NatsTransportLeanInTest.ServicePeers.httpMalformedResponseBytes
  let malformedRefused :=
    match NatsTransportLeanInTest.ServicePeers.httpDecodeResponse .post malformed with
    | .error _ => true
    | .ok _ => false
  match handlerHttpEventFor events "/c16/malformed" payload, handlerHttpRendered request with
  | some event, some expectedRequest =>
    event.mode == "malformed" &&
      event.requestBytes == expectedRequest &&
      event.method == request.method.toString &&
      event.nonce == ((request.header? "x-c16-nonce").getD "") &&
      event.requestBody == payload &&
      event.responseBytes == some malformed &&
      event.responseBody == some malformed &&
      malformedRefused &&
      handlerAwaitAnswerOk answer
        (payload ++ NatsTransportLeanInTest.ServicePeers.httpProtocolAnswerPrefix ++
          NatsTransportLeanInTest.ServicePeers.httpProtocolDetail.toUTF8)
  | _, _ => false

/-- The relations the handler-http scenario states. -/
private def handlerHttpRelations (observation : HandlerHttpObservation)
    (executorA executorB : Runtime.Executor 1024) : List Relation :=
  let rows := observation.finalRows
  let publications := publicationsOf rows
  let accepted := connectRows rows
  let events := observation.peerEvents
  let eventA := handlerHttpEventFor events "/c16/a"
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadA
  let eventB := handlerHttpEventFor events "/c16/b"
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadB
  let subsA := subscriptionRowsFor rows NatsTransportLeanInTest.ServicePeers.httpSubjectA
  let subsB := subscriptionRowsFor rows NatsTransportLeanInTest.ServicePeers.httpSubjectB
  let singleCid (subs : List SubscribeRow) : Option Nat :=
    match subs with
    | [row] => some row.cid
    | _ => none
  let responderCidA := singleCid subsA
  let responderCidB := singleCid subsB
  let requestOn (subject : String) (payload : ByteArray) : Option Publication :=
    match publications.filter (fun publication =>
        publication.subject == subject && publication.reply.isSome &&
          publication.size == payload.size) with
    | [request] => some request
    | _ => none
  let requestTransport := requestOn NatsTransportLeanInTest.ServicePeers.httpSubjectA
    NatsTransportLeanInTest.ServicePeers.httpTransportRequestPayload
  let requestProtocol := requestOn NatsTransportLeanInTest.ServicePeers.httpSubjectA
    NatsTransportLeanInTest.ServicePeers.httpProtocolRequestPayload
  let requestAfter := requestOn NatsTransportLeanInTest.ServicePeers.httpSubjectA
    NatsTransportLeanInTest.ServicePeers.httpAfterRequestPayload
  let requestA := requestOn NatsTransportLeanInTest.ServicePeers.httpSubjectA
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadA
  let requestB := requestOn NatsTransportLeanInTest.ServicePeers.httpSubjectB
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadB
  let callerCid : Option Nat :=
    match requestA with
    | some request => some request.cid
    | none => none
  let callerBound : Bool :=
    match requestTransport, requestProtocol, requestAfter, requestA, requestB with
    | some rT, some rP, some rAF, some rA, some rB =>
      rT.cid == rP.cid && rP.cid == rAF.cid && rAF.cid == rA.cid && rA.cid == rB.cid
    | _, _, _, _, _ => false
  let answerOn (reply? : Option String) (cid? : Option Nat) (expectedSize : Nat) : Bool :=
    match reply?, cid? with
    | some reply, some cid =>
      (publications.filter (fun publication =>
        publication.subject == reply && publication.reply.isNone &&
          publication.cid == cid && publication.headerSize == 0 &&
            publication.size == expectedSize)).length == 1
    | _, _ => false
  let expectedMainA := handlerHttpExpectedNormalAnswer
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadA eventA
  let expectedMainB := handlerHttpExpectedNormalAnswer
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadB eventB
  let expectedTransport :=
    NatsTransportLeanInTest.ServicePeers.httpTransportRequestPayload ++
      NatsTransportLeanInTest.ServicePeers.httpTransportAnswerPrefix ++
      NatsTransportLeanInTest.ServicePeers.httpTransportDetail.toUTF8
  let expectedProtocol :=
    NatsTransportLeanInTest.ServicePeers.httpProtocolRequestPayload ++
      NatsTransportLeanInTest.ServicePeers.httpProtocolAnswerPrefix ++
      NatsTransportLeanInTest.ServicePeers.httpProtocolDetail.toUTF8
  let expectedAfter :=
    NatsTransportLeanInTest.ServicePeers.httpAfterRequestPayload ++
      NatsTransportLeanInTest.ServicePeers.httpAfterSuffix
  let normalBoundA := handlerHttpNormalBound
    NatsTransportLeanInTest.ServicePeers.httpMainRequestA
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadA eventA observation.mainAnswerA
  let normalBoundB := handlerHttpNormalBound
    NatsTransportLeanInTest.ServicePeers.httpMainRequestB
    NatsTransportLeanInTest.ServicePeers.httpRequestPayloadB eventB observation.mainAnswerB
  let subsBound : Bool :=
    match subsA, subsB with
    | [subA], [subB] =>
      subA.subject == NatsTransportLeanInTest.ServicePeers.httpSubjectA &&
        subA.queueGroup == none &&
          subB.subject == NatsTransportLeanInTest.ServicePeers.httpSubjectB &&
            subB.queueGroup == none && subA.cid != subB.cid
    | _, _ => false
  let natsCids : List Nat :=
    match responderCidA, responderCidB, callerCid with
    | some cidA, some cidB, some cidCaller => [cidA, cidB, cidCaller]
    | _, _, _ => []
  let natsDistinct := natsCids.length == 3 && handlerAwaitAllDistinct natsCids
  let publicationsBound : Bool :=
    match responderCidA, responderCidB, callerCid with
    | some cidA, some cidB, some cidCaller =>
      publications.all (fun publication =>
        publication.cid == cidA || publication.cid == cidB ||
          publication.cid == cidCaller)
    | _, _, _ => false
  let peerCids := events.map (fun event => event.cid)
  let peerSeparate := observation.peerPort != observation.brokerPort &&
    events.length == 4 && handlerAwaitAllDistinct peerCids
  let answerBoundA : Bool :=
    match requestA, expectedMainA with
    | some request, some expected => answerOn request.reply responderCidA expected.size
    | _, _ => false
  let answerBoundB : Bool :=
    match requestB, expectedMainB with
    | some request, some expected => answerOn request.reply responderCidB expected.size
    | _, _ => false
  let transportAnswerBound : Bool :=
    match requestTransport with
    | some request => answerOn request.reply responderCidA expectedTransport.size
    | none => false
  let protocolAnswerBound : Bool :=
    match requestProtocol with
    | some request => answerOn request.reply responderCidA expectedProtocol.size
    | none => false
  let afterAnswerBound : Bool :=
    match requestAfter with
    | some request => answerOn request.reply responderCidA expectedAfter.size
    | none => false
  let exchangeHolds := normalBoundA && normalBoundB && subsBound &&
    accepted.length == 3 && natsDistinct && callerBound && publicationsBound &&
      peerSeparate && answerBoundA && answerBoundB
  let laneExpectedA : NatsTransportLeanInTest.ServicePeers.HttpLane :=
    some (Sched.Executor.ownerToken executorA, 0)
  let laneExpectedB : NatsTransportLeanInTest.ServicePeers.HttpLane :=
    some (Sched.Executor.ownerToken executorB, 0)
  let laneBeforeA := handlerAwaitLaneOf observation.laneBeforeA
  let laneAfterA := handlerAwaitLaneOf observation.laneAfterA
  let laneBeforeB := handlerAwaitLaneOf observation.laneBeforeB
  let laneAfterB := handlerAwaitLaneOf observation.laneAfterB
  let sameLaneA := handlerAwaitLaneEq laneBeforeA laneAfterA
  let sameLaneB := handlerAwaitLaneEq laneBeforeB laneAfterB
  let ownLaneA := handlerAwaitLaneEq laneBeforeA laneExpectedA &&
    handlerAwaitLaneEq laneAfterA laneExpectedA
  let ownLaneB := handlerAwaitLaneEq laneBeforeB laneExpectedB &&
    handlerAwaitLaneEq laneAfterB laneExpectedB
  let lanesDiffer := !handlerAwaitLaneEq laneBeforeA laneBeforeB &&
    !handlerAwaitLaneEq laneAfterA laneAfterB
  let workerCountsBound := observation.workerCountA == 1 &&
    observation.workerCountB == 1
  let laneHolds := sameLaneA && sameLaneB && ownLaneA && ownLaneB &&
    lanesDiffer && workerCountsBound
  let drainHolds := observation.gateReachedA && observation.gateReachedB &&
    observation.mainUnresolvedHeld && observation.handlerHeldA &&
      observation.handlerHeldB && observation.drainLaunchedA &&
        observation.drainLaunchedB && observation.drainPendingA &&
          observation.drainPendingB &&
            handlerAwaitDrainOk observation.drainSettledA &&
              handlerAwaitDrainOk observation.drainSettledB
  let startOk (result : Option (Except String Unit)) : Bool :=
    match result with
    | some (.ok ()) => true
    | _ => false
  let startHolds := startOk observation.startA && startOk observation.startB &&
    handlerAwaitDrainOk observation.drainSettledA &&
      handlerAwaitDrainOk observation.drainSettledB &&
        startOk observation.closedA && startOk observation.closedB &&
          handlerAwaitCloseOk observation.callerClosed
  let transportEventBound := handlerHttpTransportBound events observation.transportAnswer
  let transportHolds := transportEventBound && transportAnswerBound
  let protocolEventBound := handlerHttpProtocolBound events observation.protocolAnswer
  let protocolHolds := protocolEventBound && protocolAnswerBound
  let transportIndex := handlerPublishPublicationIndex publications (fun publication =>
    publication.subject == NatsTransportLeanInTest.ServicePeers.httpSubjectA &&
      publication.reply.isSome &&
        publication.size ==
          NatsTransportLeanInTest.ServicePeers.httpTransportRequestPayload.size)
  let protocolIndex := handlerPublishPublicationIndex publications (fun publication =>
    publication.subject == NatsTransportLeanInTest.ServicePeers.httpSubjectA &&
      publication.reply.isSome &&
        publication.size ==
          NatsTransportLeanInTest.ServicePeers.httpProtocolRequestPayload.size)
  let afterIndex := handlerPublishPublicationIndex publications (fun publication =>
    publication.subject == NatsTransportLeanInTest.ServicePeers.httpSubjectA &&
      publication.reply.isSome &&
        publication.size ==
          NatsTransportLeanInTest.ServicePeers.httpAfterRequestPayload.size)
  let failureRequestsBeforeAfter : Bool :=
    match transportIndex, protocolIndex, afterIndex with
    | some tIdx, some pIdx, some aIdx => tIdx < aIdx && pIdx < aIdx
    | _, _, _ => false
  let afterHolds := handlerAwaitAnswerOk observation.afterAnswer expectedAfter &&
    afterAnswerBound && callerBound && subsBound && failureRequestsBeforeAfter
  let cannedRejected := normalBoundA && normalBoundB &&
    match expectedMainA, expectedMainB with
    | some mainA, some mainB => mainA != mainB
    | _, _ => false
  let requestBoundRejected := normalBoundA && normalBoundB && peerSeparate
  let laneRejected := laneHolds
  let swallowedFailureRejected := transportHolds && protocolHolds
  let droppedServingRejected := afterHolds
  let drainRejected := drainHolds
  let nearMissHolds := cannedRejected && requestBoundRejected && laneRejected &&
    swallowedFailureRejected && droppedServingRejected && drainRejected
  let renderDrain (result : Option (Except String Unit)) : String :=
    match result with
    | some (.ok ()) => "the drain returned without error"
    | some (.error message) => s!"the drain failed: {message}"
    | none => "the drain never returned within the observation bound"
  let renderStart (result : Option (Except String Unit)) : String :=
    match result with
    | some (.ok ()) => "the carrier reported a clean start"
    | some (.error message) => s!"the carrier failed: {message}"
    | none => "no carrier outcome was reported"
  let renderTransportClose
      (result : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)) : String :=
    match result with
    | some (.ok ()) => "the connection closed"
    | some (.error error) => s!"the connection close failed: {error.message}"
    | none => "no connection-close outcome was reported"
  let renderEvent (event? : Option NatsTransportLeanInTest.ServicePeers.HttpPeerObservation) :
      String :=
    match event? with
    | some event =>
      s!"cid {event.cid} mode {event.mode} target {repr event.target} request bytes \
{event.requestBytes.size} response bytes {match event.responseBytes with | some b => b.size | none => 0}"
    | none => "no peer observation"
  let transportEventDescription := renderEvent
    (handlerHttpEventFor events "/c16/close"
      NatsTransportLeanInTest.ServicePeers.httpTransportRequestPayload)
  let protocolEventDescription := renderEvent
    (handlerHttpEventFor events "/c16/malformed"
      NatsTransportLeanInTest.ServicePeers.httpProtocolRequestPayload)
  [ { name := "handler-http-start", holds := startHolds,
      detail := s!"worker A start = {startOk observation.startA} \
({renderStart observation.startA}), worker B start = {startOk observation.startB} \
({renderStart observation.startB}); drains returned = \
{handlerAwaitDrainOk observation.drainSettledA} and \
{handlerAwaitDrainOk observation.drainSettledB}; the carriers closed only after their drains \
returned: A = {renderStart observation.closedA}, B = {renderStart observation.closedB}; the \
caller close = {renderTransportClose observation.callerClosed}" },
    { name := "handler-http-exchange", holds := exchangeHolds,
      detail := s!"worker A's rendered request bytes, peer-observed request bytes, peer response \
bytes, parsed response and answer bind = {normalBoundA} ({renderEvent eventA}); worker B binds \
likewise = {normalBoundB} ({renderEvent eventB}); the peer listener is distinct from the broker \
listener and observed four connections = {peerSeparate} (peer port {observation.peerPort}, broker \
port {observation.brokerPort}, accepted HTTP connections {events.length}); each service \
subscription is bound = {subsBound}; the NATS accepted connections are three distinct \
connections = {natsDistinct} ({accepted.length} accepted); every traced publication lies on \
those connections = {publicationsBound}; every caller request PUB shares one caller connection = \
{callerBound}; each main answer HPUB is bound to its request reply on its responder connection = \
{answerBoundA} and {answerBoundB}" },
    { name := "handler-http-lane-locality", holds := laneHolds,
      detail := s!"worker A observed {handlerAwaitRenderLane laneBeforeA} before the HTTP await \
and {handlerAwaitRenderLane laneAfterA} after it; worker B observed \
{handlerAwaitRenderLane laneBeforeB} and {handlerAwaitRenderLane laneAfterB}; each pair agrees = \
{sameLaneA} and {sameLaneB}; each value equals its own worker 0 executor lane = {ownLaneA} and \
{ownLaneB}; the two workers' lanes differ = {lanesDiffer}; each executor has one worker = \
{workerCountsBound} ({observation.workerCountA}, {observation.workerCountB})" },
    { name := "handler-http-drain", holds := drainHolds,
      detail := s!"both handlers acknowledged their held gate = {observation.gateReachedA} and \
{observation.gateReachedB}; both main requests were unresolved while held = \
{observation.mainUnresolvedHeld}; each responder's drain was launched on its own carrier = \
{observation.drainLaunchedA} and {observation.drainLaunchedB}; each accepted handler was still \
held when the drain was observed = {observation.handlerHeldA} and {observation.handlerHeldB}; \
each drain was still pending while its handler was held = {observation.drainPendingA} and \
{observation.drainPendingB}; after both gates were released through their carrier pushes, worker \
A: {renderDrain observation.drainSettledA}, worker B: {renderDrain observation.drainSettledB}" },
    { name := "handler-http-transport-failure", holds := transportHolds,
      detail := s!"the peer accepted and closed without a response after observing the exact \
rendered request bytes, and the handler encoded the exact transport branch and detail = \
{transportEventBound} ({transportEventDescription}); its answer HPUB is bound to \
its request reply on worker A's responder connection = {transportAnswerBound}" },
    { name := "handler-http-protocol-failure", holds := protocolHolds,
      detail := s!"the peer emitted its malformed response bytes, the codec refused them, and the \
handler encoded the exact protocol branch and detail = {protocolEventBound} \
({protocolEventDescription}); its answer HPUB is bound to \
its request reply on worker A's responder connection = {protocolAnswerBound}" },
    { name := "handler-http-keeps-serving", holds := afterHolds,
      detail := s!"the following request on the same caller connection settled with its request \
bytes plus the after suffix = {handlerAwaitAnswerOk observation.afterAnswer expectedAfter}; its \
answer HPUB is on worker A's responder connection = {afterAnswerBound}; all caller requests share \
one caller connection = {callerBound}; the service subscription remained registered = \
{subsBound}; both failure request PUBs precede the following request PUB = \
{failureRequestsBeforeAfter}" },
    { name := "handler-http-near-miss-control", holds := nearMissHolds,
      detail := s!"a canned constant response is rejected because both distinct per-request answers \
and peer response bodies bind to their own observed request bytes and nonces = {cannedRejected}; \
a response not bound to the request bytes is rejected by the exact rendered request, observed \
request bytes, parsed response body and answer binding = {requestBoundRejected}; a fabricated \
exchange without real HTTP bytes on the peer carrier is rejected by the four distinct peer \
connections and exact peer observations = {requestBoundRejected}; a constant or cross-worker lane \
is rejected by each worker's own lane equality and the two workers' differing lanes = \
{laneRejected}; a swallowed typed error is rejected by the exact transport and protocol branch \
answers = {swallowedFailureRejected}; a dropped NATS connection or subscription after the failing \
exchange is rejected by the following request's settlement and retained subscription = \
{droppedServingRejected}; a drain settling before its handler is released is rejected by the \
pending-drain and held-gate relations = {drainRejected}" } ]

/-- Run the handler-http scenario against one real broker and return its
relations. -/
private def handlerHttpScenario (broker : Broker) : IO (List Relation) := do
  withHttpPeerHost "C16" fun _peerHooks _peerHost httpPeer =>
    withWorkerLanes "C16" 1 fun lanes => match lanes with
      | [callerLane] => do
        let executorA ← Sched.Executor.new LeanIn.Task.Item 1024 1
        let executorB ← Sched.Executor.new LeanIn.Task.Item 1024 1
        let controlsA ← handlerHttpControls
        let controlsB ← handlerHttpControls
        let pushA := handlerHttpPush executorA
        let pushB := handlerHttpPush executorB
        let carrierA ← IO.asTask
          (handlerHttpCarrierRun "A" broker.port httpPeer.port
            NatsTransportLeanInTest.ServicePeers.httpSubjectA executorA controlsA pushA)
          _root_.Task.Priority.dedicated
        let carrierB ← IO.asTask
          (handlerHttpCarrierRun "B" broker.port httpPeer.port
            NatsTransportLeanInTest.ServicePeers.httpSubjectB executorB controlsB pushB)
          _root_.Task.Priority.dedicated
        let startA ← awaitPromiseBefore
          ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsA.started
        let startB ← awaitPromiseBefore
          ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsB.started
        let startOk := match startA, startB with
          | some (.ok ()), some (.ok ()) => true
          | _, _ => false
        let callerConfig : Nats.Transport.LeanIn.Connection.Config :=
          { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000
            inboxId := "handler-http-caller" }
        let caller ← laneStart callerLane "handler-http caller" callerConfig
        let run ← if startOk then do
            let subscribed : List TraceRow → Bool := fun rows =>
              (subscriptionRowsFor rows
                NatsTransportLeanInTest.ServicePeers.httpSubjectA).length == 1 &&
              (subscriptionRowsFor rows
                NatsTransportLeanInTest.ServicePeers.httpSubjectB).length == 1
            let _ ← pollTraceUntil broker
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) subscribed
            let transportRequest ← laneSpawnRequest callerLane "handler-http caller"
              caller NatsTransportLeanInTest.ServicePeers.httpSubjectA
              NatsTransportLeanInTest.ServicePeers.httpTransportRequestPayload
              handlerHttpRequestTimeoutMs
            let transportAnswer ← awaitTaskBefore
              (offsetMs handlerHttpBound) transportRequest
            let protocolRequest ← laneSpawnRequest callerLane "handler-http caller"
              caller NatsTransportLeanInTest.ServicePeers.httpSubjectA
              NatsTransportLeanInTest.ServicePeers.httpProtocolRequestPayload
              handlerHttpRequestTimeoutMs
            let protocolAnswer ← awaitTaskBefore
              (offsetMs handlerHttpBound) protocolRequest
            let afterRequest ← laneSpawnRequest callerLane "handler-http caller"
              caller NatsTransportLeanInTest.ServicePeers.httpSubjectA
              NatsTransportLeanInTest.ServicePeers.httpAfterRequestPayload
              handlerHttpRequestTimeoutMs
            let afterAnswer ← awaitTaskBefore
              (offsetMs handlerHttpBound) afterRequest
            let mainA ← laneSpawnRequest callerLane "handler-http caller"
              caller NatsTransportLeanInTest.ServicePeers.httpSubjectA
              NatsTransportLeanInTest.ServicePeers.httpRequestPayloadA
              handlerHttpRequestTimeoutMs
            let mainB ← laneSpawnRequest callerLane "handler-http caller"
              caller NatsTransportLeanInTest.ServicePeers.httpSubjectB
              NatsTransportLeanInTest.ServicePeers.httpRequestPayloadB
              handlerHttpRequestTimeoutMs
            let gateReachedA ← awaitTaskBefore
              (offsetMs handlerHttpBound) controlsA.gateReached
            let gateReachedB ← awaitTaskBefore
              (offsetMs handlerHttpBound) controlsB.gateReached
            let laneBeforeA ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsA.laneBefore
            let laneAfterA ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsA.laneAfter
            let laneBeforeB ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsB.laneBefore
            let laneAfterB ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsB.laneAfter
            let mainUnresolvedHeld ← do
              let valueA ← LeanIn.Task.Join.value? mainA.cell
              let valueB ← LeanIn.Task.Join.value? mainB.cell
              pure (valueA.isNone && valueB.isNone)
            LeanIn.Task.Join.resolve controlsA.drainStart.cell
              (Runtime.sharedPush executorA) ()
            LeanIn.Task.Join.resolve controlsB.drainStart.cell
              (Runtime.sharedPush executorB) ()
            let drainStartedA ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsA.drainStarted
            let drainStartedB ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsB.drainStarted
            let drainHandle
                (reported : Option (Except String
                  (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))) :
                Option (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)) :=
              match reported with
              | some (.ok handle) => some handle
              | _ => none
            let drainLaunchedA := (drainHandle drainStartedA).isSome
            let drainLaunchedB := (drainHandle drainStartedB).isSome
            let heldGateA ← LeanIn.Task.Join.value? controlsA.gate.cell
            let heldGateB ← LeanIn.Task.Join.value? controlsB.gate.cell
            let drainPending
                (reported : Option (Except String
                  (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))) :
                IO Bool := do
              match drainHandle reported with
              | some handle =>
                let value ← LeanIn.Task.Join.value? handle.cell
                pure value.isNone
              | none => pure false
            let drainPendingA ← drainPending drainStartedA
            let drainPendingB ← drainPending drainStartedB
            LeanIn.Task.Join.resolve controlsA.gate.cell pushA ()
            LeanIn.Task.Join.resolve controlsB.gate.cell pushB ()
            let mainAnswerA ← awaitTaskBefore
              (offsetMs handlerHttpBound) mainA
            let mainAnswerB ← awaitTaskBefore
              (offsetMs handlerHttpBound) mainB
            let drainSettledA ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsA.drainSettled
            let drainSettledB ← awaitPromiseBefore
              ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsB.drainSettled
            let peerEvents ← NatsTransportLeanInTest.ServicePeers.HttpPeer.events httpPeer
            let finalRows ← machineTrace broker
            pure { transportAnswer := transportAnswer
                   protocolAnswer := protocolAnswer
                   afterAnswer := afterAnswer
                   mainAnswerA := mainAnswerA
                   mainAnswerB := mainAnswerB
                   laneBeforeA := laneBeforeA
                   laneAfterA := laneAfterA
                   laneBeforeB := laneBeforeB
                   laneAfterB := laneAfterB
                   gateReachedA := gateReachedA.isSome
                   gateReachedB := gateReachedB.isSome
                   mainUnresolvedHeld := mainUnresolvedHeld
                   handlerHeldA := heldGateA.isNone
                   handlerHeldB := heldGateB.isNone
                   drainLaunchedA := drainLaunchedA
                   drainLaunchedB := drainLaunchedB
                   drainPendingA := drainPendingA
                   drainPendingB := drainPendingB
                   drainSettledA := drainSettledA
                   drainSettledB := drainSettledB
                   peerEvents := peerEvents
                   finalRows := finalRows }
          else pure ({} : HandlerHttpObservation)
        if !startOk then do
          LeanIn.Task.Join.resolve controlsA.drainStart.cell
            (Runtime.sharedPush executorA) ()
          LeanIn.Task.Join.resolve controlsB.drainStart.cell
            (Runtime.sharedPush executorB) ()
        match ← IO.wait carrierA with
        | .error error =>
          throw (IO.userError s!"the handler-http A carrier failed: {error}")
        | .ok () => pure ()
        match ← IO.wait carrierB with
        | .error error =>
          throw (IO.userError s!"the handler-http B carrier failed: {error}")
        | .ok () => pure ()
        let closedA ← awaitPromiseBefore
          ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsA.closed
        let closedB ← awaitPromiseBefore
          ((← IO.monoMsNow) + offsetMs handlerHttpBound) controlsB.closed
        let callerClosed ← laneOpResult callerLane "handler-http caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let observation : HandlerHttpObservation :=
          { run with startA := startA
                     startB := startB
                     closedA := closedA
                     closedB := closedB
                     callerClosed := some callerClosed
                     workerCountA := executorA.workerCount
                     workerCountB := executorB.workerCount
                     peerPort := httpPeer.port
                     brokerPort := broker.port }
        return handlerHttpRelations observation executorA executorB
      | _ => throw (IO.userError "C16: expected one worker lane")

/-- Run the handler-http selector and report every relation. -/
private def runHandlerHttp : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let relations ← withBroker fun broker => handlerHttpScenario broker
    for relation in relations do IO.println relation.render
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|handler-http"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"handler-http: {error}"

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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- Whether the slow machine entered its suspension. -/
  entered : Bool
  /-- The fast request's settlement within the observation bound. -/
  fast : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- Whether the slow request was still unanswered when the fast one settled. -/
  slowUnansweredAtFast : Bool
  /-- The slow request's settlement after the gate release. -/
  slow : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)

/-- Render one settled request for a detail line. -/
private def renderSettled :
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) → String
  | none => "no settlement within the observation bound"
  | some (.ok result) => renderRequest (some result)
  | some (.error error) => s!"the request failed: {error.message}"

/-- The concurrency scenario on the executor: start both clients and the machine
service, spawn the slow request, wait for the slow machine's entry, issue the
fast request while the slow one is held, then release the slow gate. -/
private def concurrencyBody (controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls)
    (port : UInt16) : IO ConcurrencyObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "c3" }
  withWorkerLanes "C3" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "responder" config
      let caller ← laneStart callerLane "caller" config
      let start ← match ← laneOpResult responderLane "responder"
          (withService responder fun handle =>
            Nats.Transport.LeanIn.Service.startMachine handle controls
              [NatsTransportLeanInTest.ServicePeers.slowBundle,
               NatsTransportLeanInTest.ServicePeers.fastBundle]
              [NatsTransportLeanInTest.ServicePeers.slowSubject,
               NatsTransportLeanInTest.ServicePeers.fastSubject]) with
        | .ok _responder => pure (.ok ())
        | .error error => pure (.error error)
      let (entered, fast, slowUnanswered, slow) ←
        if start.isOk then do
          let slowTask ← laneSpawnRequest callerLane "caller" caller
            NatsTransportLeanInTest.ServicePeers.slowSubject
            NatsTransportLeanInTest.ServicePeers.slowRequestPayload
            concurrencySlowRequestTimeoutMs
          let entered ← match ← awaitTaskBefore (offsetMs concurrencyBound)
              controls.entered with
            | some () => pure true
            | none => pure false
          let fast ← laneOpResult callerLane "caller"
            (Nats.Transport.LeanIn.Client.request caller
              NatsTransportLeanInTest.ServicePeers.fastSubject
              NatsTransportLeanInTest.ServicePeers.fastRequestPayload
              (some concurrencyFastRequestTimeoutMs))
          let slowUnanswered ← do
            let cell ← LeanIn.Task.Join.value? slowTask.cell
            pure cell.isNone
          LeanIn.Task.Join.resolve controls.gate.cell
            (Runtime.sharedPush responderLane.executor) ()
          let slow ← awaitTaskBefore (offsetMs concurrencyBound) slowTask
          pure (entered, some fast, slowUnanswered, slow)
        else pure (false, none, false, none)
      match ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller) with
      | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
      | .ok () => pure ()
      match ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder) with
      | .error error =>
        throw (IO.userError s!"the responder client did not close: {error.message}")
      | .ok () => pure ()
      pure { start, entered, fast, slowUnansweredAtFast := slowUnanswered, slow }
    | _ => throw (IO.userError "C3: expected two worker lanes")

/-- The concurrency relations: the fast request answered while the slow machine
was held, the slow request answered after release, and each answer on its own
request's parsed reply field. -/
private def concurrencyRelations (observation : ConcurrencyObservation)
    (rows : List TraceRow) (baseConnections : Nat) : List Relation :=
  let publications : List Publication := rows.filterMap TraceRow.publication
  let requestFor (subject : String) : Option Publication :=
    publications.find? (fun (publication : Publication) =>
      publication.subject == subject && publication.reply.isSome)
  let responseFor (subject : String) (expected : ByteArray) : Option Publication :=
    match requestFor subject with
    | some request =>
      publications.find? (fun (publication : Publication) =>
        publication.reply.isNone && publication.cid != request.cid &&
          some publication.subject == request.reply &&
            publication.headerSize == 0 && publication.size == expected.size)
    | none => none
  let responseBound (subject : String) (expected : ByteArray) : Bool :=
    (responseFor subject expected).isSome
  let scenarioCids := ((connectRows rows).drop baseConnections).map (fun row => row.cid)
  let connectionsBound :=
    match requestFor NatsTransportLeanInTest.ServicePeers.slowSubject,
        requestFor NatsTransportLeanInTest.ServicePeers.fastSubject,
        responseFor NatsTransportLeanInTest.ServicePeers.slowSubject
          NatsTransportLeanInTest.ServicePeers.slowExpectedAnswer,
        responseFor NatsTransportLeanInTest.ServicePeers.fastSubject
          NatsTransportLeanInTest.ServicePeers.fastExpectedAnswer with
    | some slowRequest, some fastRequest, some slowResponse, some fastResponse =>
      slowRequest.cid == fastRequest.cid && slowResponse.cid != slowRequest.cid &&
        fastResponse.cid == slowResponse.cid && fastRequest.cid == slowRequest.cid &&
          scenarioCids.length == 2 && scenarioCids.contains slowRequest.cid &&
            scenarioCids.contains slowResponse.cid
    | _, _, _, _ => false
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
          NatsTransportLeanInTest.ServicePeers.fastExpectedAnswer &&
        connectionsBound,
      detail := s!"each response must be on the reply field parsed from its own request, on the \
responder connection distinct from the caller's request connection, with the answer's declared \
size; both requests share one connection and both responses share the other = {connectionsBound}; \
accepted client connections = {scenarioCids.length}" } ]

/-- Run the concurrency scenario against one real broker and read its trace. -/
private def runConcurrency (broker : Broker) : IO (List Relation) := do
  let gate ← newTask Unit
  let entered ← newTask Unit
  let controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls :=
    { gate := gate, entered := entered }
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let observation ← withSetupTag "the concurrency scenario did not complete"
    (concurrencyBody controls broker.port)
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
  pure (concurrencyRelations observation rows baseConnections)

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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The public request's settlement, when the service started. -/
  request : Option Nats.RequestResult

/-- The duplicate-key scenario on the executor. -/
private def duplicateBody (port : UInt16) (calls : Std.Mutex Nat) : IO DuplicateObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "c4" }
  withWorkerLanes "C4" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "responder" config
      let caller ← laneStart callerLane "caller" config
      let start ← match ← laneOpResult responderLane "responder"
          (withService responder fun handle =>
            Nats.Transport.LeanIn.Service.start handle (duplicateService calls)
              [duplicateSubject, duplicateSubject]) with
        | .ok _responder => pure (.ok ())
        | .error error => pure (.error error)
      let request ←
        if start.isOk then
          match ← laneOpResult callerLane "caller"
              (Nats.Transport.LeanIn.Client.request caller duplicateSubject duplicatePayload
                (some duplicateRequestTimeoutMs)) with
            | .ok result => pure (some result)
            | .error error =>
              throw (IO.userError s!"the request did not settle: {error.message}")
        else pure none
      match ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller) with
      | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
      | .ok () => pure ()
      match ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder) with
      | .error error =>
        throw (IO.userError s!"the responder client did not close: {error.message}")
      | .ok () => pure ()
      pure { start, request }
    | _ => throw (IO.userError "C4: expected two worker lanes")

/-- The duplicate-key relations: one answer, produced by one handler run, on the
request's own parsed reply field. -/
private def duplicateRelations (observation : DuplicateObservation) (calls : Nat)
    (rows : List TraceRow) (baseConnections : Nat) : List Relation :=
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
  let scenarioCids := ((connectRows rows).drop baseConnections).map (fun row => row.cid)
  let acceptedConnections := scenarioCids.length
  let answered := match observation.request with
    | some (.ok message) => message.payload.toByteArray == duplicateExpectedAnswer
    | _ => false
  [ { name := "duplicate-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "duplicate-answered", holds := answered,
      detail := s!"{renderRequest observation.request}; the handler's answer for this request \
is {duplicateExpectedAnswer.size} bytes" },
    { name := "duplicate-one-answer",
      holds := calls == 1 && responses.length == 1 &&
        requestRow.isSome && acceptedConnections == 2 &&
        (match requestRow with
         | some request => scenarioCids.contains request.cid
         | none => false),
      detail := s!"the core handler ran {calls} time(s); the broker parsed \
{responses.length} response(s) on the request's parsed reply field on the responder connection \
distinct from the request's; accepted client connections = {acceptedConnections}" } ]

/-- Run the duplicate-key scenario against one real broker. -/
private def runDuplicate (broker : Broker) : IO (List Relation) := do
  let calls ← Std.Mutex.new (0 : Nat)
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let observation ← withSetupTag "the duplicate scenario did not complete"
    (duplicateBody broker.port calls)
  let count ← calls.atomically do return (← get)
  let rows ← pollTrace broker duplicateSubject 3000
  pure (duplicateRelations observation count rows baseConnections)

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
private def unitStart (result : Except Nats.Transport.LeanIn.ConnectionError
    Nats.Transport.LeanIn.Service.Responder) :
    Except Nats.Transport.LeanIn.ConnectionError Unit :=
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

/-- What the gate probe observed while the start was held. -/
private inductive HoldProbe where
  /-- The withdrawal gate signalled that the start is held there. -/
  | held
  /-- The start settled before the gate signalled. -/
  | settled (value : Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Service.Responder)
  /-- The bound expired before either. -/
  | expired

/-- Probe the armed withdrawal gate and the spawned start until the gate names
`entered`, the start settles, or the bound expires. Gate entry wins over a
simultaneous settlement, because only the held state supports the ordered
observation; a start that settles first is reported so the driver does not wait
out the bound. -/
private partial def awaitWithdrawHold
    (startTask : LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Service.Responder)) (deadline : Nat) : IO HoldProbe := do
  if (← IO.getEnv withdrawSeamEntered) == some "entered" then return .held
  match ← LeanIn.Task.Join.value? startTask.cell with
  | some value => return .settled value
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return .expired
    IO.sleep 5
    awaitWithdrawHold startTask deadline

/-- Interpret one spawned start's value for the relation. -/
private def heldStartResult
    (value : Option (Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Service.Responder)) :
    Option (Except Nats.Transport.LeanIn.ConnectionError Unit) :=
  match value with
  | some result =>
    match result with
    | .ok _ => some (.ok ())
    | .error error => some (.error error)
  | none => none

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
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (lane : WorkerLane)
    (connection : Nats.Transport.LeanIn.Connection) (subjects : List String) (cid : Nat) :
    IO (Option (Except Nats.Transport.LeanIn.ConnectionError Unit) × Bool) := do
  setWithdrawSeam withdrawSeamMode "hold"
  setWithdrawSeam withdrawSeamEntered ""
  setWithdrawSeam withdrawSeamReleased ""
  let now ← IO.monoMsNow
  let startTask ← laneSpawnOp lane s!"C6 setup {cid}"
    (withService connection fun handle =>
      Nats.Transport.LeanIn.Service.start handle emptyService subjects)
  match ← awaitWithdrawHold startTask (now + withdrawGateBound) with
  | .settled value =>
    releaseWithdrawSeam
    let start := heldStartResult (some value)
    noteStartReturned peer cid start
    clearWithdrawSeam
    pure (start, false)
  | .held =>
    let now ← IO.monoMsNow
    let _ ← awaitPeerEventsUntil peer (now + peerEventBound)
      (fun events => (matchingUnsubscribe events cid rollbackSubject).isSome)
    releaseWithdrawSeam
    let observed ← awaitTaskBefore peerEventBound startTask
    let start := heldStartResult observed
    noteStartReturned peer cid start
    clearWithdrawSeam
    pure (start, true)
  | .expired =>
    releaseWithdrawSeam
    let observed ← awaitTaskBefore peerEventBound startTask
    let start := heldStartResult observed
    noteStartReturned peer cid start
    clearWithdrawSeam
    pure (start, false)

/-- What the refusal scenario observed. -/
private structure RefusalObservation where
  /-- The wildcard start's settlement. -/
  wildcardStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The malformed-subject start's settlement. -/
  malformedStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The exact-subject control start's settlement. -/
  controlStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The peer's ordered events. -/
  events : List String

/-- The C5 scenario: refuse wildcard and malformed keys before their `SUB`,
then run the exact-subject control on the same peer. -/
private def refusalBody (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) :
    IO RefusalObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  withWorkerLanes "C5" 1 fun lanes => match lanes with
    | [lane] => do
      let startFor (subject : String) : IO (Option (Except Nats.Transport.LeanIn.ConnectionError Unit)) := do
        let client ← laneStart lane s!"the {subject}" config
        let startTask ← laneSpawnOp lane s!"the {subject}"
          (withService client fun handle =>
            Nats.Transport.LeanIn.Service.start handle emptyService [subject])
        let result ← awaitTaskBefore (offsetMs peerStartBound) startTask
        match ← laneOpResult lane s!"the {subject}" (Nats.Transport.LeanIn.Connection.close client) with
        | .error error =>
          throw (IO.userError s!"the {subject} client did not close: {error.message}")
        | .ok () => pure ()
        pure (heldStartResult result)
      let wildcardStart ← startFor wildcardSubject
      let malformedStart ← startFor malformedSubject
      let controlStart ← startFor exactControlSubject
      let now ← IO.monoMsNow
      let events ← awaitPeerEventsUntil peer (now + peerEventBound)
        (fun events => hasSubscriptionOn events 2 exactControlSubject)
      pure { wildcardStart, malformedStart, controlStart, events }
    | _ => throw (IO.userError "C5: expected one worker lane")

/-- Whether a public start refused this exact invalid subject before subscribing. -/
private def refusedSubject
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Unit))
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
  let controlSubscribed := hasSubscriptionOn observation.events 2 exactControlSubject
  let controlOk := match observation.controlStart with
    | some (.ok ()) => true
    | _ => false
  let renderStartOption :
      Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  [ { name := "wildcard-refused",
      holds := wildcardRefused && !wildcardSubscribed && connectionCount == 3,
      detail := s!"{renderStartOption observation.wildcardStart}; peer connections = \
{connectionCount}; a SUB for {repr wildcardSubject} = {wildcardSubscribed}" },
    { name := "malformed-refused",
      holds := malformedRefused && !malformedSubscribed && connectionCount == 3,
      detail := s!"{renderStartOption observation.malformedStart}; peer connections = \
{connectionCount}; a SUB for {repr malformedSubject} = {malformedSubscribed}" },
    { name := "refusal-control-subscribed",
      holds := controlOk && controlSubscribed && connectionCount == 3,
      detail := s!"{renderStartOption observation.controlStart}; the peer parsed \
the exact control SUB on connection 2 = {controlSubscribed}; peer connections = \
{connectionCount}" } ]

/-- Run the C5 scenario against one controlled peer. -/
private def runRefusal : IO (List Relation) := do
  withPeerHost "SERVICE" fun _ _ peer => do
    let observation ← refusalBody peer
    pure (refusalRelations observation)

/-- What the rollback scenario observed. -/
private structure RollbackObservation where
  /-- The control start whose flush is acknowledged. -/
  controlStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The setup rollback start: a valid key followed by a wildcard. -/
  setupStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- Whether the setup start's withdrawal hold was observed. -/
  setupHeld : Bool
  /-- The withheld-flush rollback start. -/
  flushStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- Whether the flush start's withdrawal hold was observed. -/
  flushHeld : Bool
  /-- A fatal flush whose cleanup error should supersede the protocol error. -/
  precedenceStart : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The peer's ordered events. -/
  events : List String

/-- The C6 scenario exercises a successful control, setup refusal and rollback,
a withheld flush and matching withdrawal, then a fatal flush whose closed-client
cleanup error must take precedence over the initiating protocol error. -/
private def rollbackBody (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) :
    IO RollbackObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  withWorkerLanes "C6" 1 fun lanes => match lanes with
    | [lane] => do
      -- Control: the peer answers the setup flush, so the start succeeds.
      peer.setWithhold false
      let controlClient ← laneStart lane "control" config
      let controlTask ← laneSpawnOp lane "control"
        (withService controlClient fun handle =>
          Nats.Transport.LeanIn.Service.start handle emptyService [rollbackSubject])
      let controlResult ← awaitTaskBefore (offsetMs peerStartBound) controlTask
      noteStartReturned peer 0 controlResult
      let controlStart := controlResult.map unitStart
      match ← laneOpResult lane "control" (Nats.Transport.LeanIn.Connection.close controlClient) with
      | .error error =>
        throw (IO.userError s!"the control client did not close: {error.message}")
      | .ok () => pure ()
      -- Setup rollback: the exact key is subscribed, then the wildcard is refused.
      let setupClient ← laneStart lane "setup" config
      let (setupStart, setupHeld) ← heldRollbackStart peer lane setupClient
        [rollbackSubject, wildcardSubject] 1
      match ← laneOpResult lane "setup" (Nats.Transport.LeanIn.Connection.close setupClient) with
      | .error error =>
        throw (IO.userError s!"the setup client did not close: {error.message}")
      | .ok () => pure ()
      -- Withheld flush: the start times out and withdraws its exact subscription.
      peer.setWithhold true
      let flushClient ← laneStart lane "flush" config
      let (flushStart, flushHeld) ← heldRollbackStart peer lane flushClient
        [rollbackSubject] 2
      match ← laneOpResult lane "flush" (Nats.Transport.LeanIn.Connection.close flushClient) with
      | .error error =>
        throw (IO.userError s!"the flush client did not close: {error.message}")
      | .ok () => pure ()
      -- Fatal flush: once the server ends the session, cleanup's closed-phase
      -- refusal takes precedence over the fatal protocol error.
      peer.setWithhold false
      peer.setFatalFlush true
      let precedenceClient ← laneStart lane "precedence" config
      let precedenceTask ← laneSpawnOp lane "precedence"
        (withService precedenceClient fun handle =>
          Nats.Transport.LeanIn.Service.start handle emptyService [rollbackSubject])
      let precedenceResult ← awaitTaskBefore (offsetMs peerStartBound) precedenceTask
      noteStartReturned peer 3 precedenceResult
      let precedenceStart := precedenceResult.map unitStart
      let now ← IO.monoMsNow
      let events ← awaitPeerEventsUntil peer (now + peerEventBound * 2) (fun events =>
        (matchingUnsubscribe events 1 rollbackSubject).isSome &&
          (matchingUnsubscribe events 2 rollbackSubject).isSome &&
          hasSubscriptionOn events 3 rollbackSubject && events.contains "FATAL|3")
      pure { controlStart, setupStart, setupHeld, flushStart, flushHeld, precedenceStart, events }
    | _ => throw (IO.userError "C6: expected one worker lane")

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
  let connectionCount := (observation.events.filter
    (fun event => event.startsWith "CONNECT|")).length
  let controlSubscribed := hasSubscriptionOn observation.events 0 rollbackSubject
  let controlBeforeReturn := subscribedBeforeStartReturn observation.events 0 rollbackSubject
  let setupOrdered := rollbackBeforeStartReturn observation.events 1 rollbackSubject
  let flushOrdered := rollbackBeforeStartReturn observation.events 2 rollbackSubject
  let precedenceSubscribed := hasSubscriptionOn observation.events 3 rollbackSubject
  let fatalSent := observation.events.contains "FATAL|3"
  let precedenceUnsubscribed := observation.events.any
    (fun event => event.startsWith "UNSUB|3|")
  let renderStartOption :
      Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  [ { name := "rollback-control-subscribed",
      holds := controlOk && controlSubscribed && controlBeforeReturn && connectionCount == 4,
      detail := s!"{renderStartOption observation.controlStart}; the peer parsed \
the control SUB on connection 0 = {controlSubscribed}; the control SUB precedes its \
START_RETURNED marker = {controlBeforeReturn}; peer connections = {connectionCount}" },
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
  withPeerHost "SERVICE" fun _ _ peer => do
    let observation ← rollbackBody peer
    pure (rollbackRelations observation)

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
private def wildcardSubscriptionRows (events : List String) (pattern : String) :
    List (Nat × String) :=
  events.filterMap fun event =>
    match event.splitOn "|" with
    | ["SUB", cidText, subject, sid] =>
      match cidText.toNat? with
      | some cid => if subject == pattern then some (cid, sid) else none
      | none => none
    | _ => none

private def wildcardSubscriptionRow (events : List String) (pattern : String) :
    Option (Nat × String) :=
  (wildcardSubscriptionRows events pattern).head?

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
  start : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The positive-control delivery, when it was made. -/
  control : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The target delivery, when it was made. -/
  target : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The retained responder's public drain; `none` is the expired bound. -/
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The same still-open client's own flush after the drain; `none` is the
  expired bound. -/
  flush : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The peer's ordered events, read after the drain and that flush settled. -/
  events : List String

/-- Render one settlement of the public drain or flush routes for a detail line. -/
private def renderSettlement (label : String) :
    Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String
  | none => s!"the {label} did not settle within the observation bound"
  | some (.ok ()) => s!"the {label} settled"
  | some (.error error) => s!"the {label} failed: {error.message}"

/-- Render the retained responder's public drain for a detail line. -/
private def renderWildcardDrain :
    Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String :=
  renderSettlement "public responder drain"

/-- Render the scenario client's public flush for a detail line. -/
private def renderScenarioFlush :
    Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String :=
  renderSettlement "public client flush"

/-- Close the scenario's client, reporting a close failure as a setup failure. -/
private def closeScenarioClient (client : ClientSession) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.close client) with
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
private def wildcardBody (host : WorkerLane)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (hooks : Runtime.Hooks) : IO WildcardObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  withWorkerLanes "C7" 1 fun lanes => match lanes with
    | [clientLane] => do
      let client ← laneStart clientLane "wildcard" config
      let startTask ← laneSpawnOp clientLane "wildcard"
        (withService client fun handle =>
          Nats.Transport.LeanIn.Service.startWildcard handle wildcardService
            [wildcardPatternA, wildcardPatternB])
      let startOutcome ← awaitTaskBefore (offsetMs wildcardStartBound) startTask
      match startOutcome with
      | none => do
        let events ← peer.events
        match ← laneOpResult clientLane "wildcard" (Nats.Transport.LeanIn.Connection.close client) with
        | .error error => throw (IO.userError s!"the scenario client did not close: {error.message}")
        | .ok () => pure ()
        pure { start := none, control := none, target := none, drain := none, flush := none,
               events }
      | some (.error error) => do
        let events ← peer.events
        match ← laneOpResult clientLane "wildcard" (Nats.Transport.LeanIn.Connection.close client) with
        | .error err => throw (IO.userError s!"the scenario client did not close: {err.message}")
        | .ok () => pure ()
        pure { start := some (.error error), control := none, target := none, drain := none,
               flush := none, events }
      | some (.ok responder) => do
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + wildcardEventBound)
          (fun events => (wildcardSubscriptionRow events wildcardPatternA).isSome &&
            (wildcardSubscriptionRow events wildcardPatternB).isSome)
        let control ← peerRun host "C7" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
            wildcardPatternB wildcardControlSubject wildcardReplyB wildcardControlPayload
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + wildcardEventBound)
          (fun events => publicationCarriesBody events wildcardReplyB wildcardNonmatchingResponse)
        let target ← peerRun host "C7" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
            wildcardPatternA wildcardTargetSubject wildcardReplyA wildcardTargetPayload
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + wildcardEventBound)
          (fun events => publicationCarriesBody events wildcardReplyA wildcardMatchedResponse)
        let drainTask ← laneSpawnOp clientLane "wildcard"
          (Nats.Transport.LeanIn.Service.Responder.drain responder)
        let drain ← awaitTaskBefore (offsetMs wildcardDrainBound) drainTask
        let flushTask ← laneSpawnOp clientLane "wildcard"
          (Nats.Transport.LeanIn.Connection.flush client)
        let flush ← awaitTaskBefore (offsetMs wildcardFlushBound) flushTask
        let events ← peer.events
        match ← laneOpResult clientLane "wildcard" (Nats.Transport.LeanIn.Connection.close client) with
        | .error error => throw (IO.userError s!"the scenario client did not close: {error.message}")
        | .ok () => pure ()
        pure { start := some (.ok ()), control, target, drain, flush, events }
    | _ => throw (IO.userError "C7: expected one worker lane")

/-- The C7 relations: the route starts, each pattern is bound to its own parsed
`SUB`, the target `MSG` is bound to the `a.*` row and its reply, the retained
responder's drain and the same client's flush both settle, the target's answer
is the `a.*` handler's bytes on that reply with no `b.*` bytes there after both
settled, and the same detector finds the `b.*` bytes on the control's reply. -/
private def wildcardRelations (observation : WildcardObservation) : List Relation :=
  let subA := wildcardSubscriptionRow observation.events wildcardPatternA
  let subB := wildcardSubscriptionRow observation.events wildcardPatternB
  let acceptedConnections := (observation.events.filter
    (fun event => event.startsWith "CONNECT|")).length
  let patternSubs := (wildcardSubscriptionRows observation.events wildcardPatternA) ++
    (wildcardSubscriptionRows observation.events wildcardPatternB)
  let subscriptionsBound := match subA, subB with
    | some (cidA, sidA), some (cidB, sidB) =>
      cidA == cidB && sidA != sidB && acceptedConnections == 1 &&
        !patternSubs.isEmpty && patternSubs.all (fun row => row.1 == cidA)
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
      Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  [ { name := "wildcard-start", holds := startOk,
      detail := renderStartOption observation.start },
    { name := "wildcard-subscriptions",
      holds := subscriptionsBound,
      detail := s!"the parsed SUB rows bind {repr wildcardPatternA} and \
{repr wildcardPatternB} to {repr subA} and {repr subB} (own sid, same responder \
connection); accepted client connections = {acceptedConnections}; all pattern SUBs on \
that single connection = {patternSubs.all (fun row => match subA with | some (cid, _) => row.1 == cid | none => false)}" },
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
  withPeerHost "SERVICE" fun hooks host peer => do
    let observation ← wildcardBody host peer hooks
    pure (wildcardRelations observation)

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
  start : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The `a.*` delivery of the one logical target arrival, when it was made. -/
  shallow : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The `a.>` delivery of the same logical target arrival, when it was made. -/
  deep : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The nonmatching `b.*` control delivery, when it was made. -/
  control : Option NatsTransportLeanInTest.ServicePeers.Delivery
  /-- The retained responder's public drain; `none` is the expired bound. -/
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The same still-open client's own flush after the drain; `none` is the
  expired bound. -/
  flush : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The peer's ordered events, read after the drain and that flush settled. -/
  events : List String

/-- The overlap scenario on the executor: start the public wildcard route, wait
for the peer to parse all three pattern `SUB`s, deliver the same logical target
arrival on both matching registrations, deliver the nonmatching control, drain
the retained responder, flush the same still-open client, and read the peer's
log once after both settled. The bounded waits are watchdogs; the drain and the
flush's own `PONG`, not elapsed time, are what establish that the counted
publications are the responder's complete answer as the peer logged it. -/
private def overlapBody (host : WorkerLane)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (hooks : Runtime.Hooks) : IO OverlapObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  withWorkerLanes "C8" 1 fun lanes => match lanes with
    | [clientLane] => do
      let client ← laneStart clientLane "overlap" config
      let startTask ← laneSpawnOp clientLane "overlap"
        (withService client fun handle =>
          Nats.Transport.LeanIn.Service.startWildcard handle overlapService
            [overlapPatternA, overlapPatternDeep, overlapPatternB])
      let startOutcome ← awaitTaskBefore (offsetMs overlapStartBound) startTask
      match startOutcome with
      | none => do
        let events ← peer.events
        match ← laneOpResult clientLane "overlap" (Nats.Transport.LeanIn.Connection.close client) with
        | .error error => throw (IO.userError s!"the overlap client did not close: {error.message}")
        | .ok () => pure ()
        pure { start := none, shallow := none, deep := none, control := none, drain := none,
               flush := none, events }
      | some (.error error) => do
        let events ← peer.events
        match ← laneOpResult clientLane "overlap" (Nats.Transport.LeanIn.Connection.close client) with
        | .error err => throw (IO.userError s!"the overlap client did not close: {err.message}")
        | .ok () => pure ()
        pure { start := some (.error error), shallow := none, deep := none, control := none,
               drain := none, flush := none, events }
      | some (.ok responder) => do
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + overlapEventBound)
          (fun events => (wildcardSubscriptionRow events overlapPatternA).isSome &&
            (wildcardSubscriptionRow events overlapPatternDeep).isSome &&
              (wildcardSubscriptionRow events overlapPatternB).isSome)
        let shallow ← peerRun host "C8" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
            overlapPatternA overlapTargetSubject overlapReply overlapTargetPayload
        let deep ← peerRun host "C8" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
            overlapPatternDeep overlapTargetSubject overlapReply overlapTargetPayload
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + overlapEventBound)
          (fun events =>
            publicationCountWithBody events overlapReply overlapResponseA ≥ 1 &&
              publicationCountWithBody events overlapReply overlapResponseDeep ≥ 1)
        let control ← peerRun host "C8" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliverMatching peer hooks
            overlapPatternB overlapControlSubject overlapControlReply overlapControlPayload
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + overlapEventBound)
          (fun events => publicationCountWithBody events overlapControlReply overlapResponseB ≥ 1)
        let drainTask ← laneSpawnOp clientLane "overlap"
          (Nats.Transport.LeanIn.Service.Responder.drain responder)
        let drain ← awaitTaskBefore (offsetMs overlapDrainBound) drainTask
        let flushTask ← laneSpawnOp clientLane "overlap"
          (Nats.Transport.LeanIn.Connection.flush client)
        let flush ← awaitTaskBefore (offsetMs overlapFlushBound) flushTask
        let events ← peer.events
        match ← laneOpResult clientLane "overlap" (Nats.Transport.LeanIn.Connection.close client) with
        | .error error => throw (IO.userError s!"the overlap client did not close: {error.message}")
        | .ok () => pure ()
        pure { start := some (.ok ()), shallow, deep, control, drain, flush, events }
    | _ => throw (IO.userError "C8: expected one worker lane")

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
  let acceptedConnections := (observation.events.filter
    (fun event => event.startsWith "CONNECT|")).length
  let patternSubs :=
    (wildcardSubscriptionRows observation.events overlapPatternA) ++
      (wildcardSubscriptionRows observation.events overlapPatternDeep) ++
        (wildcardSubscriptionRows observation.events overlapPatternB)
  let subscriptionsBound := match subA, subDeep, subB with
    | some (cidA, sidA), some (cidDeep, sidDeep), some (cidB, sidB) =>
      cidA == cidDeep && cidA == cidB &&
        sidA != sidDeep && sidA != sidB && sidDeep != sidB &&
        acceptedConnections == 1 && !patternSubs.isEmpty &&
        patternSubs.all (fun row => row.1 == cidA)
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
      Option (Except Nats.Transport.LeanIn.ConnectionError Unit) → String
    | none => "the start did not settle within the observation bound"
    | some result => renderStart result
  let targetsBound := shallowBound && deepBound && sameArrival
  [ { name := "overlap-start", holds := startOk,
      detail := renderStartOption observation.start },
    { name := "overlap-subscriptions",
      holds := subscriptionsBound,
      detail := s!"the parsed SUB rows bind {repr overlapPatternA}, \
{repr overlapPatternDeep} and {repr overlapPatternB} to {repr subA}, {repr subDeep} and \
{repr subB} (own sid, same responder connection); accepted client connections = \
{acceptedConnections}; all pattern SUBs on that single connection = \
{patternSubs.all (fun row => match subA with | some (cid, _) => row.1 == cid | none => false)}" },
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
  withPeerHost "SERVICE" fun hooks host peer => do
    let observation ← overlapBody host peer hooks
    pure (overlapRelations observation)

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
private def spawnClient {α : Type} (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError α)) :=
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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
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
  drainResult : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The public flush after drain. -/
  flush : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The public close after flush. -/
  close : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- The handler-and-publication drain scenario on the executor. The request and
the drain are public actions against the loopback broker; the publication
callback is held by the service's own test seam, not by network backpressure. -/
private def drainGateBody
    (controls : NatsTransportLeanInTest.ServicePeers.DrainControls)
    (gateHolder : IO.Ref (Option NatsTransport.Gate)) (port : UInt16) :
    IO DrainGateObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain" }
  withWorkerLanes "C7" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "drain responder" config
      let caller ← laneStart callerLane "drain caller" config
      let gate ← NatsTransport.arm
      gateHolder.set (some gate)
      let startResult ← laneOpResult responderLane "drain responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.startMachine handle controls
            [NatsTransportLeanInTest.ServicePeers.drainBundle]
            [NatsTransportLeanInTest.ServicePeers.drainSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult callerLane "drain caller" (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "drain responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, requestIssued := false, entered := false,
                 pendingWhileHandler := false, publicationHeld := false,
                 pendingWhilePublication := false, requestAnswered := false,
                 drainResult := none, flush := none, close := none }
      | .ok running => do
        let requestTask ← laneSpawnRequest callerLane "drain caller" caller
          NatsTransportLeanInTest.ServicePeers.drainSubject
          NatsTransportLeanInTest.ServicePeers.drainPayload
          concurrencySlowRequestTimeoutMs
        let entered ← match ← awaitTaskBefore (offsetMs drainHandlerBound)
            controls.entered with
          | some () => pure true
          | none => pure false
        let drainTask ← laneSpawnOp responderLane "drain responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        IO.sleep 50
        let pendingWhileHandler ← do
          let value ← LeanIn.Task.Join.value? drainTask.cell
          pure value.isNone
        LeanIn.Task.Join.resolve controls.gate.cell
          (Runtime.sharedPush responderLane.executor) ()
        let publicationHeld ← semaphoreEnteredBefore gate.publicationEntered
          ((← IO.monoMsNow) + offsetMs drainHandlerBound)
        unless publicationHeld do
          throw (IO.userError "the publication gate did not report entry")
        let pendingWhilePublication ← do
          let value ← LeanIn.Task.Join.value? drainTask.cell
          pure value.isNone
        LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
          (Runtime.sharedPush responderLane.executor)
        let requestResult ← awaitTaskBefore (offsetMs drainAbruptBound) requestTask
        let drainResult ← awaitTaskBefore (offsetMs drainAbruptBound) drainTask
        let requestAnswered := match requestResult with
          | some (.ok (.ok message)) =>
            message.payload.toByteArray ==
              NatsTransportLeanInTest.ServicePeers.drainPayload ++
                NatsTransportLeanInTest.ServicePeers.drainAnswerSuffix
          | _ => false
        let flushTask ← laneSpawnOp responderLane "drain responder"
          (Nats.Transport.LeanIn.Connection.flush responder)
        let flush ← awaitTaskBefore (offsetMs drainIoBound) flushTask
        let _ ← laneOpResult callerLane "drain caller" (Nats.Transport.LeanIn.Connection.close caller)
        let closeTask ← laneSpawnOp responderLane "drain responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        let close ← awaitTaskBefore (offsetMs drainIoBound) closeTask
        return { start := .ok (), requestIssued := true, entered, pendingWhileHandler,
                 publicationHeld, pendingWhilePublication, requestAnswered, drainResult,
                 flush, close }
    | _ => throw (IO.userError "C7: expected two worker lanes")

/-- The handler-and-publication relations. -/
private def drainGateRelations (observation : DrainGateObservation) (rows : List TraceRow) :
    List Relation :=
  let drainOk := match observation.drainResult with
    | some (.ok ()) => true
    | _ => false
  let flushOk := match observation.flush with
    | some (.ok ()) => true
    | _ => false
  let closeOk := match observation.close with
    | some (.ok ()) => true
    | _ => false
  let publications := publicationsOf rows
  let requestRow := requestRowOn rows NatsTransportLeanInTest.ServicePeers.drainSubject
  let responseBound := match requestRow with
    | some request =>
      (publications.any (fun publication =>
        publication.reply.isNone && publication.cid != request.cid &&
          some publication.subject == request.reply)) &&
      (rows.filterMap TraceRow.subscription).any (fun row =>
        row.subject == NatsTransportLeanInTest.ServicePeers.drainSubject &&
          row.cid != request.cid) &&
      (connectRows rows).length == 2
    | none => false
  [ { name := "drain-start",
      holds := observation.start.isOk && observation.requestIssued && responseBound,
      detail := s!"{renderStart observation.start}; the public request was issued = \
{observation.requestIssued}; accepted client connections = {(connectRows rows).length}; the \
responder subscription and answer are on the responder connection distinct from the caller's \
request connection = {responseBound}" },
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
  withBroker fun broker => do
    let observation ← withSetupTag "the drain gate scenario did not complete"
      (drainGateBody controls gateHolder broker.port)
    let rows ← pollTrace broker NatsTransportLeanInTest.ServicePeers.drainSubject 3000
    let cleanupExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    clearGate cleanupExecutor gateHolder
    pure (drainGateRelations observation rows)

/-- What the admitted-to-shell handoff scenario observed. -/
private structure DrainHandoffObservation where
  /-- The public machine service's start result. -/
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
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
  drainResult : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- The admitted-to-shell handoff scenario on the executor. The service starts
with the handoff seam set to `hold`, so the serving loop holds the entry the
core session scheduled before the shell accepts it. The driver calls the public
drain in that window, releases the gate, and observes the answer and the drain's
return. The machine's own gate is resolved before the request, so the handler
and its publication proceed normally once the handoff opens. -/
private def drainHandoffBody
    (controls : NatsTransportLeanInTest.ServicePeers.DrainControls) (port : UInt16) :
    IO DrainHandoffObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain-handoff" }
  withWorkerLanes "C7 handoff" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "handoff responder" config
      let caller ← laneStart callerLane "handoff caller" config
      Std.Async.System.setEnvVar handoffSeamMode "hold"
      Std.Async.System.setEnvVar handoffSeamGate ""
      let startResult ← laneOpResult responderLane "handoff responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.startMachine handle controls
            [NatsTransportLeanInTest.ServicePeers.drainBundle]
            [NatsTransportLeanInTest.ServicePeers.drainSubject])
      match startResult with
      | .error error => do
        clearHandoffSeam
        let _ ← laneOpResult callerLane "handoff caller" (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "handoff responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, requestIssued := false, gateEntered := false,
                 pendingWhileHandoff := false, requestAnswered := false, drainResult := none }
      | .ok running => do
        LeanIn.Task.Join.resolve controls.gate.cell
          (Runtime.sharedPush responderLane.executor) ()
        let requestTask ← laneSpawnRequest callerLane "handoff caller" caller
          NatsTransportLeanInTest.ServicePeers.drainSubject
          NatsTransportLeanInTest.ServicePeers.drainPayload
          concurrencySlowRequestTimeoutMs
        let gateEntered ← awaitEnvBefore handoffSeamGate "entered"
          ((← IO.monoMsNow) + drainEventBound * 2)
        let drainTask ← laneSpawnOp responderLane "handoff responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        sleepMs (drainPendingProbe.toInt.toNat)
        let pendingWhileHandoff ← do
          let value ← LeanIn.Task.Join.value? drainTask.cell
          pure value.isNone
        Std.Async.System.setEnvVar handoffSeamGate "released"
        let requestResult ← awaitTaskBefore (offsetMs drainAbruptBound) requestTask
        let drainResult ← awaitTaskBefore (offsetMs drainAbruptBound) drainTask
        let requestAnswered := match requestResult with
          | some (.ok (.ok message)) =>
            message.payload.toByteArray ==
              NatsTransportLeanInTest.ServicePeers.drainPayload ++
                NatsTransportLeanInTest.ServicePeers.drainAnswerSuffix
          | _ => false
        clearHandoffSeam
        let _ ← laneOpResult callerLane "handoff caller" (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "handoff responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .ok (), requestIssued := true, gateEntered, pendingWhileHandoff,
                 requestAnswered, drainResult }
    | _ => throw (IO.userError "C7 handoff: expected two worker lanes")

/-- The admitted-to-shell handoff relations: the drain was pending while the
scheduled entry waited for the shell, and after the gate released the request
was answered and the drain returned. -/
private def drainHandoffRelations (observation : DrainHandoffObservation)
    (rows : List TraceRow) : List Relation :=
  let drainOk := match observation.drainResult with
    | some (.ok ()) => true
    | _ => false
  let publications := publicationsOf rows
  let requestRow := requestRowOn rows NatsTransportLeanInTest.ServicePeers.drainSubject
  let responseBound := match requestRow with
    | some request =>
      (publications.any (fun publication =>
        publication.reply.isNone && publication.cid != request.cid &&
          some publication.subject == request.reply)) &&
      (rows.filterMap TraceRow.subscription).any (fun row =>
        row.subject == NatsTransportLeanInTest.ServicePeers.drainSubject &&
          row.cid != request.cid) &&
      (connectRows rows).length == 2
    | none => false
  [ { name := "handoff-start",
      holds := observation.start.isOk && observation.requestIssued && responseBound,
      detail := s!"{renderStart observation.start}; the public request was issued = \
{observation.requestIssued}; accepted client connections = {(connectRows rows).length}; the \
responder subscription and answer are on the responder connection distinct from the caller's \
request connection = {responseBound}" },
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
  try
    withBroker fun broker => do
      let observation ← withSetupTag "the drain handoff scenario did not complete"
        (drainHandoffBody controls broker.port)
      let rows ← pollTrace broker NatsTransportLeanInTest.ServicePeers.drainSubject 3000
      pure (drainHandoffRelations observation rows)
  finally
    clearHandoffSeam

/-- What the late-request drain scenario observed. -/
private structure DrainLateObservation where
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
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
  drainResult : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- The late-request scenario on the executor. -/
private def drainLateBody (host : WorkerLane)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (hooks : Runtime.Hooks)
    (controls : NatsTransportLeanInTest.ServicePeers.DrainControls) (port : UInt16) :
    IO DrainLateObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain-late" }
  withWorkerLanes "C8" 1 fun lanes => match lanes with
    | [lane] => do
      let responder ← laneStart lane "late-request responder" config
      let startResult ← laneOpResult lane "late-request responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.startMachine handle controls
            [NatsTransportLeanInTest.ServicePeers.drainBundle]
            [NatsTransportLeanInTest.ServicePeers.drainSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult lane "late-request responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, firstDelivered := false, entered := false,
                 pendingBeforeLate := false, lateDelivered := false,
                 entriesAfterLate := 0, lateAnswered := false,
                 controlAnswered := false, drainResult := none }
      | .ok running => do
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound)
          (fun events => hasSubscription events
            NatsTransportLeanInTest.ServicePeers.drainSubject)
        let firstDelivered ← peerRun host "C8" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
            NatsTransportLeanInTest.ServicePeers.drainSubject
            NatsTransportLeanInTest.ServicePeers.drainReply
            NatsTransportLeanInTest.ServicePeers.drainPayload
        let entered ← match ← awaitTaskBefore (offsetMs drainHandlerBound)
            controls.entered with
          | some () => pure true
          | none => pure false
        let drainTask ← laneSpawnOp lane "late-request responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        IO.sleep 50
        let pendingBeforeLate ← do
          let value ← LeanIn.Task.Join.value? drainTask.cell
          pure value.isNone
        let lateDelivered ← peerRun host "C8" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
            NatsTransportLeanInTest.ServicePeers.drainSubject drainLateReply drainLatePayload
        sleepMs (drainPendingProbe.toInt.toNat)
        let entriesAfterLate ← controls.entries.get
        LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush lane.executor) ()
        let drainResult ← awaitTaskBefore (offsetMs drainAbruptBound) drainTask
        let events ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound * 2)
          (fun events => hasPublicationOnReply events
              NatsTransportLeanInTest.ServicePeers.drainReply &&
            hasPublicationOnReply events drainLateReply)
        let lateAnswered := hasPublicationOnReply events drainLateReply
        let controlAnswered := hasPublicationOnReply events
          NatsTransportLeanInTest.ServicePeers.drainReply
        let _ ← laneOpResult lane "late-request responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .ok (), firstDelivered, entered, pendingBeforeLate,
                 lateDelivered, entriesAfterLate, lateAnswered, controlAnswered, drainResult }
    | _ => throw (IO.userError "C8: expected one worker lane")

/-- The late-request relations: the drain was pending, the late request did not
enter the handler or publish, and the same-run publication detector fired for
the accepted request. -/
private def drainLateRelations (observation : DrainLateObservation) (events : List String) :
    List Relation :=
  let connectionBound := match peerConnectCids events with
    | [cid] =>
      hasSubscriptionOn events cid NatsTransportLeanInTest.ServicePeers.drainSubject &&
        peerPublicationCidsOnSubject events NatsTransportLeanInTest.ServicePeers.drainReply ==
          [cid]
    | _ => false
  [ { name := "late-start",
      holds := observation.start.isOk && observation.firstDelivered && connectionBound,
      detail := s!"{renderStart observation.start}; the accepted request was delivered = \
{observation.firstDelivered}; accepted client connections = {peerConnectCids events}; the \
responder subscription and control publication are on that single client connection = \
{connectionBound}" },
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
  let gate ← newTask Unit
  let entered ← newTask Unit
  let entries ← IO.mkRef 0
  let controls : NatsTransportLeanInTest.ServicePeers.DrainControls :=
    { gate := gate, entered := entered, entries := entries }
  withPeerHost "SERVICE" fun hooks host peer => do
    let observation ← drainLateBody host peer hooks controls peer.port
    let events ← peer.events
    pure (drainLateRelations observation events)

/-- What the abrupt-close cancellation scenario observed. -/
private structure DrainCancelObservation where
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  controlDelivered : Bool
  controlPublished : Bool
  slowDelivered : Bool
  entered : Bool
  /-- The public close while the slow handler is still held. -/
  closeResult : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The drain after the close. -/
  drainResult : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- Whether the drain was still pending when the driver's bound expired. -/
  drainPending : Bool
  /-- The cancelled request's reply received no publication. -/
  slowPublished : Bool

/-- The abrupt-close scenario on the executor. -/
private def drainCancelBody (host : WorkerLane)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (hooks : Runtime.Hooks)
    (controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls) (port : UInt16) :
    IO DrainCancelObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "drain-cancel" }
  withWorkerLanes "C10" 1 fun lanes => match lanes with
    | [lane] => do
      let responder ← laneStart lane "cancellation responder" config
      let startResult ← laneOpResult lane "cancellation responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.startMachine handle controls
            [NatsTransportLeanInTest.ServicePeers.fastBundle,
             NatsTransportLeanInTest.ServicePeers.slowBundle]
            [NatsTransportLeanInTest.ServicePeers.fastSubject,
             NatsTransportLeanInTest.ServicePeers.slowSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult lane "cancellation responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, controlDelivered := false, controlPublished := false,
                 slowDelivered := false, entered := false, closeResult := none,
                 drainResult := none, drainPending := false, slowPublished := false }
      | .ok running => do
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound)
          (fun events =>
            hasSubscription events NatsTransportLeanInTest.ServicePeers.fastSubject &&
            hasSubscription events NatsTransportLeanInTest.ServicePeers.slowSubject)
        let controlDelivered ← peerRun host "C10" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
            NatsTransportLeanInTest.ServicePeers.fastSubject drainControlReply
            NatsTransportLeanInTest.ServicePeers.fastRequestPayload
        let controlEvents ← awaitPeerEventsUntil peer
          ((← IO.monoMsNow) + drainEventBound)
          (fun events => hasPublicationOnReply events drainControlReply)
        let controlPublished := hasPublicationOnReply controlEvents drainControlReply
        let slowDelivered ← peerRun host "C10" fun _ =>
          NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
            NatsTransportLeanInTest.ServicePeers.slowSubject drainSlowReply
            NatsTransportLeanInTest.ServicePeers.slowRequestPayload
        let entered ← match ← awaitTaskBefore (offsetMs drainHandlerBound)
            controls.entered with
          | some () => pure true
          | none => pure false
        let closeTask ← laneSpawnOp lane "cancellation responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        let closeResult ← awaitTaskBefore (offsetMs drainIoBound) closeTask
        let drainTask ← laneSpawnOp lane "cancellation responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        let drainResult ← awaitTaskBefore (offsetMs drainAbruptBound) drainTask
        let drainPending := drainResult.isNone
        -- Only release the held handler after the drain bound expires, so a drain
        -- that returned did so because cancellation settled the accepted unit.
        LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush lane.executor) ()
        -- Observe the cancelled request's own reply field for the whole post-release
        -- bound: the control publication is already logged, so waiting on it would
        -- sample the log before a late slow reply could arrive.
        let events ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound)
          (fun events => hasPublicationOnReply events drainSlowReply)
        let slowPublished := hasPublicationOnReply events drainSlowReply
        return { start := .ok (), controlDelivered, controlPublished,
                 slowDelivered, entered, closeResult, drainResult, drainPending, slowPublished }
    | _ => throw (IO.userError "C10: expected one worker lane")

/-- The abrupt-close relations: the control published, close returned while the
slow handler was held, the later drain returned with the handler still held,
and the cancelled request never published. -/
private def drainCancelRelations (observation : DrainCancelObservation)
    (events : List String) : List Relation :=
  let closeOk := match observation.closeResult with
    | some (.ok ()) => true
    | _ => false
  let drainOk := match observation.drainResult with
    | some (.ok ()) => true
    | _ => false
  let connectionBound := match peerConnectCids events with
    | [cid] =>
      hasSubscriptionOn events cid NatsTransportLeanInTest.ServicePeers.fastSubject &&
        hasSubscriptionOn events cid NatsTransportLeanInTest.ServicePeers.slowSubject &&
        peerPublicationCidsOnSubject events drainControlReply == [cid]
    | _ => false
  [ { name := "cancel-start",
      holds := observation.start.isOk && observation.controlDelivered &&
        observation.slowDelivered && connectionBound,
      detail := s!"{renderStart observation.start}; the control and slow requests were \
delivered = {observation.controlDelivered}/{observation.slowDelivered}; accepted client \
connections = {peerConnectCids events}; both subscriptions and the control publication are \
on that single client connection = {connectionBound}" },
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
  let gate ← newTask Unit
  let entered ← newTask Unit
  let controls : NatsTransportLeanInTest.ServicePeers.ConcurrencyControls :=
    { gate := gate, entered := entered }
  withPeerHost "SERVICE" fun hooks host peer => do
    let observation ← drainCancelBody host peer hooks controls peer.port
    let events ← peer.events
    pure (drainCancelRelations observation events)

/-! ## D5: same-worker progress during a held publication batch

The responder serves two exact subjects on one worker connection through one
`Service.start`. The first request's handler queues two side publications and
returns its answer; with the publication gate armed, the handler publication
batch computation on the connection's worker parks before the first queued
publication. While that gate is held, the driver issues a second request on the
caller to the same responder worker connection. The second handler signals a
test-owned entry and completion cell and returns an immediate distinct answer.
Before the second request the driver arms public `Responder.nextFault` with one
step on its own context, requiring that step to park on the open empty fault
queue and retaining its exact handle, then races the second handler's entry
cell against that same handle's completion: on a live worker connection the
entry cell wins while the armed read remains parked; a connection stopped on
the worker closes the fault queue and resolves the same handle `none` first,
which fails the relation deterministically. After handler completion and held
trace polling the driver samples the same handle's `Task.Join.value?` at the
release checkpoint immediately before releasing the publication gate,
requiring it still unresolved; it also samples that the second request remains
unanswered and that no responder publication appears while held, then releases
one permit per publication attempt and observes both answers in wire order on
the responder connection. This scenario claims the same worker's read and
handler-admission progress while the publication batch is held, not that the
second handler's return submission had already queued before release;
queued-return admission is pinned by the `return-queued` contract. -/

/-- The exact subject the held-batch handler serves. -/
private def drainBatchSubject : String := "transport.leanin.service.drain.batch"

/-- The second subject served on the same responder worker connection for the
held-batch case. -/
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

/-- The second handler on the same responder worker connection: signal entry
and completion cells, then return an immediate distinct answer. -/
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
responder worker connection. -/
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
responder's distinct connection. -/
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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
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
  firstResult : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The second request's settlement after the gate was released. -/
  secondResult : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The broker trace read after the release and both answers. -/
  rows : List TraceRow

/-- The held-batch scenario on the worker lanes: one responder worker connection
serves two subjects; the publication batch gate on that connection's worker is
held while the second request is admitted on the same worker connection,
signals entry/completion and returns its distinct answer; then the gate
releases one permit per publication attempt and both answers preserve the
queued-before-answer order. -/
private def drainBatchBody
    (gateHolder : IO.Ref (Option NatsTransport.Gate)) (broker : Broker) :
    IO DrainBatchObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000,
      inboxId := "drain-batch" }
  withWorkerLanes "D5" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "held-batch responder" config
      let caller ← laneStart callerLane "held-batch caller" config
      let gate ← NatsTransport.arm
      gateHolder.set (some gate)
      let secondEntered ← LeanIn.Task.Join.new (α := Unit)
      let secondCompleted ← LeanIn.Task.Join.new (α := Unit)
      let push := Runtime.sharedPush responderLane.executor
      let startResult ← laneOpResult responderLane "held-batch responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle
            (drainBatchService push secondEntered secondCompleted)
            [drainBatchSubject, drainBatchSecondSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult callerLane "held-batch caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "held-batch responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, gateEntered := false, raceWinner := "",
                 nextFaultPendingWhileHeld := false,
                 secondEnteredWhileHeld := false, secondCompletedWhileHeld := false,
                 secondPendingWhileHeld := false, heldRows := [], firstResult := none,
                 secondResult := none, rows := [] }
      | .ok running => do
        let firstTask ← laneSpawnRequest callerLane "held-batch caller" caller
          drainBatchSubject drainBatchPayload concurrencySlowRequestTimeoutMs
        let holdEntered ← semaphoreEnteredBefore gate.publicationEntered
          ((← IO.monoMsNow) + offsetMs drainHandlerBound)
        unless holdEntered do
          throw (IO.userError "the publication gate did not report entry")
        let raceWinner ← LeanIn.Task.Join.new (α := String)
        let (nextFaultTask, nextFaultParked) ← laneRun responderLane "held-batch responder"
          (fun _ => liftA (parkFaultRead running))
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
        laneRun responderLane "held-batch responder" fun _ => do
          let _ ← liftA (LeanIn.Task.Async.spawn enteredWatcher)
          let _ ← liftA (LeanIn.Task.Async.spawn nextFaultWatcher)
          pure ()
        let secondTask ← laneSpawnRequest callerLane "held-batch caller" caller
          drainBatchSecondSubject drainBatchSecondPayload concurrencySlowRequestTimeoutMs
        let raceWinnerValue ← awaitJoinValue raceWinner
        let secondEnteredWhileHeld := raceWinnerValue == "entered"
        let secondCompletedWhileHeld ← if secondEnteredWhileHeld then do
            let _ ← awaitJoinValue secondCompleted
            pure true
          else pure false
        let heldRows ← pollTraceUntil broker ((← IO.monoMsNow) + drainEventBound)
          (fun rows => (drainBatchHeldRequests rows).isSome)
        let nextFaultPendingWhileHeld ← do
          let value ← LeanIn.Task.Join.value? nextFaultTask.cell
          pure value.isNone
        let secondPendingWhileHeld ← do
          let value ← LeanIn.Task.Join.value? secondTask.cell
          pure value.isNone
        -- One permit per publication attempt: the two queued side publications and
        -- the first answer for the held batch, then the second answer.
        LeanIn.Task.Sync.Semaphore.release gate.publicationRelease push
        LeanIn.Task.Sync.Semaphore.release gate.publicationRelease push
        LeanIn.Task.Sync.Semaphore.release gate.publicationRelease push
        LeanIn.Task.Sync.Semaphore.release gate.publicationRelease push
        let firstResult ← awaitTaskBefore (offsetMs drainAbruptBound) firstTask
        let secondResult ← awaitTaskBefore (offsetMs drainAbruptBound) secondTask
        let rows ← match drainBatchHeldRequests heldRows with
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
        let _ ← laneOpResult callerLane "held-batch caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "held-batch responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .ok (), gateEntered := holdEntered, raceWinner := raceWinnerValue,
                 nextFaultPendingWhileHeld, secondEnteredWhileHeld, secondCompletedWhileHeld,
                 secondPendingWhileHeld, heldRows, firstResult, secondResult, rows }
    | _ => throw (IO.userError "D5: expected two worker lanes")

/-- The held-batch relations: same-worker read and handler-admission progress on
the responder connection while the publication batch is held, and
queued-before-answer followed by the second answer after release. -/
private def drainBatchConnectionBound (heldRows rows : List TraceRow) : Bool :=
  match drainBatchHeldRequests heldRows with
  | none => false
  | some (firstReq, secondReq) =>
    match firstReq.reply, secondReq.reply with
    | some reply1, some reply2 =>
      let publications := publicationsOf rows
      let answerRows1 := publications.filter (fun publication =>
        publication.subject == reply1)
      let answerRows2 := publications.filter (fun publication =>
        publication.subject == reply2)
      match answerRows1, answerRows2 with
      | [answer1], [answer2] =>
        let subscriptions := rows.filterMap TraceRow.subscription
        let subOn (subject : String) : Bool :=
          subscriptions.any (fun row =>
            row.subject == subject && row.cid == answer1.cid)
        (connectRows rows).length == 2 && answer2.cid == answer1.cid &&
          answer1.cid != firstReq.cid && subOn drainBatchSubject &&
          subOn drainBatchSecondSubject
      | _, _ => false
    | _, _ => false

private def drainBatchRelations (observation : DrainBatchObservation) :
    List Relation :=
  let heldAbsent := (drainBatchHeldRequests observation.heldRows).isSome
  let ordered := drainBatchOrdered observation.heldRows observation.rows
  let connectionBound := drainBatchConnectionBound observation.heldRows observation.rows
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
        heldAbsent && connectionBound,
      detail := s!"{renderStart observation.start}; the publication gate held = \
{observation.gateEntered}; liveness race winner = {repr observation.raceWinner} (expected \
\"entered\"), armed nextFault read unresolved at release checkpoint = \
{observation.nextFaultPendingWhileHeld}; while held \
the second handler entered = {observation.secondEnteredWhileHeld} and completed = \
{observation.secondCompletedWhileHeld}; the second request remained unanswered = \
{observation.secondPendingWhileHeld}; the held trace carried both caller requests and no \
responder publication = {heldAbsent}; accepted client connections = \
{(connectRows observation.rows).length}; both responder subscriptions and answers are on \
the responder connection distinct from the caller's request connection = {connectionBound}" },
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
  withBroker fun broker => do
    let observation ← withSetupTag "the held-batch drain scenario did not complete"
      (drainBatchBody gateHolder broker)
    let cleanupExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    clearGate cleanupExecutor gateHolder
    pure (drainBatchRelations observation)

/-! ## WC6: a blocking handler is worker-local

One worker lane R serves the blocking and sibling subjects on its own worker
connection through a `Service` handle, a companion worker S serves a control
subject on its own connection through a `Service` handle, and caller worker C
issues every request on its own connection. While the
blocking handler busily waits on its fixture gate, the same-worker sibling stays
unanswered while the companion worker's connection keeps serving, and after
release both answer on R's connection. -/

private def wc6MarkerRSubject : String := "wc6.r.marker"
private def wc6MarkerSSubject : String := "wc6.s.marker"
private def wc6MarkerCSubject : String := "wc6.c.marker"
private def wc6MarkerPayload : ByteArray := "wc6 marker".toUTF8
private def wc6ControlSubject : String := "wc6.control"
private def wc6ControlPayload : ByteArray := "wc6 control".toUTF8
private def wc6ControlSuffix : ByteArray := " | wc6 control".toUTF8
private def wc6ControlExpected : ByteArray := wc6ControlPayload ++ wc6ControlSuffix

private def wc6ControlContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ wc6ControlSuffix

private def wc6ControlHandler (entries : Std.Mutex Nat) : Nats.Service.Handler where
  subject := wc6ControlSubject
  contract := wc6ControlContract
  respond := fun payload _ _ => do
    entries.atomically do modify fun count => count + 1
    pure ⟨{ headers := none, bytes := payload ++ wc6ControlSuffix }, rfl⟩

private def wc6ControlService (entries : Std.Mutex Nat) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = wc6ControlSubject then some (wc6ControlHandler entries) else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hc : key = wc6ControlSubject
    · simp [hc] at h
      cases h
      rw [hc]
      rfl
    · simp [hc] at h

/-- The core service routing the blocking, sibling and companion control subjects. -/
private def offloadService
    (gate : NatsTransportLeanInTest.ServicePeers.SpinGate)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (answers : Std.Mutex (List ByteArray))
    (controlEntries : Std.Mutex Nat) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject then
      some (NatsTransportLeanInTest.ServicePeers.offloadBlockingHandler gate push)
    else if key = NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject then
      some (NatsTransportLeanInTest.ServicePeers.offloadSiblingHandler answers)
    else if key = wc6ControlSubject then
      some (wc6ControlHandler controlEntries)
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
      · by_cases control : key = wc6ControlSubject
        · simp [blocking, sibling, control] at h
          cases h
          rw [control]
          rfl
        · simp [blocking, sibling, control] at h

/-- What the WC6 scenario observed through the public service route. -/
private structure OffloadObservation where
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  companionStart : Except Nats.Transport.LeanIn.ConnectionError Unit
  blockingRequestIssued : Bool
  siblingRequestIssued : Bool
  blockingEntered : Bool
  blockingPendingAtSample : Bool
  siblingPendingAtSample : Bool
  gateReleasedAtSample : Bool
  siblingRecordedAtSample : List ByteArray
  blockingPendingAtControl : Bool
  gateReleasedAtControl : Bool
  controlEntries : Nat
  blockingResult : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  siblingResult : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  controlResult : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  siblingRecordedFinal : List ByteArray
  heldRows : List TraceRow
  rows : List TraceRow

/-- Whether a request settled with exactly the expected answer bytes. -/
private def offloadResultMatches
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) => message.payload.toByteArray == expected
  | _ => false

/-- Render one request settlement for a relation detail. -/
private def renderOffloadResult
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) : String :=
  match result with
  | some (.ok request) => renderRequest (some request)
  | some (.error error) => s!"the request client failed: {error.message}"
  | none => "the request did not settle within the bound"

/-- The WC6 scenario on three worker lanes against one real broker. -/
private def offloadBody (gate : NatsTransportLeanInTest.ServicePeers.SpinGate)
    (siblingAnswers : Std.Mutex (List ByteArray))
    (controlEntries : Std.Mutex Nat) (broker : Broker) : IO OffloadObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000,
      inboxId := "wc6" }
  withWorkerLanes "WC6" 3 fun lanes => match lanes with
    | [responderLane, companionLane, callerLane] => do
      let responder ← laneStart responderLane "responder" config
      let companion ← laneStart companionLane "companion" config
      let caller ← laneStart callerLane "caller" config
      laneOp responderLane "responder"
        (Nats.Transport.LeanIn.Client.publish responder wc6MarkerRSubject wc6MarkerPayload)
      laneOp companionLane "companion"
        (Nats.Transport.LeanIn.Client.publish companion wc6MarkerSSubject wc6MarkerPayload)
      laneOp callerLane "caller"
        (Nats.Transport.LeanIn.Client.publish caller wc6MarkerCSubject wc6MarkerPayload)
      let push := Runtime.sharedPush responderLane.executor
      let startResult ← laneOpResult responderLane "responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle
            (offloadService gate push siblingAnswers controlEntries)
            [NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject,
             NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject])
      let companionResult ← laneOpResult companionLane "companion"
        (withService companion fun handle =>
          Nats.Transport.LeanIn.Service.start handle (wc6ControlService controlEntries)
            [wc6ControlSubject])
      match startResult, companionResult with
      | .error error, _ => do
        let _ ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult companionLane "companion"
          (Nats.Transport.LeanIn.Connection.close companion)
        let _ ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, companionStart := .ok (),
                 blockingRequestIssued := false, siblingRequestIssued := false,
                 blockingEntered := false, blockingPendingAtSample := false,
                 siblingPendingAtSample := false, gateReleasedAtSample := false,
                 siblingRecordedAtSample := [], blockingPendingAtControl := false,
                 gateReleasedAtControl := false, controlEntries := 0,
                 blockingResult := none, siblingResult := none, controlResult := none,
                 siblingRecordedFinal := [], heldRows := [], rows := [] }
      | .ok _, .error error => do
        let _ ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult companionLane "companion"
          (Nats.Transport.LeanIn.Connection.close companion)
        let _ ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .ok (), companionStart := .error error,
                 blockingRequestIssued := false, siblingRequestIssued := false,
                 blockingEntered := false, blockingPendingAtSample := false,
                 siblingPendingAtSample := false, gateReleasedAtSample := false,
                 siblingRecordedAtSample := [], blockingPendingAtControl := false,
                 gateReleasedAtControl := false, controlEntries := 0,
                 blockingResult := none, siblingResult := none, controlResult := none,
                 siblingRecordedFinal := [], heldRows := [], rows := [] }
      | .ok _, .ok _ => do
        let setupRows ← awaitTraceUntil broker 3000 (fun rows =>
          (traceMarkerCid rows wc6MarkerRSubject).isSome &&
            (traceMarkerCid rows wc6MarkerSSubject).isSome &&
            (traceMarkerCid rows wc6MarkerCSubject).isSome &&
            (subscriptionRowsFor rows
              NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject).length == 1 &&
            (subscriptionRowsFor rows
              NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject).length == 1 &&
            (subscriptionRowsFor rows wc6ControlSubject).length == 1)
        let callerCid := traceMarkerCid setupRows wc6MarkerCSubject
        let blockingTask ← laneSpawnRequest callerLane "caller" caller
          NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject
          NatsTransportLeanInTest.ServicePeers.offloadBlockingPayload
          concurrencySlowRequestTimeoutMs
        let blockingEntered ← match ← awaitTaskBefore (offsetMs drainHandlerBound)
            gate.entered with
          | some () => pure true
          | none => pure false
        let siblingTask ← laneSpawnRequest callerLane "caller" caller
          NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject
          NatsTransportLeanInTest.ServicePeers.offloadSiblingPayload
          concurrencySlowRequestTimeoutMs
        let heldRows ← match callerCid with
          | some cid =>
            pollTraceUntil broker ((← IO.monoMsNow) + drainEventBound)
              (fun rows => (publicationsOf rows).any (fun publication =>
                publication.subject ==
                    NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject &&
                  publication.reply.isSome && publication.cid == cid))
          | none => pure []
        let blockingPendingAtSample ← do
          let value ← LeanIn.Task.Join.value? blockingTask.cell
          pure value.isNone
        let siblingPendingAtSample ← do
          let value ← LeanIn.Task.Join.value? siblingTask.cell
          pure value.isNone
        let gateReleasedAtSample ←
          NatsTransportLeanInTest.ServicePeers.SpinGate.isReleased gate
        let siblingRecordedAtSample ←
          siblingAnswers.atomically do return (← get)
        let controlResult ← laneOpResult callerLane "caller"
          (Nats.Transport.LeanIn.Client.request caller wc6ControlSubject wc6ControlPayload
            (some concurrencySlowRequestTimeoutMs))
        let blockingPendingAtControl ← do
          let value ← LeanIn.Task.Join.value? blockingTask.cell
          pure value.isNone
        let gateReleasedAtControl ←
          NatsTransportLeanInTest.ServicePeers.SpinGate.isReleased gate
        let controlCount ← controlEntries.atomically do return (← get)
        NatsTransportLeanInTest.ServicePeers.SpinGate.release gate
        let blockingResult ← awaitTaskBefore (offsetMs drainAbruptBound) blockingTask
        let siblingResult ← awaitTaskBefore (offsetMs drainAbruptBound) siblingTask
        let siblingRecordedFinal ← siblingAnswers.atomically do return (← get)
        let rows ← pollTraceUntil broker ((← IO.monoMsNow) + 3000) (fun rows =>
          let publications := publicationsOf rows
          let answered (subject : String) : Bool :=
            match requestRowOn rows subject with
            | some request =>
              match request.reply with
              | some reply => publications.any (fun publication =>
                  publication.subject == reply)
              | none => false
            | none => false
          answered NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject &&
            answered NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject &&
            answered wc6ControlSubject)
        let _ ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult companionLane "companion"
          (Nats.Transport.LeanIn.Connection.close companion)
        let _ ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .ok (), companionStart := .ok (),
                 blockingRequestIssued := true, siblingRequestIssued := true,
                 blockingEntered, blockingPendingAtSample, siblingPendingAtSample,
                 gateReleasedAtSample, siblingRecordedAtSample,
                 blockingPendingAtControl, gateReleasedAtControl,
                 controlEntries := controlCount, blockingResult := blockingResult,
                 siblingResult := siblingResult, controlResult := some controlResult,
                 siblingRecordedFinal, heldRows, rows }
    | _ => throw (IO.userError "WC6: expected three worker lanes")

/-- The WC6 relations: while the blocking handler is held, the same-worker
sibling stays unanswered and the companion worker's connection keeps serving;
after release both answer on the responder's connection. -/
private def offloadRelations (observation : OffloadObservation) : List Relation :=
  let rows := observation.rows
  let publications := publicationsOf rows
  let rCid := traceMarkerCid rows wc6MarkerRSubject
  let sCid := traceMarkerCid rows wc6MarkerSSubject
  let cCid := traceMarkerCid rows wc6MarkerCSubject
  let markersBound := match rCid, sCid, cCid with
    | some r, some s, some c => r != s && r != c && s != c
    | _, _, _ => false
  let accepted := connectRows rows
  let acceptedBound := accepted.length == 3 &&
    match rCid, sCid, cCid with
    | some r, some s, some c =>
      accepted.any (fun row => row.cid == r) &&
        accepted.any (fun row => row.cid == s) &&
        accepted.any (fun row => row.cid == c)
    | _, _, _ => false
  let blockingSubs := subscriptionRowsFor rows
    NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject
  let siblingSubs := subscriptionRowsFor rows
    NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject
  let controlSubs := subscriptionRowsFor rows wc6ControlSubject
  let subOnR (subs : List SubscribeRow) : Bool := match rCid with
    | some r => subs.length == 1 && subs.all (fun row => row.cid == r)
    | none => false
  let subOnS (subs : List SubscribeRow) : Bool := match sCid with
    | some s => subs.length == 1 && subs.all (fun row => row.cid == s)
    | none => false
  let requestOnCaller (subject : String) : Option Publication :=
    match cCid with
    | some cid => (publicationsOf rows).find? (fun publication =>
        publication.subject == subject && publication.reply.isSome &&
          publication.cid == cid)
    | none => none
  let blockingReq := requestOnCaller
    NatsTransportLeanInTest.ServicePeers.offloadBlockingSubject
  let siblingReq := requestOnCaller
    NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject
  let controlReq := requestOnCaller wc6ControlSubject
  let requestOnC (request : Option Publication) : Bool := match request, cCid with
    | some row, some cid => row.cid == cid
    | _, _ => false
  let blockingReqOnC := requestOnC blockingReq
  let siblingReqOnC := requestOnC siblingReq
  let controlReqOnC := requestOnC controlReq
  let requestsOnCaller := blockingReqOnC && siblingReqOnC && controlReqOnC
  let heldSiblingOnC := match cCid with
    | some cid => (publicationsOf observation.heldRows).any (fun publication =>
        publication.subject ==
            NatsTransportLeanInTest.ServicePeers.offloadSiblingSubject &&
          publication.reply.isSome && publication.cid == cid)
    | none => false
  let heldSiblingNoPub := match siblingReq with
    | some request => match request.reply with
      | some reply => !(publicationsOf observation.heldRows).any (fun publication =>
          publication.subject == reply)
      | none => false
    | none => false
  let blockingOk := offloadResultMatches observation.blockingResult
    NatsTransportLeanInTest.ServicePeers.offloadBlockingExpected
  let siblingOk := offloadResultMatches observation.siblingResult
    NatsTransportLeanInTest.ServicePeers.offloadSiblingExpected
  let siblingRecordedAtSampleEmpty := observation.siblingRecordedAtSample.isEmpty
  let siblingRecordedFinalOk := match observation.siblingResult with
    | some (.ok (.ok message)) =>
      observation.siblingRecordedFinal == [message.payload.toByteArray]
    | _ => false
  let siblingAnswerOnR := match siblingReq, rCid with
    | some request, some r =>
      match request.reply with
      | some reply => publications.any (fun publication =>
          publication.reply.isNone && publication.subject == reply &&
            publication.cid == r && publication.headerSize == 0 &&
              publication.size ==
                NatsTransportLeanInTest.ServicePeers.offloadSiblingExpected.size)
      | none => false
    | _, _ => false
  let blockingAnswerOnR := match blockingReq, rCid with
    | some request, some r =>
      match request.reply with
      | some reply => publications.any (fun publication =>
          publication.reply.isNone && publication.subject == reply &&
            publication.cid == r && publication.headerSize == 0 &&
              publication.size ==
                NatsTransportLeanInTest.ServicePeers.offloadBlockingExpected.size)
      | none => false
    | _, _ => false
  let controlOk := offloadResultMatches observation.controlResult wc6ControlExpected
  let controlAnswerOnS := match controlReq, sCid, rCid, cCid with
    | some request, some s, some r, some c =>
      match request.reply with
      | some reply => s != r && s != c &&
          publications.any (fun publication =>
            publication.reply.isNone && publication.subject == reply &&
              publication.cid == s && publication.headerSize == 0 &&
                publication.size == wc6ControlExpected.size)
      | none => false
    | _, _, _, _ => false
  let workerLocalHolds := observation.start.isOk && observation.companionStart.isOk &&
    markersBound && acceptedBound && subOnR blockingSubs && subOnR siblingSubs &&
    requestsOnCaller && heldSiblingOnC &&
    observation.blockingRequestIssued && observation.siblingRequestIssued &&
    observation.blockingEntered && observation.blockingPendingAtSample &&
    observation.siblingPendingAtSample && !observation.gateReleasedAtSample &&
    siblingRecordedAtSampleEmpty && heldSiblingNoPub && blockingOk && siblingOk &&
    siblingRecordedFinalOk && siblingAnswerOnR
  let crossWorkerHolds := observation.start.isOk && observation.companionStart.isOk &&
    markersBound && acceptedBound && subOnR blockingSubs && subOnS controlSubs &&
    requestsOnCaller && heldSiblingOnC && observation.blockingEntered &&
    controlOk && observation.controlEntries == 1 && controlAnswerOnS &&
    observation.blockingPendingAtControl && !observation.gateReleasedAtControl &&
    blockingOk && blockingAnswerOnR
  [ { name := "worker-local-sibling-blocked-during-block",
      holds := workerLocalHolds,
      detail := s!"{renderStart observation.start}; companion start \
{renderStart observation.companionStart}; accepted connections = {accepted.length}; marker \
connections R/S/C = {repr (rCid, sCid, cCid)}; blocking SUBs on R = {subOnR blockingSubs}; \
sibling SUBs on R = {subOnR siblingSubs}; blocking request on C connection = \
{blockingReqOnC}; sibling request on C connection = {siblingReqOnC}; control request on C \
connection = {controlReqOnC}; held trace carries sibling request PUB on C connection = \
{heldSiblingOnC}; blocking entered = {observation.blockingEntered}; \
blocking pending at sample = {observation.blockingPendingAtSample}; sibling pending at \
sample = {observation.siblingPendingAtSample}; gate released at sample = \
{observation.gateReleasedAtSample}; sibling recorded empty while held = \
{siblingRecordedAtSampleEmpty}; no publication on sibling reply while held = \
{heldSiblingNoPub}; blocking result = {renderOffloadResult observation.blockingResult}; \
sibling result = {renderOffloadResult observation.siblingResult}; sibling recorded final \
exactly the answer = {siblingRecordedFinalOk}; sibling answer on R connection = \
{siblingAnswerOnR}" },
    { name := "cross-worker-progress-during-block",
      holds := crossWorkerHolds,
      detail := s!"{renderStart observation.start}; companion start \
{renderStart observation.companionStart}; accepted connections = {accepted.length}; control \
SUB on S = {subOnS controlSubs}; blocking request on C connection = {blockingReqOnC}; \
sibling request on C connection = {siblingReqOnC}; control request on C connection = \
{controlReqOnC}; held trace carries sibling request PUB on C connection = {heldSiblingOnC}; \
blocking entered = {observation.blockingEntered}; control result = \
{renderOffloadResult observation.controlResult}; \
control handler entries = {observation.controlEntries}; control answer on S connection \
distinct from R and C = {controlAnswerOnS}; blocking pending at control sample = \
{observation.blockingPendingAtControl}; gate released at control sample = \
{observation.gateReleasedAtControl}; blocking result = \
{renderOffloadResult observation.blockingResult}; blocking answer on R connection = \
{blockingAnswerOnR}" } ]

/-- Run the WC6 scenario against one real broker. -/
private def runOffload : IO (List Relation) := do
  let gate ← NatsTransportLeanInTest.ServicePeers.SpinGate.new
  let siblingAnswers ← Std.Mutex.new ([] : List ByteArray)
  let controlEntries ← Std.Mutex.new (0 : Nat)
  let observation ← withSetupTag "the WC6 scenario did not complete"
    (withBroker fun broker => offloadBody gate siblingAnswers controlEntries broker)
  NatsTransportLeanInTest.ServicePeers.SpinGate.release gate
  pure (offloadRelations observation)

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

/-- Read the responder's next fault on the responder's worker lane within the
driver's bound. The second component records whether a report arrived; the
first is its value. -/
private def nextFaultWithin (lane : WorkerLane) (tag : String)
    (responder : Nats.Transport.LeanIn.Service.Responder) :
    IO (Option String × Bool) := do
  let task ← laneRun lane tag (fun _ =>
    liftA (LeanIn.Task.Async.spawn
      (Nats.Transport.LeanIn.Service.Responder.nextFault responder)))
  match ← awaitTaskBefore (offsetMs faultObservationBound) task with
  | some fault => pure (fault, true)
  | none =>
    let _ ← try LeanIn.Task.Task.cancel task (Runtime.sharedPush lane.executor) none
      catch _ => pure ()
    pure (none, false)

/-- What the publication-failure scenario observed through the public routes. -/
private structure PublicationFailureObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The failing request's settlement. -/
  failing : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The fault text `Responder.nextFault` reported, when one arrived. -/
  fault : Option String
  /-- Whether a fault arrived within the driver's bound. -/
  faultObserved : Bool
  /-- The drain's settlement after the failed work. -/
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- The publication-failure scenario on the executor: start both clients and the
service, issue the control request, issue the failing request, read the fault
with the client open, and drain the responder. -/
private def publicationFailureBody
    (service : Nats.Service.Service) (controlSubject failingSubject : String)
    (controlPayload failingPayload : ByteArray) (port : UInt16) :
    IO PublicationFailureObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "failure" }
  withWorkerLanes "C12" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "failure responder" config
      let caller ← laneStart callerLane "failure caller" config
      let startResult ← laneOpResult responderLane "failure responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle service
            [controlSubject, failingSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult callerLane "failure caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "failure responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, control := none, failing := none,
                 fault := none, faultObserved := false, drain := none }
      | .ok running => do
        let control ← laneOpResult callerLane "failure caller"
          (Nats.Transport.LeanIn.Client.request caller controlSubject controlPayload
            (some failureRequestTimeoutMs))
        let failing ← laneOpResult callerLane "failure caller"
          (Nats.Transport.LeanIn.Client.request caller failingSubject failingPayload
            (some failureRequestTimeoutMs))
        let (fault, faultObserved) ← nextFaultWithin responderLane "failure responder" running
        let drainTask ← laneSpawnOp responderLane "failure responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        let drain ← awaitTaskBefore (offsetMs failureObservationBound) drainTask
        match ← laneOpResult callerLane "failure caller"
            (Nats.Transport.LeanIn.Connection.close caller) with
        | .error error =>
          throw (IO.userError s!"the failure caller client did not close: {error.message}")
        | .ok () => pure ()
        let closeTask ← laneSpawnOp responderLane "failure responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        let _ ← awaitTaskBefore (offsetMs failureObservationBound) closeTask
        return { start := .ok (), control := some control, failing := some failing,
                 fault, faultObserved, drain }
    | _ => throw (IO.userError "C12: expected two worker lanes")

/-- What the handler-failure scenario observed through the public routes. -/
private structure HandlerFailureObservation where
  /-- The public service start result. -/
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The first failing request's settlement. -/
  failingA : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The second failing request's settlement. -/
  failingB : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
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
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- The handler-failure scenario on the executor.

Before any failing request exists the driver performs one bounded fault read and
requires it to expire, then starts a second real read and executes exactly one
of its steps to observe that its waiter is registered. Only then are the two
failing requests issued, concurrently, on distinct subjects with distinct
controlled errors. The parked reader supplies one exact fault through its wake;
the driver waits both callbacks through the public drain, closes the responder,
and reads the other exact fault retained in the FIFO before the final bounded
read observes the queue's end. -/
private def handlerFailureBody
    (service : Nats.Service.Service) (enteredA enteredB : IO.Ref Nat) (port : UInt16) :
    IO HandlerFailureObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "failure" }
  withWorkerLanes "C11" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "failure responder" config
      let caller ← laneStart callerLane "failure caller" config
      let startResult ← laneOpResult responderLane "failure responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle service
            [failureControlSubject, failureHandlerSubject, failureHandlerSubjectB])
      match startResult with
      | .error error => do
        let _ ← laneOpResult callerLane "failure caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "failure responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, control := none, failingA := none,
                 failingB := none, enteredA := 0, enteredB := 0, firstRead := none,
                 firstReadObserved := false, parked := false, activeFault := none,
                 activeFaultObserved := false, queuedFault := none,
                 queuedFaultObserved := false, finalFault := none,
                 finalFaultObserved := false, drain := none }
      | .ok running => do
        let control ← laneOpResult callerLane "failure caller"
          (Nats.Transport.LeanIn.Client.request caller failureControlSubject
            failureControlPayload (some failureRequestTimeoutMs))
        let (firstRead, firstReadObserved) ←
          nextFaultWithin responderLane "failure responder" running
        let (activeTask, parked) ← laneRun responderLane "failure responder"
          (fun _ => liftA (parkFaultRead running))
        let requestA ← laneSpawnRequest callerLane "failure caller" caller
          failureHandlerSubject failureRequestPayload failureRequestTimeoutMs
        let requestB ← laneSpawnRequest callerLane "failure caller" caller
          failureHandlerSubjectB failureRequestPayloadB failureRequestTimeoutMs
        let failingA ← awaitTaskBefore (offsetMs failureObservationBound) requestA
        let failingB ← awaitTaskBefore (offsetMs failureObservationBound) requestB
        let enteredCountA ← enteredA.get
        let enteredCountB ← enteredB.get
        let active ← awaitTaskBefore (offsetMs failureObservationBound) activeTask
        let (activeFault, activeFaultObserved) :=
          match active with
          | some fault => (fault, true)
          | none => (none, false)
        let drainTask ← laneSpawnOp responderLane "failure responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        let drain ← awaitTaskBefore (offsetMs failureObservationBound) drainTask
        let closeTask ← laneSpawnOp responderLane "failure responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        let _ ← awaitTaskBefore (offsetMs failureObservationBound) closeTask
        let (queuedFault, queuedFaultObserved) ←
          nextFaultWithin responderLane "failure responder" running
        let (finalFault, finalFaultObserved) ←
          nextFaultWithin responderLane "failure responder" running
        match ← laneOpResult callerLane "failure caller"
            (Nats.Transport.LeanIn.Connection.close caller) with
        | .error error =>
          throw (IO.userError s!"the failure caller client did not close: {error.message}")
        | .ok () => pure ()
        return { start := .ok (), control := some control, failingA, failingB,
                 enteredA := enteredCountA, enteredB := enteredCountB,
                 firstRead, firstReadObserved, parked, activeFault, activeFaultObserved,
                 queuedFault, queuedFaultObserved, finalFault, finalFaultObserved, drain }
    | _ => throw (IO.userError "C11: expected two worker lanes")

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
    Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) → String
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
    { name := "control-published",
      holds := controlResponse.isSome && (connectRows rows).length == 2,
      detail := match controlRequest, controlResponse with
        | some request, some response =>
          s!"the server parsed the control response PUB subject {repr response.subject} on \
connection {response.cid} for the request reply {repr (request.reply.getD "")} with a \
{response.size}-byte body; accepted client connections = {(connectRows rows).length}"
        | _, _ => s!"the server's trace carries no control response on the control request's \
parsed reply field; accepted client connections = {(connectRows rows).length}" },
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
    { name := "control-published",
      holds := controlResponse.isSome && (connectRows rows).length == 2,
      detail := match controlRequest, controlResponse with
        | some request, some response =>
          s!"the server parsed the control response PUB subject {repr response.subject} on \
connection {response.cid} for the request reply {repr (request.reply.getD "")} with a \
{response.size}-byte body; accepted client connections = {(connectRows rows).length}"
        | _, _ => s!"the server's trace carries no control response on the control request's \
parsed reply field; accepted client connections = {(connectRows rows).length}" },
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
  let observation ← withSetupTag "the failure scenario did not complete"
    (publicationFailureBody service control failing controlPayload failingPayload broker.port)
  let rows ← pollFailureTrace broker control [failing]
  pure (relations observation rows)

/-- Run the handler-failure scenario and read its trace while the broker is
still running. -/
private def runHandlerFailureScenario (broker : Broker) (service : Nats.Service.Service)
    (enteredA enteredB : IO.Ref Nat) : IO (List Relation) := do
  let observation ← withSetupTag "the handler-failure scenario did not complete"
    (handlerFailureBody service enteredA enteredB broker.port)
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

/-! ## The ws/wss service routes (C13 and WS2)

All five public service route entries — `Service.start`, `startMachine`,
`startQueueGroup`, `startMachineQueueGroup` and `startWildcard` — serve over a
`ws://` endpoint (C13, the `failure` selector) and over a `wss://` endpoint
(WS2, the `tls` selector) against a loopback `nats-server` 2.15.3 websocket
listener. Each route entry runs in its own sub-run with a responder and a
caller connection; the typed start result and the caller's parsed answer bytes
and headers are the observation. A start that serves issues one public
`Client.request`, and a start that refuses the scheme issues none; the five
answer-bearing rows are the affirmative detector control in the same run, and
the no-unsupported row checks that none of the five typed start results is
`ConnectionError.unsupportedScheme`. -/

/-- Start a loopback broker from `configuration`, read its listener's port from
the ports file using `marker`, and run `action` against it; stop the broker
however the action ends. -/
private def withBrokerFromConfiguration {α : Type}
    (configuration : System.FilePath → System.FilePath → String)
    (marker : String) (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (configuration directory logFile)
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
        unless ← brokerAwaitExit child 40 do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          unless ← brokerAwaitExit child 100 do
            throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child marker 1500
      action { port, log, stop }
    finally
      stop

/-- Run `action` against a freshly started loopback broker whose `websocket`
listener is plaintext; the port is read from the `ws://127.0.0.1:` marker. -/
private def withWebSocketBroker {α : Type} (action : Broker → IO α) : IO α :=
  withBrokerFromConfiguration
    (fun _directory logFile =>
      "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\nlog_file: \"" ++
        logFile.toString ++ "\"\n" ++
        "websocket {\n  host: \"127.0.0.1\"\n  port: -1\n  no_tls: true\n}\n")
    "ws://127.0.0.1:" action

/-- Run `action` against a freshly started loopback broker whose `websocket`
listener uses a generated certificate/key the caller trusts; the port is read
from the `wss://127.0.0.1:` marker and the generated certificate is also the
caller's trust anchor. -/
private def withTlsWebSocketBroker {α : Type}
    (action : Broker → System.FilePath → IO α) : IO α :=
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
    withBrokerFromConfiguration
      (fun _directory logFile =>
        "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\nlog_file: \"" ++
          logFile.toString ++ "\"\n" ++
          "websocket {\n  host: \"127.0.0.1\"\n  port: -1\n" ++
          "  tls {\n    cert_file: \"" ++ cert.toString ++ "\"\n    key_file: \"" ++
          key.toString ++ "\"\n  }\n}\n")
      "wss://127.0.0.1:" (fun broker => action broker cert)

/-- One public service route entry the carrier scenarios exercise. -/
private inductive ServiceRouteEntry where
  | start
  | startMachine
  | startQueueGroup
  | startMachineQueueGroup
  | startWildcard

/-- The five entries in the order their rows are reported. -/
private def ServiceRouteEntry.all : List ServiceRouteEntry :=
  [.start, .startMachine, .startQueueGroup, .startMachineQueueGroup, .startWildcard]

/-- The row-name stem of one entry. -/
private def ServiceRouteEntry.rowName : ServiceRouteEntry → String
  | .start => "start"
  | .startMachine => "start-machine"
  | .startQueueGroup => "start-queue-group"
  | .startMachineQueueGroup => "start-machine-queue-group"
  | .startWildcard => "start-wildcard"

/-- Whether the entry starts the compiled-machine route. -/
private def ServiceRouteEntry.isMachine : ServiceRouteEntry → Bool
  | .startMachine | .startMachineQueueGroup => true
  | _ => false

/-- The request subject the entry's handler answers. -/
private def ServiceRouteEntry.requestSubject : ServiceRouteEntry → String
  | .startMachine | .startMachineQueueGroup => MachineHandler.subject
  | .startWildcard => wildcardTargetSubject
  | _ => serviceSubject

/-- The request payload the entry's handler accepts. -/
private def ServiceRouteEntry.routeRequestPayload : ServiceRouteEntry → ByteArray
  | .startMachine | .startMachineQueueGroup => MachineHandler.requestPayload
  | .startWildcard => wildcardTargetPayload
  | _ => requestPayload

/-- The exact answer bytes the entry's handler returns for its request. -/
private def ServiceRouteEntry.expectedAnswerBytes : ServiceRouteEntry → ByteArray
  | .startMachine | .startMachineQueueGroup => MachineHandler.expectedAnswer
  | .startWildcard => wildcardMatchedResponse
  | _ => expectedAnswer

/-- The exact answer header block the entry's handler returns. -/
private def ServiceRouteEntry.expectedAnswerHeaders :
    ServiceRouteEntry → Option Nats.Headers.HeaderBlock
  | .startMachine | .startMachineQueueGroup => some MachineHandler.answerHeaders
  | .startWildcard => none
  | _ => some answerHeaders

/-- The fixed nonempty queue group the grouped service entries use. -/
private def serviceRouteQueueGroup : String := "transport-leanin-ws-service-group"

/-- The caller's request deadline on the ws/wss route sub-runs. -/
private def serviceRouteRequestTimeoutMs : Nat := 5000

/-- What one route sub-run observed through the public routes. -/
private structure ServiceRouteObservation where
  /-- The public route start result, with its responder reduced to unit. -/
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The public request's settlement, when the route started. -/
  request : Option Nats.RequestResult

/-- One route sub-run on its own responder and caller worker lanes: start the
entry's public service route over `endpoint`, issue one public request on the
caller when the route started, release the machine fixture's harness clock and
gate when the entry is a machine route, and close both connections. -/
private def serviceRouteBody (carrier : String) (entry : ServiceRouteEntry)
    (endpoint : Nats.Transport.LeanIn.Endpoint) : IO ServiceRouteObservation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint
      connectTimeoutMs := 5000
      inboxId := s!"{carrier}-{entry.rowName}" }
  let serviceCalls ← Std.Mutex.new (0 : Nat)
  withWorkerLanes s!"{carrier} {entry.rowName}" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane s!"{carrier} responder" config
      let caller ← laneStart callerLane s!"{carrier} caller" config
      let hc ← Runtime.HarnessClock.new
      let gate ← newTask Unit
      let gateReached ← newTask Unit
      let armed ← newTask Unit
      let controls : MachineHandler.Controls :=
        { clock := localHarnessClock hc (Runtime.sharedPush responderLane.executor) armed
          gate := gate
          gateReached := gateReached }
      let startResult ← laneOpResult responderLane s!"{carrier} responder"
        (withService responder fun handle =>
          match entry with
          | .start =>
            Nats.Transport.LeanIn.Service.start handle (service serviceCalls) [serviceSubject]
          | .startMachine =>
            Nats.Transport.LeanIn.Service.startMachine handle controls
              [MachineHandler.bundle] [MachineHandler.subject]
          | .startQueueGroup =>
            Nats.Transport.LeanIn.Service.startQueueGroup handle (service serviceCalls)
              [serviceSubject] serviceRouteQueueGroup
          | .startMachineQueueGroup =>
            Nats.Transport.LeanIn.Service.startMachineQueueGroup handle controls
              [MachineHandler.bundle] [MachineHandler.subject] serviceRouteQueueGroup
          | .startWildcard =>
            Nats.Transport.LeanIn.Service.startWildcard handle wildcardService
              [wildcardPatternA, wildcardPatternB])
      let start := unitStart startResult
      let request ←
        if start.isOk then
          if entry.isMachine then do
            let task ← laneSpawnRequest callerLane s!"{carrier} caller" caller
              entry.requestSubject entry.routeRequestPayload serviceRouteRequestTimeoutMs
            let timerArmed ← match ← awaitTaskBefore (offsetMs machineBound) armed with
              | some () => pure true
              | none => pure false
            let timerFired ←
              if timerArmed then Runtime.HarnessClock.advance hc else pure false
            if timerFired then
              let _ ← awaitTaskBefore (offsetMs machineBound) controls.gateReached
              pure ()
            else pure ()
            LeanIn.Task.Join.resolve controls.gate.cell
              (Runtime.sharedPush responderLane.executor) ()
            match ← awaitTaskBefore (offsetMs machineBound) task with
            | some (.ok result) => pure (some result)
            | some (.error error) =>
              throw (IO.userError s!"the request did not settle: {error.message}")
            | none => pure none
          else
            match ← laneOpResult callerLane s!"{carrier} caller"
                (Nats.Transport.LeanIn.Client.request caller entry.requestSubject
                  entry.routeRequestPayload (some serviceRouteRequestTimeoutMs)) with
            | .ok result => pure (some result)
            | .error error =>
              throw (IO.userError s!"the request did not settle: {error.message}")
        else pure none
      match ← laneOpResult callerLane s!"{carrier} caller"
          (Nats.Transport.LeanIn.Connection.close caller) with
      | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
      | .ok () => pure ()
      match ← laneOpResult responderLane s!"{carrier} responder"
          (Nats.Transport.LeanIn.Connection.close responder) with
      | .error error =>
        throw (IO.userError s!"the responder client did not close: {error.message}")
      | .ok () => pure ()
      pure { start, request }
    | _ => throw (IO.userError s!"{carrier} {entry.rowName}: expected two worker lanes")

/-- Render one route sub-run's request result for its detail line. -/
private def renderServiceRouteRequest (result : Option Nats.RequestResult) : String :=
  match result with
  | none => "no request was issued"
  | some (.error .timeout) => "the request timed out"
  | some (.error .noResponders) => "the request found no responders"
  | some (.error (.closed cause)) =>
    s!"the request was closed before an answer ({repr cause})"
  | some (.ok message) =>
    s!"the request answered {message.payload.toByteArray.size} byte(s) with headers \
{repr message.headers}"

/-- One route entry's answer-bearing relation: the typed start returned a
responder and the caller's request received exactly the handler fixture's answer
bytes and header block. -/
private def serviceRouteRelation (carrier : String) (entry : ServiceRouteEntry)
    (observation : ServiceRouteObservation) : List Relation :=
  let answered := match observation.request with
    | some (.ok message) =>
      message.payload.toByteArray == entry.expectedAnswerBytes &&
        message.headers == entry.expectedAnswerHeaders
    | _ => false
  [ { name := s!"{carrier}-{entry.rowName}-serves",
      holds := observation.start.isOk && answered,
      detail := s!"{renderStart observation.start}; \
{renderServiceRouteRequest observation.request}; the route's answer for this request is \
{entry.expectedAnswerBytes.size} byte(s) with headers {repr entry.expectedAnswerHeaders}" } ]

/-- The no-unsupported-scheme relation: none of the five route start results is
a typed `ConnectionError.unsupportedScheme` refusal. -/
private def noUnsupportedSchemeRelation (carrier : String)
    (observations : List (ServiceRouteEntry × ServiceRouteObservation)) : List Relation :=
  let unsupported := observations.filterMap fun pair =>
    match pair with
    | (entry, observation) =>
      match observation.start with
      | .error (.unsupportedScheme scheme) =>
        some s!"{entry.rowName}={repr scheme}"
      | _ => none
  [ { name := s!"{carrier}-no-unsupported-scheme",
      holds := unsupported.isEmpty,
      detail := if unsupported.isEmpty then
          "none of the five public service route starts returned \
ConnectionError.unsupportedScheme"
        else
          s!"public service route starts returned ConnectionError.unsupportedScheme: \
{String.intercalate ", " unsupported}" } ]

/-- Run all five route entries over `endpoint` in separate sub-runs and return
the five answer-bearing relations followed by the no-unsupported-scheme
relation. -/
private def runServiceRouteSuite (carrier : String)
    (endpoint : Nats.Transport.LeanIn.Endpoint) : IO (List Relation) := do
  let mut observations : List (ServiceRouteEntry × ServiceRouteObservation) := []
  for entry in ServiceRouteEntry.all do
    let observation ← withSetupTag
      s!"the {carrier} {entry.rowName} route scenario did not complete"
      (serviceRouteBody carrier entry endpoint)
    observations := observations ++ [(entry, observation)]
  let serveRelations := observations.flatMap fun pair =>
    match pair with
    | (entry, observation) => serviceRouteRelation carrier entry observation
  pure (serveRelations ++ noUnsupportedSchemeRelation carrier observations)

/-- Run the C13 ws service route scenario over a loopback websocket broker. -/
private def runWebSocketServiceRoutes : IO (List Relation) := do
  withWebSocketBroker fun broker => do
    let endpoint : Nats.Transport.LeanIn.Endpoint :=
      .ws "127.0.0.1" broker.port "/" 65536
    runServiceRouteSuite "ws" endpoint

/-- Run the WS2 wss service route scenario over a loopback TLS websocket broker
whose generated certificate the connections trust. -/
private def runTlsWebSocketServiceRoutes : IO (List Relation) := do
  withTlsWebSocketBroker fun broker caFile => do
    let endpoint : Nats.Transport.LeanIn.Endpoint :=
      .wss "127.0.0.1" broker.port { caFile := some caFile } "/" 65536
    runServiceRouteSuite "wss" endpoint

/-- Run the handler-failure, publication-failure and ws service route scenarios
and report every relation. -/
private def runFailure : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let allRelations := (← runHandlerFailure) ++ (← runPublicationFailure) ++
      (← runWebSocketServiceRoutes)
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

These scenarios drive that route through public handles only. Each one first
establishes its publication detector with a marker published through
`Responder.client` on the responder connection and consumed on the caller's
exact subscription, so an absent handler message is evidence about the handler rather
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
taken from the connection's own `ConnectionError.message` rather than retyped. -/
private def publishLimitFault : String :=
  "the service publication failed: " ++
    Nats.Transport.LeanIn.ConnectionError.message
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

/-- Open the responder and caller clients on the broker's loopback endpoint on
their own worker lanes. -/
private def openPublishClients (tag : String) (port : UInt16)
    (responderLane callerLane : WorkerLane) :
    IO (ClientSession × ClientSession) := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := tag }
  let responder ← laneStart responderLane s!"{tag} responder" config
  let caller ← laneStart callerLane s!"{tag} caller" config
  pure (responder, caller)

/-- Subscribe the caller to one exact side subject on its own worker lane. -/
private def subscribePublishSubject (lane : WorkerLane) (tag : String)
    (caller : Nats.Transport.LeanIn.Client) (subject : String) :
    IO Nats.Transport.LeanIn.Subscription := do
  match ← laneOpResult lane tag (Nats.Transport.LeanIn.Client.subscribe caller subject) with
    | .error error =>
      throw (IO.userError s!"the caller could not subscribe on {repr subject}: {error.message}")
    | .ok subscription => pure subscription

/-- Await one delivery on a subscription on its owning worker lane, bounded. -/
private def deliveryWithin (lane : WorkerLane) (tag : String)
    (bound : Std.Time.Millisecond.Offset)
    (subscription : Nats.Transport.LeanIn.Subscription) : IO (Option Nats.Msg) := do
  let task ← laneSpawnOp lane tag (Nats.Transport.LeanIn.Subscription.next subscription)
  match ← awaitTaskBefore (offsetMs bound) task with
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
    (read : Option (Except Nats.Transport.LeanIn.ConnectionError (Option Nats.Msg))) :
    Option Nats.Msg :=
  match read with
  | some (.ok message) => message
  | _ => none

/-- A side reader armed before the request. It resolves `ready` once its
`Subscription.next` step has registered a waiter (or completed synchronously),
and returns the delivery it received. -/
private def sideReader (subscription : Nats.Transport.LeanIn.Subscription)
    (ready : LeanIn.Task.Join Unit) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError (Option Nats.Msg) :=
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
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) =>
    message.payload.toByteArray == expected && message.headers == none
  | _ => false

/-- Publish one in-limit marker through the responder's public connection on the
responder worker lane and consume its exact bytes on the caller's subscription
on the caller worker lane. -/
private def publishMarkerWithin (tag : String)
    (responderLane callerLane : WorkerLane)
    (running : Nats.Transport.LeanIn.Service.Responder)
    (subscription : Nats.Transport.LeanIn.Subscription)
    (subject : String) (payload : ByteArray) : IO Bool := do
  match ← laneOpResult responderLane tag
      (Nats.Transport.LeanIn.Client.publish
        (Nats.Transport.LeanIn.Service.Responder.client running) subject payload) with
  | .error _ => pure false
  | .ok () =>
    pure (deliveredExactly (← deliveryWithin callerLane tag publishDeliveryBound subscription)
      payload)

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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- Whether the request was issued. -/
  requestIssued : Bool
  /-- Whether both markers were delivered with their exact bytes. -/
  markers : Bool
  /-- Whether both side readers registered before the request was issued. -/
  readersArmed : Bool
  /-- Whether each side subscription yielded its own queued payload. -/
  sides : Bool
  /-- The request's settlement. -/
  answer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The responder's drain. -/
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- Drive one request through the publisher-aware route, with the queue-group
entry point when a group is supplied. -/
private def queuedPublishBody (tag requestSubject : String)
    (service : Nats.Service.Service) (queueGroup : Option String)
    (port : UInt16) : IO QueuedPublishObservation := do
  withWorkerLanes tag 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let (responder, caller) ← openPublishClients tag port responderLane callerLane
      let sideA ← subscribePublishSubject callerLane tag caller publishSideA
      let sideB ← subscribePublishSubject callerLane tag caller publishSideB
      let startResult ← laneOpResult responderLane tag
        (withService responder fun handle =>
          match queueGroup with
          | some group =>
            Nats.Transport.LeanIn.Service.startQueueGroup handle
              service [requestSubject] group
          | none =>
            Nats.Transport.LeanIn.Service.start handle service
              [requestSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane tag (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, requestIssued := false, markers := false,
                 readersArmed := false, sides := false, answer := none, drain := none }
      | .ok running => do
        let markerA ← publishMarkerWithin tag responderLane callerLane running sideA
          publishSideA publishMarkerPayload
        let markerB ← publishMarkerWithin tag responderLane callerLane running sideB
          publishSideB publishMarkerPayload
        let readyCellA ← LeanIn.Task.Join.new (α := Unit)
        let readyCellB ← LeanIn.Task.Join.new (α := Unit)
        let readyTokenA ← LeanIn.Task.Cancel.new
        let readyTokenB ← LeanIn.Task.Cancel.new
        let readyTaskA : LeanIn.Task.Task Unit := ⟨readyCellA, readyTokenA⟩
        let readyTaskB : LeanIn.Task.Task Unit := ⟨readyCellB, readyTokenB⟩
        let sideATask ← laneSpawnOp callerLane tag (sideReader sideA readyCellA)
        let sideBTask ← laneSpawnOp callerLane tag (sideReader sideB readyCellB)
        let armedA ← awaitTaskBefore (offsetMs publishReadyBound) readyTaskA
        let armedB ← awaitTaskBefore (offsetMs publishReadyBound) readyTaskB
        unless armedA.isSome && armedB.isSome do
          throw (IO.userError "the side readers did not register before the request")
        let readersArmed := armedA.isSome && armedB.isSome
        let requestTask ← laneSpawnRequest callerLane tag caller requestSubject
          publishRequestPayload publishRequestTimeoutMs
        let sideARead ← awaitTaskBefore (offsetMs publishDeliveryBound) sideATask
        let sideBRead ← awaitTaskBefore (offsetMs publishDeliveryBound) sideBTask
        let sideADelivery := readDelivery sideARead
        let sideBDelivery := readDelivery sideBRead
        let sides := deliveredExactly sideADelivery publishSidePayloadA &&
          deliveredExactly sideBDelivery publishSidePayloadB
        let answer ← awaitTaskBefore (offsetMs publishObservationBound) requestTask
        let drainTask ← laneSpawnOp responderLane tag
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        let drain ← awaitTaskBefore (offsetMs publishObservationBound) drainTask
        let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane tag (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .ok (), requestIssued := true,
                 markers := markerA && markerB, readersArmed, sides, answer, drain }
    | _ => throw (IO.userError s!"{tag}: expected two worker lanes")

/-- The HP1/HP2 relations: the markers prove the detector and the responder
connection; the two side publications are on that connection in append order
before exactly one answer on the request's parsed reply field. -/
private def queuedPublishRelations (relationPrefix route requestSubject : String)
    (observation : QueuedPublishObservation) (rows : List TraceRow)
    (baseConnections : Nat) : List Relation :=
  let publications := publicationsOf rows
  let scenarioCids := ((connectRows rows).drop baseConnections).map (fun row => row.cid)
  let requestRows := publications.filter (fun (publication : Publication) =>
    publication.subject == requestSubject && publication.reply.isSome)
  let requestRow := requestRows.head?
  let answerRows := match requestRow with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply)
      | none => []
    | none => []
  let markerConnection : Option Nat :=
    (publications.find? (fun (publication : Publication) =>
      scenarioCids.contains publication.cid &&
        publication.subject == publishSideA && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size)).map
      (fun publication => publication.cid)
  let episodeConnection : Option Nat := markerConnection
  let markerDistinct := match markerConnection, requestRow with
    | some marker, some request =>
      marker != request.cid && scenarioCids.length == 2 &&
        scenarioCids.contains marker && scenarioCids.contains request.cid
    | _, _ => false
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
responder worker connection {repr markerConnection}, distinct from the request \
connection and bound to the responder's single connection {repr episodeConnection} = \
{markerDistinct}, before the request PUB = {markersBeforeRequest}; accepted client \
connections = {scenarioCids.length}" },
    { name := s!"{relationPrefix}-side-deliveries",
      holds := observation.readersArmed && observation.sides,
      detail := s!"both side readers registered before the request = \
{observation.readersArmed}; each of the caller's two side subscriptions yielded its own \
queued payload = {observation.sides}" },
    { name := s!"{relationPrefix}-responder-publications",
      holds := sideRowsA.length == 1 && sideRowsB.length == 1,
      detail := s!"on the responder worker connection {repr episodeConnection} that published \
the answer the parsed trace carries {sideRowsA.length} PUB(s) on {repr publishSideA} with the \
first payload's body size and {sideRowsB.length} on {repr publishSideB} with the second's" },
    { name := s!"{relationPrefix}-fifo-before-answer",
      holds := requestRows.length == 1 && fifo && answerBound && answerRows.length == 1,
      detail := s!"the parsed trace carries {requestRows.length} request PUB(s) on \
{repr requestSubject} with a reply field; the request PUB index {repr requestIndex} precedes \
the side PUB indexes {repr sideIndexA}/{repr sideIndexB}, which precede the answer index \
{repr answerIndex} = {fifo}; exactly one answer publication on the request's parsed reply \
field with the answer's body size, no header block and on the responder connection that \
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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The in-limit control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The failing request's settlement. -/
  failing : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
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
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  /-- The post-close fault read. -/
  finalFault : Option String
  /-- Whether the post-close read returned inside the bound. -/
  finalFaultObserved : Bool

/-- Drive the control request and the refused-flush request on one limited
broker. -/
private def publishFailureBody (port : UInt16) : IO PublishFailureObservation := do
  withWorkerLanes "HP3" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let tag := "publish-failure"
      let (responder, caller) ← openPublishClients tag port responderLane callerLane
      let oversizeSub ← subscribePublishSubject callerLane tag caller publishOversizeSide
      let tailSub ← subscribePublishSubject callerLane tag caller publishTail
      let startResult ← laneOpResult responderLane tag
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle publishFailureService
            [publishControlSubject, publishSubject])
      match startResult with
      | .error error => do
        let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane tag (Nats.Transport.LeanIn.Connection.close responder)
        return { start := .error error, control := none, failing := none,
                 oversizeMarker := false, tailMarker := false,
                 oversizeAfterRequest := false, tailAfterRequest := false,
                 fault := none, faultObserved := false, drain := none,
                 finalFault := none, finalFaultObserved := false }
      | .ok running => do
        let oversizeMarker ← publishMarkerWithin tag responderLane callerLane running
          oversizeSub publishOversizeSide publishMarkerPayload
        let tailMarker ← publishMarkerWithin tag responderLane callerLane running
          tailSub publishTail publishMarkerTailPayload
        let control ← laneOpResult callerLane tag
          (Nats.Transport.LeanIn.Client.request caller publishControlSubject
            publishControlPayload (some publishRequestTimeoutMs))
        let failing ← laneOpResult callerLane tag
          (Nats.Transport.LeanIn.Client.request caller publishSubject publishRequestPayload
            (some publishRequestTimeoutMs))
        let oversizeRead ← deliveryWithin callerLane tag publishDeliveryBound oversizeSub
        let tailRead ← deliveryWithin callerLane tag publishDeliveryBound tailSub
        let (fault, faultObserved) ← nextFaultWithin responderLane tag running
        let drainTask ← laneSpawnOp responderLane tag
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        let drain ← awaitTaskBefore (offsetMs publishObservationBound) drainTask
        let closeTask ← laneSpawnOp responderLane tag
          (Nats.Transport.LeanIn.Connection.close responder)
        let _ ← awaitTaskBefore (offsetMs publishObservationBound) closeTask
        let (finalFault, finalFaultObserved) ← nextFaultWithin responderLane tag running
        let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
        return { start := .ok (), control := some control, failing := some failing,
                 oversizeMarker, tailMarker,
                 oversizeAfterRequest := oversizeRead.isSome,
                 tailAfterRequest := tailRead.isSome,
                 fault, faultObserved, drain, finalFault, finalFaultObserved }
    | _ => throw (IO.userError "HP3: expected two worker lanes")

/-- The HP3 relations: the control answer and the two markers prove both
detectors; the failing request is unanswered and unanswered on the wire; one
exact typed fault arrives and the queue then ends; no tail or answer
publication appears. -/
private def publishFailureRelations (observation : PublishFailureObservation)
    (rows : List TraceRow) (baseConnections : Nat) : List Relation :=
  let publications := publicationsOf rows
  let scenarioCids := ((connectRows rows).drop baseConnections).map (fun row => row.cid)
  let controlRequest := requestRowOn rows publishControlSubject
  let failingRequest := requestRowOn rows publishSubject
  let controlAnswerRows := match controlRequest with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply)
      | none => []
    | none => []
  let markerConnection : Option Nat :=
    (publications.find? (fun (publication : Publication) =>
      scenarioCids.contains publication.cid &&
        publication.subject == publishOversizeSide && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size)).map
      (fun publication => publication.cid)
  let responderConnection : Option Nat := markerConnection
  let markerDistinct := match markerConnection, failingRequest with
    | some marker, some request =>
      marker != request.cid && scenarioCids.length == 2 &&
        scenarioCids.contains marker && scenarioCids.contains request.cid
    | _, _ => false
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
  let controlBound := match controlRequest, controlAnswerRows.head?, markerConnection with
    | some request, some answer, some marker =>
      controlAnswerRows.length == 1 && answer.reply.isNone && answer.headerSize == 0 &&
        answer.size == publishControlAnswer.size && answer.cid == marker &&
          answer.cid != request.cid && scenarioCids.length == 2 &&
            scenarioCids.contains marker
    | _, _, _ => false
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
{repr publishTail} on the responder worker connection {repr markerConnection}, bound to the \
responder's single connection {repr responderConnection} and distinct from the request \
connection = {markerDistinct}, before the failing request PUB = {markersBeforeFailing}; \
accepted client connections = {scenarioCids.length}" },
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
  controlStart : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- The control request's settlement. -/
  control : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The failing service's start result. -/
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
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
  answer : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  /-- The fault `nextFault` reported. -/
  fault : Option String
  /-- Whether a fault arrived inside the bound. -/
  faultObserved : Bool
  /-- The drain's settlement. -/
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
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
private def publishHeldFailureBody
    (gateHolder : IO.Ref (Option NatsTransport.Gate)) (port : UInt16) :
    IO PublishHeldFailureObservation := do
  withWorkerLanes "HP4" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let tag := "publish-held-failure"
      let (responder, caller) ← openPublishClients tag port responderLane callerLane
      let oversizeSub ← subscribePublishSubject callerLane tag caller publishOversizeSide
      let tailSub ← subscribePublishSubject callerLane tag caller publishTail
      let controlStart ← laneOpResult responderLane tag
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle publishGateControlService
            [publishGateControlSubject])
      match controlStart with
      | .error error => do
        let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane tag (Nats.Transport.LeanIn.Connection.close responder)
        return { controlStart := .error error, control := none, start := .error error,
                 requestIssued := false, oversizeMarker := false, tailMarker := false,
                 flushHeld := false, pendingWhileHeld := false,
                 faultHeld := false, pendingDuringFault := false,
                 oversizeAfterRequest := false, tailAfterRequest := false, answer := none,
                 fault := none, faultObserved := false, drain := none,
                 finalFault := none, finalFaultObserved := false }
      | .ok _ => do
        let control ← laneOpResult callerLane tag
          (Nats.Transport.LeanIn.Client.request caller publishGateControlSubject
            publishControlPayload (some publishRequestTimeoutMs))
        let gate ← NatsTransport.arm
        gateHolder.set (some gate)
        let startResult ← laneOpResult responderLane tag
          (withService responder fun handle =>
            Nats.Transport.LeanIn.Service.start handle publishGateService
              [publishGateSubject])
        match startResult with
        | .error error => do
          let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane tag (Nats.Transport.LeanIn.Connection.close responder)
          return { controlStart := .ok (), control := some control, start := .error error,
                   requestIssued := false, oversizeMarker := false, tailMarker := false,
                   flushHeld := false, pendingWhileHeld := false,
                   faultHeld := false, pendingDuringFault := false,
                   oversizeAfterRequest := false, tailAfterRequest := false,
                   answer := none, fault := none, faultObserved := false, drain := none,
                   finalFault := none, finalFaultObserved := false }
        | .ok running => do
          let oversizeMarker ← publishMarkerWithin tag responderLane callerLane running
            oversizeSub publishOversizeSide publishMarkerPayload
          let tailMarker ← publishMarkerWithin tag responderLane callerLane running
            tailSub publishTail publishMarkerTailPayload
          let requestTask ← laneSpawnRequest callerLane tag caller publishGateSubject
            publishRequestPayload publishRequestTimeoutMs
          let push := Runtime.sharedPush responderLane.executor
          let flushHeld ← semaphoreEnteredBefore gate.publicationEntered
            ((← IO.monoMsNow) + offsetMs publishReadyBound)
          unless flushHeld do
            throw (IO.userError "the publication gate did not report entry")
          let (drainTask, pendingWhileHeld) ← laneRun responderLane tag (fun _ =>
            liftA (singleStepContinuation
              (Nats.Transport.LeanIn.Service.Responder.drain running)))
          LeanIn.Task.Sync.Semaphore.release gate.publicationRelease push
          let faultHeld ← semaphoreEnteredBefore gate.faultEntered
            ((← IO.monoMsNow) + offsetMs publishReadyBound)
          unless faultHeld do
            throw (IO.userError "the fault callback gate did not report entry")
          let (fault, faultObserved) ← nextFaultWithin responderLane tag running
          let completionMode ← IO.getEnv completionSeamMode
          match completionMode with
          | some "complete" =>
            match ← awaitTaskBefore (offsetMs publishReadyBound) drainTask with
            | some _ => pure ()
            | none => throw (IO.userError
                "the staged-cut drain did not settle before the callback release")
          | _ => pure ()
          let (_drainWait, pendingDuringFault) ← laneRun responderLane tag (fun _ =>
            liftA (singleStepContinuation (LeanIn.Task.Async.await drainTask)))
          LeanIn.Task.Sync.Semaphore.release gate.faultRelease push
          let answer ← awaitTaskBefore (offsetMs publishObservationBound) requestTask
          let oversizeRead ← deliveryWithin callerLane tag publishDeliveryBound oversizeSub
          let tailRead ← deliveryWithin callerLane tag publishDeliveryBound tailSub
          let drain ← awaitTaskBefore (offsetMs publishObservationBound) drainTask
          let closeTask ← laneSpawnOp responderLane tag
            (Nats.Transport.LeanIn.Connection.close responder)
          let _ ← awaitTaskBefore (offsetMs publishObservationBound) closeTask
          let (finalFault, finalFaultObserved) ← nextFaultWithin responderLane tag running
          let _ ← laneOpResult callerLane tag (Nats.Transport.LeanIn.Connection.close caller)
          return { controlStart := .ok (), control := some control, start := .ok (),
                   requestIssued := true, oversizeMarker, tailMarker, flushHeld,
                   pendingWhileHeld, faultHeld, pendingDuringFault,
                   oversizeAfterRequest := oversizeRead.isSome,
                   tailAfterRequest := tailRead.isSome, answer := answer,
                   fault, faultObserved, drain, finalFault, finalFaultObserved }
    | _ => throw (IO.userError "HP4: expected two worker lanes")

/-- The HP4 relations: a control answer proves the parsed-reply detector; the
two markers prove the side detectors; the drain's continuation had not fired
while the first queued send was held; after release exactly one typed fault
arrives and the same drain is still pending while the fault callback is held;
after the callback releases, the queue ends, no tail or answer publication
appears, and the drain returns. -/
private def publishHeldFailureRelations (observation : PublishHeldFailureObservation)
    (rows : List TraceRow) (baseConnections : Nat) : List Relation :=
  let publications := publicationsOf rows
  let scenarioCids := ((connectRows rows).drop baseConnections).map (fun row => row.cid)
  let controlRequest := requestRowOn rows publishGateControlSubject
  let controlAnswerRows := match controlRequest with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply)
      | none => []
    | none => []
  let failingRequest := requestRowOn rows publishGateSubject
  let failingPublished := match failingRequest with
    | some request => publishedOnReply rows request
    | none => false
  let failingConnection : Option Nat :=
    ((rows.filterMap TraceRow.subscription).find? (fun (row : SubscribeRow) =>
      row.subject == publishGateSubject)).map (fun row => row.cid)
  let markerConnection : Option Nat :=
    (publications.find? (fun (publication : Publication) =>
      scenarioCids.contains publication.cid &&
        publication.subject == publishOversizeSide && publication.reply.isNone &&
          publication.size == publishMarkerPayload.size)).map
      (fun publication => publication.cid)
  let responderConnection : Option Nat := markerConnection
  let markerDistinct := match markerConnection, failingConnection, failingRequest with
    | some marker, some failingConn, some request =>
      failingConn == marker && marker != request.cid && scenarioCids.length == 2 &&
        scenarioCids.contains marker && scenarioCids.contains request.cid
    | _, _, _ => false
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
  let controlBound := match controlRequest, controlAnswerRows.head?, markerConnection with
    | some request, some answer, some marker =>
      controlAnswerRows.length == 1 && answer.reply.isNone && answer.headerSize == 0 &&
        answer.size == publishControlAnswer.size && answer.cid == marker &&
          answer.cid != request.cid && scenarioCids.length == 2 &&
            scenarioCids.contains marker
    | _, _, _ => false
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
{markerRowsTail.length} on {repr publishTail} on the responder worker connection \
{repr markerConnection}, which is also the failing service's connection \
{repr failingConnection} and distinct from the request connection = {markerDistinct}, \
before the request PUB = {markersBeforeRequest}; accepted client connections = \
{scenarioCids.length}" },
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
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let observation ← withSetupTag "the queued-publish scenario did not complete"
    (queuedPublishBody "publish-queued" publishSubject publishQueuedService none broker.port)
  let rows ← pollPublicationTrace broker (queuedPublishTraceReady publishSubject)
  pure (queuedPublishRelations "hp1" "Service.start" publishSubject observation rows
    baseConnections)

/-- Run HP2 on one broker. -/
private def runQueuedPublishGroup (broker : Broker) : IO (List Relation) := do
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let observation ← withSetupTag "the queue-group publication scenario did not complete"
    (queuedPublishBody "publish-group" publishGroupSubject publishGroupService
      (some publishQueueGroup) broker.port)
  let rows ← pollPublicationTrace broker (queuedPublishTraceReady publishGroupSubject)
  pure (queuedPublishRelations "hp2" "Service.startQueueGroup" publishGroupSubject
    observation rows baseConnections)

/-- Run HP3 on one limited broker. -/
private def runPublishFailure (broker : Broker) : IO (List Relation) := do
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let observation ← withSetupTag "the refused-publication scenario did not complete"
    (publishFailureBody broker.port)
  let rows ← pollFailureTrace broker publishControlSubject [publishSubject]
  pure (publishFailureRelations observation rows baseConnections)

/-- Run HP4 on one limited broker. -/
private def runPublishHeldFailure (broker : Broker) : IO (List Relation) := do
  let gateHolder ← IO.mkRef (none : Option NatsTransport.Gate)
  let baseConnections := (connectRows (traceRows (← broker.log))).length
  let observation ← withSetupTag "the held-publication scenario did not complete"
    (publishHeldFailureBody gateHolder broker.port)
  let cleanupExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  clearGate cleanupExecutor gateHolder
  let rows ← pollPublicationTrace broker heldFailureTraceReady
  pure (publishHeldFailureRelations observation rows baseConnections)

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
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  requestA : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  requestB : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)
  drain : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  closeCaller : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
  closeResponder : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)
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

private def tls7Body (port : UInt16) (caFile : System.FilePath) :
    IO Tls7Observation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tls "127.0.0.1" port { caFile := some caFile } 65536,
      connectTimeoutMs := 5000, inboxId := "tls7" }
  withWorkerLanes "TLS7" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "TLS7 responder" config
      let caller ← laneStart callerLane "TLS7 caller" config
      let recorded ← Std.Mutex.new ([] : List (String × ByteArray))
      let start ← laneOpResult responderLane "TLS7 responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle (tls7Service recorded) [tls7Subject])
      match start with
      | .error error => do
        let closeCaller ← laneOpResult callerLane "TLS7 caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let closeResponder ← laneOpResult responderLane "TLS7 responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        pure { start := .error error, requestA := none, requestB := none, drain := none,
               closeCaller := some closeCaller, closeResponder := some closeResponder,
               categories := [] }
      | .ok running => do
        let requestA ← laneOpResult callerLane "TLS7 caller"
          (Nats.Transport.LeanIn.Client.request caller tls7Subject tls7PayloadA
            (some tls7RequestTimeoutMs))
        let requestB ← laneOpResult callerLane "TLS7 caller"
          (Nats.Transport.LeanIn.Client.request caller tls7Subject tls7PayloadB
            (some tls7RequestTimeoutMs))
        let drainTask ← laneSpawnOp responderLane "TLS7 responder"
          (Nats.Transport.LeanIn.Service.Responder.drain running)
        let drain ← awaitTaskBefore (offsetMs tls7ObservationBound) drainTask
        let closeCaller ← laneOpResult callerLane "TLS7 caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let closeResponder ← laneOpResult responderLane "TLS7 responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        let categories ← recorded.atomically do return (← get)
        pure { start := .ok (), requestA := some requestA, requestB := some requestB,
               drain, closeCaller := some closeCaller, closeResponder := some closeResponder,
               categories }
    | _ => throw (IO.userError "TLS7: expected two worker lanes")

private def tls7Answered
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))
    (expected : ByteArray) : Bool :=
  match result with
  | some (.ok (.ok message)) =>
    message.payload.toByteArray == expected && message.headers == none
  | _ => false

private def tls7RenderRequest
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) : String :=
  match result with
  | none => "no request was issued"
  | some (.error error) => s!"the request was refused: {error.message}"
  | some (.ok (.error .timeout)) => "the request timed out"
  | some (.ok (.error .noResponders)) => "the request found no responders"
  | some (.ok (.error (.closed cause))) =>
    s!"the request was closed before an answer ({repr cause})"
  | some (.ok (.ok message)) =>
    s!"the request answered {message.payload.toByteArray.size} bytes"

private def tls7Relations (observation : Tls7Observation) (rows : List TraceRow)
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
  let publications := publicationsOf rows
  let requests := publications.filter (fun (publication : Publication) =>
    publication.subject == tls7Subject && publication.reply.isSome)
  let requestConnectionBound (index : Nat) (expected : ByteArray) : Bool :=
    match requests[index]? with
    | some request =>
      match request.reply with
      | some reply =>
        match publications.find? (fun (publication : Publication) =>
            publication.reply.isNone && publication.subject == reply &&
              publication.headerSize == 0 && publication.size == expected.size) with
        | some response =>
          response.cid != request.cid &&
            requests.all (fun row => row.cid == request.cid) &&
              requests.all (fun row => match row.reply with
                | some rowReply =>
                  (publications.find? (fun (publication : Publication) =>
                    publication.reply.isNone && publication.subject == rowReply &&
                      publication.headerSize == 0 &&
                        (publication.size == expectedA.size ||
                          publication.size == expectedB.size))).map
                    (fun p => p.cid) == some response.cid
                | none => false) &&
              (connectRows rows).length == 2
        | none => false
      | none => false
    | none => false
  let accepted := (connectRows rows).length
  [ { name := "tls7-start", holds := observation.start.isOk,
      detail := renderStart observation.start },
    { name := "tls7-request-a-answered",
      holds := tls7Answered observation.requestA expectedA &&
        requestConnectionBound 0 expectedA,
      detail := s!"{tls7RenderRequest observation.requestA}; the handler's answer for request A \
is {expectedA.size} bytes; the responder answer is on the responder connection distinct from the \
caller's request connection with accepted client connections = {accepted} = \
{requestConnectionBound 0 expectedA}" },
    { name := "tls7-request-b-answered",
      holds := tls7Answered observation.requestB expectedB &&
        requestConnectionBound 1 expectedB,
      detail := s!"{tls7RenderRequest observation.requestB}; the handler's answer for request B \
is {expectedB.size} bytes; the responder answer is on the responder connection distinct from the \
caller's request connection with accepted client connections = {accepted} = \
{requestConnectionBound 1 expectedB}" },
    { name := "tls7-handler-observed",
      holds := observedOk,
      detail := s!"the handler was selected for {repr (observation.categories.map (fun entry => entry.1))} \
and accepted {observation.categories.map (fun entry => entry.2.size)} payload byte(s)" },
    { name := "tls7-tls-connection",
      holds := accepted == 2 && tlsHandshakes == 2,
      detail := s!"the broker's trace carried {tlsHandshakes} TLS handshake completion(s) and \
{accepted} parsed CONNECT command(s) on the TLS listener" },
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
    let observation ← withSetupTag "the TLS7 scenario did not complete"
      (tls7Body broker.port caFile)
    let rows ← pollTraceUntil broker ((← IO.monoMsNow) + 3000) (fun rows =>
      (connectRows rows).length >= 2)
    let raw ← broker.log
    let tlsHandshakes := (raw.splitOn "TLS handshake complete").length - 1
    pure (tls7Relations observation rows tlsHandshakes)

/-- Run the TLS7 scenario and report every relation. -/
private def runTlsSelector : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let allRelations := (← runTls7) ++ (← runTlsWebSocketServiceRoutes)
    for relation in allRelations do IO.println relation.render
    let ok := allRelations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|tls"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"tls: {error}"

/-! ## WC1: one connection per worker with the service registration on it

The responder worker and caller worker each start their own public client on
their own worker lane against a real loopback broker. Each publishes a marker
on its own connection; the responder starts public `Service.start` on its
client; the caller issues one public request through its client. The broker
trace binds both markers to the two accepted connections, the service
subscription to the responder's connection, the request to the caller's
connection, and the answer to the responder's connection. -/

private def wc1MarkerRSubject : String := "wc1.marker.r"
private def wc1MarkerCSubject : String := "wc1.marker.c"
private def wc1MarkerPayload : ByteArray := "wc1 marker".toUTF8

private structure Wc1Observation where
  start : Except Nats.Transport.LeanIn.ConnectionError Unit
  request : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)

private def wc1Body (port : UInt16) (calls : Std.Mutex Nat) : IO Wc1Observation := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := "wc1" }
  withWorkerLanes "WC1" 2 fun lanes => match lanes with
    | [responderLane, callerLane] => do
      let responder ← laneStart responderLane "responder" config
      let caller ← laneStart callerLane "caller" config
      laneOp responderLane "WC1" (Nats.Transport.LeanIn.Client.publish responder
        wc1MarkerRSubject wc1MarkerPayload)
      laneOp callerLane "WC1" (Nats.Transport.LeanIn.Client.publish caller
        wc1MarkerCSubject wc1MarkerPayload)
      let startResult ← laneOpResult responderLane "responder"
        (withService responder fun handle =>
          Nats.Transport.LeanIn.Service.start handle (service calls) [serviceSubject])
      let start ← match startResult with
        | .ok _responder => pure (.ok ())
        | .error error => pure (.error error)
      let request ←
        if start.isOk then
          match ← laneOpResult callerLane "caller"
              (Nats.Transport.LeanIn.Client.request caller serviceSubject requestPayload
                (some requestTimeoutMs)) with
            | .ok result => pure (some (.ok result))
            | .error error => pure (some (.error error))
        else pure none
      match ← laneOpResult callerLane "caller" (Nats.Transport.LeanIn.Connection.close caller) with
      | .error error => throw (IO.userError s!"the caller client did not close: {error.message}")
      | .ok () => pure ()
      match ← laneOpResult responderLane "responder"
          (Nats.Transport.LeanIn.Connection.close responder) with
      | .error error =>
        throw (IO.userError s!"the responder client did not close: {error.message}")
      | .ok () => pure ()
      pure { start, request }
    | _ => throw (IO.userError "WC1: expected two worker lanes")

private def wc1Relations (observation : Wc1Observation) (calls : Nat)
    (rows : List TraceRow) : List Relation :=
  let publications := publicationsOf rows
  let rCid := traceMarkerCid rows wc1MarkerRSubject
  let cCid := traceMarkerCid rows wc1MarkerCSubject
  let accepted := connectRows rows
  let markersDistinct := match rCid, cCid with
    | some r, some c => r != c && accepted.length == 2 &&
        rows.all (fun row => row.cid == r || row.cid == c)
    | _, _ => false
  let subscriptions := subscriptionRowsFor rows serviceSubject
  let requestRows := publications.filter (fun publication =>
    publication.subject == serviceSubject && publication.reply.isSome)
  let requestRow := requestRows.head?
  let subIndex := rows.findIdx? (fun row =>
    match row.subscription with
    | some subscription =>
      subscription.subject == serviceSubject && subscription.queueGroup.isNone
    | none => false)
  let requestIndex := rows.findIdx? (fun row =>
    match row.publication with
    | some publication =>
      publication.subject == serviceSubject && publication.reply.isSome
    | none => false)
  let subHolds := match subscriptions, rCid with
    | [subscription], some r =>
      subscription.subject == serviceSubject && subscription.queueGroup.isNone &&
        subscription.cid == r &&
          (match subIndex, requestIndex with
           | some subAt, some requestAt => subAt < requestAt
           | _, _ => false)
    | _, _ => false
  let requestHolds := match requestRows, cCid, rCid with
    | [request], some c, some r =>
      request.cid == c && c != r && request.reply.isSome &&
        request.size == requestPayload.size
    | _, _, _ => false
  let answerHolds := match requestRow, rCid, cCid with
    | some request, some r, some c =>
      match request.reply with
      | some reply =>
        let answerRows := publications.filter (fun publication =>
          publication.subject == reply)
        match answerRows with
        | [answer] =>
          answer.reply.isNone && answer.headerSize == answerHeaders.encodedSize &&
            answer.size == expectedAnswer.size && answer.cid == r && r != c
        | _ => false
      | none => false
    | _, _, _ => false
  let callerOk := match observation.request with
    | some (.ok (.ok message)) =>
      message.payload.toByteArray == expectedAnswer &&
        message.headers == some answerHeaders
    | _ => false
  [ { name := "wc1-one-connection-per-worker",
      holds := observation.start.isOk && markersDistinct,
      detail := s!"{renderStart observation.start}; accepted client connections = \
{accepted.length}; marker connections R/C = {repr (rCid, cCid)}; every traced command is on \
one of those two marker connections = {markersDistinct}" },
    { name := "wc1-service-sub-on-worker-connection",
      holds := observation.start.isOk && subHolds,
      detail := s!"service subscriptions = {renderSubscribes subscriptions}; marker R \
connection = {repr rCid}; the one service SUB precedes the request PUB on R's marker \
connection = {subHolds}" },
    { name := "wc1-request-on-caller-connection",
      holds := requestHolds,
      detail := s!"request rows = {requestRows.length}; request connection must be caller \
{repr cCid} distinct from responder {repr rCid} with the request body size = {requestHolds}" },
    { name := "wc1-answer-on-responder-connection",
      holds := answerHolds && callerOk && calls == 1,
      detail := s!"answer on the responder connection with the declared block and body sizes = \
{answerHolds}; caller result has the answer bytes and header block = {callerOk}; core handler \
ran {calls} time(s)" } ]

private def runWconn : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let calls ← Std.Mutex.new (0 : Nat)
    let relations ← withBroker fun broker => do
      let observation ← withSetupTag "WC1 scenario did not complete"
        (wc1Body broker.port calls)
      let rows ← pollTrace broker serviceSubject 3000
      let count ← calls.atomically do return (← get)
      pure (wc1Relations observation count rows)
    for relation in relations do IO.println relation.render
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|wconn"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"wconn: {error}"

/-! ## WC3: service topology across workers

Queue-group registrations on separate worker connections load-balance one
delivery per message; separate subscriptions fan out to every worker; an
ordered service stays on one worker's connection; stopping one worker closes
only its connection while the remaining worker keeps serving. -/

private def wc3aSubject : String := "wc3a.queue"
private def wc3aGroup : String := "wc3a-group"
private def wc3aSuffix1 : ByteArray := " | w1a".toUTF8
private def wc3aSuffix2 : ByteArray := " | w2-fanout".toUTF8
private def wc3aPayloads : List ByteArray :=
  ["wc3a-1", "wc3a-2", "wc3a-3", "wc3a-4"].map (fun text => text.toUTF8)

private def wc3bSubject : String := "wc3b.fanout"
private def wc3bPayload : ByteArray := "wc3b-request".toUTF8
private def wc3bSuffix1 : ByteArray := " | w1b".toUTF8
private def wc3bSuffix2 : ByteArray := " | w2-fanout".toUTF8

private def wc3cSubject : String := "wc3c.ordered"
private def wc3cSuffix : ByteArray := " | ordered".toUTF8
private def wc3cPayloads : List ByteArray :=
  ["wc3c-1", "wc3c-2", "wc3c-3"].map (fun text => text.toUTF8)

private def wc3dOne : String := "wc3d.one"
private def wc3dTwo : String := "wc3d.two"
private def wc3dMarkerW1 : String := "wc3d.w1.marker"
private def wc3dMarkerW2 : String := "wc3d.w2.marker"
private def wc3dReply : String := "wc3d.reply"
private def wc3dPayload : ByteArray := "wc3d request".toUTF8
private def wc3dSuffix : ByteArray := " | wc3d".toUTF8
private def wc3dExpected : ByteArray := wc3dPayload ++ wc3dSuffix
private def wc3MarkerPayload : ByteArray := "wc3 marker".toUTF8
private def wc3RequestTimeoutMs : Nat := 10000

private def wc3SimpleHandler (subject : String) (suffix : ByteArray)
    (entries : Std.Mutex Nat) (recorded : Std.Mutex (List ByteArray)) :
    Nats.Service.Handler where
  subject := subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ suffix }
  respond := fun payload _ _ => do
    entries.atomically do modify fun count => count + 1
    recorded.atomically do set ((← get) ++ [payload])
    pure ⟨{ headers := none, bytes := payload ++ suffix }, rfl⟩

private def wc3SingleService (subject : String) (handler : Nats.Service.Handler)
    (handlerSubject : handler.subject = subject) : Nats.Service.Service where
  handlerFor := fun key => if key = subject then some handler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hk : key = subject
    · simp [hk] at h
      cases h
      rw [hk]
      exact handlerSubject
    · simp [hk] at h

private def wc3StartClient (lane : WorkerLane) (tag : String) (port : UInt16)
    (inbox : String) : IO ClientSession := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := inbox }
  laneStart lane tag config

private def wc3PublishMarker (lane : WorkerLane) (tag : String)
    (client : Nats.Transport.LeanIn.Client) (subject : String) : IO Unit :=
  laneOp lane tag (Nats.Transport.LeanIn.Client.publish client subject wc3MarkerPayload)

private def wc3aRelations (rows : List TraceRow) (w1Entries w2Entries : Nat)
    (results : List (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    List Relation :=
  let publications := publicationsOf rows
  let w1Cid := traceMarkerCid rows "wc3a.w1.marker"
  let w2Cid := traceMarkerCid rows "wc3a.w2.marker"
  let cCid := traceMarkerCid rows "wc3a.c.marker"
  let accepted := connectRows rows
  let subscriptions := subscriptionRowsFor rows wc3aSubject
  let subscriptionsHolds := match w1Cid, w2Cid, cCid with
    | some w1, some w2, some c =>
      accepted.length == 3 && w1 != w2 && w1 != c && w2 != c &&
        rows.all (fun row => row.cid == w1 || row.cid == w2 || row.cid == c) &&
        subscriptions.length == 2 &&
        subscriptions.all (fun row => row.subject == wc3aSubject &&
          row.queueGroup == some wc3aGroup) &&
        subscriptions.any (fun row => row.cid == w1) &&
        subscriptions.any (fun row => row.cid == w2)
    | _, _, _ => false
  let requests := publications.filter (fun publication =>
    publication.subject == wc3aSubject && publication.reply.isSome)
  let requestAt (index : Nat) : Bool :=
    match wc3aPayloads[index]?, requests[index]?, results[index]? with
    | some payload, some request, some result =>
      request.size == payload.size &&
        match request.reply with
        | some reply =>
          let responses := publications.filter (fun publication =>
            publication.subject == reply)
          responses.length == 1 &&
            match responses.head? with
            | some response =>
              response.reply.isNone && response.headerSize == 0 &&
                match w1Cid, w2Cid, cCid, result with
                | some w1, some w2, some c, .ok (.ok message) =>
                  response.cid != c &&
                    message.headers.isNone &&
                    ((message.payload.toByteArray == payload ++ wc3aSuffix1 &&
                        response.size == (payload ++ wc3aSuffix1).size &&
                          response.cid == w1) ||
                      (message.payload.toByteArray == payload ++ wc3aSuffix2 &&
                        response.size == (payload ++ wc3aSuffix2).size &&
                          response.cid == w2))
                | _, _, _, _ => false
            | none => false
        | none => false
    | _, _, _ => false
  let deliveriesHold := results.length == wc3aPayloads.length &&
    requests.length == wc3aPayloads.length &&
    (List.range wc3aPayloads.length).all requestAt &&
    w1Entries + w2Entries == wc3aPayloads.length
  let renderResult :
      Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult → String
    | .ok result => renderRequest (some result)
    | .error error => s!"the request failed: {error.message}"
  [ { name := "wc3a-subscriptions-on-worker-connections",
      holds := subscriptionsHolds,
      detail := s!"accepted client connections = {accepted.length}; marker connections \
W1/W2/C = {repr (w1Cid, w2Cid, cCid)}; queue-group SUBs = \
{renderSubscribes subscriptions}; both queue \
group SUB rows are on the two worker marker connections = {subscriptionsHolds}" },
    { name := "wc3a-one-delivery-per-message",
      holds := deliveriesHold,
      detail := s!"handler entries W1/W2 = {w1Entries}/{w2Entries}; requests settled = \
{repr (results.map renderResult)}; each request's own reply field has one answer on the \
worker connection that handled it and the total entries equal the four messages = \
{deliveriesHold}" } ]

private def wc3bRelations (rows : List TraceRow) (w1Entries w2Entries : Nat)
    (recorded1 recorded2 : List ByteArray)
    (result : Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    List Relation :=
  let publications := publicationsOf rows
  let w1Cid := traceMarkerCid rows "wc3b.w1.marker"
  let w2Cid := traceMarkerCid rows "wc3b.w2.marker"
  let cCid := traceMarkerCid rows "wc3b.c.marker"
  let accepted := connectRows rows
  let subscriptions := subscriptionRowsFor rows wc3bSubject
  let subscriptionsHolds := match w1Cid, w2Cid, cCid with
    | some w1, some w2, some c =>
      accepted.length == 3 && w1 != w2 && w1 != c && w2 != c &&
        rows.all (fun row => row.cid == w1 || row.cid == w2 || row.cid == c) &&
        subscriptions.length == 2 &&
        subscriptions.all (fun row => row.subject == wc3bSubject &&
          row.queueGroup.isNone) &&
        subscriptions.any (fun row => row.cid == w1) &&
        subscriptions.any (fun row => row.cid == w2)
    | _, _, _ => false
  let requestRow := requestRowOn rows wc3bSubject
  let responseRows := match requestRow with
    | some request => match request.reply with
      | some reply => publications.filter (fun (publication : Publication) =>
          publication.subject == reply && publication.reply.isNone)
      | none => []
    | none => []
  let responseOn (cid : Option Nat) (expected : ByteArray) : Bool :=
    match cid with
    | some actualCid => responseRows.any (fun response =>
        response.cid == actualCid && response.headerSize == 0 &&
          response.size == expected.size)
    | none => false
  let responsesBound := match w1Cid, w2Cid, cCid with
    | some w1, some w2, some c =>
      responseRows.length == 2 && w1 != c && w2 != c &&
        responseOn (some w1) (wc3bPayload ++ wc3bSuffix1) &&
        responseOn (some w2) (wc3bPayload ++ wc3bSuffix2)
    | _, _, _ => false
  let recordedBound := recorded1 == [wc3bPayload] && recorded2 == [wc3bPayload]
  let callerOk := match result with
    | some (.ok (.ok message)) =>
      message.headers.isNone &&
        (message.payload.toByteArray == wc3bPayload ++ wc3bSuffix1 ||
          message.payload.toByteArray == wc3bPayload ++ wc3bSuffix2)
    | _ => false
  [ { name := "wc3b-fanout-subscriptions-on-worker-connections",
      holds := subscriptionsHolds,
      detail := s!"accepted client connections = {accepted.length}; marker connections \
W1/W2/C = {repr (w1Cid, w2Cid, cCid)}; fan-out SUBs = \
{renderSubscribes subscriptions}; both separate \
subscriptions are on the worker marker connections = {subscriptionsHolds}" },
    { name := "wc3b-fanout-reaches-every-worker",
      holds := w1Entries == 1 && w2Entries == 1 && recordedBound && responsesBound &&
        w1Cid != w2Cid && callerOk,
      detail := s!"handler entries W1/W2 = {w1Entries}/{w2Entries}; recorded payloads = \
{repr (recorded1, recorded2)}; two answer publications on the request reply with each \
worker's declared size on its own connection = {responsesBound}; caller result carries one \
exact worker answer = {callerOk}" } ]

private def wc3cRelations (rows : List TraceRow) (recorded : List ByteArray)
    (results : List (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)) :
    List Relation :=
  let publications := publicationsOf rows
  let w1Cid := traceMarkerCid rows "wc3c.w1.marker"
  let cCid := traceMarkerCid rows "wc3c.c.marker"
  let accepted := connectRows rows
  let subscriptions := subscriptionRowsFor rows wc3cSubject
  let connectionHolds := match w1Cid, cCid with
    | some w1, some c =>
      accepted.length == 2 && w1 != c &&
        rows.all (fun row => row.cid == w1 || row.cid == c) &&
        subscriptions.length == 1 &&
        subscriptions.all (fun row => row.subject == wc3cSubject &&
          row.queueGroup.isNone && row.cid == w1)
    | _, _ => false
  let requests := publications.filter (fun publication =>
    publication.subject == wc3cSubject && publication.reply.isSome)
  let answerAt (index : Nat) : Bool :=
    match wc3cPayloads[index]?, requests[index]?, results[index]? with
    | some payload, some request, some result =>
      let expected := payload ++ wc3cSuffix
      request.size == payload.size &&
        match request.reply, w1Cid, result with
        | some reply, some w1, .ok (.ok message) =>
          message.headers.isNone && message.payload.toByteArray == expected &&
            (publications.filter (fun publication =>
                publication.subject == reply && publication.reply.isNone &&
                  publication.cid == w1 && publication.headerSize == 0 &&
                    publication.size == expected.size)).length == 1
        | _, _, _ => false
    | _, _, _ => false
  let orderedHolds := recorded == wc3cPayloads &&
    results.length == wc3cPayloads.length &&
    requests.length == wc3cPayloads.length &&
    (List.range wc3cPayloads.length).all answerAt
  [ { name := "wc3c-single-worker-connection",
      holds := connectionHolds,
      detail := s!"accepted client connections = {accepted.length}; marker connections \
W1/C = {repr (w1Cid, cCid)}; ordered service SUBs = \
{renderSubscribes subscriptions}; one SUB on W1's \
marker connection distinct from the caller = {connectionHolds}" },
    { name := "wc3c-ordered-delivery-in-order",
      holds := connectionHolds && orderedHolds,
      detail := s!"W1 handler recorded payloads {repr recorded}; three requests in order with \
their answers on W1's connection with declared sizes and exact caller bytes = \
{orderedHolds}" } ]

private def peerMarkerCid (events : List String) (subject : String) : Option Nat :=
  (events.filterMap fun event =>
    match event.splitOn "|" with
    | ["PUB", cidText, actual, _size, _hex] =>
      if actual == subject then cidText.toNat? else none
    | _ => none).head?

private def peerSubscriptionCids (events : List String) (subject : String) : List Nat :=
  events.filterMap fun event =>
    match event.splitOn "|" with
    | ["SUB", cidText, actual, _sid] =>
      if actual == subject then cidText.toNat? else none
    | _ => none

private def peerHasEof (events : List String) (cid : Nat) : Bool :=
  events.contains s!"EOF|{cid}"

private def peerPublicationMatchesBody (events : List String) (subject : String)
    (cid : Nat) (expected : ByteArray) : Bool :=
  let rendered := Nats.Wire.hexOf expected
  events.any fun event =>
    match event.splitOn "|" with
    | ["PUB", cidText, actual, sizeText, body] =>
      actual == subject && cidText.toNat? == some cid &&
        sizeText.toNat? == some expected.size && body == rendered
    | ["HPUB", cidText, actual, headerText, totalText, body] =>
      actual == subject && cidText.toNat? == some cid &&
        headerText.toNat? == some 0 && totalText.toNat? == some expected.size &&
          body == rendered
    | _ => false

private def peerPublicationExistsOn (events : List String) (subject : String) : Bool :=
  events.any fun event =>
    match event.splitOn "|" with
    | "PUB" :: _cid :: actual :: _ => actual == subject
    | "HPUB" :: _cid :: actual :: _ => actual == subject
    | _ => false

private def wc3aScenario : IO (List Relation) := do
  withBroker fun broker => do
    let w1Entries ← Std.Mutex.new (0 : Nat)
    let w2Entries ← Std.Mutex.new (0 : Nat)
    let recorded1 ← Std.Mutex.new ([] : List ByteArray)
    let recorded2 ← Std.Mutex.new ([] : List ByteArray)
    withWorkerLanes "WC3a" 3 fun lanes => match lanes with
      | [w1Lane, w2Lane, cLane] => do
        let w1 ← wc3StartClient w1Lane "wc3a w1" broker.port "wc3a-w1"
        let w2 ← wc3StartClient w2Lane "wc3a w2" broker.port "wc3a-w2"
        let caller ← wc3StartClient cLane "wc3a caller" broker.port "wc3a-caller"
        wc3PublishMarker w1Lane "wc3a w1" w1 "wc3a.w1.marker"
        wc3PublishMarker w2Lane "wc3a w2" w2 "wc3a.w2.marker"
        wc3PublishMarker cLane "wc3a caller" caller "wc3a.c.marker"
        match ← laneOpResult w1Lane "wc3a w1"
            (withService w1 fun handle =>
              Nats.Transport.LeanIn.Service.startQueueGroup handle
                (wc3SingleService wc3aSubject
                  (wc3SimpleHandler wc3aSubject wc3aSuffix1 w1Entries recorded1) rfl)
                [wc3aSubject] wc3aGroup) with
        | .error error => throw (IO.userError s!"wc3a w1 start failed: {error.message}")
        | .ok _ => pure ()
        match ← laneOpResult w2Lane "wc3a w2"
            (withService w2 fun handle =>
              Nats.Transport.LeanIn.Service.startQueueGroup handle
                (wc3SingleService wc3aSubject
                  (wc3SimpleHandler wc3aSubject wc3aSuffix2 w2Entries recorded2) rfl)
                [wc3aSubject] wc3aGroup) with
        | .error error => throw (IO.userError s!"wc3a w2 start failed: {error.message}")
        | .ok _ => pure ()
        let mut results := []
        for payload in wc3aPayloads do
          let result ← laneOpResult cLane "wc3a caller"
            (Nats.Transport.LeanIn.Client.request caller wc3aSubject payload
              (some wc3RequestTimeoutMs))
          results := results ++ [result]
        let rows ← pollTraceUntil broker ((← IO.monoMsNow) + 3000) (fun rows =>
          let publications := publicationsOf rows
          let requests := publications.filter (fun publication =>
            publication.subject == wc3aSubject && publication.reply.isSome)
          requests.length >= wc3aPayloads.length &&
            requests.all (fun request =>
              match request.reply with
              | some reply => publications.any (fun publication =>
                  publication.subject == reply)
              | none => false))
        let _ ← laneOpResult cLane "wc3a caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult w1Lane "wc3a w1" (Nats.Transport.LeanIn.Connection.close w1)
        let _ ← laneOpResult w2Lane "wc3a w2" (Nats.Transport.LeanIn.Connection.close w2)
        let entries1 ← w1Entries.atomically do return (← get)
        let entries2 ← w2Entries.atomically do return (← get)
        pure (wc3aRelations rows entries1 entries2 results)
      | _ => throw (IO.userError "WC3a: expected three worker lanes")

private def wc3bScenario : IO (List Relation) := do
  withBroker fun broker => do
    let w1Entries ← Std.Mutex.new (0 : Nat)
    let w2Entries ← Std.Mutex.new (0 : Nat)
    let recorded1 ← Std.Mutex.new ([] : List ByteArray)
    let recorded2 ← Std.Mutex.new ([] : List ByteArray)
    withWorkerLanes "WC3b" 3 fun lanes => match lanes with
      | [w1Lane, w2Lane, cLane] => do
        let w1 ← wc3StartClient w1Lane "wc3b w1" broker.port "wc3b-w1"
        let w2 ← wc3StartClient w2Lane "wc3b w2" broker.port "wc3b-w2"
        let caller ← wc3StartClient cLane "wc3b caller" broker.port "wc3b-caller"
        wc3PublishMarker w1Lane "wc3b w1" w1 "wc3b.w1.marker"
        wc3PublishMarker w2Lane "wc3b w2" w2 "wc3b.w2.marker"
        wc3PublishMarker cLane "wc3b caller" caller "wc3b.c.marker"
        match ← laneOpResult w1Lane "wc3b w1"
            (withService w1 fun handle =>
              Nats.Transport.LeanIn.Service.start handle
                (wc3SingleService wc3bSubject
                  (wc3SimpleHandler wc3bSubject wc3bSuffix1 w1Entries recorded1) rfl)
                [wc3bSubject]) with
        | .error error => throw (IO.userError s!"wc3b w1 start failed: {error.message}")
        | .ok _ => pure ()
        match ← laneOpResult w2Lane "wc3b w2"
            (withService w2 fun handle =>
              Nats.Transport.LeanIn.Service.start handle
                (wc3SingleService wc3bSubject
                  (wc3SimpleHandler wc3bSubject wc3bSuffix2 w2Entries recorded2) rfl)
                [wc3bSubject]) with
        | .error error => throw (IO.userError s!"wc3b w2 start failed: {error.message}")
        | .ok _ => pure ()
        let result ← laneOpResult cLane "wc3b caller"
          (Nats.Transport.LeanIn.Client.request caller wc3bSubject wc3bPayload
            (some wc3RequestTimeoutMs))
        let rows ← pollTraceUntil broker ((← IO.monoMsNow) + 3000) (fun rows =>
          let publications := publicationsOf rows
          match publications.find? (fun publication =>
              publication.subject == wc3bSubject && publication.reply.isSome) with
          | some request => match request.reply with
            | some reply => (publications.filter (fun publication =>
                publication.subject == reply)).length >= 2
            | none => false
          | none => false)
        let _ ← laneOpResult cLane "wc3b caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult w1Lane "wc3b w1" (Nats.Transport.LeanIn.Connection.close w1)
        let _ ← laneOpResult w2Lane "wc3b w2" (Nats.Transport.LeanIn.Connection.close w2)
        let entries1 ← w1Entries.atomically do return (← get)
        let entries2 ← w2Entries.atomically do return (← get)
        let recs1 ← recorded1.atomically do return (← get)
        let recs2 ← recorded2.atomically do return (← get)
        pure (wc3bRelations rows entries1 entries2 recs1 recs2 (some result))
      | _ => throw (IO.userError "WC3b: expected three worker lanes")

private def wc3cScenario : IO (List Relation) := do
  withBroker fun broker => do
    let entries ← Std.Mutex.new (0 : Nat)
    let recorded ← Std.Mutex.new ([] : List ByteArray)
    withWorkerLanes "WC3c" 2 fun lanes => match lanes with
      | [w1Lane, cLane] => do
        let w1 ← wc3StartClient w1Lane "wc3c w1" broker.port "wc3c-w1"
        let caller ← wc3StartClient cLane "wc3c caller" broker.port "wc3c-caller"
        wc3PublishMarker w1Lane "wc3c w1" w1 "wc3c.w1.marker"
        wc3PublishMarker cLane "wc3c caller" caller "wc3c.c.marker"
        match ← laneOpResult w1Lane "wc3c w1"
            (withService w1 fun handle =>
              Nats.Transport.LeanIn.Service.start handle
                (wc3SingleService wc3cSubject
                  (wc3SimpleHandler wc3cSubject wc3cSuffix entries recorded) rfl)
                [wc3cSubject]) with
        | .error error => throw (IO.userError s!"wc3c w1 start failed: {error.message}")
        | .ok _ => pure ()
        let mut results := []
        for payload in wc3cPayloads do
          let result ← laneOpResult cLane "wc3c caller"
            (Nats.Transport.LeanIn.Client.request caller wc3cSubject payload
              (some wc3RequestTimeoutMs))
          results := results ++ [result]
        let rows ← pollTraceUntil broker ((← IO.monoMsNow) + 3000) (fun rows =>
          let publications := publicationsOf rows
          let requests := publications.filter (fun publication =>
            publication.subject == wc3cSubject && publication.reply.isSome)
          requests.length >= wc3cPayloads.length &&
            requests.all (fun request =>
              match request.reply with
              | some reply => publications.any (fun publication =>
                  publication.subject == reply)
              | none => false))
        let _ ← laneOpResult cLane "wc3c caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult w1Lane "wc3c w1" (Nats.Transport.LeanIn.Connection.close w1)
        let recs ← recorded.atomically do return (← get)
        pure (wc3cRelations rows recs results)
      | _ => throw (IO.userError "WC3c: expected two worker lanes")

private partial def awaitMutexValueBefore {α : Type} (deadline : Nat)
    (cell : Std.Mutex (Option α)) : IO (Option α) := do
  match ← cell.atomically do return (← get) with
  | some value => pure (some value)
  | none =>
    if (← IO.monoMsNow) ≥ deadline then pure none
    else do
      IO.sleep 5
      awaitMutexValueBefore deadline cell

private def wc3dTerminalClosed (event : Nats.Transport.LeanIn.ReconnectEvent) : Bool :=
  match event.status with
  | .closed (some (.transport (.transport .closed))) _ => true
  | _ => false

private def renderWc3dStatus : Nats.Transport.LeanIn.ReconnectStatus → String
  | .reconnecting attempt _ => s!"reconnecting({attempt})"
  | .reconnected => "reconnected"
  | .closed cause attempts =>
    let causeText := match cause with
      | some (.transport (.transport .closed)) => "some(.transport(.transport.closed))"
      | some _ => "some(other)"
      | none => "none"
    s!"closed(cause={causeText}, attempts={attempts})"

private def renderWc3dEvent : Option Nats.Transport.LeanIn.ReconnectEvent → String
  | none => "none"
  | some event =>
    s!"some(status={renderWc3dStatus event.status}, \
coalescedEvents={event.coalescedEvents}, coalescedOverflow={event.coalescedOverflow})"

private def wc3dRelations (events : List String) (entries : Nat) (delivered : Bool)
    (terminal : Option Nats.Transport.LeanIn.ReconnectEvent)
    (lateEvent : Option Nats.Transport.LeanIn.ReconnectEvent) : List Relation :=
  let accepted := peerConnectCids events
  let w1Cid := peerMarkerCid events wc3dMarkerW1
  let w2Cid := peerMarkerCid events wc3dMarkerW2
  let sub1 := peerSubscriptionCids events wc3dOne
  let sub2 := peerSubscriptionCids events wc3dTwo
  let subBound := match w1Cid, w2Cid with
    | some w1, some w2 => sub1 == [w1] && sub2 == [w2]
    | _, _ => false
  let terminalHolds := match terminal with
    | some event =>
      wc3dTerminalClosed event && event.coalescedEvents == 0 &&
        !event.coalescedOverflow && lateEvent.isNone
    | none => false
  let stopHolds := match w1Cid, w2Cid with
    | some w1, some w2 =>
      accepted.length == 2 && w1 != w2 &&
        accepted.contains w1 && accepted.contains w2 &&
        peerHasEof events w2 && !peerHasEof events w1 && subBound && terminalHolds
    | _, _ => false
  let servesHolds := match w1Cid with
    | some w1 =>
      stopHolds && delivered && entries == 1 && accepted.length == 2 &&
        !peerHasEof events w1 &&
        peerPublicationMatchesBody events wc3dReply w1 wc3dExpected
    | none => false
  [ { name := "wc3d-stop-closes-only-that-connection",
      holds := stopHolds,
      detail := s!"accepted peer connections = {repr accepted}; marker connections W1/W2 = \
{repr (w1Cid, w2Cid)}; SUB rows on marker connections = {subBound}; EOF W2 marker = \
{repr (w2Cid.map fun cid => peerHasEof events cid)}, EOF W1 marker = \
{repr (w1Cid.map fun cid => peerHasEof events cid)}; terminal event = \
{renderWc3dEvent terminal}; later event = {renderWc3dEvent lateEvent}; \
stopping W2 closed only W2's connection with a typed closed exit = {stopHolds}" },
    { name := "wc3d-remaining-worker-serves",
      holds := servesHolds,
      detail := s!"W2 stop-only closure observed = {stopHolds}; request delivered = \
{delivered}; W1 handler entries = {entries}; accepted peer connections = \
{accepted.length}; W1 marker EOF = \
{repr (w1Cid.map fun cid => peerHasEof events cid)}; W1 answer publication on its connection \
with subject \
{repr wc3dReply} and the expected body = {servesHolds}" } ]

private def runWc3d : IO (List Relation) := do
  let entries ← Std.Mutex.new (0 : Nat)
  let recorded ← Std.Mutex.new ([] : List ByteArray)
  withPeerHost "WC3d" fun hooks host peer => do
    let w1Lane ← WorkerLane.start "WC3d W1"
    let w2Lane ← WorkerLane.start "WC3d W2"
    withWorkerCleanup "WC3d" [w1Lane, w2Lane] do
      let w1 ← laneStart w1Lane "wc3d w1"
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
          inboxId := "wc3d-w1" }
      let w2 ← laneStart w2Lane "wc3d w2"
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
          inboxId := "wc3d-w2" }
      wc3PublishMarker w1Lane "wc3d w1" w1 wc3dMarkerW1
      wc3PublishMarker w2Lane "wc3d w2" w2 wc3dMarkerW2
      match ← laneOpResult w1Lane "wc3d w1"
          (withService w1 fun handle =>
            Nats.Transport.LeanIn.Service.start handle
              (wc3SingleService wc3dOne
                (wc3SimpleHandler wc3dOne wc3dSuffix entries recorded) rfl)
              [wc3dOne]) with
      | .error error => throw (IO.userError s!"wc3d w1 start failed: {error.message}")
      | .ok _ => pure ()
      let entries2 ← Std.Mutex.new (0 : Nat)
      let recorded2 ← Std.Mutex.new ([] : List ByteArray)
      match ← laneOpResult w2Lane "wc3d w2"
          (withService w2 fun handle =>
            Nats.Transport.LeanIn.Service.start handle
              (wc3SingleService wc3dTwo
                (wc3SimpleHandler wc3dTwo wc3dSuffix entries2 recorded2) rfl)
              [wc3dTwo]) with
      | .error error => throw (IO.userError s!"wc3d w2 start failed: {error.message}")
      | .ok _ => pure ()
      let events0 ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound)
        (fun events => hasSubscription events wc3dOne && hasSubscription events wc3dTwo)
      let terminalEvent ← Std.Mutex.new
        (none : Option Nats.Transport.LeanIn.ReconnectEvent)
      let terminalHook : IO Unit := do
        match ← Nats.Transport.LeanIn.Connection.nextReconnectEvent? w2 with
        | some event => terminalEvent.atomically do set (some event)
        | none => pure ()
      laneRun w2Lane "wc3d w2" (fun _ =>
        liftIO (Nats.Transport.LeanIn.Connection.onTerminal w2 terminalHook))
      w2Lane.stopExecutor
      let w2Cid := peerMarkerCid events0 wc3dMarkerW2
      match w2Cid with
      | some cid =>
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound)
          (fun events => peerHasEof events cid)
        pure ()
      | none => pure ()
      let terminal ← awaitMutexValueBefore ((← IO.monoMsNow) + drainEventBound)
        terminalEvent
      let lateEvent ← match terminal with
        | some _ => Nats.Transport.LeanIn.Connection.nextReconnectEvent? w2
        | none => pure none
      let delivered ← peerRun host "WC3d" fun _ =>
        NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks
          wc3dOne wc3dReply wc3dPayload
      let events ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + drainEventBound)
        (fun events => peerPublicationExistsOn events wc3dReply)
      match ← laneOpResult w1Lane "wc3d w1" (Nats.Transport.LeanIn.Connection.close w1) with
      | .error error => throw (IO.userError s!"wc3d w1 close failed: {error.message}")
      | .ok () => pure ()
      let handlerEntries ← entries.atomically do return (← get)
      pure (wc3dRelations events handlerEntries delivered terminal lateEvent)

private def runTopology : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let relations := (← withSetupTag "WC3a did not complete" wc3aScenario) ++
      (← withSetupTag "WC3b did not complete" wc3bScenario) ++
        (← withSetupTag "WC3c did not complete" wc3cScenario) ++
          (← withSetupTag "WC3d did not complete" runWc3d)
    for relation in relations do IO.println relation.render
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|topology"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"topology: {error}"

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

/-! ## The `service-handle` selector (SH1–SH2)

The `service-handle` selector drives the public Service handle surface: the
per-handle `Service.Config` defaults (`clientDefaults`, `subscriptionOptions`,
`queueGroup`), `Service.config` and `Service.client`, `Responder.client`, the
queued-publication defaults of `respondWithPublish`, worker-bound creation and
operations, and `Service.drain`/`Service.close` isolation. The broker scenarios
observe structured deliveries and the parsed broker trace; the controlled peer
scenarios observe parsed `SUB`/`UNSUB`/`PUB` events, scripted deliveries and
connection ends. Every waiter is bounded by a watchdog and no relation is an
elapsed-time observation. -/

private def shStartBound : Std.Time.Millisecond.Offset := 10000
private def shDrainBound : Std.Time.Millisecond.Offset := 10000
private def shDeliveryBound : Std.Time.Millisecond.Offset := 5000
private def shEventBound : Nat := 5000
private def shTraceBoundMs : Nat := 3000
private def shQuietWindowMs : Nat := 300
private def shRequestTimeoutMs : Nat := 5000

private def shConnectionConfig (port : UInt16) (inbox : String) :
    Nats.Transport.LeanIn.Connection.Config :=
  { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000, inboxId := inbox }

private def shRequireResult {α : Type} (tag : String)
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : IO α := do
  match result with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error.message}")

private def shWrongWorker {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .wrongWorker => true
  | _ => false

private def shWorkerUnbound {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .workerUnbound => true
  | _ => false

private def shHandleClosed {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .handleClosed => true
  | _ => false

private def shOkUnit (result : Except Nats.Transport.LeanIn.ConnectionError Unit) : Bool :=
  match result with
  | .ok () => true
  | _ => false

private def shHeaderBlock (pairs : List (String × String)) : Nats.Headers.HeaderBlock :=
  match Nats.Headers.HeaderBlock.fromPairs (pairs.map (fun (key, value) =>
      (Nats.Wire.viewOfString key, Nats.Wire.viewOfString value))) with
  | .ok block => block
  | .error _ => {}

private def shMessageMatches (message : Option Nats.Msg) (subject : String)
    (headers : Option Nats.Headers.HeaderBlock) (payload : ByteArray) : Bool :=
  match message with
  | none => false
  | some msg =>
    msg.headers == headers && msg.payload.toByteArray == payload &&
      Nats.Wire.viewText? msg.subject == some subject

private def shServiceDefaultsMatch (config : Nats.Transport.LeanIn.Service.Config)
    (headers : Nats.Headers.HeaderBlock) (subjectPrefixValue : Option String) : Bool :=
  config.clientDefaults.defaultHeaders == headers &&
    config.clientDefaults.subjectPrefix == subjectPrefixValue

private def shClientDefaultsMatch (config : Nats.Transport.LeanIn.Client.Config)
    (headers : Nats.Headers.HeaderBlock) (subjectPrefixValue : Option String) : Bool :=
  config.defaultHeaders == headers && config.subjectPrefix == subjectPrefixValue

private def shServiceConfig (headers : Nats.Headers.HeaderBlock)
    (subjectPrefixValue : Option String) : Nats.Transport.LeanIn.Service.Config :=
  { clientDefaults := { defaultHeaders := headers,
                        subjectPrefix := subjectPrefixValue } }

private structure ShPeerSub where
  cid : Nat
  subject : String
  sid : String

private def shPeerSubs (events : List String) : List ShPeerSub :=
  events.filterMap fun event =>
    match event.splitOn "|" with
    | ["SUB", cidText, subject, sid] =>
      match cidText.toNat? with
      | some cid => some { cid, subject, sid }
      | none => none
    | _ => none

private def shPeerSubFor (events : List String) (subject : String) : Option ShPeerSub :=
  (shPeerSubs events).find? fun row => row.subject == subject

private def shPeerSubCount (events : List String) (subject : String) : Nat :=
  ((shPeerSubs events).filter fun row => row.subject == subject).length

private def shPeerUnsubbed (events : List String) (cid : Nat) (sid : String) : Bool :=
  events.contains s!"UNSUB|{cid}|{sid}"

private def shPeerEof (events : List String) (cid : Nat) : Bool :=
  events.contains s!"EOF|{cid}"

private def shPeerPubMatches (events : List String) (subject : String)
    (expected : ByteArray) : Bool :=
  let rendered := Nats.Wire.hexOf expected
  events.any fun event =>
    match event.splitOn "|" with
    | ["PUB", _cid, actual, _size, body] =>
      actual == subject && body == rendered
    | ["HPUB", _cid, actual, _headerSize, _total, body] =>
      actual == subject && body == rendered
    | _ => false

private partial def shPeerDeliver (host : WorkerLane) (tag : String)
    (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer) (hooks : Runtime.Hooks)
    (subject reply : String) (payload : ByteArray) (deadline : Nat) : IO Bool := do
  let delivered ← peerRun host tag (fun _ =>
    NatsTransportLeanInTest.ServicePeers.RecordingPeer.deliver peer hooks subject reply payload)
  if delivered then pure true
  else if (← IO.monoMsNow) ≥ deadline then pure false
  else do
    IO.sleep 5
    shPeerDeliver host tag peer hooks subject reply payload deadline

private def shPollPeerQuiet (peer : NatsTransportLeanInTest.ServicePeers.RecordingPeer)
    (milliseconds : Nat) : IO (List String) := do
  awaitPeerEventsUntil peer ((← IO.monoMsNow) + milliseconds) (fun _ => false)

private structure ShTraceSub where
  cid : Nat
  queueGroup : Option String
  sid : Option String
  deriving Repr

private def shTraceSubRows (rows : List TraceRow) (subject : String) : List ShTraceSub :=
  rows.filterMap fun row =>
    match row.subscription with
    | none => none
    | some sub =>
      if sub.subject != subject then none
      else
        let sid : Option String :=
          match row.text.dropPrefix? "<<- [SUB " with
          | some inner =>
            match inner.dropSuffix? "]" with
            | some fields =>
              match (spaceTokens fields.toString).reverse with
              | last :: _ => some last
              | [] => none
            | none => none
          | none => none
        some { cid := sub.cid, queueGroup := sub.queueGroup, sid := sid }

private partial def shDriveUnbound {α : Type} (lane : WorkerLane)
    (pending : Std.Mutex (List LeanIn.Task.Item))
    (result : Std.Mutex (Option (Except Nats.Transport.LeanIn.ConnectionError α))) :
    Nat → IO (Except Nats.Transport.LeanIn.ConnectionError α)
  | 0 => throw (IO.userError "service-handle: the unbound operation did not settle within the watchdog")
  | fuel + 1 => do
    match ← result.atomically do return (← get) with
    | some value => pure value
    | none => do
      let items ← pending.atomically do
        let items ← get
        set ([] : List LeanIn.Task.Item)
        return items
      for item in items do
        try item.fire catch _ => pure ()
      let _ ← lane.submit fun _ => (pure () : Task.EAsync IO.Error Unit)
      match ← result.atomically do return (← get) with
      | some value => pure value
      | none => do
        IO.sleep 5
        shDriveUnbound lane pending result fuel

private def shRunUnderUnbound {α : Type} (tag : String) (lane : WorkerLane)
    (action : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    IO (Except Nats.Transport.LeanIn.ConnectionError α) := do
  let cancel ← Task.Cancel.new
  let pending ← Std.Mutex.new ([] : List Task.Item)
  let result ← Std.Mutex.new
    (none : Option (Except Nats.Transport.LeanIn.ConnectionError α))
  let push : Task.Item → BaseIO Unit := fun item => do
    pending.atomically do
      let items ← get
      set (items ++ [item])
  let ctx := Task.Ctx.unbound cancel push
  let record : Except Nats.Transport.LeanIn.ConnectionError α → Task.Ctx → IO Unit :=
    fun value _ => do
      result.atomically do set (some value)
  try
    action.step record ctx
  catch error =>
    throw (IO.userError s!"{tag}: stepping under the unbound context raised {error}")
  shDriveUnbound lane pending result 1000

private def shEchoHandler (subject : String) (suffix : ByteArray) : Nats.Service.Handler where
  subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ suffix }
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ suffix }, rfl⟩

private def shSingleService (subject : String) (handler : Nats.Service.Handler)
    (handlerSubject : handler.subject = subject) : Nats.Service.Service where
  handlerFor := fun key => if key = subject then some handler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hk : key = subject
    · simp [hk] at h
      cases h
      rw [hk]
      exact handlerSubject
    · simp [hk] at h

private def shQueuedOneSideHandler (subject : String) (answerSuffix : ByteArray)
    (sideSubject : String) (sideSuffix : ByteArray) : Nats.Service.Handler where
  subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ answerSuffix }
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ answerSuffix }, rfl⟩
  respondWithPublish := fun publish payload _ _ => do
    publish sideSubject (payload ++ sideSuffix)
    pure ⟨{ headers := none, bytes := payload ++ answerSuffix }, rfl⟩

private def shQueuedTwoSideHandler (subject : String) (answerSuffix : ByteArray)
    (sideA : String) (sideASuffix : ByteArray) (sideB : String) (sideBSuffix : ByteArray) :
    Nats.Service.Handler where
  subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ answerSuffix }
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ answerSuffix }, rfl⟩
  respondWithPublish := fun publish payload _ _ => do
    publish sideA (payload ++ sideASuffix)
    publish sideB (payload ++ sideBSuffix)
    pure ⟨{ headers := none, bytes := payload ++ answerSuffix }, rfl⟩

private def sh1WildcardAnswerPrefix : String := "wild-answer:"

private def sh1WildcardContract (headers : Nats.Headers.HeaderBlock) :
    Nats.Service.Wildcard.Contract where
  accepts := fun _ _ => true
  relates := fun reply requestSubject _ responses =>
    match reply with
    | some _ =>
      responses =
        [{ headers := some headers,
           bytes := (sh1WildcardAnswerPrefix ++ requestSubject).toUTF8 }]
    | none => responses = []

private def sh1WildcardHandler (pattern : String)
    (valid : Nats.isSubscribeSubject pattern = true)
    (headers : Nats.Headers.HeaderBlock) : Nats.Service.Wildcard.Handler where
  subject := pattern
  subject_valid := valid
  queueGroup := none
  queueGroup_valid := by
    intro group h
    cases h
  replyPolicy := .replyBearingOnly
  contract := sh1WildcardContract headers
  respond := fun reply requestSubject _ _ =>
    match reply with
    | some _ =>
      [{ headers := some headers,
         bytes := (sh1WildcardAnswerPrefix ++ requestSubject).toUTF8 }]
    | none => []
  fulfills := by
    intro reply requestSubject payload requestHeaders _ _ _
    cases reply <;> rfl
  silent_without_reply := by
    intro requestSubject payload requestHeaders _ h _
    simp [Nats.Service.Wildcard.ReplyPolicy.permits] at h

private def sh1WildcardService (pattern : String)
    (valid : Nats.isSubscribeSubject pattern = true)
    (headers : Nats.Headers.HeaderBlock) : Nats.Service.Wildcard.Service where
  handlers := [sh1WildcardHandler pattern valid headers]

private def shHeldSubject : String := "sh2.close.held"

private def shHeldSideSubject : String := "sh2.close.held.side"

private def shHeldSuffix : ByteArray := " | sh2 held".toUTF8

private def shHeldSideSuffix : ByteArray := " | held side".toUTF8

private def shBatchSubject : String := "sh2.close.batch"

private def shBatchSideSubject : String := "sh2.close.batch.side"

private def shBatchSuffix : ByteArray := " | sh2 batch".toUTF8

private def shBatchSideSuffix : ByteArray := " | batch side".toUTF8

private def shCloseControlSubject : String := "sh2.close.control"

private def shCloseControlSideSubject : String := "sh2.close.control.side"

private def shCloseControlSuffix : ByteArray := " | sh2 control".toUTF8

private def shCloseControlSideSuffix : ByteArray := " | control side".toUTF8

private def shPublishingHandler (subject : String) (answerSuffix : ByteArray)
    (sideSubject : String) (sideSuffix : ByteArray) (finished : IO.Ref Bool) :
    Nats.Service.Handler where
  subject
  contract :=
    { accepts := fun _ => true
      relates := fun request _ response => response = request ++ answerSuffix }
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ answerSuffix }, rfl⟩
  respondWithPublish := fun publish payload _ _ => do
    publish sideSubject (payload ++ sideSuffix)
    finished.set true
    pure ⟨{ headers := none, bytes := payload ++ answerSuffix }, rfl⟩

private def shCloseService (controlFinished heldFinished : IO.Ref Bool) :
    Nats.Service.Service where
  handlerFor := fun key =>
    if key = shCloseControlSubject then
      some (shPublishingHandler shCloseControlSubject shCloseControlSuffix
        shCloseControlSideSubject shCloseControlSideSuffix controlFinished)
    else if key = shHeldSubject then
      some (shPublishingHandler shHeldSubject shHeldSuffix
        shHeldSideSubject shHeldSideSuffix heldFinished)
    else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hc : key = shCloseControlSubject
    · simp [hc] at h
      cases h
      rw [hc]
      rfl
    · by_cases hh : key = shHeldSubject
      · simp [hc, hh] at h
        cases h
        rw [hh]
        rfl
      · simp [hc, hh] at h

private partial def shAwaitFlag (flag : IO.Ref Bool) (deadline : Nat) : IO Bool := do
  if ← flag.get then pure true
  else if (← IO.monoMsNow) ≥ deadline then pure false
  else do
    IO.sleep 5
    shAwaitFlag flag deadline

/-! ### SH1: Service handle defaults, registration options and queued publications -/

private def sh1ServiceClientDefaults : IO Relation := do
  withBroker fun broker => do
    let headersA := shHeaderBlock [("A", "1"), ("A", "2")]
    let headersB := shHeaderBlock [("B", "3"), ("b", "4")]
    let prefixA : Option String := some "pa"
    let prefixB : Option String := some "pb"
    let configA := shServiceConfig headersA prefixA
    let configB := shServiceConfig headersB prefixB
    let payloadA : ByteArray := "sh1-handle-a".toUTF8
    let payloadB : ByteArray := "sh1-handle-b".toUTF8
    let subjectA := "pa.x"
    let subjectB := "pb.x"
    let config := shConnectionConfig broker.port "sh1-defaults"
    withWorkerLanes "SH1 service client defaults" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh1 defaults responder" config
        let caller ← laneStart callerLane "sh1 defaults caller" config
        let handleA ← shRequireResult "sh1 defaults"
          (← laneOpResult responderLane "sh1 defaults responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection configA))
        let handleB ← shRequireResult "sh1 defaults"
          (← laneOpResult responderLane "sh1 defaults responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection configB))
        let subA ← shRequireResult "sh1 defaults"
          (← laneOpResult callerLane "sh1 defaults caller"
            (Nats.Transport.LeanIn.Client.subscribe caller subjectA))
        let subB ← shRequireResult "sh1 defaults"
          (← laneOpResult callerLane "sh1 defaults caller"
            (Nats.Transport.LeanIn.Client.subscribe caller subjectB))
        let pubA ← laneOpResult responderLane "sh1 defaults responder"
          (Nats.Transport.LeanIn.Client.publish
            (Nats.Transport.LeanIn.Service.client handleA) "x" payloadA)
        let pubB ← laneOpResult responderLane "sh1 defaults responder"
          (Nats.Transport.LeanIn.Client.publish
            (Nats.Transport.LeanIn.Service.client handleB) "x" payloadB)
        let msgA ← deliveryWithin callerLane "sh1 defaults caller" shDeliveryBound subA
        let msgB ← deliveryWithin callerLane "sh1 defaults caller" shDeliveryBound subB
        let configAOk :=
          shServiceDefaultsMatch (Nats.Transport.LeanIn.Service.config handleA) headersA prefixA &&
            shClientDefaultsMatch
              (Nats.Transport.LeanIn.Client.config (Nats.Transport.LeanIn.Service.client handleA))
              headersA prefixA
        let configBOk :=
          shServiceDefaultsMatch (Nats.Transport.LeanIn.Service.config handleB) headersB prefixB &&
            shClientDefaultsMatch
              (Nats.Transport.LeanIn.Client.config (Nats.Transport.LeanIn.Service.client handleB))
              headersB prefixB
        let deliveryA := shMessageMatches msgA subjectA (some headersA) payloadA
        let deliveryB := shMessageMatches msgB subjectB (some headersB) payloadB
        let ready (rows : List TraceRow) : Bool :=
          let pubs := publicationsOf rows
          pubs.any (fun publication =>
              publication.subject == subjectA && publication.reply.isNone &&
                publication.headerSize == headersA.encodedSize &&
                publication.size == payloadA.size) &&
            pubs.any (fun publication =>
              publication.subject == subjectB && publication.reply.isNone &&
                publication.headerSize == headersB.encodedSize &&
                publication.size == payloadB.size)
        let rows ← awaitTraceUntil broker shTraceBoundMs ready
        let pubs := publicationsOf rows
        let rowsA := pubs.filter (fun publication => publication.subject == subjectA)
        let rowsB := pubs.filter (fun publication => publication.subject == subjectB)
        let wireA := match rowsA.head? with
          | some row => rowsA.length == 1 && row.reply.isNone &&
              row.headerSize == headersA.encodedSize && row.size == payloadA.size
          | none => false
        let wireB := match rowsB.head? with
          | some row => rowsB.length == 1 && row.reply.isNone &&
              row.headerSize == headersB.encodedSize && row.size == payloadB.size
          | none => false
        let sameResponder := match rowsA.head?, rowsB.head? with
          | some a, some b => a.cid == b.cid
          | _, _ => false
        let _ ← laneOpResult responderLane "sh1 defaults responder"
          (Nats.Transport.LeanIn.Service.close handleA)
        let _ ← laneOpResult responderLane "sh1 defaults responder"
          (Nats.Transport.LeanIn.Service.close handleB)
        let _ ← laneOpResult callerLane "sh1 defaults caller"
          (Nats.Transport.LeanIn.Connection.close caller)
        let _ ← laneOpResult responderLane "sh1 defaults responder"
          (Nats.Transport.LeanIn.Connection.close responder)
        return { name := "sh1-service-client-defaults", holds := pubA.isOk && pubB.isOk && configAOk && configBOk && deliveryA &&
            deliveryB && wireA && wireB && sameResponder, detail := s!"the two handles exposed their own defaults (A config \
{configAOk}, B config {configBOk}); direct publishes through Service.client A and B \
returned {pubA.isOk}/{pubB.isOk}; the structured subscriber deliveries on \
{repr subjectA}/{repr subjectB} carried header blocks {repr headersA}/{repr headersB} and \
payloads {repr payloadA}/{repr payloadB} as {deliveryA}/{deliveryB}; the parsed broker trace \
carried one publication each on those subjects with declared header-block sizes \
{headersA.encodedSize}/{headersB.encodedSize} on one responder connection = \
{wireA && wireB && sameResponder}" }
      | _ => throw (IO.userError "SH1 defaults: expected two worker lanes")

private def sh1SubscriptionOptionsDefault : IO Relation := do
  withPeerHost "SH1 subscription options" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh1-options"
    withWorkerLanes "SH1 subscription options" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh1 options" config
        let invalidSubject := "sh1.options.invalid"
        let invalidSuffix : ByteArray := " | invalid".toUTF8
        let invalidConfig : Nats.Transport.LeanIn.Service.Config :=
          { subscriptionOptions := { queueCapacity := 0 } }
        let invalidHandle ← shRequireResult "sh1 options"
          (← laneOpResult lane "sh1 options"
            (Nats.Transport.LeanIn.Connection.service session.connection invalidConfig))
        let invalidStart ← laneOpResult lane "sh1 options"
          (Nats.Transport.LeanIn.Service.start invalidHandle
            (shSingleService invalidSubject
              (shEchoHandler invalidSubject invalidSuffix) rfl) [invalidSubject])
        let invalidRefused := match invalidStart with
          | .error (.command (.capacity 0)) => true
          | _ => false
        let invalidText := match invalidStart with
          | .ok _ => "the start returned a responder"
          | .error error => s!"the start was refused: {error.message}"
        let eventsInvalid ← peer.events
        let noInvalidSub := shPeerSubCount eventsInvalid invalidSubject == 0
        let _ ← laneOpResult lane "sh1 options"
          (Nats.Transport.LeanIn.Service.close invalidHandle)
        let controlSubject := "sh1.options.control"
        let controlSuffix : ByteArray := " | options".toUTF8
        let controlPayload : ByteArray := "sh1-options-control".toUTF8
        let controlReply := "sh1.options.control.reply"
        let controlHandle ← shRequireResult "sh1 options"
          (← laneOpResult lane "sh1 options"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let controlStart ← laneOpResult lane "sh1 options"
          (Nats.Transport.LeanIn.Service.start controlHandle
            (shSingleService controlSubject
              (shEchoHandler controlSubject controlSuffix) rfl) [controlSubject])
        match controlStart with
        | .error error => do
          let _ ← laneOpResult lane "sh1 options"
            (Nats.Transport.LeanIn.Service.close controlHandle)
          let _ ← laneOpResult lane "sh1 options"
            (Nats.Transport.LeanIn.Connection.close session.connection)
          return { name := "sh1-subscription-options-default", holds := false, detail := s!"invalid options: {invalidText}; control start refused: \
{error.message}" }
        | .ok _responder => do
          let eventsSub ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
            (fun events => (shPeerSubFor events controlSubject).isSome)
          let controlSub := shPeerSubFor eventsSub controlSubject
          let delivered ← shPeerDeliver host "sh1 options" peer hooks controlSubject
            controlReply controlPayload ((← IO.monoMsNow) + shEventBound)
          let expected := controlPayload ++ controlSuffix
          let events ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
            (fun events => shPeerPubMatches events controlReply expected)
          let controlAnswered := delivered && shPeerPubMatches events controlReply expected
          let noInvalidSubFinal := shPeerSubCount events invalidSubject == 0
          let _ ← laneOpResult lane "sh1 options"
            (Nats.Transport.LeanIn.Service.close controlHandle)
          let _ ← laneOpResult lane "sh1 options"
            (Nats.Transport.LeanIn.Connection.close session.connection)
          return { name := "sh1-subscription-options-default", holds := invalidRefused && noInvalidSub && noInvalidSubFinal &&
              controlStart.isOk && controlSub.isSome && controlAnswered, detail := s!"capacity-0 handle: {invalidText}; peer SUBs for invalid route = \
{shPeerSubCount eventsInvalid invalidSubject}; control handle started = {controlStart.isOk} \
with peer SUB = {controlSub.isSome}; control request delivered = {delivered} and answer \
publication on reply with its bytes = {controlAnswered}; invalid-route SUBs after control = \
{shPeerSubCount events invalidSubject}" }
      | _ => throw (IO.userError "SH1 options: expected one worker lane")

private def sh1QueueGroupDefault : IO Relation := do
  withBroker fun broker => do
    let config := shConnectionConfig broker.port "sh1-queue"
    let defaultSubject := "sh1.queue.default"
    let explicitSubject := "sh1.queue.explicit"
    let controlSubject := "sh1.queue.control"
    let defaultGroup := "g-default"
    let explicitGroup := "g-explicit"
    let defaultSuffix : ByteArray := " | default".toUTF8
    let explicitSuffix : ByteArray := " | explicit".toUTF8
    let controlSuffix : ByteArray := " | control".toUTF8
    let defaultPayload : ByteArray := "sh1-queue-default".toUTF8
    let explicitPayload : ByteArray := "sh1-queue-explicit".toUTF8
    let controlPayload : ByteArray := "sh1-queue-control".toUTF8
    let handleConfig : Nats.Transport.LeanIn.Service.Config :=
      { queueGroup := some defaultGroup }
    withWorkerLanes "SH1 queue group default" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh1 queue responder" config
        let caller ← laneStart callerLane "sh1 queue caller" config
        let handle ← shRequireResult "sh1 queue"
          (← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection handleConfig))
        let defaultStart ← laneOpResult responderLane "sh1 queue responder"
          (Nats.Transport.LeanIn.Service.start handle
            (shSingleService defaultSubject
              (shEchoHandler defaultSubject defaultSuffix) rfl) [defaultSubject])
        let explicitStart ← laneOpResult responderLane "sh1 queue responder"
          (Nats.Transport.LeanIn.Service.startQueueGroup handle
            (shSingleService explicitSubject
              (shEchoHandler explicitSubject explicitSuffix) rfl)
            [explicitSubject] explicitGroup)
        let controlHandle ← shRequireResult "sh1 queue"
          (← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection {}))
        let controlStart ← laneOpResult responderLane "sh1 queue responder"
          (Nats.Transport.LeanIn.Service.start controlHandle
            (shSingleService controlSubject
              (shEchoHandler controlSubject controlSuffix) rfl) [controlSubject])
        match defaultStart, explicitStart, controlStart with
        | .error error, _, _ => do
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close controlHandle)
          let _ ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queue-group-default", holds := false, detail := s!"the no-group start was refused: {error.message}" }
        | _, .error error, _ => do
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close controlHandle)
          let _ ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queue-group-default", holds := false, detail := s!"the explicit-group start was refused: {error.message}" }
        | _, _, .error error => do
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close controlHandle)
          let _ ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queue-group-default", holds := false, detail := s!"the control start was refused: {error.message}" }
        | .ok _, .ok _, .ok _ => do
          let readySubs (rows : List TraceRow) : Bool :=
            !(shTraceSubRows rows defaultSubject).isEmpty &&
              !(shTraceSubRows rows explicitSubject).isEmpty &&
              !(shTraceSubRows rows controlSubject).isEmpty
          let _ ← awaitTraceUntil broker shTraceBoundMs readySubs
          let defaultResult ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Client.request caller defaultSubject defaultPayload
              (some shRequestTimeoutMs))
          let explicitResult ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Client.request caller explicitSubject explicitPayload
              (some shRequestTimeoutMs))
          let controlResult ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Client.request caller controlSubject controlPayload
              (some shRequestTimeoutMs))
          let readyAnswers (rows : List TraceRow) : Bool :=
            let pubs := publicationsOf rows
            let answered (subject : String) : Bool :=
              match requestRowOn rows subject with
              | some request => match request.reply with
                | some reply => pubs.any (fun publication => publication.subject == reply)
                | none => false
              | none => false
            answered defaultSubject && answered explicitSubject && answered controlSubject
          let rows ← awaitTraceUntil broker shTraceBoundMs readyAnswers
          let routeBound (subject : String) (group : Option String)
              (payload suffix : ByteArray)
              (result : Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) : Bool :=
            match shTraceSubRows rows subject with
            | [sub] =>
              let pubs := publicationsOf rows
              let groupOk := sub.queueGroup == group && sub.sid.isSome
              match requestRowOn rows subject with
              | some request => match request.reply with
                | some reply =>
                  let answerRows := pubs.filter (fun publication =>
                    publication.subject == reply && publication.reply.isNone)
                  let requestOk := request.cid != sub.cid &&
                    request.size == payload.size && request.reply.isSome
                  let answerOk := answerRows.length == 1 &&
                    answerRows.any (fun publication =>
                      publication.cid == sub.cid && publication.headerSize == 0 &&
                        publication.size == (payload ++ suffix).size)
                  let callerOk := match result with
                    | .ok (.ok msg) => msg.headers == none &&
                        msg.payload.toByteArray == payload ++ suffix
                    | _ => false
                  groupOk && requestOk && answerOk && callerOk
                | none => false
              | none => false
            | _ => false
          let allSubs := (shTraceSubRows rows defaultSubject) ++
            (shTraceSubRows rows explicitSubject) ++
            (shTraceSubRows rows controlSubject)
          let sameResponderCid := match allSubs.map (fun row => row.cid) with
            | first :: rest => rest.all (fun cid => cid == first)
            | [] => false
          let defaultBound := routeBound defaultSubject (some defaultGroup)
            defaultPayload defaultSuffix defaultResult
          let explicitBound := routeBound explicitSubject (some explicitGroup)
            explicitPayload explicitSuffix explicitResult
          let controlBound := routeBound controlSubject none
            controlPayload controlSuffix controlResult
          let defaultSub := (shTraceSubRows rows defaultSubject).head?
          let explicitSub := (shTraceSubRows rows explicitSubject).head?
          let controlSub := (shTraceSubRows rows controlSubject).head?
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Service.close controlHandle)
          let _ ← laneOpResult callerLane "sh1 queue caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 queue responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queue-group-default", holds := defaultBound && explicitBound && controlBound && sameResponderCid, detail := s!"no-group SUB = {repr defaultSub} and explicit-group SUB = \
{repr explicitSub} and ungrouped control SUB = {repr controlSub}, all on one responder \
connection = {sameResponderCid}; each route's request settled with its own answer and its \
parsed reply publication on the SUB row's connection with the expected group = \
{defaultBound}/{explicitBound}/{controlBound}" }
      | _ => throw (IO.userError "SH1 queue group: expected two worker lanes")

private def sh1QueuedPublishHeaderMerge : IO Relation := do
  withBroker fun broker => do
    let headers := shHeaderBlock [("A", "1"), ("B", "2"), ("A", "3"), ("c", "4")]
    let config : Nats.Transport.LeanIn.Service.Config :=
      { clientDefaults := { defaultHeaders := headers } }
    let requestSubject := "sh1.header.request"
    let sideSubject := "sh1.header.side"
    let requestPayload : ByteArray := "sh1-header-request".toUTF8
    let sideSuffix : ByteArray := " | side".toUTF8
    let answerSuffix : ByteArray := " | answer".toUTF8
    let sideExpected := requestPayload ++ sideSuffix
    let answerExpected := requestPayload ++ answerSuffix
    let handler := shQueuedOneSideHandler requestSubject answerSuffix sideSubject sideSuffix
    let service := shSingleService requestSubject handler rfl
    let connConfig := shConnectionConfig broker.port "sh1-header"
    withWorkerLanes "SH1 queued publish header merge" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh1 header responder" connConfig
        let caller ← laneStart callerLane "sh1 header caller" connConfig
        let handle ← shRequireResult "sh1 header"
          (← laneOpResult responderLane "sh1 header responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection config))
        let start ← laneOpResult responderLane "sh1 header responder"
          (Nats.Transport.LeanIn.Service.start handle service [requestSubject])
        match start with
        | .error error => do
          let _ ← laneOpResult responderLane "sh1 header responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 header caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 header responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queued-publish-header-merge", holds := false, detail := s!"the service start was refused: {error.message}" }
        | .ok _responder => do
          let sub ← shRequireResult "sh1 header"
            (← laneOpResult callerLane "sh1 header caller"
              (Nats.Transport.LeanIn.Client.subscribe caller sideSubject))
          let requestResult ← laneOpResult callerLane "sh1 header caller"
            (Nats.Transport.LeanIn.Client.request caller requestSubject requestPayload
              (some shRequestTimeoutMs))
          let sideMsg ← deliveryWithin callerLane "sh1 header caller" shDeliveryBound sub
          let ready (rows : List TraceRow) : Bool :=
            let pubs := publicationsOf rows
            match requestRowOn rows requestSubject with
            | some request => match request.reply with
              | some reply =>
                pubs.any (fun publication =>
                    publication.subject == sideSubject && publication.reply.isNone &&
                      publication.cid != request.cid &&
                      publication.headerSize == headers.encodedSize &&
                      publication.size == sideExpected.size) &&
                  pubs.any (fun publication =>
                    publication.subject == reply && publication.reply.isNone &&
                      publication.cid != request.cid && publication.headerSize == 0 &&
                      publication.size == answerExpected.size)
              | none => false
            | none => false
          let rows ← awaitTraceUntil broker shTraceBoundMs ready
          let pubs := publicationsOf rows
          let requestRow := requestRowOn rows requestSubject
          let sideRows := pubs.filter (fun publication => publication.subject == sideSubject)
          let answerRows := match requestRow with
            | some request => match request.reply with
              | some reply => pubs.filter (fun (publication : Publication) =>
                  publication.subject == reply)
              | none => []
            | none => []
          let sideRow := sideRows.head?
          let answerRow := answerRows.head?
          let requestIndexBound := match requestRow with
            | some request => request.size == requestPayload.size && request.reply.isSome
            | none => false
          let wireBound := match requestRow, sideRow, answerRow with
            | some request, some side, some answer =>
              sideRows.length == 1 && answerRows.length == 1 &&
                side.reply.isNone && side.headerSize == headers.encodedSize &&
                side.size == sideExpected.size && side.cid != request.cid &&
                answer.reply.isNone && answer.headerSize == 0 &&
                answer.size == answerExpected.size && answer.cid == side.cid &&
                answer.cid != request.cid
            | _, _, _ => false
          let sideDelivered := shMessageMatches sideMsg sideSubject (some headers) sideExpected
          let answerOk := match requestResult with
            | .ok (.ok msg) => msg.headers == none &&
                msg.payload.toByteArray == answerExpected
            | _ => false
          let _ ← laneOpResult responderLane "sh1 header responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 header caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 header responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queued-publish-header-merge", holds := sideDelivered && answerOk && wireBound && requestIndexBound, detail := s!"the queued side delivery on {repr sideSubject} carried structured \
headers {repr (match sideMsg with | some msg => msg.headers | none => none)} and payload \
{sideExpected.size} bytes matching the request-derived payload = {sideDelivered}; the caller's \
answer carried no default headers and the request-derived answer bytes = {answerOk}; the \
parsed trace bound the side HPUB and the answer publication to the request's parsed reply on \
the responder connection distinct from the request connection = {wireBound && requestIndexBound}" }
      | _ => throw (IO.userError "SH1 header merge: expected two worker lanes")

private def sh1QueuedPublishSubjectPrefix : IO Relation := do
  withBroker fun broker => do
    let prefixValue := "pre"
    let routeKey := "sh1.prefix.request"
    let effectiveRouteSubject := prefixValue ++ "." ++ routeKey
    let sideRaw := "side"
    let sideSubject := prefixValue ++ ".side"
    let wildcardRoute := "sh1.wild.*"
    let wildcardEffective := prefixValue ++ "." ++ wildcardRoute
    let wildcardArrival := prefixValue ++ ".sh1.wild.one"
    let wildcardPayload : ByteArray := "sh1-prefix-wildcard-request".toUTF8
    let wildcardHeaders := shHeaderBlock [("X-Wild-Prefix", prefixValue)]
    let wildcardExpected := (sh1WildcardAnswerPrefix ++ wildcardArrival).toUTF8
    let wildcardService :=
      sh1WildcardService wildcardEffective (by decide) wildcardHeaders
    let requestPayload : ByteArray := "sh1-prefix-request".toUTF8
    let sideSuffix : ByteArray := " | side".toUTF8
    let answerSuffix : ByteArray := " | answer".toUTF8
    let sideExpected := requestPayload ++ sideSuffix
    let answerExpected := requestPayload ++ answerSuffix
    let handler := shQueuedOneSideHandler effectiveRouteSubject answerSuffix sideRaw sideSuffix
    let service := shSingleService effectiveRouteSubject handler rfl
    let config : Nats.Transport.LeanIn.Service.Config :=
      { clientDefaults := { subjectPrefix := some prefixValue } }
    let connConfig := shConnectionConfig broker.port "sh1-prefix"
    withWorkerLanes "SH1 queued publish subject prefix" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh1 prefix responder" connConfig
        let caller ← laneStart callerLane "sh1 prefix caller" connConfig
        let handle ← shRequireResult "sh1 prefix"
          (← laneOpResult responderLane "sh1 prefix responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection config))
        let start ← laneOpResult responderLane "sh1 prefix responder"
          (Nats.Transport.LeanIn.Service.start handle service [routeKey])
        match start with
        | .error error => do
          let _ ← laneOpResult responderLane "sh1 prefix responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 prefix caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 prefix responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queued-publish-subject-prefix", holds := false, detail := s!"the service start was refused: {error.message}" }
        | .ok _responder => do
          let sub ← shRequireResult "sh1 prefix"
            (← laneOpResult callerLane "sh1 prefix caller"
              (Nats.Transport.LeanIn.Client.subscribe caller sideSubject))
          let requestResult ← laneOpResult callerLane "sh1 prefix caller"
            (Nats.Transport.LeanIn.Client.request caller effectiveRouteSubject requestPayload
              (some shRequestTimeoutMs))
          let sideMsg ← deliveryWithin callerLane "sh1 prefix caller" shDeliveryBound sub
          let wildcardStart ← laneOpResult responderLane "sh1 prefix responder"
            (Nats.Transport.LeanIn.Service.startWildcard handle wildcardService
              [wildcardRoute])
          let wildcardRequestResult :
              Option (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) ←
            match wildcardStart with
            | .error _ => pure none
            | .ok _ => do
              let result ← laneOpResult callerLane "sh1 prefix caller"
                (Nats.Transport.LeanIn.Client.request caller wildcardArrival
                  wildcardPayload (some shRequestTimeoutMs))
              pure (some result)
          let ready (rows : List TraceRow) : Bool :=
            let pubs := publicationsOf rows
            let exactReady :=
              match requestRowOn rows effectiveRouteSubject with
              | some request => match request.reply with
                | some reply =>
                  pubs.any (fun publication =>
                      publication.subject == sideSubject && publication.reply.isNone &&
                        publication.cid != request.cid && publication.headerSize == 0 &&
                        publication.size == sideExpected.size) &&
                    pubs.any (fun publication =>
                      publication.subject == reply && publication.reply.isNone &&
                        publication.cid != request.cid && publication.headerSize == 0 &&
                        publication.size == answerExpected.size)
                | none => false
              | none => false
            let wildcardReady :=
              match wildcardStart with
              | .error _ => true
              | .ok _ =>
                match requestRowOn rows wildcardArrival with
                | some request => match request.reply with
                  | some reply =>
                    pubs.any (fun publication =>
                      publication.subject == reply && publication.reply.isNone &&
                        publication.cid != request.cid &&
                        publication.headerSize == wildcardHeaders.encodedSize &&
                        publication.size == wildcardExpected.size)
                  | none => false
                | none => false
            exactReady && wildcardReady
          let rows ← awaitTraceUntil broker shTraceBoundMs ready
          let pubs := publicationsOf rows
          let requestRow := requestRowOn rows effectiveRouteSubject
          let sideRows := pubs.filter (fun publication => publication.subject == sideSubject)
          let rawSideRows := pubs.filter (fun publication => publication.subject == sideRaw)
          let answerRows := match requestRow with
            | some request => match request.reply with
              | some reply => pubs.filter (fun (publication : Publication) =>
                  publication.subject == reply)
              | none => []
            | none => []
          let sideRow := sideRows.head?
          let answerRow := answerRows.head?
          let wireBound := match requestRow, sideRow, answerRow with
            | some request, some side, some answer =>
              sideRows.length == 1 && answerRows.length == 1 && rawSideRows.isEmpty &&
                side.reply.isNone && side.headerSize == 0 &&
                side.size == sideExpected.size && side.cid != request.cid &&
                answer.reply.isNone && answer.headerSize == 0 &&
                answer.size == answerExpected.size && answer.cid == side.cid &&
                answer.cid != request.cid
            | _, _, _ => false
          let sideDelivered := shMessageMatches sideMsg sideSubject none sideExpected
          let answerOk := match requestResult with
            | .ok (.ok msg) => msg.headers == none &&
                msg.payload.toByteArray == answerExpected
            | _ => false
          let wildcardSubs := subscriptionRowsFor rows wildcardEffective
          let wildcardDoubleSubs :=
            subscriptionRowsFor rows (prefixValue ++ "." ++ wildcardEffective)
          let wildcardRawSubs := subscriptionRowsFor rows wildcardRoute
          let wildcardRequestRow := requestRowOn rows wildcardArrival
          let wildcardAnswerRows := match wildcardRequestRow with
            | some request => match request.reply with
              | some reply => pubs.filter (fun (publication : Publication) =>
                  publication.subject == reply)
              | none => []
            | none => []
          let wildcardSubscriptionOk := wildcardSubs.length == 1 &&
            wildcardDoubleSubs.isEmpty && wildcardRawSubs.isEmpty
          let wildcardDispatchBound :=
            match wildcardSubs.head?, wildcardRequestRow, wildcardAnswerRows with
            | some sub, some request, [answer] =>
              sub.subject == wildcardEffective && sub.cid == answer.cid &&
                sub.cid != request.cid &&
                match request.reply with
                | some reply =>
                  answer.subject == reply && answer.reply.isNone &&
                    answer.headerSize == wildcardHeaders.encodedSize &&
                    answer.size == wildcardExpected.size &&
                    answer.cid != request.cid
                | none => false
            | _, _, _ => false
          let wildcardCallerOk := match wildcardRequestResult with
            | some (.ok (.ok msg)) =>
              msg.headers == some wildcardHeaders &&
                msg.payload.toByteArray == wildcardExpected
            | _ => false
          let wildcardDelivered := wildcardStart.isOk &&
            wildcardSubscriptionOk && wildcardDispatchBound && wildcardCallerOk
          let _ ← laneOpResult responderLane "sh1 prefix responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 prefix caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 prefix responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queued-publish-subject-prefix", holds := sideDelivered && answerOk && wireBound && wildcardDelivered, detail := s!"the queued publication was delivered on {repr sideSubject} with the \
request-derived payload = {sideDelivered}; the parsed trace carried it once on that subject \
under the prefix and no publication on {repr sideRaw}; the answer was published on the \
caller's parsed unprefixed reply subject and settled the request with its bytes = \
{wireBound && answerOk}; the prefixed wildcard route's wire subscription on \
{repr wildcardEffective} appeared exactly once with no double prefix or raw pattern = \
{wildcardSubscriptionOk}; the request on {repr wildcardArrival} was admitted with one handler \
answer publication on its reply = {wildcardDispatchBound}; the caller settled with that \
subject's handler answer bytes and header = {wildcardCallerOk} (start ok = \
{wildcardStart.isOk})" }
      | _ => throw (IO.userError "SH1 prefix: expected two worker lanes")

private def sh1QueuedPublicationPrecedesAnswer : IO Relation := do
  withBroker fun broker => do
    let requestSubject := "sh1.order.request"
    let sideA := "sh1.order.side.a"
    let sideB := "sh1.order.side.b"
    let requestPayload : ByteArray := "sh1-order-request".toUTF8
    let sideASuffix : ByteArray := " | side a".toUTF8
    let sideBSuffix : ByteArray := " | side b".toUTF8
    let answerSuffix : ByteArray := " | answer".toUTF8
    let sideAExpected := requestPayload ++ sideASuffix
    let sideBExpected := requestPayload ++ sideBSuffix
    let answerExpected := requestPayload ++ answerSuffix
    let handler := shQueuedTwoSideHandler requestSubject answerSuffix
      sideA sideASuffix sideB sideBSuffix
    let service := shSingleService requestSubject handler rfl
    let config := shConnectionConfig broker.port "sh1-order"
    withWorkerLanes "SH1 queued publication precedes answer" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh1 order responder" config
        let caller ← laneStart callerLane "sh1 order caller" config
        let handle ← shRequireResult "sh1 order"
          (← laneOpResult responderLane "sh1 order responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection {}))
        let start ← laneOpResult responderLane "sh1 order responder"
          (Nats.Transport.LeanIn.Service.start handle service [requestSubject])
        match start with
        | .error error => do
          let _ ← laneOpResult responderLane "sh1 order responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 order caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 order responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queued-publication-precedes-answer", holds := false, detail := s!"the service start was refused: {error.message}" }
        | .ok _responder => do
          let requestResult ← laneOpResult callerLane "sh1 order caller"
            (Nats.Transport.LeanIn.Client.request caller requestSubject requestPayload
              (some shRequestTimeoutMs))
          let ready (rows : List TraceRow) : Bool :=
            let pubs := publicationsOf rows
            match requestRowOn rows requestSubject with
            | some request => match request.reply with
              | some reply =>
                pubs.any (fun publication => publication.subject == sideA) &&
                  pubs.any (fun publication => publication.subject == sideB) &&
                  pubs.any (fun publication => publication.subject == reply &&
                    publication.reply.isNone)
              | none => false
            | none => false
          let rows ← awaitTraceUntil broker shTraceBoundMs ready
          let pubs := publicationsOf rows
          let requestRow := requestRowOn rows requestSubject
          let requestIndex := pubs.findIdx? (fun publication =>
            publication.subject == requestSubject && publication.reply.isSome)
          let ordered := match requestRow with
            | some request => match request.reply with
              | some reply =>
                let answerRows := pubs.filter (fun publication =>
                  publication.subject == reply && publication.reply.isNone)
                match answerRows.head? with
                | some answer =>
                  let sideRowsA := pubs.filter (fun publication =>
                    publication.subject == sideA && publication.reply.isNone &&
                      publication.cid == answer.cid &&
                      publication.size == sideAExpected.size &&
                      publication.headerSize == 0)
                  let sideRowsB := pubs.filter (fun publication =>
                    publication.subject == sideB && publication.reply.isNone &&
                      publication.cid == answer.cid &&
                      publication.size == sideBExpected.size &&
                      publication.headerSize == 0)
                  let indexA := pubs.findIdx? (fun publication =>
                    publication.subject == sideA && publication.cid == answer.cid &&
                      publication.reply.isNone && publication.headerSize == 0 &&
                      publication.size == sideAExpected.size)
                  let indexB := pubs.findIdx? (fun publication =>
                    publication.subject == sideB && publication.cid == answer.cid &&
                      publication.reply.isNone && publication.headerSize == 0 &&
                      publication.size == sideBExpected.size)
                  let indexAnswer := pubs.findIdx? (fun publication =>
                    publication.subject == reply && publication.cid == answer.cid &&
                      publication.reply.isNone && publication.headerSize == 0 &&
                      publication.size == answerExpected.size)
                  match requestIndex, indexA, indexB, indexAnswer with
                  | some iRequest, some iSideA, some iSideB, some iAnswer =>
                    iRequest < iSideA && iSideA < iSideB && iSideB < iAnswer &&
                      sideRowsA.length == 1 && sideRowsB.length == 1 &&
                      answerRows.length == 1 && answer.reply.isNone &&
                      answer.headerSize == 0 && answer.size == answerExpected.size &&
                      answer.cid != request.cid && request.size == requestPayload.size
                  | _, _, _, _ => false
                | none => false
              | none => false
            | none => false
          let answerOk := match requestResult with
            | .ok (.ok msg) => msg.headers == none &&
                msg.payload.toByteArray == answerExpected
            | _ => false
          let _ ← laneOpResult responderLane "sh1 order responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 order caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 order responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-queued-publication-precedes-answer", holds := ordered && answerOk, detail := s!"the parsed publication order placed the request PUB before exactly \
one queued publication on {repr sideA} and {repr sideB} and the answer publication on the \
parsed reply subject on the responder connection = {ordered}; the caller settled with the \
request-derived answer bytes = {answerOk}" }
      | _ => throw (IO.userError "SH1 order: expected two worker lanes")

private def sh1ResponderClientDefaults : IO Relation := do
  withBroker fun broker => do
    let headers := shHeaderBlock [("X-Default", "yes"), ("X-Dupe", "1"), ("X-Dupe", "2")]
    let prefixValue := "rp"
    let config : Nats.Transport.LeanIn.Service.Config :=
      { clientDefaults := { defaultHeaders := headers,
                            subjectPrefix := some prefixValue } }
    let routeKey := "sh1.responder.request"
    let effectiveRouteSubject := prefixValue ++ "." ++ routeKey
    let service := shSingleService effectiveRouteSubject
      (shEchoHandler effectiveRouteSubject " | responder".toUTF8) rfl
    let subjectResponder := prefixValue ++ ".via-responder"
    let subjectService := prefixValue ++ ".via-service"
    let payloadResponder : ByteArray := "sh1-responder-client".toUTF8
    let payloadService : ByteArray := "sh1-service-client".toUTF8
    let connConfig := shConnectionConfig broker.port "sh1-responder"
    withWorkerLanes "SH1 responder client defaults" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh1 responder defaults responder" connConfig
        let caller ← laneStart callerLane "sh1 responder defaults caller" connConfig
        let handle ← shRequireResult "sh1 responder defaults"
          (← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection config))
        let start ← laneOpResult responderLane "sh1 responder defaults responder"
          (Nats.Transport.LeanIn.Service.start handle service [routeKey])
        match start with
        | .error error => do
          let _ ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh1 responder defaults caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-responder-client-defaults", holds := false, detail := s!"the service start was refused: {error.message}" }
        | .ok running => do
          let subResponder ← shRequireResult "sh1 responder defaults"
            (← laneOpResult callerLane "sh1 responder defaults caller"
              (Nats.Transport.LeanIn.Client.subscribe caller subjectResponder))
          let subService ← shRequireResult "sh1 responder defaults"
            (← laneOpResult callerLane "sh1 responder defaults caller"
              (Nats.Transport.LeanIn.Client.subscribe caller subjectService))
          let publishResponder ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Client.publish
              (Nats.Transport.LeanIn.Service.Responder.client running)
              "via-responder" payloadResponder)
          let publishService ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Client.publish
              (Nats.Transport.LeanIn.Service.client handle) "via-service" payloadService)
          let msgResponder ← deliveryWithin callerLane "sh1 responder defaults caller"
            shDeliveryBound subResponder
          let msgService ← deliveryWithin callerLane "sh1 responder defaults caller"
            shDeliveryBound subService
          let configOk :=
            shServiceDefaultsMatch (Nats.Transport.LeanIn.Service.config handle) headers
              (some prefixValue) &&
            shClientDefaultsMatch
              (Nats.Transport.LeanIn.Client.config (Nats.Transport.LeanIn.Service.client handle))
              headers (some prefixValue) &&
            shClientDefaultsMatch
              (Nats.Transport.LeanIn.Client.config
                (Nats.Transport.LeanIn.Service.Responder.client running))
              headers (some prefixValue)
          let deliveryResponder := shMessageMatches msgResponder subjectResponder
            (some headers) payloadResponder
          let deliveryService := shMessageMatches msgService subjectService
            (some headers) payloadService
          let _ ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let closedPublish ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Client.publish
              (Nats.Transport.LeanIn.Service.Responder.client running)
              "via-responder-closed" payloadResponder)
          let _ ← laneOpResult callerLane "sh1 responder defaults caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh1 responder defaults responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh1-responder-client-defaults", holds := publishResponder.isOk && publishService.isOk && configOk &&
              deliveryResponder && deliveryService && shHandleClosed closedPublish, detail := s!"Responder.client and Service.client published with the handle's \
default headers and prefix: structured deliveries bound to {repr subjectResponder}/\
{repr subjectService} with the expected header blocks = {deliveryResponder}/{deliveryService}; \
Service.config and both client configs matched the handle defaults = {configOk}; the \
Responder.client handle was the internal client closed with the service = \
{shHandleClosed closedPublish}" }
      | _ => throw (IO.userError "SH1 responder client defaults: expected two worker lanes")

/-! ### SH2: worker binding, one connection per worker and Service lifecycle -/

private def sh2ServiceCreateUnboundRefused : IO Relation := do
  withPeerHost "SH2 create unbound" fun _ host peer => do
    let config := shConnectionConfig peer.port "sh2-create-unbound"
    withWorkerLanes "SH2 create unbound" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh2 create unbound" config
        let unbound ← shRunUnderUnbound "SH2 create unbound" lane
          (Nats.Transport.LeanIn.Connection.service session.connection {})
        let refused := shWorkerUnbound unbound
        let control ← laneOpResult lane "sh2 create unbound control"
          (Nats.Transport.LeanIn.Connection.service session.connection {})
        let controlOk ← match control with
          | .ok handle => do
            let defaults : Nats.Transport.LeanIn.Client.Config := {}
            let serviceConfig := Nats.Transport.LeanIn.Service.config handle
            let configOk :=
              serviceConfig.clientDefaults.defaultHeaders == defaults.defaultHeaders &&
                serviceConfig.clientDefaults.defaultRequestTimeoutMs ==
                  defaults.defaultRequestTimeoutMs &&
                serviceConfig.clientDefaults.defaultSubscriptionOptions ==
                  defaults.defaultSubscriptionOptions &&
                serviceConfig.clientDefaults.subjectPrefix == defaults.subjectPrefix &&
                serviceConfig.subscriptionOptions == ({} : Nats.Options) &&
                serviceConfig.queueGroup == none
            let closeResult ← laneOpResult lane "sh2 create unbound control"
              (Nats.Transport.LeanIn.Service.close handle)
            pure (configOk && closeResult.isOk)
          | .error _ => pure false
        let events ← peer.events
        let accepted := (peerConnectCids events).length
        let _ ← laneOpResult lane "sh2 create unbound"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-service-create-unbound-refused", holds := refused && controlOk && accepted == 1, detail := s!"Connection.service under an unbound Task.Ctx returned \
{shWorkerUnbound unbound}; the owning-lane control created a handle with default config and \
closed it = {controlOk}; the peer accepted {accepted} connection(s)" }
      | _ => throw (IO.userError "SH2 create unbound: expected one worker lane")

private def sh2ServiceCreateWrongWorkerRefused : IO Relation := do
  withPeerHost "SH2 create wrong worker" fun _ host peer => do
    let config := shConnectionConfig peer.port "sh2-create-wrong"
    withWorkerLanes "SH2 create wrong worker" 2 fun lanes => match lanes with
      | [laneA, laneB] => do
        let session ← laneStart laneA "sh2 create wrong worker A" config
        let wrong ← laneOpResult laneB "sh2 create wrong worker B"
          (Nats.Transport.LeanIn.Connection.service session.connection {})
        let refused := shWrongWorker wrong
        let control ← laneOpResult laneA "sh2 create wrong worker control"
          (Nats.Transport.LeanIn.Connection.service session.connection {})
        let controlOk ← match control with
          | .ok handle => do
            let closeResult ← laneOpResult laneA "sh2 create wrong worker control"
              (Nats.Transport.LeanIn.Service.close handle)
            pure closeResult.isOk
          | .error _ => pure false
        let events ← peer.events
        let accepted := (peerConnectCids events).length
        let _ ← laneOpResult laneA "sh2 create wrong worker A"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-service-create-wrong-worker-refused", holds := refused && controlOk && accepted == 1, detail := s!"Connection.service on worker B for worker A's connection returned \
wrongWorker = {refused}; the owning-lane control created and closed a handle = {controlOk}; \
the peer accepted {accepted} connection(s)" }
      | _ => throw (IO.userError "SH2 create wrong worker: expected two worker lanes")

private def sh2ServiceOperationWrongWorkerRefused : IO Relation := do
  withPeerHost "SH2 operation wrong worker" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-op-wrong"
    withWorkerLanes "SH2 operation wrong worker" 2 fun lanes => match lanes with
      | [laneA, laneB] => do
        let session ← laneStart laneA "sh2 op wrong worker A" config
        let handle ← shRequireResult "sh2 op wrong worker"
          (← laneOpResult laneA "sh2 op wrong worker A"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let routeSubject := "sh2.op.wrong.route"
        let routePayload : ByteArray := "sh2-op-wrong-request".toUTF8
        let routeSuffix : ByteArray := " | wrong-op".toUTF8
        let routeReply := "sh2.op.wrong.reply"
        let service := shSingleService routeSubject
          (shEchoHandler routeSubject routeSuffix) rfl
        let wrongStart ← laneOpResult laneB "sh2 op wrong worker B"
          (Nats.Transport.LeanIn.Service.start handle service [routeSubject])
        let wrongDrain ← laneOpResult laneB "sh2 op wrong worker B"
          (Nats.Transport.LeanIn.Service.drain handle)
        let eventsAttempts ← peer.events
        let noSubAfterAttempts := shPeerSubCount eventsAttempts routeSubject == 0
        let attemptCid := (peerConnectCids eventsAttempts).head?
        let noEofAfterAttempts := match attemptCid with
          | some cid => !shPeerEof eventsAttempts cid
          | none => false
        let acceptedAttempts := (peerConnectCids eventsAttempts).length
        let controlStart ← laneOpResult laneA "sh2 op wrong worker A"
          (Nats.Transport.LeanIn.Service.start handle service [routeSubject])
        let (controlAnswered, drainSub, drainOkResult) ← match controlStart with
          | .error _ => pure (false, none, none)
          | .ok _responder => do
            let eventsSub ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
              (fun events => (shPeerSubFor events routeSubject).isSome)
            let subRow := shPeerSubFor eventsSub routeSubject
            let delivered ← shPeerDeliver host "sh2 op wrong worker" peer hooks
              routeSubject routeReply routePayload ((← IO.monoMsNow) + shEventBound)
            let expected := routePayload ++ routeSuffix
            let eventsAns ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
              (fun events => shPeerPubMatches events routeReply expected)
            let answered := delivered && shPeerPubMatches eventsAns routeReply expected
            let drainResult ← laneOpResult laneA "sh2 op wrong worker A"
              (Nats.Transport.LeanIn.Service.drain handle)
            pure (answered, subRow, some drainResult)
        let eventsFinal ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => match drainSub, drainOkResult with
            | some sub, some (.ok ()) => shPeerUnsubbed events sub.cid sub.sid
            | _, _ => false)
        let drainUnsub := match drainSub, drainOkResult with
          | some sub, some (.ok ()) => shPeerUnsubbed eventsFinal sub.cid sub.sid
          | _, _ => false
        let finalSubCount := shPeerSubCount eventsFinal routeSubject
        let acceptedFinal := (peerConnectCids eventsFinal).length
        let finalCid := (peerConnectCids eventsFinal).head?
        let noEofFinal := match finalCid with
          | some cid => !shPeerEof eventsFinal cid
          | none => false
        let _ ← laneOpResult laneA "sh2 op wrong worker A"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-service-operation-wrong-worker-refused", holds := shWrongWorker wrongStart && shWrongWorker wrongDrain &&
            noSubAfterAttempts && noEofAfterAttempts && acceptedAttempts == 1 &&
            controlStart.isOk && controlAnswered && drainUnsub && finalSubCount == 1 &&
            acceptedFinal == 1 && noEofFinal, detail := s!"worker B's start returned wrongWorker = {shWrongWorker wrongStart} and \
drain returned wrongWorker = {shWrongWorker wrongDrain}; peer SUBs for the route after the \
attempts = {shPeerSubCount eventsAttempts routeSubject}; owning-lane control start = \
{controlStart.isOk}, answered = {controlAnswered}, drain unsubscribed its route sid = \
{drainUnsub}; final route SUBs = {finalSubCount} on {acceptedFinal} accepted connection(s) \
with no end event = {noEofFinal}" }
      | _ => throw (IO.userError "SH2 op wrong worker: expected two worker lanes")

private def sh2ServiceOperationUnboundRefused : IO Relation := do
  withPeerHost "SH2 operation unbound" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-op-unbound"
    withWorkerLanes "SH2 operation unbound" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh2 op unbound" config
        let handle ← shRequireResult "sh2 op unbound"
          (← laneOpResult lane "sh2 op unbound"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let routeSubject := "sh2.op.unbound.route"
        let routePayload : ByteArray := "sh2-op-unbound-request".toUTF8
        let routeSuffix : ByteArray := " | unbound-op".toUTF8
        let routeReply := "sh2.op.unbound.reply"
        let service := shSingleService routeSubject
          (shEchoHandler routeSubject routeSuffix) rfl
        let unbound ← shRunUnderUnbound "SH2 op unbound" lane
          (Nats.Transport.LeanIn.Service.start handle service [routeSubject])
        let refused := shWorkerUnbound unbound
        let eventsAttempts ← peer.events
        let noSubAfterAttempts := shPeerSubCount eventsAttempts routeSubject == 0
        let controlStart ← laneOpResult lane "sh2 op unbound"
          (Nats.Transport.LeanIn.Service.start handle service [routeSubject])
        let (controlAnswered, drainSub) ← match controlStart with
          | .error _ => pure (false, none)
          | .ok _responder => do
            let eventsSub ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
              (fun events => (shPeerSubFor events routeSubject).isSome)
            let subRow := shPeerSubFor eventsSub routeSubject
            let delivered ← shPeerDeliver host "sh2 op unbound" peer hooks
              routeSubject routeReply routePayload ((← IO.monoMsNow) + shEventBound)
            let expected := routePayload ++ routeSuffix
            let eventsAns ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
              (fun events => shPeerPubMatches events routeReply expected)
            let answered := delivered && shPeerPubMatches eventsAns routeReply expected
            pure (answered, subRow)
        let drainResult ← laneOpResult lane "sh2 op unbound"
          (Nats.Transport.LeanIn.Service.drain handle)
        let eventsFinal ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => match drainSub with
            | some sub => shPeerUnsubbed events sub.cid sub.sid
            | none => false)
        let drainUnsub := match drainSub with
          | some sub => shPeerUnsubbed eventsFinal sub.cid sub.sid
          | none => false
        let finalSubCount := shPeerSubCount eventsFinal routeSubject
        let _ ← laneOpResult lane "sh2 op unbound"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-service-operation-unbound-refused", holds := refused && noSubAfterAttempts && controlStart.isOk &&
            controlAnswered && drainResult.isOk && drainUnsub && finalSubCount == 1, detail := s!"Service.start under an unbound Task.Ctx returned workerUnbound = \
{refused}; peer SUBs after that attempt = {shPeerSubCount eventsAttempts routeSubject}; the \
owning-lane control start = {controlStart.isOk} registered its route, answered = \
{controlAnswered}, and drained with UNSUB = {drainUnsub}; final route SUBs = {finalSubCount}" }
      | _ => throw (IO.userError "SH2 op unbound: expected one worker lane")

private def sh2ServiceClosedRefused : IO Relation := do
  withPeerHost "SH2 closed refused" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-closed"
    withWorkerLanes "SH2 closed refused" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh2 closed refused" config
        let drainRoute := "sh2.closed.drain.route"
        let closeRoute := "sh2.closed.close.route"
        let freshDrain := "sh2.closed.drain.fresh"
        let freshClose := "sh2.closed.close.fresh"
        let controlRoute := "sh2.closed.control.route"
        let handlerDrain := shEchoHandler drainRoute " | drain".toUTF8
        let handlerClose := shEchoHandler closeRoute " | close".toUTF8
        let handlerControl := shEchoHandler controlRoute " | control".toUTF8
        let handleDrain ← shRequireResult "sh2 closed"
          (← laneOpResult lane "sh2 closed"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let handleClose ← shRequireResult "sh2 closed"
          (← laneOpResult lane "sh2 closed"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let _ ← shRequireResult "sh2 closed"
          (← laneOpResult lane "sh2 closed"
            (Nats.Transport.LeanIn.Service.start handleDrain
              (shSingleService drainRoute handlerDrain rfl) [drainRoute]))
        let _ ← shRequireResult "sh2 closed"
          (← laneOpResult lane "sh2 closed"
            (Nats.Transport.LeanIn.Service.start handleClose
              (shSingleService closeRoute handlerClose rfl) [closeRoute]))
        let eventsSubs ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => (shPeerSubFor events drainRoute).isSome &&
            (shPeerSubFor events closeRoute).isSome)
        let drainSub := shPeerSubFor eventsSubs drainRoute
        let closeSub := shPeerSubFor eventsSubs closeRoute
        let drainResult ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.drain handleDrain)
        let closeResult ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.close handleClose)
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => match drainSub, closeSub with
            | some a, some b => shPeerUnsubbed events a.cid a.sid &&
                shPeerUnsubbed events b.cid b.sid
            | _, _ => false)
        let drainPostStart ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.start handleDrain
            (shSingleService freshDrain (shEchoHandler freshDrain " | fresh".toUTF8) rfl)
            [freshDrain])
        let drainPostDrain ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.drain handleDrain)
        let drainPostClose ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.close handleDrain)
        let closePostStart ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.start handleClose
            (shSingleService freshClose (shEchoHandler freshClose " | fresh".toUTF8) rfl)
            [freshClose])
        let closePostDrain ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.drain handleClose)
        let closePostClose ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.close handleClose)
        let controlHandle ← shRequireResult "sh2 closed"
          (← laneOpResult lane "sh2 closed"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let controlStart ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.start controlHandle
            (shSingleService controlRoute handlerControl rfl) [controlRoute])
        let _ ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => (shPeerSubFor events controlRoute).isSome)
        let events ← shPollPeerQuiet peer 100
        let unsubsOk := match drainSub, closeSub with
          | some a, some b => shPeerUnsubbed events a.cid a.sid &&
              shPeerUnsubbed events b.cid b.sid
          | _, _ => false
        let countsOk := shPeerSubCount events drainRoute == 1 &&
          shPeerSubCount events closeRoute == 1 &&
          shPeerSubCount events freshDrain == 0 &&
          shPeerSubCount events freshClose == 0 &&
          shPeerSubCount events controlRoute == 1
        let finalCid := (peerConnectCids events).head?
        let noEof := match finalCid with
          | some cid => !shPeerEof events cid
          | none => false
        let _ ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Service.close controlHandle)
        let _ ← laneOpResult lane "sh2 closed"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-service-closed-refused", holds := drainResult.isOk && closeResult.isOk &&
            shOkUnit drainPostClose && shOkUnit closePostClose &&
            shHandleClosed drainPostStart && shHandleClosed drainPostDrain &&
            shHandleClosed closePostStart && shHandleClosed closePostDrain &&
            controlStart.isOk && unsubsOk && countsOk && noEof, detail := s!"after drain: start refused handleClosed = \
{shHandleClosed drainPostStart}, repeated drain refused handleClosed = \
{shHandleClosed drainPostDrain}, close succeeded = {shOkUnit drainPostClose}; after close: \
start refused handleClosed = {shHandleClosed closePostStart}, drain refused handleClosed = \
{shHandleClosed closePostDrain}, repeated close succeeded = {shOkUnit closePostClose}; route \
UNSUBs = {unsubsOk}; SUB counts (drain/close/fresh/fresh/control) = \
{shPeerSubCount events drainRoute}/{shPeerSubCount events closeRoute}/\
{shPeerSubCount events freshDrain}/{shPeerSubCount events freshClose}/\
{shPeerSubCount events controlRoute}; control start = {controlStart.isOk}; no connection end \
= {noEof}" }
      | _ => throw (IO.userError "SH2 closed refused: expected one worker lane")

private def sh2OneConnectionPerWorkerServe : IO Relation := do
  withBroker fun broker => do
    let markerR := "sh2.serve.marker.r"
    let markerC := "sh2.serve.marker.c"
    let markerPayload : ByteArray := "sh2-serve-marker".toUTF8
    let serviceSubject := "sh2.serve.subject"
    let requestPayload : ByteArray := "sh2-serve-request".toUTF8
    let answerSuffix : ByteArray := " | served".toUTF8
    let expectedAnswer := requestPayload ++ answerSuffix
    let configR := shConnectionConfig broker.port "sh2-serve-r"
    let configC := shConnectionConfig broker.port "sh2-serve-c"
    withWorkerLanes "SH2 one connection per worker" 2 fun lanes => match lanes with
      | [responderLane, callerLane] => do
        let responder ← laneStart responderLane "sh2 serve responder" configR
        let caller ← laneStart callerLane "sh2 serve caller" configC
        let _ ← laneOpResult responderLane "sh2 serve responder"
          (Nats.Transport.LeanIn.Client.publish responder.client markerR markerPayload)
        let _ ← laneOpResult responderLane "sh2 serve responder"
          (Nats.Transport.LeanIn.Connection.flush responder.connection 5000)
        let _ ← laneOpResult callerLane "sh2 serve caller"
          (Nats.Transport.LeanIn.Client.publish caller.client markerC markerPayload)
        let _ ← laneOpResult callerLane "sh2 serve caller"
          (Nats.Transport.LeanIn.Connection.flush caller.connection 5000)
        let handle ← shRequireResult "sh2 serve"
          (← laneOpResult responderLane "sh2 serve responder"
            (Nats.Transport.LeanIn.Connection.service responder.connection {}))
        let start ← laneOpResult responderLane "sh2 serve responder"
          (Nats.Transport.LeanIn.Service.start handle
            (shSingleService serviceSubject
              (shEchoHandler serviceSubject answerSuffix) rfl) [serviceSubject])
        match start with
        | .error error => do
          let _ ← laneOpResult responderLane "sh2 serve responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh2 serve caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh2 serve responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh2-one-connection-per-worker-client-request-service-serve", holds := false, detail := s!"the service start was refused: {error.message}" }
        | .ok _responder => do
          let requestResult ← laneOpResult callerLane "sh2 serve caller"
            (Nats.Transport.LeanIn.Client.request caller serviceSubject requestPayload
              (some shRequestTimeoutMs))
          let ready (rows : List TraceRow) : Bool :=
            (traceMarkerCid rows markerR).isSome &&
              (traceMarkerCid rows markerC).isSome &&
              !(subscriptionRowsFor rows serviceSubject).isEmpty &&
              match requestRowOn rows serviceSubject with
              | some request => match request.reply with
                | some reply => (publicationsOf rows).any (fun publication =>
                    publication.subject == reply && publication.reply.isNone)
                | none => false
              | none => false
          let rows ← awaitTraceUntil broker shTraceBoundMs ready
          let accepted := connectRows rows
          let rCid := traceMarkerCid rows markerR
          let cCid := traceMarkerCid rows markerC
          let connectionsOk := accepted.length == 2 &&
            match rCid, cCid with
            | some r, some c => r != c &&
                accepted.any (fun row => row.cid == r) &&
                accepted.any (fun row => row.cid == c)
            | _, _ => false
          let subs := subscriptionRowsFor rows serviceSubject
          let subOk := match rCid with
            | some r => subs.length == 1 &&
                subs.all (fun row => row.cid == r && row.queueGroup.isNone)
            | none => false
          let requestRow := requestRowOn rows serviceSubject
          let requestOk := match requestRow, cCid with
            | some request, some c => request.cid == c &&
                request.size == requestPayload.size && request.reply.isSome
            | _, _ => false
          let answerRows := match requestRow with
            | some request => match request.reply with
              | some reply => (publicationsOf rows).filter (fun (publication : Publication) =>
                  publication.subject == reply)
              | none => []
            | none => []
          let answerOk := match requestRow, answerRows.head?, rCid with
            | some request, some answer, some r =>
              answerRows.length == 1 && answer.reply.isNone &&
                answer.cid == r && answer.cid != request.cid &&
                answer.headerSize == 0 && answer.size == expectedAnswer.size
            | _, _, _ => false
          let callerOk := match requestResult with
            | .ok (.ok msg) => msg.headers == none &&
                msg.payload.toByteArray == expectedAnswer
            | _ => false
          let _ ← laneOpResult responderLane "sh2 serve responder"
            (Nats.Transport.LeanIn.Service.close handle)
          let _ ← laneOpResult callerLane "sh2 serve caller"
            (Nats.Transport.LeanIn.Connection.close caller)
          let _ ← laneOpResult responderLane "sh2 serve responder"
            (Nats.Transport.LeanIn.Connection.close responder)
          return { name := "sh2-one-connection-per-worker-client-request-service-serve", holds := start.isOk && connectionsOk && subOk && requestOk && answerOk &&
              callerOk, detail := s!"accepted connections = {accepted.length} with marker connections \
{repr (rCid, cCid)} = {connectionsOk}; the one service SUB is on the responder connection = \
{subOk}; the request PUB is on the caller connection = {requestOk}; the answer PUB is on the \
responder connection at the parsed reply with the handler's bytes = {answerOk}; the caller \
settled with those exact bytes = {callerOk}" }
      | _ => throw (IO.userError "SH2 serve: expected two worker lanes")

private def sh2DrainWaitsAcceptedWork : IO Relation := do
  withPeerHost "SH2 drain waits" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-drain-waits"
    withWorkerLanes "SH2 drain waits" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh2 drain waits" config
        let handle ← shRequireResult "sh2 drain waits"
          (← laneOpResult lane "sh2 drain waits"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let gate ← newTask Unit
        let entered ← newTask Unit
        let entries ← IO.mkRef 0
        let controls : NatsTransportLeanInTest.ServicePeers.DrainControls :=
          { gate, entered, entries }
        let _ ← shRequireResult "sh2 drain waits"
          (← laneOpResult lane "sh2 drain waits"
            (Nats.Transport.LeanIn.Service.startMachine handle controls
              [NatsTransportLeanInTest.ServicePeers.drainBundle]
              [NatsTransportLeanInTest.ServicePeers.drainSubject]))
        let siblingHandle ← shRequireResult "sh2 drain waits"
          (← laneOpResult lane "sh2 drain waits"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let siblingSubject := "sh2.drain.sibling"
        let siblingReply := "sh2.drain.sibling.reply"
        let siblingPayload : ByteArray := "sh2-drain-sibling".toUTF8
        let siblingSuffix : ByteArray := " | sibling".toUTF8
        let siblingExpected := siblingPayload ++ siblingSuffix
        let _ ← shRequireResult "sh2 drain waits"
          (← laneOpResult lane "sh2 drain waits"
            (Nats.Transport.LeanIn.Service.start siblingHandle
              (shSingleService siblingSubject
                (shEchoHandler siblingSubject siblingSuffix) rfl) [siblingSubject]))
        let eventsSubs ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => (shPeerSubFor events
              NatsTransportLeanInTest.ServicePeers.drainSubject).isSome &&
            (shPeerSubFor events siblingSubject).isSome)
        let drainSub := shPeerSubFor eventsSubs
          NatsTransportLeanInTest.ServicePeers.drainSubject
        let _ ← shPeerDeliver host "sh2 drain waits" peer hooks
          NatsTransportLeanInTest.ServicePeers.drainSubject
          NatsTransportLeanInTest.ServicePeers.drainReply
          NatsTransportLeanInTest.ServicePeers.drainPayload
          ((← IO.monoMsNow) + shEventBound)
        let enteredOk ← match ← awaitTaskBefore (shEventBound) controls.entered with
          | some () => pure true
          | none => pure false
        let gateHeld ← do
          let value ← LeanIn.Task.Join.value? controls.gate.cell
          pure value.isNone
        let (drainTask, drainPending) ← laneRun lane "sh2 drain waits" (fun _ =>
          liftA (singleStepContinuation
            (Nats.Transport.LeanIn.Service.drain handle)))
        let eventsHeld ← peer.events
        let noAnswerWhileHeld := !peerPublicationExistsOn eventsHeld
          NatsTransportLeanInTest.ServicePeers.drainReply
        let siblingDelivered ← shPeerDeliver host "sh2 drain waits" peer hooks
          siblingSubject siblingReply siblingPayload ((← IO.monoMsNow) + shEventBound)
        let eventsSibling ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => shPeerPubMatches events siblingReply siblingExpected)
        let siblingWhileHeld := siblingDelivered &&
          shPeerPubMatches eventsSibling siblingReply siblingExpected
        LeanIn.Task.Join.resolve controls.gate.cell (Runtime.sharedPush lane.executor) ()
        let drainResult ← awaitTaskBefore (offsetMs shDrainBound) drainTask
        let expectedAnswer := NatsTransportLeanInTest.ServicePeers.drainPayload ++
          NatsTransportLeanInTest.ServicePeers.drainAnswerSuffix
        let eventsAfter ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => shPeerPubMatches events
              NatsTransportLeanInTest.ServicePeers.drainReply expectedAnswer &&
            match drainSub with
            | some sub => shPeerUnsubbed events sub.cid sub.sid
            | none => false)
        let drainOk := match drainResult with
          | some (.ok ()) => true
          | _ => false
        let answerWritten := shPeerPubMatches eventsAfter
          NatsTransportLeanInTest.ServicePeers.drainReply expectedAnswer
        let withdrawn := match drainSub with
          | some sub => shPeerUnsubbed eventsAfter sub.cid sub.sid
          | none => false
        let flushResult ← laneOpResult lane "sh2 drain waits"
          (Nats.Transport.LeanIn.Connection.flush session.connection 5000)
        let eventsFinal ← peer.events
        let cid := match drainSub with
          | some sub => some sub.cid
          | none => (peerConnectCids eventsFinal).head?
        let noEof := match cid with
          | some actual => !shPeerEof eventsFinal actual
          | none => false
        let _ ← laneOpResult lane "sh2 drain waits"
          (Nats.Transport.LeanIn.Service.close siblingHandle)
        let _ ← laneOpResult lane "sh2 drain waits"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-drain-waits-accepted-work", holds := enteredOk && gateHeld && drainPending && noAnswerWhileHeld &&
            siblingWhileHeld && drainOk && answerWritten && withdrawn &&
            flushResult.isOk && noEof, detail := s!"the accepted handler entered = {enteredOk} and its gate remained held \
= {gateHeld}; the drain's continuation stayed pending while held = {drainPending}; no answer \
publication appeared before release = {noAnswerWhileHeld}; the sibling handle answered a \
peer-delivered request while the drain was pending = {siblingWhileHeld}; after release the \
drain returned ok = {drainOk} with the answer publication = {answerWritten} and matching route \
UNSUB = {withdrawn}; the connection flush succeeded = {flushResult.isOk} with no end event = \
{noEof}" }
      | _ => throw (IO.userError "SH2 drain waits: expected one worker lane")

private def sh2DrainReleasesOnlyServiceRegistrations : IO Relation := do
  withPeerHost "SH2 drain releases registrations" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-drain-releases"
    withWorkerLanes "SH2 drain releases" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh2 drain releases" config
        let serviceHandle ← shRequireResult "sh2 drain releases"
          (← laneOpResult lane "sh2 drain releases"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let subjectA := "sh2.drain.releases.a"
        let subjectB := "sh2.drain.releases.b"
        let runningA ← shRequireResult "sh2 drain releases"
          (← laneOpResult lane "sh2 drain releases"
            (Nats.Transport.LeanIn.Service.start serviceHandle
              (shSingleService subjectA (shEchoHandler subjectA " | a".toUTF8) rfl)
              [subjectA]))
        let runningB ← shRequireResult "sh2 drain releases"
          (← laneOpResult lane "sh2 drain releases"
            (Nats.Transport.LeanIn.Service.start serviceHandle
              (shSingleService subjectB (shEchoHandler subjectB " | b".toUTF8) rfl)
              [subjectB]))
        let siblingHandle ← shRequireResult "sh2 drain releases"
          (← laneOpResult lane "sh2 drain releases"
            (Nats.Transport.LeanIn.Connection.client session.connection {}))
        let siblingSubject := "sh2.drain.releases.sibling"
        let siblingReply := "sh2.drain.releases.sibling.reply"
        let scriptedPayload : ByteArray := "sh2-drain-releases-scripted".toUTF8
        let subscription ← shRequireResult "sh2 drain releases"
          (← laneOpResult lane "sh2 drain releases"
            (Nats.Transport.LeanIn.Client.subscribe siblingHandle siblingSubject))
        let eventsSubs ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => (shPeerSubFor events subjectA).isSome &&
            (shPeerSubFor events subjectB).isSome &&
            (shPeerSubFor events siblingSubject).isSome)
        let subA := shPeerSubFor eventsSubs subjectA
        let subB := shPeerSubFor eventsSubs subjectB
        let siblingSub := shPeerSubFor eventsSubs siblingSubject
        let internalBefore := "sh2.drain.releases.internal.before"
        let internalBeforePayload : ByteArray := "sh2-drain-internal-before".toUTF8
        let internalBeforeResult ← laneOpResult lane "sh2 drain releases"
          (Nats.Transport.LeanIn.Client.publish (Nats.Transport.LeanIn.Service.client serviceHandle)
            internalBefore internalBeforePayload)
        let eventsBefore ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => shPeerPubMatches events internalBefore internalBeforePayload)
        let internalBeforeObserved := internalBeforeResult.isOk &&
          shPeerPubMatches eventsBefore internalBefore internalBeforePayload
        let (parkedFaultTask, faultReadParked) ← laneRun lane "sh2 drain releases"
          (fun _ => liftA (parkFaultRead runningA))
        let drainResult ← laneOpResult lane "sh2 drain releases"
          (Nats.Transport.LeanIn.Service.drain serviceHandle)
        let parkedFault ← awaitTaskBefore (offsetMs shDrainBound) parkedFaultTask
        let parkedFaultEnd := match parkedFault with
          | some none => true
          | _ => false
        let (subsequentFault, subsequentFaultObserved) ←
          nextFaultWithin lane "sh2 drain releases" runningB
        let subsequentFaultEnd := subsequentFaultObserved && subsequentFault.isNone
        let eventsDrained ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => match subA, subB with
            | some a, some b => shPeerUnsubbed events a.cid a.sid &&
                shPeerUnsubbed events b.cid b.sid
            | _, _ => false)
        let routeUnsubs := match subA, subB with
          | some a, some b => shPeerUnsubbed eventsDrained a.cid a.sid &&
              shPeerUnsubbed eventsDrained b.cid b.sid
          | _, _ => false
        let siblingStillSubscribed := match siblingSub with
          | some sib => !shPeerUnsubbed eventsDrained sib.cid sib.sid &&
              shPeerSubCount eventsDrained siblingSubject == 1
          | none => false
        let internalAfter := "sh2.drain.releases.internal.after"
        let internalAfterPayload : ByteArray := "sh2-drain-internal-after".toUTF8
        let internalAfterResult ← laneOpResult lane "sh2 drain releases"
          (Nats.Transport.LeanIn.Client.publish (Nats.Transport.LeanIn.Service.client serviceHandle)
            internalAfter internalAfterPayload)
        let internalClosed := shHandleClosed internalAfterResult
        let delivered ← shPeerDeliver host "sh2 drain releases" peer hooks
          siblingSubject siblingReply scriptedPayload ((← IO.monoMsNow) + shEventBound)
        let msg ← deliveryWithin lane "sh2 drain releases" shDeliveryBound subscription
        let siblingReceived := delivered &&
          shMessageMatches msg siblingSubject none scriptedPayload
        let flushResult ← laneOpResult lane "sh2 drain releases"
          (Nats.Transport.LeanIn.Connection.flush session.connection 5000)
        let eventsFinal ← peer.events
        let cid := match subA with
          | some sub => some sub.cid
          | none => (peerConnectCids eventsFinal).head?
        let noEof := match cid with
          | some actual => !shPeerEof eventsFinal actual
          | none => false
        let internalAfterPublished := shPeerPubMatches eventsFinal
          internalAfter internalAfterPayload
        let noInternalAfterPublication := !internalAfterPublished
        let _ ← laneOpResult lane "sh2 drain releases"
          (Nats.Transport.LeanIn.Client.close siblingHandle)
        let _ ← laneOpResult lane "sh2 drain releases"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-drain-releases-only-service-registrations", holds := drainResult.isOk && internalBeforeObserved && faultReadParked && parkedFaultEnd &&
            subsequentFaultEnd && routeUnsubs &&
            siblingStillSubscribed && internalClosed && noInternalAfterPublication &&
            siblingReceived && flushResult.isOk && noEof, detail := s!"the internal client published before drain = {internalBeforeObserved}; \
the parked nextFault read was registered on the open empty fault queue = {faultReadParked}; \
after Service.drain the parked read settled with value {repr parkedFault} (fault queue end = \
{parkedFaultEnd}) within the watchdog; a subsequent nextFault returned {repr subsequentFault} \
inside its bound = {subsequentFaultObserved} (fault queue end = {subsequentFaultEnd}); \
drain returned ok = {drainResult.isOk} and unsubscribed each route sid = {routeUnsubs}; the \
sibling subscription stayed subscribed = {siblingStillSubscribed} and received the scripted \
message = {siblingReceived}; the internal client refused a later publish with handleClosed \
= {internalClosed} with no publication on that subject = {noInternalAfterPublication}; the \
connection flushed = {flushResult.isOk} with no end event = {noEof}" }
      | _ => throw (IO.userError "SH2 drain releases: expected one worker lane")

private def sh2CloseRetiresInFlightAndReleasesOnlyServiceState : IO Relation := do
  withPeerHost "SH2 close retires" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-close-retires"
    let gateHolder ← IO.mkRef (none : Option NatsTransport.Gate)
    let cleanupExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    try
      withWorkerLanes "SH2 close retires" 1 fun lanes => match lanes with
        | [lane] => do
          let session ← laneStart lane "sh2 close retires" config
          let handle ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Connection.service session.connection {}))
          let controlFinished ← IO.mkRef false
          let heldFinished ← IO.mkRef false
          clearHandoffSeam
          let _ ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Service.start handle
                (shCloseService controlFinished heldFinished)
                [shCloseControlSubject]))
          let siblingHandle ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Connection.client session.connection {}))
          let siblingSubject := "sh2.close.sibling"
          let siblingReply := "sh2.close.sibling.reply"
          let siblingPubSubject := "sh2.close.sibling.pub"
          let siblingPubPayload : ByteArray := "sh2-close-sibling-pub".toUTF8
          let scriptedPayload : ByteArray := "sh2-close-scripted".toUTF8
          let subscription ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Client.subscribe siblingHandle siblingSubject))
          Std.Async.System.setEnvVar handoffSeamMode "hold"
          Std.Async.System.setEnvVar handoffSeamGate ""
          let _ ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Service.start handle
                (shCloseService controlFinished heldFinished)
                [shHeldSubject]))
          clearHandoffSeam
          let eventsSubs ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
            (fun events => (shPeerSubFor events shCloseControlSubject).isSome &&
              (shPeerSubFor events shHeldSubject).isSome &&
              (shPeerSubFor events siblingSubject).isSome)
          let heldSub := shPeerSubFor eventsSubs shHeldSubject
          let controlReply := "sh2.close.control.reply"
          let controlPayload : ByteArray := "sh2-close-control".toUTF8
          let controlSideExpected := controlPayload ++ shCloseControlSideSuffix
          let controlAnswerExpected := controlPayload ++ shCloseControlSuffix
          let controlDelivered ← shPeerDeliver host "sh2 close retires" peer hooks
            shCloseControlSubject controlReply controlPayload
            ((← IO.monoMsNow) + shEventBound)
          let eventsControl ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
            (fun events =>
              shPeerPubMatches events shCloseControlSideSubject controlSideExpected &&
                shPeerPubMatches events controlReply controlAnswerExpected)
          let controlSideObserved := controlDelivered &&
            shPeerPubMatches eventsControl shCloseControlSideSubject controlSideExpected
          let controlAnswerObserved := controlDelivered &&
            shPeerPubMatches eventsControl controlReply controlAnswerExpected
          let controlSideDetected :=
            peerPublicationExistsOn eventsControl shCloseControlSideSubject
          let batchFinished ← IO.mkRef false
          let batchReply := "sh2.close.batch.reply"
          let batchPayload : ByteArray := "sh2-close-batch".toUTF8
          let batchSideExpected := batchPayload ++ shBatchSideSuffix
          let batchAnswerExpected := batchPayload ++ shBatchSuffix
          let batchHandle ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Connection.service session.connection {}))
          let gate ← NatsTransport.arm
          gateHolder.set (some gate)
          let _ ← shRequireResult "sh2 close retires"
            (← laneOpResult lane "sh2 close retires"
              (Nats.Transport.LeanIn.Service.start batchHandle
                (shSingleService shBatchSubject
                  (shPublishingHandler shBatchSubject shBatchSuffix
                    shBatchSideSubject shBatchSideSuffix batchFinished) rfl)
                [shBatchSubject]))
          let eventsBatchSubs ← awaitPeerEventsUntil peer
            ((← IO.monoMsNow) + shEventBound)
            (fun events => (shPeerSubFor events shBatchSubject).isSome)
          let batchSub := shPeerSubFor eventsBatchSubs shBatchSubject
          let batchDelivered ← shPeerDeliver host "sh2 close retires" peer hooks
            shBatchSubject batchReply batchPayload ((← IO.monoMsNow) + shEventBound)
          let batchGateEntered ← semaphoreEnteredBefore gate.publicationEntered
            ((← IO.monoMsNow) + shEventBound)
          let batchQueued ← batchFinished.get
          let batchCloseTask ← laneSpawnOp lane "sh2 close retires"
            (Nats.Transport.LeanIn.Service.close batchHandle)
          let batchCloseResult ← awaitTaskBefore (offsetMs shDrainBound) batchCloseTask
          let batchCloseOk := match batchCloseResult with
            | some (.ok ()) => true
            | _ => false
          let eventsBatchUnsub ← awaitPeerEventsUntil peer
            ((← IO.monoMsNow) + shEventBound)
            (fun events => match batchSub with
              | some sub => shPeerUnsubbed events sub.cid sub.sid
              | none => false)
          let batchWithdrawn := match batchSub with
            | some sub => shPeerUnsubbed eventsBatchUnsub sub.cid sub.sid
            | none => false
          let noBatchSideWhileHeld :=
            !peerPublicationExistsOn eventsBatchUnsub shBatchSideSubject &&
              !shPeerPubMatches eventsBatchUnsub shBatchSideSubject batchSideExpected
          let noBatchAnswerWhileHeld :=
            !peerPublicationExistsOn eventsBatchUnsub batchReply &&
              !shPeerPubMatches eventsBatchUnsub batchReply batchAnswerExpected
          LeanIn.Task.Sync.Semaphore.release gate.publicationRelease
            (Runtime.sharedPush lane.executor)
          let controlAfterReply := "sh2.close.control.after.reply"
          let controlAfterPayload : ByteArray := "sh2-close-control-after".toUTF8
          let controlAfterSideExpected := controlAfterPayload ++ shCloseControlSideSuffix
          let controlAfterAnswerExpected := controlAfterPayload ++ shCloseControlSuffix
          let controlAfterDelivered ← shPeerDeliver host "sh2 close retires" peer hooks
            shCloseControlSubject controlAfterReply controlAfterPayload
            ((← IO.monoMsNow) + shEventBound)
          let eventsBatchAfter ← awaitPeerEventsUntil peer
            ((← IO.monoMsNow) + shEventBound)
            (fun events =>
              shPeerPubMatches events shCloseControlSideSubject controlAfterSideExpected &&
                shPeerPubMatches events controlAfterReply controlAfterAnswerExpected)
          let batchControlAfterObserved := controlAfterDelivered &&
            shPeerPubMatches eventsBatchAfter shCloseControlSideSubject controlAfterSideExpected &&
            shPeerPubMatches eventsBatchAfter controlAfterReply controlAfterAnswerExpected
          let noBatchSideAfterRelease :=
            !peerPublicationExistsOn eventsBatchAfter shBatchSideSubject &&
              !shPeerPubMatches eventsBatchAfter shBatchSideSubject batchSideExpected
          let noBatchAnswerAfterRelease :=
            !peerPublicationExistsOn eventsBatchAfter batchReply &&
              !shPeerPubMatches eventsBatchAfter batchReply batchAnswerExpected
          let batchInternalSubject := "sh2.close.batch.internal.after"
          let batchInternalPayload : ByteArray := "sh2-close-batch-internal".toUTF8
          let batchInternalResult ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Client.publish
              (Nats.Transport.LeanIn.Service.client batchHandle)
              batchInternalSubject batchInternalPayload)
          let batchInternalClosed := shHandleClosed batchInternalResult
          let requestReply := "sh2.close.held.reply"
          let requestPayload : ByteArray := "sh2-close-request".toUTF8
          let heldSideExpected := requestPayload ++ shHeldSideSuffix
          let delivered ← shPeerDeliver host "sh2 close retires" peer hooks
            shHeldSubject requestReply requestPayload ((← IO.monoMsNow) + shEventBound)
          let enteredOk ← awaitEnvBefore handoffSeamGate "entered"
            ((← IO.monoMsNow) + shEventBound)
          let closeTask ← laneSpawnOp lane "sh2 close retires"
            (Nats.Transport.LeanIn.Service.close handle)
          let closeResult ← awaitTaskBefore (offsetMs shDrainBound) closeTask
          let closeOk := match closeResult with
            | some (.ok ()) => true
            | _ => false
          let eventsClosed ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
            (fun events => match heldSub with
              | some sub => shPeerUnsubbed events sub.cid sub.sid
              | none => false)
          let withdrawn := match heldSub with
            | some sub => shPeerUnsubbed eventsClosed sub.cid sub.sid
            | none => false
          let noAnswerWhileHeld := !peerPublicationExistsOn eventsClosed requestReply
          let noHeldSideWhileHeld :=
            !peerPublicationExistsOn eventsClosed shHeldSideSubject &&
              !shPeerPubMatches eventsClosed shHeldSideSubject heldSideExpected
          let internalAfter := "sh2.close.internal.after"
          let internalAfterPayload : ByteArray := "sh2-close-internal".toUTF8
          let internalAfterResult ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Client.publish (Nats.Transport.LeanIn.Service.client handle)
              internalAfter internalAfterPayload)
          let internalClosed := shHandleClosed internalAfterResult
          let siblingDelivered ← shPeerDeliver host "sh2 close retires" peer hooks
            siblingSubject siblingReply scriptedPayload ((← IO.monoMsNow) + shEventBound)
          let siblingMsg ← deliveryWithin lane "sh2 close retires" shDeliveryBound subscription
          let siblingReceived := siblingDelivered &&
            shMessageMatches siblingMsg siblingSubject none scriptedPayload
          let siblingPubResult ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Client.publish siblingHandle
              siblingPubSubject siblingPubPayload)
          let eventsSib ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
            (fun events => shPeerPubMatches events siblingPubSubject siblingPubPayload)
          let siblingPubObserved := siblingPubResult.isOk &&
            shPeerPubMatches eventsSib siblingPubSubject siblingPubPayload
          let flushResult ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Connection.flush session.connection 5000)
          Std.Async.System.setEnvVar handoffSeamGate "released"
          let finishedOk ← shAwaitFlag heldFinished ((← IO.monoMsNow) + shEventBound)
          let eventsQuiet ← shPollPeerQuiet peer shQuietWindowMs
          let noAnswerAfterRelease := !peerPublicationExistsOn eventsQuiet requestReply
          let postFlushResult ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Connection.flush session.connection 5000)
          let eventsFinal ← peer.events
          let noHeldSideAfterRelease :=
            !peerPublicationExistsOn eventsFinal shHeldSideSubject &&
              !shPeerPubMatches eventsFinal shHeldSideSubject heldSideExpected
          let noBatchSideFinal :=
            !peerPublicationExistsOn eventsFinal shBatchSideSubject &&
              !shPeerPubMatches eventsFinal shBatchSideSubject batchSideExpected
          let noBatchAnswerFinal :=
            !peerPublicationExistsOn eventsFinal batchReply &&
              !shPeerPubMatches eventsFinal batchReply batchAnswerExpected
          let cid := match heldSub with
            | some sub => some sub.cid
            | none => (peerConnectCids eventsFinal).head?
          let noEof := match cid with
            | some actual => !shPeerEof eventsFinal actual
            | none => false
          let internalAfterPublished := shPeerPubMatches eventsFinal
            internalAfter internalAfterPayload
          let noInternalAfterPublication := !internalAfterPublished
          let _ ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Client.close siblingHandle)
          let _ ← laneOpResult lane "sh2 close retires"
            (Nats.Transport.LeanIn.Connection.close session.connection)
          return { name := "sh2-close-retires-in-flight-and-releases-only-service-state", holds := controlSideObserved && controlAnswerObserved && controlSideDetected && enteredOk && delivered && closeOk &&
              withdrawn && noAnswerWhileHeld && noHeldSideWhileHeld && internalClosed &&
              noInternalAfterPublication && siblingReceived && siblingPubObserved &&
              flushResult.isOk && finishedOk && noAnswerAfterRelease &&
              noHeldSideAfterRelease && postFlushResult.isOk && noEof &&
              batchDelivered && batchQueued && batchGateEntered && batchCloseOk &&
              batchWithdrawn && noBatchSideWhileHeld && noBatchAnswerWhileHeld &&
              batchControlAfterObserved && noBatchSideAfterRelease &&
              noBatchAnswerAfterRelease && batchInternalClosed &&
              noBatchSideFinal && noBatchAnswerFinal, detail := s!"the live control route's queued publication on \
{repr shCloseControlSideSubject} with exact payload was observed = {controlSideObserved}, \
detected by peerPublicationExistsOn = {controlSideDetected}, and its answer on \
{repr controlReply} = {controlAnswerObserved}; the prepared-batch route's handler was \
delivered = {batchDelivered} and queued its side publication = {batchQueued}; the \
post-batch-preparation publication gate entered = {batchGateEntered}; close returned ok \
while the batch was held = {batchCloseOk}; the dedicated route registration withdrew = \
{batchWithdrawn}; no retired queued side publication appeared before release = \
{noBatchSideWhileHeld} and no retired answer publication appeared before release = \
{noBatchAnswerWhileHeld}; the live control route's post-release queued publication and \
answer were observed = {batchControlAfterObserved}; no retired queued side publication \
appeared after release = {noBatchSideAfterRelease} and no retired answer publication \
appeared after release = {noBatchAnswerAfterRelease}; the dedicated internal client closed \
= {batchInternalClosed}; final events carried no retired batch side or answer publication \
= {noBatchSideFinal && noBatchAnswerFinal}; the accepted held handler entered \
its gate = {enteredOk} and its request was delivered = {delivered}; close returned ok while \
the handler was held = {closeOk}; the route registration withdrew = {withdrawn}; no held side \
publication appeared before release = {noHeldSideWhileHeld} and no answer publication before \
release = {noAnswerWhileHeld}; the internal client closed = {internalClosed} with no \
publication on its subject = {noInternalAfterPublication}; the sibling client received the \
scripted message = {siblingReceived} and its publication was observed = \
{siblingPubObserved}; the connection flushed = {flushResult.isOk}; after release the handler \
finished = {finishedOk}, no answer publication followed = {noAnswerAfterRelease}, and no \
queued side publication for the retired entry appeared = {noHeldSideAfterRelease}; the \
post-release flush succeeded = {postFlushResult.isOk} with no connection end = {noEof}" }
        | _ => throw (IO.userError "SH2 close retires: expected one worker lane")
    finally
      Std.Async.System.setEnvVar handoffSeamGate "released"
      clearHandoffSeam
      clearGate cleanupExecutor gateHolder

private def sh2CloseSecondSucceeds : IO Relation := do
  withPeerHost "SH2 close second" fun hooks host peer => do
    let config := shConnectionConfig peer.port "sh2-close-second"
    withWorkerLanes "SH2 close second" 1 fun lanes => match lanes with
      | [lane] => do
        let session ← laneStart lane "sh2 close second" config
        let handle ← shRequireResult "sh2 close second"
          (← laneOpResult lane "sh2 close second"
            (Nats.Transport.LeanIn.Connection.service session.connection {}))
        let routeSubject := "sh2.close.second.route"
        let routeService := shSingleService routeSubject
          (shEchoHandler routeSubject " | close-second".toUTF8) rfl
        let _ ← shRequireResult "sh2 close second"
          (← laneOpResult lane "sh2 close second"
            (Nats.Transport.LeanIn.Service.start handle routeService [routeSubject]))
        let siblingHandle ← shRequireResult "sh2 close second"
          (← laneOpResult lane "sh2 close second"
            (Nats.Transport.LeanIn.Connection.client session.connection {}))
        let siblingSubject := "sh2.close.second.sibling"
        let siblingReply := "sh2.close.second.sibling.reply"
        let siblingPubSubject := "sh2.close.second.sibling.pub"
        let siblingPubPayload : ByteArray := "sh2-close-second-pub".toUTF8
        let scriptedPayload : ByteArray := "sh2-close-second-scripted".toUTF8
        let subscription ← shRequireResult "sh2 close second"
          (← laneOpResult lane "sh2 close second"
            (Nats.Transport.LeanIn.Client.subscribe siblingHandle siblingSubject))
        let eventsSubs ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => (shPeerSubFor events routeSubject).isSome &&
            (shPeerSubFor events siblingSubject).isSome)
        let routeSub := shPeerSubFor eventsSubs routeSubject
        let siblingSub := shPeerSubFor eventsSubs siblingSubject
        let firstClose ← laneOpResult lane "sh2 close second"
          (Nats.Transport.LeanIn.Service.close handle)
        let secondClose ← laneOpResult lane "sh2 close second"
          (Nats.Transport.LeanIn.Service.close handle)
        let eventsUnsub ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => match routeSub with
            | some sub => shPeerUnsubbed events sub.cid sub.sid
            | none => false)
        let routeUnsubscribed := match routeSub with
          | some sub => shPeerUnsubbed eventsUnsub sub.cid sub.sid
          | none => false
        let delivered ← shPeerDeliver host "sh2 close second" peer hooks
          siblingSubject siblingReply scriptedPayload ((← IO.monoMsNow) + shEventBound)
        let msg ← deliveryWithin lane "sh2 close second" shDeliveryBound subscription
        let siblingReceived := delivered &&
          shMessageMatches msg siblingSubject none scriptedPayload
        let siblingPubResult ← laneOpResult lane "sh2 close second"
          (Nats.Transport.LeanIn.Client.publish siblingHandle
            siblingPubSubject siblingPubPayload)
        let eventsPub ← awaitPeerEventsUntil peer ((← IO.monoMsNow) + shEventBound)
          (fun events => shPeerPubMatches events siblingPubSubject siblingPubPayload)
        let siblingPubObserved := siblingPubResult.isOk &&
          shPeerPubMatches eventsPub siblingPubSubject siblingPubPayload
        let flushResult ← laneOpResult lane "sh2 close second"
          (Nats.Transport.LeanIn.Connection.flush session.connection 5000)
        let eventsFinal ← peer.events
        let siblingStillSubscribed := match siblingSub with
          | some sub => !shPeerUnsubbed eventsFinal sub.cid sub.sid &&
              shPeerSubCount eventsFinal siblingSubject == 1
          | none => false
        let cid := match routeSub with
          | some sub => some sub.cid
          | none => (peerConnectCids eventsFinal).head?
        let noEof := match cid with
          | some actual => !shPeerEof eventsFinal actual
          | none => false
        let _ ← laneOpResult lane "sh2 close second"
          (Nats.Transport.LeanIn.Client.close siblingHandle)
        let _ ← laneOpResult lane "sh2 close second"
          (Nats.Transport.LeanIn.Connection.close session.connection)
        return { name := "sh2-close-second-succeeds", holds := firstClose.isOk && secondClose.isOk && routeUnsubscribed &&
            siblingReceived && siblingPubObserved && flushResult.isOk &&
            siblingStillSubscribed && noEof, detail := s!"the first close returned ok = {firstClose.isOk} and the second close \
returned ok = {secondClose.isOk}; the route registration withdrew = {routeUnsubscribed}; the \
sibling client received the scripted message = {siblingReceived} and published its own message \
= {siblingPubObserved}; the sibling subscription stayed subscribed = \
{siblingStillSubscribed}; the connection flushed = {flushResult.isOk} with no end event = \
{noEof}" }
      | _ => throw (IO.userError "SH2 close second: expected one worker lane")

private def runServiceHandle : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  try
    let relations : List Relation :=
      [ ← sh1ServiceClientDefaults,
        ← sh1SubscriptionOptionsDefault,
        ← sh1QueueGroupDefault,
        ← sh1QueuedPublishHeaderMerge,
        ← sh1QueuedPublishSubjectPrefix,
        ← sh1QueuedPublicationPrecedesAnswer,
        ← sh1ResponderClientDefaults,
        ← sh2ServiceCreateUnboundRefused,
        ← sh2ServiceCreateWrongWorkerRefused,
        ← sh2ServiceOperationWrongWorkerRefused,
        ← sh2ServiceOperationUnboundRefused,
        ← sh2ServiceClosedRefused,
        ← sh2OneConnectionPerWorkerServe,
        ← sh2DrainWaitsAcceptedWork,
        ← sh2DrainReleasesOnlyServiceRegistrations,
        ← sh2CloseRetiresInFlightAndReleasesOnlyServiceState,
        ← sh2CloseSecondSucceeds ]
    for relation in relations do IO.println relation.render
    let ok := relations.all (fun relation => relation.holds)
    IO.println s!"SERVICE|result|{if ok then "PASS" else "FAIL"}|service-handle"
    (← IO.getStdout).flush
    return if ok then 0 else 1
  catch error =>
    setupFailure s!"service-handle: {error}"

end NatsTransportLeanInTest.ContractService

open NatsTransportLeanInTest.ContractService

/-- Run a selector and then stop the runtime loop on both success and failure so no
carrier loop or loop watcher outlives the process. After the loop is stopped the
selector's status is final: flushing and exiting with it prevents a background
task or carrier thread left over from an earlier route from keeping the process
alive after the result line is printed. -/
private def finishSelector (action : IO UInt32) : IO UInt32 := do
  let outcome : Except IO.Error UInt32 ← try
      pure (.ok (← action))
    catch error => pure (.error error)
  let cleanup : Option IO.Error ← try
      stopRuntime "SERVICE"
      pure none
    catch error => pure (some error)
  let flushOutput : IO Unit := do
    let _ ← (← IO.getStdout).flush
    let _ ← (← IO.getStderr).flush
  match outcome, cleanup with
  | .ok code, none =>
    flushOutput
    IO.Process.exit code.toUInt8
  | .ok _, some error =>
    flushOutput
    throw error
  | .error primary, none =>
    flushOutput
    throw primary
  | .error primary, some cleanupError =>
    flushOutput
    throw (IO.userError s!"{primary}; cleanup also failed stopping the runtime loop: \
{cleanupError}")

/-- The driver's entry point: `service` is the `IO` route, `machine` is the
compiled-machine route, `drain` covers the graceful and abrupt ends, `failure`
covers handler and publication fault reporting and the ws service routes (C13),
`wildcard` covers the pattern-aware wildcard route, `overlap` covers one
arrival matching two registrations, `tls` covers TLS7 and the wss service routes
(WS2), `handler-publish` covers the compiled
machine's capability publish path, `handler-await` covers the compiled
machine's awaited request/reply, lane observation and two-worker drain path, and
`handler-http` covers the compiled machine's supplied-pool HTTP exchange, typed
exchange failures, lane continuity and two-worker drain path; no
argument runs the `service` scenario.
`service-without-hp4` runs every pre-existing service scenario plus HP1–HP3 and
excludes HP4 for the driver-only reconstruction. `c2` runs the source-level
conformance check of `Handler.lean` and `Service.lean` to the core service
session. `wconn` runs WC1 and `topology` runs WC3a–WC3d. `service-handle`
runs the SH1 and SH2 Service-handle scenarios. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] => finishSelector runService
  | ["service"] => finishSelector runService
  | ["service-without-hp4"] => finishSelector runServiceWithoutHp4
  | ["machine"] => finishSelector runMachine
  | ["handler-publish"] => finishSelector runHandlerPublish
  | ["handler-await"] => finishSelector runHandlerAwait
  | ["handler-http"] => finishSelector runHandlerHttp
  | ["drain"] => finishSelector runDrain
  | ["failure"] => finishSelector runFailure
  | ["wildcard"] => finishSelector runWildcardSelector
  | ["overlap"] => finishSelector runOverlapSelector
  | ["tls"] => finishSelector runTlsSelector
  | ["c2"] => finishSelector runC2
  | ["wconn"] => finishSelector runWconn
  | ["topology"] => finishSelector runTopology
  | ["service-handle"] => finishSelector runServiceHandle
  | selector => do
    IO.eprintln s!"service-contract|setup|unknown selector {selector}"
    return 2
