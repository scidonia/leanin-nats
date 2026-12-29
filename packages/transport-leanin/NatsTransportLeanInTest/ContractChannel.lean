import Http.H1
import NatsTransport.LeanIn.Tls
import Http.WebSocket.Handshake
import Http.Wire
import Nats.Info
import Nats.Wire
import Std.Async.Timer
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.Connection
import NatsTransportLeanInTest.ChannelPeers

/-!
# The `transport-leanin` channel contract driver

Each selector is one behavior contract at the public channel boundary: a caller
uses `Nats.Transport.LeanIn.Channel.connect`, `write`, `read?` or `close` against
a real loopback `nats-server` 2.15.3 or against a controlled loopback peer. The
driver prints one `<TAG>|<relation>|PASS|…` or `<TAG>|<relation>|FAIL|…` line per
relation and then `<TAG>|result|…`; it exits `0` when every relation holds, `1`
when a relation fails, and `2` when the run could not reach its observations
(a missing broker, certificate, child process or peer event).

The four success contracts (`tcp1`, `tls1`, `ws1`, `wss1`) round-trip a fixed
binary `PUB` through a real broker and compare the parsed `MSG` body with the
three-byte body embedded in the encoded frame the caller wrote. The failure
contracts use controlled peers whose
observations the driver reads as events and connection IDs, never as text
searched out of concatenated output. Running the executable with no argument
runs the four success contracts.

No scenario reaches a network outside loopback, and no peer or certificate
outlives the invocation that created it.
-/

namespace NatsTransportLeanInTest.ContractChannel

open LeanIn

/-! ## Shared observation helpers -/

/-- Render one parsed peer event for an observation line. -/
private def renderEvent : Option ChannelPeers.ConnectionEvent → String
  | some event => s!"connection {event.id} at order {event.order}"
  | none => "no event"

/-- Render a transport failure. -/
private def renderNetError : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Render a TLS-layer failure. -/
private def renderTlsError (error : Nats.Transport.LeanIn.Tls.Error) : String :=
  match error with
  | .connect message => s!"tls connect: {message}"
  | .timeout => "tls timeout"
  | .io message => s!"tls io: {message}"
  | .insecureSkipVerify | .clientIdentityPair | .invalidServerName =>
      Nats.Transport.LeanIn.Tls.Error.message error

/-- Render the channel's establishment failure. -/
private def renderChannelError : Nats.Transport.LeanIn.Error → String
  | .connect error => s!"transport {renderNetError error}"
  | .tls error => renderTlsError error
  | .websocket error => s!"websocket {Nats.Transport.LeanIn.WebSocketError.describe error}"

/-- Run the channel's computation on the driver's `IO.Error` channel, keeping
the typed failure's text. -/
private def liftChannel {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.Error α) : Task.EAsync IO.Error α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.userError (renderChannelError error))) ctx') ctx⟩

/-- Reveal a computation's failure as its `Except` value. -/
private def capture {ε α : Type} (a : Task.EAsync ε α) : Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Render an operation failure. -/
private def renderOperationError : Nats.Transport.LeanIn.OperationError → String
  | .transport error => renderNetError error
  | .websocket error => s!"websocket {Nats.Transport.LeanIn.WebSocketError.describe error}"

/-- Run a channel operation on the driver's `IO.Error` channel. -/
private def liftOperation {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.OperationError α) : Task.EAsync IO.Error α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.userError (renderOperationError error))) ctx') ctx⟩

/-- Stop the runtime loop for cleanup. A stopped loop that reports a failure is
a setup failure with its scenario tag, never a cleanup detail to drop. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Remove a scenario's temporary directory. A failed removal is a setup failure
that names the directory, never a cleanup detail to drop. -/
private def removeScenarioDir (tag : String) (dir : System.FilePath) : IO Unit := do
  try IO.FS.removeDirAll dir
  catch error =>
    throw (IO.userError s!"{tag}: the temporary directory {dir} could not be removed: {error}")

/-- Run a scenario's cleanup steps in order, attempting every step even when an
earlier one fails, and return the first failure once they have all run. -/
private def attemptCleanUps (steps : List (IO Unit)) : IO (Option IO.Error) := do
  let mut first : Option IO.Error := none
  for step in steps do
    try
      step
    catch error => do
      if first.isNone then
        first := some error
  pure first

/-- Run a scenario's cleanup steps in order, attempting every step even when an
earlier one fails, and re-raise the first failure once they have all run. -/
private def cleanUpSteps (steps : List (IO Unit)) : IO Unit := do
  match ← attemptCleanUps steps with
  | some error => throw error
  | none => pure ()

/-- Run one scenario computation. A run that fails before the scenario reaches
its own cleanup has the resources created before it shut down and re-raises the
run's failure; a cleanup that also fails is reported with it. -/
private def runOrCleanUp {α : Type} (steps : List (IO Unit)) (run : IO α) : IO α := do
  try
    run
  catch error => do
    match ← attemptCleanUps steps with
    | some cleanupError =>
      throw (IO.userError
        s!"{error}; the cleanup after the failed run also failed: {cleanupError}")
    | none => throw error

/-- Append `Channel.read?` chunks until at least `need` bytes have arrived. -/
private partial def readChunksUntil (channel : Nats.Transport.LeanIn.Channel)
    (need : Nat) (acc : Array ByteArray) (total : Nat) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (Array ByteArray)) := do
  if total >= need then return .ok acc
  else if fuel == 0 then
    return .error "the fixed reply length was not reached within the read budget"
  else
    match ← (capture (liftOperation (Nats.Transport.LeanIn.Channel.read? channel))) with
    | .error error => return .error s!"the public Channel.read? failed ({error})"
    | .ok none => return .error "the channel ended before the fixed reply length"
    | .ok (some bytes) =>
      readChunksUntil channel need (acc.push bytes) (total + bytes.size) (fuel - 1)

/-- Render one byte buffer for a relation's detail line. -/
private def renderBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => s!"\"{text}\" ({bytes.size} bytes)"
  | none => s!"{bytes.size} bytes"

/-- Drain exactly the plaintext `INFO` bytes the peer sent through public
`read?`, before any application operation. The expected bytes are the peer's
own recorded send buffer, never a retyped literal. -/
private def drainPreface (channel : Nats.Transport.LeanIn.Channel)
    (expected : ByteArray) : Task.EAsync IO.Error Unit := do
  if expected.size == 0 then
    throw (IO.userError "the peer recorded no plaintext INFO bytes")
  match ← readChunksUntil channel expected.size (#[] : Array ByteArray) 0 256 with
  | .error message => throw (IO.userError message)
  | .ok chunks =>
    let accumulated := chunks.foldl (fun acc chunk => acc.append chunk) ByteArray.empty
    if accumulated != expected then
      throw (IO.userError s!"the caller read {renderBytes accumulated} instead of the peer's \
plaintext INFO {renderBytes expected}")

/-- Reveal a public channel computation's typed failure as its `Except` value. -/
private def captureChannel {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.Error α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Reveal the WebSocket adapter's typed failure as its `Except` value. -/
private def captureWebSocket {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.WebSocketError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.WebSocketError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- The limits the response-head parser uses for a controlled Upgrade response. -/
private def wsHeadLimits : Http.Wire.Limits :=
  { maxHeadBytes := 65536, maxHeaderFields := 128 }

/-- The limits the request-head parser uses for a controlled Upgrade request: the
old parser's default field-line bound, with the shared wire head limit. -/
private def upgradeRequestHeadLimits : Http.Wire.Limits :=
  { maxHeaderFields := 100 }

/-- Parse a complete Upgrade request head with the shared HTTP parser. -/
private def parseUpgradeRequest (bytes : ByteArray) :
    Except String Http.H1.RequestHead :=
  match Http.H1.parseRequestHead upgradeRequestHeadLimits bytes with
  | .ok (head, _) => .ok head
  | .error .headIncomplete => .error "the Upgrade request head was incomplete"
  | .error error => .error s!"the Upgrade request head did not parse: {repr error}"

/-- Parse a complete Upgrade response head with the pinned HTTP parser. -/
private def parseUpgradeResponse (bytes : ByteArray) :
    Except String Http.Wire.ResponseHead :=
  match Http.Wire.parseResponseHead wsHeadLimits bytes with
  | .ok (head, _) => .ok head
  | .error error => .error s!"the Upgrade response head did not parse: {repr error}"

/-- The parsed request head's fields, in the shared header shape the
response-side extractor also reads. -/
private def requestHeaderValues (head : Http.H1.RequestHead) : Array Http.Header :=
  head.headers

/-- Render `Array String` field values for a relation's detail line. -/
private def renderFieldValues (values : Array String) : String :=
  "[" ++ String.intercalate ", " (values.toList.map (fun value => s!"\"{value}\"")) ++ "]"

/-! ## The owner-loop drivers

A controlled peer's `start` binds its listener on the carrier loop of the
thread that runs it, and the channel it serves must connect from that same
loop. Each driver below therefore creates the scenario's peer after entering
the loop, and runs the scenario body — which spawns the peer's serving task —
through the driver of that loop. The peer comes back with the outcome, so the
runner keeps its shutdown, pool cleanup and reporting outside the run boundary.
The virtual driver also advances the harness clock in an idle round, pumping the
loop until that round has produced executor work or has nothing left to drive,
so a fired harness deadline reaches the executor before the instant moves
again. -/

/-- Run one live scenario on a carrier loop the caller owns for the run,
starting its controlled peer once that loop exists. -/
private def runOnOwnerLoop {Peer α : Type} {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (start : IO Peer) (body : Peer → Task.EAsync IO.Error α) :
    IO (Peer × Except IO.Error α) := do
  Runtime.withCarrierLoop fun loop => do
    let peer ← start
    let outcome ← Runtime.runOn loop executor (body peer)
    pure (peer, outcome)

/-- One idle round of the virtual driver: advance one pending harness instant,
pump the calling thread's loop until that round has produced executor work or
has nothing left to drive, and report whether the round moved anything. -/
private def runVirtualOwnerIdle {cap : Nat} (harness : Runtime.HarnessClock)
    (executor : Sched.Executor LeanIn.Task.Item cap) : IO Bool := do
  let mut progress := false
  let mut go := true
  while go do
    let advanced ← Runtime.HarnessClock.advance harness
    let drove ← Runtime.Io.driveOnce true
    progress := progress || advanced || drove
    let (held, _) ← executor.observe
    if held > 0 || (!advanced && !drove) then go := false
  pure progress

/-- Run one virtual-clock scenario on a carrier loop the caller owns for the
run, starting its controlled peer once that loop exists. The harness reading
stays the clock's and the advance stays the driver's; the loop is pumped in the
same idle round so a deadline armed on its wheel fires before the instant moves
again. -/
private def runVirtualOnOwnerLoop {Peer α : Type} {cap : Nat}
    (harness : Runtime.HarnessClock)
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (start : IO Peer) (body : Peer → Task.EAsync IO.Error α) :
    IO (Peer × Except IO.Error α) := do
  Runtime.withCarrierLoop fun _loop => do
    let peer ← start
    let outcome ← Runtime.runWith executor (Runtime.HarnessClock.now harness)
      (runVirtualOwnerIdle harness executor) (body peer)
    pure (peer, outcome)

/-- The live clock the `L1C` setup bounds read, with its arming moved off the
scenario's carrier loop: the bound is real time, while that loop's wheel
belongs to the scenario's harness clock. The deadline is registered on the
default context's wheel from a loop-free thread, and the registration is joined
before the arming returns, so the caller parks exactly as `Runtime.Clock.live`
does. -/
private def liveSetupClock (hooks : Runtime.Hooks) : Runtime.Clock :=
  let live := Runtime.Clock.live hooks
  { live with
    schedule := fun d cancel fire => do
      let now ← IO.monoNanosNow
      let deadline := now + d.toInt.toNat * 1000000
      match ← IO.wait (← IO.asTask (Runtime.Io.liveSchedule deadline cancel fire)
          _root_.Task.Priority.dedicated) with
      | .ok () => pure ()
      | .error error => throw error }

/-! ## `TLS2` — the preface, the handshake and the application exchange belong to one accepted connection -/

/-- The OpenSSL the controlled peers are pinned to. -/
private def pinnedOpenSsl : String := "OpenSSL 3.5.9"

/-- One relation of a scenario's `Then`, as the driver observed it. -/
private structure Tls2Relation where
  name : String
  holds : Bool
  detail : String

/-- Render one relation as an observation line. -/
private def Tls2Relation.render (relation : Tls2Relation) : String :=
  s!"TLS2|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Render the direct-TLS peer's trace for a setup line. -/
private def renderTls2Trace (trace : ChannelPeers.Trace) : String :=
  s!"INFO {renderEvent trace.infoSent} with {trace.infoBytes.size} bytes, handshake \
{renderEvent trace.handshakeCompleted}, application {renderEvent trace.appSent} with \
{trace.appBytes.size} bytes"

/-- One scenario's outcome, by the stage it reached. -/
private inductive Tls2Outcome where
  | setupConnect (message : String)
  | markerFuelExhausted (message : String)
  | setupPeer (message : String)
  | observed (trace : ChannelPeers.Trace) (chunks : Array ByteArray)

/-- The classification of a settled peer trace. -/
private inductive Tls2Settled where
  | marker (message : String)
  | setup (message : String)
  | trace (trace : ChannelPeers.Trace)

/-- Await the peer's settle event and classify what made the trace final. -/
private def tls2Settled (peer : ChannelPeers.Peer) : Task.EAsync IO.Error Tls2Settled := do
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
  Task.EAsync.ofAsync (Task.Async.await cell)
  match (← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure)) with
  | some failure =>
    match failure.cause with
    | .markerFuelExhausted => return .marker s!"the controlled peer reported: {failure.message}"
    | .other => return .setup s!"the controlled peer reported: {failure.message}"
  | none =>
    let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    if trace.infoSent.isNone || trace.handshakeCompleted.isNone then
      return .setup s!"the peer settled without a greeting and a completed handshake \
({renderTls2Trace trace}); an incomplete trace is never an observation"
    else
      return .trace trace

/-- The failure message for a public `Channel.connect` that did not establish a
trusted channel, with the peer's own record for diagnostics. -/
private def tls2ConnectFailure (peer : ChannelPeers.Peer) (error : IO.Error) :
    Task.EAsync IO.Error Tls2Outcome := do
  let failure ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure)
  let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  return .setupConnect s!"the public Channel.connect did not establish a trusted channel \
({error}); the peer recorded {renderTls2Trace trace}{match failure with
    | some failure => s!" and reported: {failure.message}"
    | none => ""}"

/-- The scenario: a caller opens a channel through the public `Channel.connect`
with a direct-TLS endpoint whose host is `localhost`, drains the peer's plaintext
greeting, writes a fixed request, reads the peer's fixed reply, and then waits for
the peer's trace to become final. -/
private def tls2Scenario (peer : ChannelPeers.Peer)
    (caFile : System.FilePath) : Task.EAsync IO.Error Tls2Outcome := do
  let request := "L1/TLS2/request".toUTF8
  let endpoint : Nats.Transport.LeanIn.Endpoint :=
    .tls "localhost" peer.port { caFile := some caFile } 3
  match (← (capture (liftChannel (Nats.Transport.LeanIn.Channel.connect endpoint)) :
      Task.EAsync IO.Error (Except IO.Error Nats.Transport.LeanIn.Channel))) with
  | .error error => tls2ConnectFailure peer error
  | .ok channel =>
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    if before.infoSent.isNone || before.infoBytes.size == 0 then
      return .setupPeer s!"the peer recorded no plaintext greeting bytes ({renderTls2Trace before}); \
an incomplete trace is never an observation"
    else
      drainPreface channel before.infoBytes
      match ← (capture (liftOperation
          (Nats.Transport.LeanIn.Channel.write channel request))) with
      | .error error =>
        throw (IO.userError s!"the public Channel.write did not complete ({error})")
      | .ok () =>
        match (← tls2Settled peer) with
        | .marker message => return .markerFuelExhausted message
        | .setup message => return .setupPeer message
        | .trace trace =>
          if trace.appSent.isNone || trace.appBytes.size == 0 then
            return .setupPeer s!"the peer settled without an application event \
({renderTls2Trace trace}); an incomplete trace is never an observation"
          else
            let chunks ←
              match ← readChunksUntil channel trace.appBytes.size
                  (#[] : Array ByteArray) 0 64 with
              | .ok chunks => pure chunks
              | .error message => throw (IO.userError message)
            return .observed trace chunks

/-- Every relation of the `Then`. `connection-id` is the relation that binds the
plaintext `INFO`, the TLS handshake and the application exchange to one accepted
connection; `preface-before-application` reads only the caller's bytes, their
chunk sizes and the peer's event order. -/
private def tls2Relations (trace : ChannelPeers.Trace) (chunks : Array ByteArray) :
    List Tls2Relation :=
  let accumulated := chunks.foldl (fun acc chunk => acc.append chunk) ByteArray.empty
  let chunkOk := chunks.toList.all (fun chunk => chunk.size <= 3)
  let expected := trace.appBytes
  let replyOk := expected.size > 0 && accumulated == expected
  let infoDetail := s!"the peer sent its plaintext INFO line on {renderEvent trace.infoSent}"
  let handshakeDetail :=
    s!"the peer parsed a completed TLS_AES_256_GCM_SHA384 handshake on \
{renderEvent trace.handshakeCompleted}"
  let orderRelation :=
    match trace.infoSent, trace.handshakeCompleted with
    | some info, some handshake =>
      { name := "handshake-order", holds := info.order < handshake.order,
        detail := s!"INFO was learned at order {info.order} and the handshake at order \
{handshake.order}" }
    | _, _ =>
      { name := "handshake-order", holds := false,
        detail := "the trace is missing the INFO or the handshake event" }
  let idRelation :=
    match trace.infoSent, trace.handshakeCompleted, trace.appSent with
    | some info, some handshake, some app =>
      { name := "connection-id", holds := info.id == handshake.id && handshake.id == app.id,
        detail := s!"INFO was observed on connection {info.id}, the handshake on connection \
{handshake.id}, and the application event on connection {app.id}" }
    | _, _, _ =>
      { name := "connection-id", holds := false,
        detail := "the trace is missing the INFO, handshake, or application event" }
  let applicationRelation :=
    match trace.appSent with
    | some app =>
      { name := "application-reply",
        holds := replyOk && chunkOk,
        detail := s!"the caller accumulated {renderBytes accumulated} in chunks \
{chunks.toList.map (·.size)}; the peer wrote {renderBytes expected} after the handshake on \
connection {app.id}" }
    | none =>
      { name := "application-reply", holds := false,
        detail := "the trace is missing the application event" }
  [ { name := "connect", holds := true,
      detail := "the public Channel.connect returned a channel under the trusted test CA" },
    { name := "info-sent", holds := trace.infoSent.isSome, detail := infoDetail },
    { name := "tls-completed", holds := trace.handshakeCompleted.isSome, detail := handshakeDetail },
    orderRelation, idRelation, applicationRelation ]

/-- Report the scenario's relations and its exit code. -/
private def reportTls2 (outcome : Tls2Outcome) : IO UInt32 := do
  match outcome with
  | .setupConnect message =>
    IO.eprintln s!"TLS2|setup|{message}"
    (← IO.getStdout).flush
    return 2
  | .markerFuelExhausted message =>
    IO.eprintln s!"TLS2|setup|{message}"
    (← IO.getStdout).flush
    return 2
  | .setupPeer message =>
    IO.eprintln s!"TLS2|setup|{message}"
    (← IO.getStdout).flush
    return 2
  | .observed trace chunks =>
    let relations := tls2Relations trace chunks
    for relation in relations do
      IO.println relation.render
    let failed := relations.filter (fun relation => !relation.holds)
    if failed.isEmpty then
      IO.println s!"TLS2|result|PASS|{relations.length} relations"
    else
      IO.println s!"TLS2|result|FAIL|{failed.length} of {relations.length} relations failed"
    (← IO.getStdout).flush
    return if failed.isEmpty then 0 else 1

/-- Whether the controlled peers' `openssl` is the pinned build. -/
private def checkTls2OpenSsl : IO Bool := do
  let version := (← IO.Process.run { cmd := "openssl", args := #["version"], stdin := .null }).trimAscii.toString
  if version.startsWith (pinnedOpenSsl ++ " ") then return true
  IO.eprintln s!"TLS2|setup|openssl reports {version}; the scenario is pinned to {pinnedOpenSsl}"
  return false

/-- Create the temporary test certificate the channel trusts and the child
presents. Its validity window is fixed and explicit, so no part of the
certificate is derived from the current time. -/
private def generateTls2Certificate (dir : System.FilePath) :
    IO (Option (System.FilePath × System.FilePath)) := do
  let cert := dir / "tls2-cert.pem"
  let key := dir / "tls2-key.pem"
  let outcome ← IO.Process.output {
    cmd := "openssl"
    args := #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
              "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
              "-keyout", key.toString, "-out", cert.toString,
              "-subj", "/CN=localhost",
              "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
    stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"TLS2|setup|openssl could not create the trusted test certificate: \
{outcome.stderr.trimAscii.toString}"
    return none
  return some (cert, key)

/-- Run the `tls2` scenario over one controlled peer in one executor. -/
private def runTls2With (cleanup : IO Unit) (cert key : System.FilePath) : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.Peer) : Task.EAsync IO.Error Tls2Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
    tls2Scenario peer cert
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "TLS2"]
    (runOnOwnerLoop executor (ChannelPeers.start cert key) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "TLS2"]
  let code ←
    match outcome with
    | .error error =>
      IO.eprintln s!"TLS2|setup|the scenario computation failed: {error}"
      pure 2
    | .ok observation => reportTls2 observation
  cleanup
  pure code

/-- The `TLS2` assessment over one fixed-validity trusted certificate. -/
private def runTls2 : IO UInt32 := do
  unless ← checkTls2OpenSsl do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS2" dir
  match ← generateTls2Certificate dir with
  | none =>
    cleanup
    return 2
  | some (cert, key) => runTls2With cleanup cert key

/-! ## `WSS2` — a secure WebSocket verifies TLS before the Upgrade

The actor is a caller opening a `wss://` channel through the public
`Nats.Transport.LeanIn.Channel.connect`, and the run makes three sequential
public calls against one controlled loopback peer: the direct-TLS `.tls`
control, a trusted `.wss` call, then an untrusted `.wss` call. The peer serves
the control and the trusted call a certificate the channel trusts and the
untrusted call a different fixed-validity certificate, so the third call must
be refused by the TLS stage and never reach an Upgrade.

The `.tls` control is the same-run positive control for the peer's TLS marker
detector, and the trusted call's Upgrade is the same-run positive control for
the Upgrade detector. The one `wss-trust-before-upgrade` assertion then holds
only when the control handshake is recorded for its own accepted connection,
the trusted call's handshake and Upgrade carry the same accepted-connection ID
with the handshake learned first, and the untrusted call was refused with no
Upgrade for its ID. Trust is read from the public call results, not from the
cipher marker.

The peer assigns connection IDs in accept order — the control's call makes the
first connection, the trusted call the second and the untrusted call the third
— so the driver binds each observation to the accepted ID by call order. A
setup failure (a call that never completes, a missing control handshake, a
missing trusted Upgrade, or a peer-detected failure) exits `2` and is never the
red; the red is the `wss-trust-before-upgrade` assertion failing on its own.
The untrusted call's TLS stage `connect` failure is always an observation: the
assertion itself compares its message with the approved refusal, so a different
diagnostic fails that assertion rather than being reported as setup.
-/

/-- The exact message the `wss-trust-before-upgrade` relation requires from the
untrusted call's TLS stage `connect` category. Every other connect message,
every other TLS cause, every other error category and a returned channel do not
satisfy the relation. -/
private def untrustedRefusalMessage : String :=
  "the server's certificate chain did not verify"

/-- The untrusted call's classified result. A TLS stage `connect` failure is an
observation carrying its message, whatever that message is; the relation
compares it with the approved certificate-verification message. A failure in any
other category and a returned channel are not a TLS refusal. -/
private inductive UntrustedOutcome where
  | refusedTls (message : String)
  | refusedOther (message : String)
  | succeeded

/-- How the `wss2` scenario ended. `setup` is a failure of the environment or a
call that never completed, so no trace is evidence; `observed` carries the
peer's final trace and the untrusted call's classified result. -/
private inductive Wss2Outcome where
  | setup (message : String)
  | observed (trace : ChannelPeers.WssTrace) (untrusted : UntrustedOutcome)

/-- Render one parsed WSS event for an observation line. -/
private def renderWssEvent : Option ChannelPeers.WssEvent → String
  | some event => s!"connection {event.id} at order {event.order}"
  | none => "no event"

/-- Create one fixed-validity self-signed certificate for the `WSS2` peer. -/
private def generateWssCertificate (dir : System.FilePath) (stem : String) :
    IO (Option (System.FilePath × System.FilePath)) := do
  let cert := dir / s!"{stem}-cert.pem"
  let key := dir / s!"{stem}-key.pem"
  let outcome ← IO.Process.output {
    cmd := "openssl"
    args := #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
              "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
              "-keyout", key.toString, "-out", cert.toString,
              "-subj", "/CN=127.0.0.1",
              "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
    stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"WSS2|setup|openssl could not create the {stem} test certificate: \
{outcome.stderr.trimAscii.toString}"
    return none
  return some (cert, key)

/-- Whether the controlled peer's `openssl` is the pinned build. -/
private def checkWssOpenSsl : IO Bool := do
  let version := (← IO.Process.run { cmd := "openssl", args := #["version"], stdin := .null }).trimAscii.toString
  if version.startsWith (pinnedOpenSsl ++ " ") then return true
  IO.eprintln s!"WSS2|setup|openssl reports {version}; the scenario is pinned to {pinnedOpenSsl}"
  return false

/-- The scenario's three public calls, in order, then the peer's final trace.
The control and the trusted call must return a channel. The untrusted call's
typed failure is classified rather than treated as setup: a TLS stage `connect`
failure is observed with its own message for the relation to judge, and the
whole untrusted phase is bounded: a third connection or its outcome that never
arrives is setup, never an observation. -/
private def wss2Scenario (peer : ChannelPeers.WssPeer) (clock : Runtime.Clock)
    (caFile : System.FilePath) : Task.EAsync IO.Error Wss2Outcome := do
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some caFile }
  match (← (capture (liftChannel
      (Nats.Transport.LeanIn.Channel.connect (.tls "127.0.0.1" peer.port config))) :
      Task.EAsync IO.Error (Except IO.Error Nats.Transport.LeanIn.Channel))) with
  | .error error =>
    return .setup s!"the .tls marker-detector control did not establish a trusted channel ({error})"
  | .ok _ =>
    match (← (capture (liftChannel
        (Nats.Transport.LeanIn.Channel.connect (.wss "127.0.0.1" peer.port config))) :
        Task.EAsync IO.Error (Except IO.Error Nats.Transport.LeanIn.Channel))) with
    | .error error =>
      return .setup s!"the trusted .wss call did not establish a channel ({error})"
    | .ok _ =>
      let phase : Task.EAsync IO.Error Wss2Outcome := do
        let untrusted ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.wss "127.0.0.1" peer.port config))
        let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
        Task.EAsync.ofAsync (Task.Async.await cell)
        match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
        | some failure =>
          return .setup s!"the controlled peer reported a setup failure: {failure.message}"
        | none =>
          let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
          match untrusted with
          | .ok _ => return .observed trace .succeeded
          | .error (.tls (.connect message)) => return .observed trace (.refusedTls message)
          | .error other => return .observed trace (.refusedOther (renderChannelError other))
      match (← Task.EAsync.ofAsync
          (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) phase)) with
      | none =>
        return .setup "the untrusted .wss phase did not finish within its setup bound"
      | some (.ok observation) => return observation
      | some (.error error) => throw error

/-- Report the one `wss-trust-before-upgrade` assertion and the run's result. -/
private def reportWss2 (outcome : Wss2Outcome) : IO UInt32 := do
  match outcome with
  | .setup message =>
    IO.eprintln s!"WSS2|setup|{message}"
    (← IO.getStdout).flush
    return 2
  | .observed trace untrusted =>
    let control := trace.findEvent .tlsHandshake 1
    let trustedHandshake := trace.findEvent .tlsHandshake 2
    let trustedUpgrade := trace.findEvent .upgradeRequested 2
    let untrustedUpgrade := trace.findEvent .upgradeRequested 3
    let orderHolds :=
      match trustedHandshake, trustedUpgrade with
      | some handshake, some upgrade =>
        handshake.id == 2 && upgrade.id == 2 && handshake.order < upgrade.order
      | _, _ => false
    let untrustedDetail :=
      match untrusted with
      | .refusedTls message =>
        if message == untrustedRefusalMessage then
          s!"refused at the TLS stage's connect category with the approved \
certificate-verification message ({message})"
        else
          s!"refused at the TLS stage's connect category with «{message}», not the \
approved certificate-verification message «{untrustedRefusalMessage}»"
      | .refusedOther message => s!"failed for another cause than the expected TLS refusal ({message})"
      | .succeeded => "succeeded"
    let refusedExpected :=
      match untrusted with
      | .refusedTls message => message == untrustedRefusalMessage
      | _ => false
    let holds := control.isSome && trustedHandshake.isSome && trustedUpgrade.isSome
      && orderHolds && untrustedUpgrade.isNone && refusedExpected
    let detail :=
      s!"control handshake {renderWssEvent control}; trusted handshake \
{renderWssEvent trustedHandshake}; trusted upgrade {renderWssEvent trustedUpgrade}; \
untrusted upgrade {renderWssEvent untrustedUpgrade}; untrusted call {untrustedDetail}"
    IO.println s!"WSS2|wss-trust-before-upgrade|{if holds then "PASS" else "FAIL"}|{detail}"
    if holds then
      IO.println "WSS2|result|PASS|1 assertion"
    else
      IO.println "WSS2|result|FAIL|1 of 1 assertions failed"
    (← IO.getStdout).flush
    return if holds then 0 else 1

/-- Run the `wss2` scenario over one controlled peer in one executor. -/
private def runWss2With (cleanup : IO Unit)
    (trustedCert trustedKey untrustedCert untrustedKey : System.FilePath) : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WssPeer) : Task.EAsync IO.Error Wss2Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
    wss2Scenario peer clock trustedCert
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WSS2"]
    (runOnOwnerLoop executor
      (ChannelPeers.WssPeer.start trustedCert trustedKey untrustedCert untrustedKey
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WSS2"]
  let code ←
    match outcome with
    | .error error =>
      IO.eprintln s!"WSS2|setup|the scenario computation failed: {error}"
      pure 2
    | .ok observation => reportWss2 observation
  cleanup
  pure code

/-- The `WSS2` assessment over a claimed CA and a pair of fixed-validity test
certificates: the trusted one is both the channel's trust anchor and the
server identity, and the untrusted one is presented to the third call only. -/
private def runWss2 : IO UInt32 := do
  unless ← checkWssOpenSsl do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "WSS2" dir
  match ← generateWssCertificate dir "trusted" with
  | none =>
    cleanup
    return 2
  | some (trustedCert, trustedKey) =>
    match ← generateWssCertificate dir "untrusted" with
    | none =>
      cleanup
      return 2
    | some (untrustedCert, untrustedKey) =>
      runWss2With cleanup trustedCert trustedKey untrustedCert untrustedKey

/-! ## Shared relation reporting

`C2Relation` is one reported relation; `reportC2` prints a scenario's relations
and its result line and returns the driver's exit code. `awaitC2Peer` turns a
peer's settle cell into a bounded wait: expiry is setup, never a relation.
`readOneMessage` and `closeQuietly` are the shared boundary helpers for the
WebSocket routes. -/

/-- One relation of a byte-stream scenario, as the driver observed it. -/
private structure C2Relation where
  name : String
  holds : Bool
  detail : String

/-- Report the relations of one byte-stream scenario and its result line. -/
private def reportC2 (tag : String) (relations : List C2Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"{tag}|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"{tag}|result|PASS|{relations.length} relations"
  else
    IO.println s!"{tag}|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Wait for the peer's final trace on its settle event, bounded only as a setup
limit: expiry is setup, never a relation. -/
private def awaitC2Peer (tag : String) (clock : Runtime.Clock)
    (cell : Task.Task Unit) : Task.EAsync IO.Error Unit := do
  let wait : Task.EAsync IO.Error Unit := Task.EAsync.ofAsync (Task.Async.await cell)
  match (← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) wait)) with
  | none => throw (IO.userError s!"{tag} did not settle within its setup bound")
  | some (.ok ()) => pure ()
  | some (.error error) => throw error

/-- Read the one binary message a WebSocket route delivers. -/
private def readOneMessage (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error (Except String (Option ByteArray)) := do
  match ← (capture (liftOperation (Nats.Transport.LeanIn.Channel.read? channel))) with
  | .error error => return .error s!"the public Channel.read? failed ({error})"
  | .ok result => return .ok result

/-- Close one scenario channel for cleanup. The scenario asserts nothing about
the close itself, but a close that fails is a setup failure carrying the
channel's tag rather than a cleanup detail to drop. -/
private def closeQuietly (tag : String) (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error Unit := do
  match ← (capture (liftOperation (Nats.Transport.LeanIn.Channel.close channel))) with
  | .error error => throw (IO.userError s!"{tag}: the channel close failed ({error})")
  | .ok () => pure ()

/-- Whether the controlled peers' `openssl` is the pinned build. -/
private def checkC2OpenSsl (tag : String) : IO Bool := do
  let version := (← IO.Process.run { cmd := "openssl", args := #["version"], stdin := .null }).trimAscii.toString
  if version.startsWith (pinnedOpenSsl ++ " ") then return true
  IO.eprintln s!"{tag}|setup|openssl reports {version}; the scenario is pinned to {pinnedOpenSsl}"
  return false

/-- Create one fixed-validity self-signed certificate for a byte-stream peer. -/
private def generateC2Certificate (tag : String) (dir : System.FilePath) (stem : String) :
    IO (Option (System.FilePath × System.FilePath)) := do
  let cert := dir / s!"{stem}-cert.pem"
  let key := dir / s!"{stem}-key.pem"
  let outcome ← IO.Process.output {
    cmd := "openssl"
    args := #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
              "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
              "-keyout", key.toString, "-out", cert.toString,
              "-subj", "/CN=127.0.0.1",
              "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
    stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"{tag}|setup|openssl could not create the {stem} test certificate: \
{outcome.stderr.trimAscii.toString}"
    return none
  return some (cert, key)

/-! ## The loopback broker and the four scheme round-trips

`nats-server` 2.15.3 is the real server each success contract round-trips
through: one process per scenario, a temporary configuration with OS-chosen
loopback ports, and, for the TLS schemes, a temporary certificate authority
whose leaf the channel trusts. The server's ports file names the endpoint, and
its debug/trace log names each accepted connection by the connection id the
greeting also carries, so the greeting, the TLS handshake and the commands the
broker parsed are bound to one accepted connection.

The caller publishes one fixed binary body and the subscriber's parsed `MSG`
body is compared with the exact buffer that went to `Channel.write`, operand
for operand. -/

/-- Sleep without blocking the runtime's thread. -/
private def brokerSleep (milliseconds : Nat) : IO Unit :=
  Std.Async.Async.block do
    let sleep ← Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Std.Async.Sleep.wait sleep

/-- Poll the broker's exit at 50 ms intervals for at most `fuel` steps. -/
private partial def brokerAwaitExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (fuel : Nat) : IO Bool := do
  match ← child.tryWait with
  | some _ => pure true
  | none =>
    if fuel == 0 then pure false
    else do
      brokerSleep 50
      brokerAwaitExit child (fuel - 1)

/-- The broker log content for a timeout diagnostic; unreadable logs are named. -/
private def readLogForTimeout (logFile : System.FilePath) : IO String := do
  try
    IO.FS.readFile logFile
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ""
    | _ => pure s!"<cannot read broker log {logFile}: {error}>"

/-- A running broker, its log and the way to stop it. -/
private structure Broker where
  /-- The loopback port the listener bound. -/
  port : UInt16
  /-- The server's debug/trace log. -/
  log : IO String
  /-- Stop the server and reap the child.  Idempotent. -/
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

/-- A `tls` configuration block whose certificate the run generated. -/
private def tlsBlock (certFile keyFile : System.FilePath) : String :=
  "tls {\n  cert_file: \"" ++ certFile.toString ++ "\"\n  key_file: \"" ++
    keyFile.toString ++ "\"\n}\n"

/-- A loopback WebSocket listener block, plaintext when no certificate is given. -/
private def websocketBlock (certFile keyFile : System.FilePath) : String :=
  "websocket {\n  host: \"127.0.0.1\"\n  port: -1\n" ++
    (if certFile.toString.isEmpty then
      "  no_tls: true\n"
    else
      "  tls {\n    cert_file: \"" ++ certFile.toString ++ "\"\n    key_file: \"" ++
        keyFile.toString ++ "\"\n  }\n") ++
    "}\n"

/-- The server configuration for one scheme. -/
private def brokerConfiguration (scheme : String) (certFile keyFile : System.FilePath)
    (logFile : System.FilePath) : String :=
  "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
    "log_file: \"" ++ logFile.toString ++ "\"\n" ++
    match scheme with
    | "tcp" => ""
    | "tls" => tlsBlock certFile keyFile
    | "ws" => websocketBlock "" ""
    | "wss" => websocketBlock certFile keyFile
    | _ => ""

/-- The URL marker the scheme's listener reports in the ports file. -/
private def schemeUrlPrefix : String → String
  | "tcp" => "nats://127.0.0.1:"
  | "tls" => "tls://127.0.0.1:"
  | "ws" => "ws://127.0.0.1:"
  | "wss" => "wss://127.0.0.1:"
  | _ => ""

/-- Wait for the server's ports file, then read the scheme's port from it. A
present-but-partial ports file is retried until the deadline; a timeout reports
the ports file content and the broker log. -/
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
          brokerSleep 20
          waitForPort directory logFile child marker fuel
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        brokerSleep 20
        waitForPort directory logFile child marker fuel

/-- Run `action` against a freshly started broker of `scheme`, and stop the
broker afterwards however the action ends. -/
private def withBroker {α : Type} (scheme : String) (certFile keyFile : System.FilePath)
    (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (brokerConfiguration scheme certFile keyFile logFile)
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
      let port ← waitForPort directory logFile child (schemeUrlPrefix scheme) 1500
      action { port, log, stop }
    finally
      stop

/-- One log line, with the connection id the server named it by. -/
private structure TraceRow where
  cid : Nat
  text : String

/-- Drop the quoted client tag a line carries after the connection id. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The server's log lines, each bound to the connection id it names. A plain
NATS or direct-TLS connection is logged as `cid:<n>`; a WebSocket connection is
logged as `wid:<n>`, so both forms name the accepted connection the greeting's
`client_id` carries. -/
private def traceRows (log : String) : List TraceRow :=
  (log.splitOn "\n").filterMap fun line =>
    let fields? :=
      match line.splitOn " - cid:" with
      | _ :: rest :: _ => some rest
      | _ =>
        match line.splitOn " - wid:" with
        | _ :: rest :: _ => some rest
        | _ => none
    match fields? with
    | some rest =>
      match rest.splitOn " - " with
      | cidText :: tail =>
        match cidText.toNat? with
        | some cid => some { cid, text := dropClientTag (String.intercalate " - " tail) }
        | none => none
      | [] => none
    | none => none

private def TraceRow.tlsComplete (row : TraceRow) : Bool :=
  row.text.startsWith "TLS handshake complete"

private def TraceRow.connect (row : TraceRow) : Bool :=
  row.text.startsWith "<<- [CONNECT "

private def TraceRow.sub (row : TraceRow) : Bool :=
  row.text.startsWith "<<- [SUB "

private def TraceRow.msg (row : TraceRow) : Bool :=
  row.text.startsWith "->> [MSG "

/-- The subject and declared body size of a traced `PUB`. -/
private def TraceRow.pub (row : TraceRow) : Option (String × Nat) := do
  let inner ← row.text.dropPrefix? "<<- [PUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, size] =>
    match size.toNat? with
    | some bytes => some (subject, bytes)
    | none => none
  | _ => none

/-- The rows bound to one connection id, in log order. -/
private def rowsOf (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter (fun row => row.cid == cid)

/-- The index of the first row satisfying `test`. -/
private def firstIndexOf (rows : List TraceRow) (test : TraceRow → Bool) : Option Nat :=
  (rows.zipIdx.find? (fun (row, _) => test row)).map (fun (_, index) => index)

/-- Poll the broker's log until `ready` holds, or return the last read when the
deadline passes. -/
private partial def pollTraceUntil (broker : Broker) (deadline : Nat)
    (ready : List TraceRow → Bool) : IO (List TraceRow) := do
  let rows := traceRows (← broker.log)
  if ready rows then return rows
  if (← IO.monoMsNow) ≥ deadline then return rows
  brokerSleep 10
  pollTraceUntil broker deadline ready

private def pollTrace (broker : Broker) (ready : List TraceRow → Bool)
    (milliseconds : Nat) : IO (List TraceRow) := do
  pollTraceUntil broker ((← IO.monoMsNow) + milliseconds) ready

/-- Decoded frames kept for a later await, plus the undecoded tail. -/
private structure Frames where
  pending : List Nats.Wire.ServerMessage := []
  buffer : ByteArray := ByteArray.empty

/-- Decode every complete frame in `buffer`. -/
private partial def decodeFrames (buffer : ByteArray) (acc : List Nats.Wire.ServerMessage) :
    Except String (List Nats.Wire.ServerMessage × ByteArray) := do
  match Nats.Wire.decode buffer with
  | .error message => throw message
  | .ok none => pure (acc, buffer)
  | .ok (some (frame, rest)) => decodeFrames rest (acc ++ [frame])

/-- Remove and return the first frame satisfying `accept`. -/
private def takeFrame : List α → (α → Bool) → Option (α × List α)
  | [], _ => none
  | head :: tail, accept =>
    if accept head then some (head, tail)
    else
      match takeFrame tail accept with
      | some (frame, rest) => some (frame, head :: rest)
      | none => none

/-- Read until a decoded frame satisfies `accept`, keeping every other frame for
a later await. -/
private partial def awaitFrame (channel : Nats.Transport.LeanIn.Channel) (state : Frames)
    (accept : Nats.Wire.ServerMessage → Bool) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (Nats.Wire.ServerMessage × Frames)) := do
  match takeFrame state.pending accept with
  | some (frame, pending) => return .ok (frame, { state with pending })
  | none =>
    if fuel == 0 then
      return .error "the awaited frame did not arrive within the read budget"
    else
      match ← (capture (liftOperation (Nats.Transport.LeanIn.Channel.read? channel))) with
      | .error error => return .error s!"the public Channel.read? failed ({error})"
      | .ok none => return .error "the channel ended before the awaited frame"
      | .ok (some bytes) =>
        match decodeFrames (state.buffer ++ bytes) [] with
        | .error message => return .error s!"the broker's bytes did not decode: {message}"
        | .ok (frames, rest) =>
          awaitFrame channel { pending := state.pending ++ frames, buffer := rest }
            accept (fuel - 1)

/-- Read the broker's greeting and the connection id it names. -/
private def awaitInfo (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error (Nats.Info.Info × Frames) := do
  match ← awaitFrame channel {} (fun frame => match frame with
      | .info _ => true
      | _ => false) 64 with
  | .error message => throw (IO.userError message)
  | .ok (.info json, state) =>
    match Nats.Info.parse json.toUTF8 with
    | .error message => throw (IO.userError s!"the broker's greeting did not parse: {message}")
    | .ok info => return (info, state)
  | .ok (_, _) => throw (IO.userError "the awaited greeting was not an INFO frame")

/-- Write one client command through the public channel. -/
private def sendCommand (channel : Nats.Transport.LeanIn.Channel)
    (command : Nats.Wire.ClientCommand) : Task.EAsync IO.Error Unit := do
  match ← (capture (liftOperation
      (Nats.Transport.LeanIn.Channel.write channel (Nats.Wire.encode command)))) with
  | .error error => throw (IO.userError s!"the public Channel.write did not complete ({error})")
  | .ok () => pure ()

/-- Read until the broker answers a `PING`. -/
private def awaitPong (channel : Nats.Transport.LeanIn.Channel) (state : Frames) :
    Task.EAsync IO.Error Frames := do
  match ← awaitFrame channel state (fun frame => match frame with
      | .pong => true
      | _ => false) 64 with
  | .error message => throw (IO.userError message)
  | .ok (_, state) => return state

/-- The unique binary body every success contract publishes. -/
private def contractPayload : ByteArray := ByteArray.mk #[0x00, 0xFF, 0x7F]

/-- The `CONNECT` options object the driver sends. -/
private def connectOptions (tlsRequired : Bool) : String :=
  "{\"verbose\":false,\"pedantic\":false,\"tls_required\":" ++
    (if tlsRequired then "true" else "false") ++
    ",\"name\":\"transport-leanin-contract\"}"

/-- Run one publish/read round-trip: the subscriber greets, subscribes and
flushes; the publisher greets, publishes the fixed body and flushes; the
subscriber then reads the delivered message. -/
private def roundTrip (subscriber publisher : Nats.Transport.LeanIn.Channel)
    (subject : String) (tlsRequired : Bool) :
    Task.EAsync IO.Error (Nats.Info.Info × Nats.Info.Info × Nats.Wire.Msg) := do
  let (subInfo, subState) ← awaitInfo subscriber
  sendCommand subscriber (.connect (connectOptions tlsRequired))
  sendCommand subscriber (.sub subject none "1")
  sendCommand subscriber .ping
  let subState ← awaitPong subscriber subState
  let (pubInfo, pubState) ← awaitInfo publisher
  sendCommand publisher (.connect (connectOptions tlsRequired))
  sendCommand publisher (.pub subject none contractPayload)
  sendCommand publisher .ping
  let _ ← awaitPong publisher pubState
  match ← awaitFrame subscriber subState (fun frame => match frame with
      | .msg _ => true
      | _ => false) 64 with
  | .error message => throw (IO.userError message)
  | .ok (.msg message, _) => return (subInfo, pubInfo, message)
  | .ok (_, _) => throw (IO.userError "the awaited delivery was not a MSG frame")

/-- Connect one channel through the public boundary, reporting establishment
failure as setup. -/
private def connectChannel (tag : String)
    (endpoint : Nats.Transport.LeanIn.Endpoint) : Task.EAsync IO.Error Nats.Transport.LeanIn.Channel := do
  match ← captureChannel (Nats.Transport.LeanIn.Channel.connect endpoint) with
  | .ok channel => pure channel
  | .error error =>
    throw (IO.userError s!"{tag}: the public Channel.connect did not establish a channel \
({renderChannelError error})")

/-- The relations of one greeting the broker logged. -/
private def greetingRelations (tag : String) (greeting : Nats.Info.Info)
    (rows : List TraceRow) (command : String) : List C2Relation :=
  let cid := greeting.clientId.getD 0
  let bound := rowsOf rows cid
  let commandRow := bound.find? fun row =>
    match command with
    | "SUB" => row.sub
    | "PUB" => row.pub.isSome
    | _ => row.connect
  [ { name := s!"{tag}-greeting", holds := greeting.clientId.isSome,
      detail := s!"the broker's INFO named connection {cid} and parsed as a greeting" },
    { name := s!"{tag}-connection", holds := commandRow.isSome && !bound.isEmpty,
      detail := s!"the broker's log for connection {cid} carries the caller's {command} \
command: {commandRow.isSome}" } ]

/-- The payload relation: the parsed `MSG` body equals `contractPayload`, the
body embedded in the encoded `PUB` frame the caller passed to `Channel.write`,
on the subject the caller published to. -/
private def payloadRelation (message : Nats.Wire.Msg) (subject : String) : C2Relation :=
  let bodyOk := message.payload.toByteArray == contractPayload
  let subjectOk := String.fromUTF8? message.subject.toByteArray == some subject
  { name := "payload",
    holds := bodyOk && subjectOk,
    detail := s!"the subscriber's parsed MSG carried {renderBytes message.payload.toByteArray} \
on subject {repr (String.fromUTF8? message.subject.toByteArray)}; the caller published \
{renderBytes contractPayload} on subject {repr (some subject)}" }

/-- `TCP1`: a plaintext broker round-trip. -/
private def tcp1Scenario (broker : Broker) : Task.EAsync IO.Error (List C2Relation) := do
  let subject := "l1a.tcp1.payload"
  let subscriber ← connectChannel "TCP1 subscriber" (.tcp "127.0.0.1" broker.port)
  let publisher ← connectChannel "TCP1 publisher" (.tcp "127.0.0.1" broker.port)
  let (subInfo, pubInfo, message) ← roundTrip subscriber publisher subject false
  closeQuietly "TCP1 subscriber" subscriber
  closeQuietly "TCP1 publisher" publisher
  let subCid := subInfo.clientId.getD 0
  let pubCid := pubInfo.clientId.getD 0
  let rows ← Task.EAsync.ofAsync (Task.Async.ofIO (pollTrace broker (fun rows =>
    let subRows := rowsOf rows subCid
    let pubRows := rowsOf rows pubCid
    subCid != 0 && pubCid != 0 && subCid != pubCid &&
      subRows.any (fun row => row.sub) &&
      pubRows.any (fun row => row.pub.isSome)) 2000))
  if subCid == 0 || pubCid == 0 || subCid == pubCid then
    throw (IO.userError "the broker's greetings did not name two distinct connections")
  let subRows := rowsOf rows subCid
  let pubRows := rowsOf rows pubCid
  if !subRows.any (fun row => row.sub) || !pubRows.any (fun row => row.pub.isSome) then
    throw (IO.userError "the broker's log did not record the SUB and PUB on the greeted \
connections")
  let pubSizeOk :=
    match pubRows.findSome? TraceRow.pub with
    | some (published, size) => published == subject && size == contractPayload.size
    | none => false
  return [
    { name := "connect", holds := true,
      detail := "the public Channel.connect returned both channels" },
    { name := "greeting", holds := subInfo.clientId.isSome && pubInfo.clientId.isSome,
      detail := s!"the subscriber's INFO named connection {subCid} and the publisher's \
{pubCid}" },
    { name := "connection-id", holds := subCid != pubCid,
      detail := s!"the subscriber and the publisher are distinct accepted connections \
({subCid} and {pubCid})" },
    { name := "publish", holds := pubSizeOk,
      detail := s!"the broker's log for connection {pubCid} records the caller's \
<<- [PUB {subject} {contractPayload.size}]" },
    payloadRelation message subject ]

/-- `TLS1`: a direct-TLS broker round-trip, with the greeting, the handshake and
the parsed commands bound to one accepted connection. -/
private def tls1Scenario (caFile : System.FilePath) (broker : Broker) :
    Task.EAsync IO.Error (List C2Relation) := do
  let subject := "l1a.tls1.payload"
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some caFile }
  let subscriber ← connectChannel "TLS1 subscriber" (.tls "127.0.0.1" broker.port config)
  let publisher ← connectChannel "TLS1 publisher" (.tls "127.0.0.1" broker.port config)
  let (subInfo, pubInfo, message) ← roundTrip subscriber publisher subject true
  closeQuietly "TLS1 subscriber" subscriber
  closeQuietly "TLS1 publisher" publisher
  let subCid := subInfo.clientId.getD 0
  let pubCid := pubInfo.clientId.getD 0
  let rows ← Task.EAsync.ofAsync (Task.Async.ofIO (pollTrace broker (fun rows =>
    let subRows := rowsOf rows subCid
    let pubRows := rowsOf rows pubCid
    subCid != 0 && pubCid != 0 && subCid != pubCid &&
      subRows.any (fun row => row.tlsComplete) &&
      pubRows.any (fun row => row.pub.isSome)) 2000))
  if subCid == 0 || pubCid == 0 || subCid == pubCid then
    throw (IO.userError "the broker's greetings did not name two distinct connections")
  let subRows := rowsOf rows subCid
  let pubRows := rowsOf rows pubCid
  let handshakeIdx := firstIndexOf subRows (fun row => row.tlsComplete)
  let connectIdx := firstIndexOf subRows (fun row => row.connect)
  let handshakeOk := handshakeIdx.isSome
  let orderOk :=
    match handshakeIdx, connectIdx with
    | some handshake, some connect => handshake < connect
    | _, _ => false
  if !handshakeOk || !pubRows.any (fun row => row.pub.isSome) then
    throw (IO.userError "the broker's log did not record the handshake and PUB on the greeted \
connections")
  let pubSizeOk :=
    match pubRows.findSome? TraceRow.pub with
    | some (published, size) => published == subject && size == contractPayload.size
    | none => false
  return [
    { name := "connect", holds := true,
      detail := "the public Channel.connect returned both direct-TLS channels" },
    { name := "greeting", holds := subInfo.clientId.isSome && pubInfo.clientId.isSome,
      detail := s!"the preface's INFO named connection {subCid} and the publisher's \
{pubCid}" },
    { name := "tls-handshake", holds := handshakeOk && pubRows.any (fun row => row.tlsComplete),
      detail := s!"the broker completed TLS on the greeted connections {subCid} and {pubCid}" },
    { name := "greeting-before-application", holds := orderOk,
      detail := s!"the broker's log for connection {subCid} records TLS handshake complete \
before the caller's CONNECT: handshake index {handshakeIdx}, CONNECT index {connectIdx}" },
    { name := "publish", holds := pubSizeOk,
      detail := s!"the broker's log for connection {pubCid} records the caller's \
<<- [PUB {subject} {contractPayload.size}]" },
    payloadRelation message subject ]

/-- `WS1`: a plaintext WebSocket broker round-trip. -/
private def ws1Scenario (broker : Broker) : Task.EAsync IO.Error (List C2Relation) := do
  let subject := "l1a.ws1.payload"
  let subscriber ← connectChannel "WS1 subscriber" (.ws "127.0.0.1" broker.port "/")
  let publisher ← connectChannel "WS1 publisher" (.ws "127.0.0.1" broker.port "/")
  let (subInfo, pubInfo, message) ← roundTrip subscriber publisher subject false
  closeQuietly "WS1 subscriber" subscriber
  closeQuietly "WS1 publisher" publisher
  let subCid := subInfo.clientId.getD 0
  let pubCid := pubInfo.clientId.getD 0
  let rows ← Task.EAsync.ofAsync (Task.Async.ofIO (pollTrace broker (fun rows =>
    let subRows := rowsOf rows subCid
    let pubRows := rowsOf rows pubCid
    subCid != 0 && pubCid != 0 && subCid != pubCid &&
      subRows.any (fun row => row.sub) &&
      pubRows.any (fun row => row.pub.isSome)) 2000))
  if subCid == 0 || pubCid == 0 || subCid == pubCid then
    throw (IO.userError "the broker's greetings did not name two distinct connections")
  let subRows := rowsOf rows subCid
  let pubRows := rowsOf rows pubCid
  if !subRows.any (fun row => row.sub) || !pubRows.any (fun row => row.pub.isSome) then
    throw (IO.userError "the broker's log did not record the SUB and PUB on the greeted \
connections")
  let pubSizeOk :=
    match pubRows.findSome? TraceRow.pub with
    | some (published, size) => published == subject && size == contractPayload.size
    | none => false
  return [
    { name := "connect", holds := true,
      detail := "the public Channel.connect returned both WebSocket channels after the upgrade" },
    { name := "greeting", holds := subInfo.clientId.isSome && pubInfo.clientId.isSome,
      detail := s!"the post-upgrade INFO named connection {subCid} and {pubCid}" },
    { name := "upgrade-connection", holds := subCid != pubCid &&
        subRows.any (fun row => row.connect),
      detail := s!"the broker parsed the caller's CONNECT on the same accepted connection \
{subCid} that carried the upgrade and greeting" },
    { name := "publish", holds := pubSizeOk,
      detail := s!"the broker's log for connection {pubCid} records the caller's \
<<- [PUB {subject} {contractPayload.size}]" },
    payloadRelation message subject ]

/-- `WSS1`: a TLS WebSocket broker round-trip; the endpoint's `wss://` listener
line and the commands parsed on each greeted connection are the observations. -/
private def wss1Scenario (caFile : System.FilePath) (broker : Broker) :
    Task.EAsync IO.Error (List C2Relation) := do
  let subject := "l1a.wss1.payload"
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some caFile }
  let subscriber ← connectChannel "WSS1 subscriber" (.wss "127.0.0.1" broker.port config "/")
  let publisher ← connectChannel "WSS1 publisher" (.wss "127.0.0.1" broker.port config "/")
  let (subInfo, pubInfo, message) ← roundTrip subscriber publisher subject true
  closeQuietly "WSS1 subscriber" subscriber
  closeQuietly "WSS1 publisher" publisher
  let subCid := subInfo.clientId.getD 0
  let pubCid := pubInfo.clientId.getD 0
  let rows ← Task.EAsync.ofAsync (Task.Async.ofIO (pollTrace broker (fun rows =>
    let subRows := rowsOf rows subCid
    let pubRows := rowsOf rows pubCid
    subCid != 0 && pubCid != 0 && subCid != pubCid &&
      subRows.any (fun row => row.sub) && subRows.any (fun row => row.msg) &&
      pubRows.any (fun row => row.pub.isSome)) 2000))
  if subCid == 0 || pubCid == 0 || subCid == pubCid then
    throw (IO.userError "the broker's greetings did not name two distinct connections")
  let subRows := rowsOf rows subCid
  let pubRows := rowsOf rows pubCid
  -- The listener line binds the endpoint to the TLS+WebSocket listener the
  -- fixture configured; the command rows bind each channel to its greeted
  -- connection.
  let listenerLine :=
    s!"Listening for websocket clients on wss://127.0.0.1:{broker.port}"
  let raw ← Task.EAsync.ofAsync (Task.Async.ofIO broker.log)
  let listenerOk :=
    (raw.splitOn "\n").any (fun line => (line.splitOn listenerLine).length > 1)
  let upgradeOk := subRows.any (fun row => row.connect) && subRows.any (fun row => row.sub)
    && subRows.any (fun row => row.msg) && pubRows.any (fun row => row.pub.isSome)
  if !listenerOk || !upgradeOk then
    throw (IO.userError "the broker's log did not record the wss listener and the greeted \
connections' commands and delivery")
  let pubSizeOk :=
    match pubRows.findSome? TraceRow.pub with
    | some (published, size) => published == subject && size == contractPayload.size
    | none => false
  return [
    { name := "connect", holds := true,
      detail := "the public Channel.connect returned both TLS WebSocket channels" },
    { name := "greeting", holds := subInfo.clientId.isSome && pubInfo.clientId.isSome,
      detail := s!"the post-upgrade INFO named connection {subCid} and {pubCid}" },
    { name := "tls-listener", holds := listenerOk,
      detail := s!"the broker logged «{listenerLine}» for the endpoint the caller used" },
    { name := "upgrade-connection", holds := upgradeOk,
      detail := s!"the broker parsed the caller's CONNECT, SUB and MSG delivery on the greeted \
connection {subCid}, and the PUB on {pubCid}" },
    { name := "publish", holds := pubSizeOk,
      detail := s!"the broker's log for connection {pubCid} records the caller's \
<<- [PUB {subject} {contractPayload.size}]" },
    payloadRelation message subject ]

/-- Run one `openssl` command to completion, reporting its diagnostics. -/
private def runBrokerOpenSsl (directory : System.FilePath) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args, stdin := .null, cwd := some directory }
  if output.exitCode != 0 then
    throw (IO.userError s!"openssl exited with status {output.exitCode}: \
{output.stderr.trimAscii.toString}")

/-- Generate a temporary authority and a leaf whose names are the loopback host
and `localhost`. Returns the trust anchor, the leaf certificate and its key. -/
private def generateBrokerCertificate (directory : System.FilePath) :
    IO (System.FilePath × System.FilePath × System.FilePath) := do
  let caKey := directory / "ca.key"
  let caCert := directory / "ca.pem"
  let key := directory / "server.key"
  let csr := directory / "server.csr"
  let cert := directory / "server.pem"
  let ext := directory / "server.ext"
  runBrokerOpenSsl directory #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-days", "2", "-keyout", caKey.toString, "-out", caCert.toString,
    "-subj", "/CN=transport-leanin-broker-ca",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile ext
    "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n\
extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n"
  runBrokerOpenSsl directory #["req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", key.toString, "-out", csr.toString, "-subj", "/CN=localhost"]
  runBrokerOpenSsl directory #["x509", "-req", "-in", csr.toString,
    "-CA", caCert.toString, "-CAkey", caKey.toString, "-CAcreateserial",
    "-days", "2", "-sha256", "-out", cert.toString, "-extfile", ext.toString]
  return (caCert, cert, key)

/-- Run one scheme's scenario against a freshly started broker. -/
private def runBrokerScenario (tag scheme : String) (certFile keyFile : System.FilePath)
    (body : Broker → Task.EAsync IO.Error (List C2Relation)) : IO UInt32 := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← withBroker scheme certFile keyFile fun broker =>
    Runtime.run executor (body broker)
  stopRuntime tag
  match outcome with
  | .error error =>
    IO.eprintln s!"{tag}|setup|{error}"
    (← IO.getStdout).flush
    return 2
  | .ok relations => reportC2 tag relations

private def runTcp1 : IO UInt32 :=
  runBrokerScenario "TCP1" "tcp" "" "" tcp1Scenario

private def runTls1 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS1" do return 2
  let directory ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS1" directory
  let code ←
    try
      let (caCert, cert, key) ← generateBrokerCertificate directory
      runBrokerScenario "TLS1" "tls" cert key (tls1Scenario caCert)
    catch error =>
      IO.eprintln s!"TLS1|setup|{error}"
      pure 2
  cleanup
  pure code

private def runWs1 : IO UInt32 :=
  runBrokerScenario "WS1" "ws" "" "" ws1Scenario

private def runWss1 : IO UInt32 := do
  unless ← checkC2OpenSsl "WSS1" do return 2
  let directory ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "WSS1" directory
  let code ←
    try
      let (caCert, cert, key) ← generateBrokerCertificate directory
      runBrokerScenario "WSS1" "wss" cert key (wss1Scenario caCert)
    catch error =>
      IO.eprintln s!"WSS1|setup|{error}"
      pure 2
  cleanup
  pure code

/-! ## `TCP2`, `TLS3`, `WS2` and `WSS3` — the typed failure categories

Each mode makes one control exchange at the public channel boundary, then
exercises the category that distinguishes a failed establishment from a failed
operation on an established channel. The control exchange and the peer's
recorded events are the same-run positive controls; the named typed relation is
the observation. A control failure, a missing peer event, or an environment
fault is setup (exit `2`), never the red. -/

/-- The port of a loopback listener that has been retired: bind an ephemeral
port, record it, and close the listener so connects to it are refused. -/
private def retireLoopbackPort : IO UInt16 := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "the refused-port listener was bound to an IPv6 address")
  Runtime.Listener.close listener
  return port

/-- Reveal an operation's typed failure as its `Except` value. -/
private def captureOperation {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.OperationError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.OperationError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- One scenario's relations plus the setup failure, if any, that prevented an
observation. -/
private structure C5Outcome where
  relations : List C2Relation
  setup : Option String

/-- Report a scenario's relations, then its result, or its setup failure. -/
private def reportC5 (tag : String) (outcome : C5Outcome) : IO UInt32 := do
  for relation in outcome.relations do
    IO.println s!"{tag}|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  match outcome.setup with
  | some message =>
    IO.eprintln s!"{tag}|setup|{message}"
    (← IO.getStdout).flush
    return 2
  | none =>
    let failed := outcome.relations.filter (fun relation => !relation.holds)
    if failed.isEmpty then
      IO.println s!"{tag}|result|PASS|{outcome.relations.length} relations"
    else
      IO.println s!"{tag}|result|FAIL|{failed.length} of {outcome.relations.length} relations failed"
    (← IO.getStdout).flush
    return if failed.isEmpty then 0 else 1

/-- Render a failed operation's typed category for a relation's detail. -/
private def renderOperationResult {α : Type} :
    Except Nats.Transport.LeanIn.OperationError α → String
  | .ok _ => "the operation completed"
  | .error error => renderOperationError error

/-- Render a failed establishment's typed category for a relation's detail. -/
private def renderChannelResult {α : Type} :
    Except Nats.Transport.LeanIn.Error α → String
  | .ok _ => "the call returned a channel"
  | .error error => renderChannelError error

/-- `TCP2`: a refused loopback endpoint reports `Error.connect (.connect _)`,
while the established control's post-close write reports
`OperationError.transport .closed`. -/
private def runTcp2 : IO UInt32 := do
  let request := "C5/TCP2/request".toUTF8
  let reply := "C5/TCP2/reply".toUTF8
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.TcpControlPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let channel ←
      match ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" peer.port 3)) with
      | .ok channel => pure channel
      | .error error =>
        throw (IO.userError s!"the control Channel.connect did not establish a channel \
({renderChannelError error})")
    match ← captureOperation (Nats.Transport.LeanIn.Channel.write channel request) with
    | .error error =>
      throw (IO.userError s!"the control Channel.write did not complete \
({renderOperationError error})")
    | .ok () =>
      let chunks ←
        match ← readChunksUntil channel reply.size (#[] : Array ByteArray) 0 64 with
        | .ok chunks => pure chunks
        | .error message => throw (IO.userError message)
      closeQuietly "TCP2 control" channel
      let closedWrite ← captureOperation
        (Nats.Transport.LeanIn.Channel.write channel request)
      let refused ← captureChannel
        (Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" 0 3))
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "TCP2" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        throw (IO.userError s!"the controlled peer reported: {failure.message}")
      | none =>
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let accumulated := chunks.foldl (fun acc chunk => acc.append chunk) ByteArray.empty
        let chunkOk := chunks.toList.all (fun chunk => chunk.size <= 3)
        let requestOk := trace.requestBytes == request
        let replyOk := accumulated == reply
        let idOk := trace.acceptedId == trace.requestId
          && trace.requestId == trace.replyId
        let closedOk :=
          match closedWrite with
          | .error (.transport .closed) => true
          | _ => false
        let refusedRelation : C2Relation :=
          match refused with
          | .error (.connect (.connect message)) =>
            { name := "refused-connect", holds := true,
              detail := s!"the loopback port-zero endpoint reported \
Error.connect (.connect «{message}»)" }
          | .error (.connect other) =>
            { name := "refused-connect", holds := false,
              detail := s!"the loopback port-zero endpoint reported Error.connect \
({renderNetError other}), not a connect cause" }
          | .ok _ =>
            { name := "refused-connect", holds := false,
              detail := "the loopback port-zero endpoint accepted a connection" }
          | .error other =>
            { name := "refused-connect", holds := false,
              detail := s!"the loopback port-zero endpoint reported {renderChannelError other}, \
not Error.connect (.connect _)" }
        let setup : Option String :=
          if !(requestOk && replyOk && chunkOk && idOk) then
            some "the control exchange did not hold its byte and connection relations"
          else if !closedOk then
            some "the post-close write did not report OperationError.transport .closed"
          else
            none
        return {
          relations := [
            { name := "control-request-bytes", holds := requestOk,
              detail := s!"the peer parsed {renderBytes trace.requestBytes}; the caller wrote \
{renderBytes request}" },
            { name := "control-reply-bytes", holds := replyOk,
              detail := s!"the caller accumulated {renderBytes accumulated}; the peer sent \
{renderBytes reply}" },
            { name := "control-connection-id", holds := idOk,
              detail := s!"accepted {trace.acceptedId}, request {trace.requestId}, reply \
{trace.replyId}" },
            { name := "chunk-size", holds := chunkOk,
              detail := s!"read chunks were {chunks.toList.map (·.size)} bytes for readSize 3" },
            { name := "closed-write", holds := closedOk,
              detail := s!"the post-close write reported {renderOperationResult closedWrite}" },
            refusedRelation ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "TCP2"]
    (runOnOwnerLoop executor
      (ChannelPeers.TcpControlPeer.start request.size reply) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "TCP2"]
  match outcome with
  | .error error =>
    IO.eprintln s!"TCP2|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "TCP2" observation

/-! ## `TCP3` — a foreign-carrier step is refused while the owning carrier's step holds the wire

A `Channel` is a value, so a caller can hand one to another carrier. The
carrier behind a `tcp://` channel belongs to the worker that connected it, so a
step issued from another worker must be refused before any socket work, and the
refused step must leave the connection usable. The caller connects and writes
on worker 0, writes the same channel from worker 1, then closes from worker 0.
The peer reads its connection to its end, so the recorded stream is the whole
wire: an implementation that refused every step fails the owning relations, and
a foreign step that wrote anything shows up in the byte record. -/

/-- What one step through the public channel returned. -/
private inductive Tcp3Step where
  /-- The public operation completed. -/
  | completed
  /-- The public operation was refused with this message. -/
  | refused (message : String)
  /-- The public operation failed with some other rendered category. -/
  | failed (message : String)

/-- The message the public channel reports when a step is issued from a carrier
that is not the one that opened the pinned connection. -/
private def tcp3OwnerRefusal : String :=
  "PinnedClient.sendAll: the step is not firing on the PinnedClient's owning carrier; run the operation on the lane that connected the client, or return the handle to that lane"

/-- Run one computation on the executor's named worker, handing back the
handle its result is delivered to, so the scenario chooses the carrier that
issues a step instead of taking whichever worker ran its driving chain. -/
private def tcp3SpawnOn {cap : Nat} {α : Type}
    (executor : Sched.Executor LeanIn.Task.Item cap) (worker : Nat)
    (a : Task.Async α) : Task.EAsync IO.Error (Task.Task α) := do
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.new : IO (Task.Join α)))
  let cancel ← Task.EAsync.ofAsync (Task.Async.ofIO (Task.Cancel.new : IO Task.Cancel))
  Task.EAsync.ofAsync (Task.Async.ofIO do
    executor.pushPinnedRaw worker
      (Task.Item.ofIndexed (some cancel) (fun index =>
        Runtime.fired cancel executor a
          (fun value ctx => Task.Join.resolveFirst cell ctx.resumeShared value) index)))
  return ⟨cell, cancel⟩

/-- Write one fixed marker through the public channel, keeping the typed
operation outcome. -/
private def tcp3Write (channel : Nats.Transport.LeanIn.Channel) (payload : ByteArray) :
    Task.EAsync IO.Error Tcp3Step := do
  match ← captureOperation (Nats.Transport.LeanIn.Channel.write channel payload) with
  | .ok () => return .completed
  | .error (.transport (.io message)) => return .refused message
  | .error error => return .failed (renderOperationError error)

/-- Render a step's outcome for a relation's detail. -/
private def renderTcp3Step : Tcp3Step → String
  | .completed => "the public operation completed"
  | .refused message => s!"the public operation was refused with «{message}»"
  | .failed message => s!"the public operation failed with {message}"

/-- The scenario: an owning connect and write, a foreign write on the same
channel, then the owning close; the peer records the whole stream. -/
private def tcp3Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (carriers : Std.Mutex (Option (Runtime.Carriers cap))) : Task.EAsync IO.Error C5Outcome := do
  let payload := "C7/TCP3/owner-step".toUTF8
  let foreignPayload := "C7/TCP3/foreign-step".toUTF8
  let peer ← Task.EAsync.ofAsync (Task.Async.ofIO ChannelPeers.C7Peer.start)
  let _ ← Task.MonadAsync.spawn (ChannelPeers.C7Peer.serve peer hooks)
  let channel ←
    match ← captureChannel
        (Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" peer.port 3)) with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"the owning-carrier Channel.connect did not establish a channel \
({renderChannelError error})")
  let ownerWrite ← captureOperation (Nats.Transport.LeanIn.Channel.write channel payload)
  let started ← Task.EAsync.ofAsync
    (Task.Async.ofIO (Runtime.startCarriersFrom executor 1 1))
  Task.EAsync.ofAsync (Task.Async.ofIO (carriers.atomically do set (some started)))
  let foreignTask ← tcp3SpawnOn executor 1 (tcp3Write channel foreignPayload)
  let wait : Task.EAsync IO.Error Tcp3Step := Task.Async.await foreignTask
  let foreign ←
    match ← Task.EAsync.ofAsync
        (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) wait) with
    | none =>
      throw (IO.userError "the foreign-carrier step did not run within the driver's setup bound")
    | some (.ok step) => pure step
    | some (.error error) =>
      throw (IO.userError s!"the foreign-carrier step failed on its carrier: {error}")
  -- The close is an owner step too: the awaiting computation may have been
  -- continued on the worker that resolved the foreign step, so the close runs
  -- as a lane-0 item rather than on whichever carrier the body floated to.
  let closeTask ← tcp3SpawnOn executor 0 (closeQuietly "TCP3" channel)
  let closeWait : Task.EAsync IO.Error Unit := Task.Async.await closeTask
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) closeWait) with
  | none =>
    throw (IO.userError "the owning-carrier close did not run within the driver's setup bound")
  | some (.ok ()) => pure ()
  | some (.error error) =>
    throw (IO.userError s!"the owning-carrier close failed on its carrier: {error}")
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO (ChannelPeers.C7Peer.settled peer))
  awaitC2Peer "TCP3" clock cell
  let trace ← Task.EAsync.ofAsync (Task.Async.ofIO (ChannelPeers.C7Peer.trace peer))
  let ownerOk :=
    match ownerWrite with
    | .ok () => true
    | .error _ => false
  let wireOk := trace.acceptedId != 0 && trace.bytes == payload
  let refusalOk :=
    match foreign with
    | .refused message => message == tcp3OwnerRefusal
    | _ => false
  return {
    relations := [
      { name := "owner-step", holds := ownerOk,
        detail := s!"the owning-carrier Channel.write on worker 0 reported \
{renderOperationResult ownerWrite}" },
      { name := "owner-wire-bytes", holds := wireOk,
        detail := s!"the peer's connection {trace.acceptedId} read the whole stream \
{renderBytes trace.bytes}; the owning carrier wrote {renderBytes payload}" },
      { name := "foreign-refused", holds := refusalOk,
        detail := s!"the same channel's step on worker 1 reported {renderTcp3Step foreign}; \
the public refusal is «{tcp3OwnerRefusal}»" }],
    setup := none }

/-- `TCP3`: the foreign-carrier step is refused while the owning carrier's
step delivers its bytes unchanged. -/
private def runTcp3 : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 2
  let carriers ← Std.Mutex.new (none : Option (Runtime.Carriers 1024))
  let outcome ←
    try
      some <$> Runtime.withCarrierLoop fun loop =>
        Runtime.runOn loop executor (tcp3Body executor hooks clock carriers)
    catch error =>
      IO.eprintln s!"TCP3|setup|the scenario computation raised: {error}"
      pure none
  let cleanup ←
    try
      match ← carriers.atomically get with
      | some started => started.stop; started.join
      | none => pure ()
      pure none
    catch error => pure (some error)
  stopRuntime "TCP3"
  match cleanup with
  | some error =>
    IO.eprintln s!"TCP3|setup|stopping the scenario's carriers failed: {error}"
    (← IO.getStdout).flush
    return 2
  | none =>
    match outcome with
    | none => (← IO.getStdout).flush; return 2
    | some (.error error) =>
      IO.eprintln s!"TCP3|setup|the scenario computation failed: {error}"
      (← IO.getStdout).flush
      return 2
    | some (.ok observation) => reportC5 "TCP3" observation

/-- `TLS3`: a trusted control exchange with a post-close
`OperationError.transport .closed`, then an incomplete plaintext preface whose
public result is `Error.tls (.connect _)`. -/
private def runTls3With (cleanup : IO Unit) (cert key : System.FilePath) : IO UInt32 := do
  let request := "C5/TLS3/request".toUTF8
  let reply := "C5/TLS3/reply".toUTF8
  let fragment := "INFO {\"server_id\":\"transport-leanin-tls3-peer\"".toUTF8
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
  let body (peer : ChannelPeers.Tls3Peer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
    let control ←
      match ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.tls "127.0.0.1" peer.port config 3)) with
      | .ok channel => pure channel
      | .error error =>
        throw (IO.userError s!"the control Channel.connect did not establish a trusted \
channel ({renderChannelError error})")
    let preface ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface control preface.infoBytes
    match ← captureOperation (Nats.Transport.LeanIn.Channel.write control request) with
    | .error error =>
      throw (IO.userError s!"the control Channel.write did not complete \
({renderOperationError error})")
    | .ok () =>
      let chunks ←
        match ← readChunksUntil control reply.size (#[] : Array ByteArray) 0 64 with
        | .ok chunks => pure chunks
        | .error message => throw (IO.userError message)
      closeQuietly "TLS3 control" control
      let closedWrite ← captureOperation
        (Nats.Transport.LeanIn.Channel.write control request)
      let fault ← captureChannel
        (Nats.Transport.LeanIn.Channel.connect (.tls "127.0.0.1" peer.port config 3))
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "TLS3" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        throw (IO.userError s!"the controlled peer reported: {failure.message}")
      | none =>
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let accumulated := chunks.foldl (fun acc chunk => acc.append chunk) ByteArray.empty
        let chunkOk := chunks.toList.all (fun chunk => chunk.size <= 3)
        let requestOk := trace.requestBytes == request
        let replyOk := accumulated == reply
        let infoOk := trace.infoSent.isSome
        let handshakeOk := trace.handshakeCompleted.isSome
        let controlIdOk :=
          match trace.infoSent, trace.handshakeCompleted with
          | some info, some handshake => info.id == handshake.id
          | _, _ => false
        let partialOk := trace.partialPreface.isSome
          && trace.partialPrefaceBytes == fragment
        let noChildOk := trace.noChildStarted.isSome
        let faultIdOk :=
          match trace.partialPreface, trace.noChildStarted, trace.infoSent with
          | some preface, some noChild, some info =>
            preface.id == noChild.id && preface.id != info.id
          | _, _, _ => false
        let closedOk :=
          match closedWrite with
          | .error (.transport .closed) => true
          | _ => false
        let faultRelation : C2Relation :=
          match fault with
          | .error (.tls (.connect _)) =>
            { name := "fault-connect", holds := true,
              detail := "the incomplete preface reported Error.tls (.connect _)" }
          | other =>
            { name := "fault-connect", holds := false,
              detail := s!"the incomplete preface reported {renderChannelResult other}, \
not Error.tls (.connect _)" }
        let setup : Option String :=
          if !(infoOk && handshakeOk && controlIdOk && requestOk && replyOk && chunkOk) then
            some "the control exchange did not hold its greeting, handshake and byte relations"
          else if !closedOk then
            some "the control's post-close write did not report OperationError.transport .closed"
          else if !(partialOk && noChildOk && faultIdOk) then
            some "the peer did not record the partial preface and the missing child on the fault \
connection"
          else none
        return {
          relations := [
            { name := "control-info", holds := infoOk,
              detail := s!"the peer sent its plaintext INFO line on \
{renderEvent trace.infoSent}" },
            { name := "control-handshake", holds := handshakeOk,
              detail := s!"the peer completed TLS_AES_256_GCM_SHA384 on \
{renderEvent trace.handshakeCompleted}" },
            { name := "control-connection-id", holds := controlIdOk,
              detail := s!"INFO {renderEvent trace.infoSent}; handshake \
{renderEvent trace.handshakeCompleted}" },
            { name := "control-request-bytes", holds := requestOk,
              detail := s!"the peer parsed {renderBytes trace.requestBytes}; the caller wrote \
{renderBytes request}" },
            { name := "control-reply-bytes", holds := replyOk,
              detail := s!"the caller accumulated {renderBytes accumulated}; the peer sent \
{renderBytes reply}" },
            { name := "chunk-size", holds := chunkOk,
              detail := s!"read chunks were {chunks.toList.map (·.size)} bytes for readSize 3" },
            { name := "closed-write", holds := closedOk,
              detail := s!"the control's post-close write reported \
{renderOperationResult closedWrite}" },
            { name := "fault-partial-preface", holds := partialOk,
              detail := s!"the peer recorded {renderBytes trace.partialPrefaceBytes} with no \
newline on {renderEvent trace.partialPreface}" },
            { name := "fault-no-child", holds := noChildOk && faultIdOk,
              detail := s!"the peer started no TLS child on {renderEvent trace.noChildStarted}" },
            faultRelation ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "TLS3"]
    (runOnOwnerLoop executor
      (ChannelPeers.Tls3Peer.start cert key request.size reply fragment) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "TLS3"]
  let code ←
    match outcome with
    | .error error =>
      IO.eprintln s!"TLS3|setup|the scenario computation failed: {error}"
      pure 2
    | .ok observation => reportC5 "TLS3" observation
  cleanup
  pure code

/-- The `TLS3` assessment over one fixed-validity trusted certificate. -/
private def runTls3 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS3" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS3" dir
  match ← generateC2Certificate "TLS3" dir "trusted" with
  | none =>
    cleanup
    return 2
  | some (cert, key) => runTls3With cleanup cert key

/-- `WS2`: a valid `101` control exchange and a refused-port control, then a
rejected Upgrade whose public result is `Error.websocket (.protocol _)`. -/
private def runWs2 : IO UInt32 := do
  let target := "/"
  let request := "C5/WS2/request".toUTF8
  let reply := "C5/WS2/reply".toUTF8
  let refusedPort ← retireLoopbackPort
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.Ws2Peer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let control ←
      match ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" peer.port target 3)) with
      | .ok channel => pure channel
      | .error error =>
        throw (IO.userError s!"the control Channel.connect did not establish a channel \
({renderChannelError error})")
    match ← captureOperation (Nats.Transport.LeanIn.Channel.write control request) with
    | .error error =>
      throw (IO.userError s!"the control Channel.write did not complete \
({renderOperationError error})")
    | .ok () =>
      let message ←
        match ← readOneMessage control with
        | .ok message => pure message
        | .error message => throw (IO.userError message)
      closeQuietly "WS2 control" control
      let refused ← captureChannel
        (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" refusedPort target 3))
      let reject ← captureChannel
        (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" peer.port target 3))
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS2" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        throw (IO.userError s!"the controlled peer reported: {failure.message}")
      | none =>
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let controlUpgradeOk := trace.controlUpgrade.isSome && trace.controlResponse.isSome
        let controlIdOk :=
          match trace.controlUpgrade, trace.controlResponse,
              trace.controlRequestReceived, trace.controlReplySent with
          | some upgrade, some response, some requestEvent, some replyEvent =>
            upgrade.id == trace.controlAcceptedId && response.id == trace.controlAcceptedId
              && requestEvent.id == trace.controlAcceptedId
              && replyEvent.id == trace.controlAcceptedId
          | _, _, _, _ => false
        let targetOk := trace.controlTarget == target
        let requestOk := trace.controlRequestBytes == request
        let replyOk := message == some reply
        let refusedOk :=
          match refused with
          | .error (.connect (.connect _)) => true
          | _ => false
        let rejectPeerOk :=
          match trace.rejectUpgrade, trace.rejectStatusSent with
          | some upgrade, some status => upgrade.id == status.id && trace.rejectTarget == target
          | _, _ => false
        let rejectRelation : C2Relation :=
          match reject with
          | .error (.websocket (.protocol _)) =>
            { name := "reject-connect", holds := true,
              detail := "the rejected Upgrade reported Error.websocket (.protocol _)" }
          | other =>
            { name := "reject-connect", holds := false,
              detail := s!"the rejected Upgrade reported {renderChannelResult other}, not \
Error.websocket (.protocol _)" }
        let setup : Option String :=
          if !(controlUpgradeOk && controlIdOk && targetOk && requestOk && replyOk) then
            some "the control exchange did not hold its upgrade and byte relations"
          else if !refusedOk then
            some "the refused-port control did not report Error.connect (.connect _)"
          else if !rejectPeerOk then
            some "the peer did not record the parsed Upgrade request and the status-400 response \
on the rejected connection"
          else none
        return {
          relations := [
            { name := "control-upgrade", holds := controlUpgradeOk,
              detail := s!"the peer parsed the Upgrade on {renderEvent trace.controlUpgrade} and \
sent its 101 on {renderEvent trace.controlResponse}" },
            { name := "control-target", holds := targetOk,
              detail := s!"the peer parsed target \"{trace.controlTarget}\"; the caller \
requested \"{target}\"" },
            { name := "control-connection-id", holds := controlIdOk,
              detail := s!"accepted {trace.controlAcceptedId}, upgrade \
{renderEvent trace.controlUpgrade}, response {renderEvent trace.controlResponse}, request \
{renderEvent trace.controlRequestReceived}, reply {renderEvent trace.controlReplySent}" },
            { name := "control-request-bytes", holds := requestOk,
              detail := s!"the peer parsed {renderBytes trace.controlRequestBytes}; the caller \
wrote {renderBytes request}" },
            { name := "control-reply-bytes", holds := replyOk,
              detail := s!"the caller read {message.map renderBytes |>.getD "no message"}; the \
peer sent {renderBytes reply}" },
            { name := "refused-connect", holds := refusedOk,
              detail := s!"the retired port reported {renderChannelResult refused}" },
            { name := "reject-peer-evidence", holds := rejectPeerOk,
              detail := s!"the peer parsed the Upgrade on {renderEvent trace.rejectUpgrade} and \
sent its status-400 response on {renderEvent trace.rejectStatusSent}" },
            rejectRelation ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS2"]
    (runOnOwnerLoop executor
      (ChannelPeers.Ws2Peer.start reply Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS2"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS2|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS2" observation

/-- `WS3`: a malformed origin-form target is refused as a typed protocol failure
before any dial, so the controlled peer records zero accepted connections and
zero raw bytes for it, while the same run's `/` control records its raw request
bytes and completes a parsed `GET` Upgrade and binary exchange. The invalid
attempt runs first, so any connection it opened is accepted ahead of the
control and observed in the peer's trace. -/
private def runWs3 : IO UInt32 := do
  let controlTarget := "/"
  let invalidTarget := "/bad%"
  let expectedMessage := "the websocket target has a malformed percent escape"
  let request := "C8/WS3/request".toUTF8
  let reply := "C8/WS3/reply".toUTF8
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.Ws3Peer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let invalid ← captureChannel
      (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" peer.port invalidTarget 3))
    match invalid with
    | .ok channel =>
      let _ ← capture (liftOperation (Nats.Transport.LeanIn.Channel.close channel))
      pure ()
    | .error _ => pure ()
    let control ←
      match ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" peer.port controlTarget 3)) with
      | .ok channel => pure channel
      | .error error =>
        throw (IO.userError s!"the control Channel.connect did not establish a channel \
({renderChannelError error})")
    match ← captureOperation (Nats.Transport.LeanIn.Channel.write control request) with
    | .error error =>
      throw (IO.userError s!"the control Channel.write did not complete \
({renderOperationError error})")
    | .ok () =>
      let controlMessage ←
        match ← readOneMessage control with
        | .ok message => pure message
        | .error message => throw (IO.userError message)
      closeQuietly "WS3 control" control
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS3" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        throw (IO.userError s!"the controlled peer reported: {failure.message}")
      | none =>
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let controlUpgradeOk := trace.controlUpgrade.isSome && trace.controlResponse.isSome
        let controlIdOk :=
          match trace.controlUpgrade, trace.controlResponse,
              trace.controlRequestReceived, trace.controlReplySent with
          | some upgrade, some response, some requestEvent, some replyEvent =>
            upgrade.id == trace.controlAcceptedId && response.id == trace.controlAcceptedId
              && requestEvent.id == trace.controlAcceptedId
              && replyEvent.id == trace.controlAcceptedId
          | _, _, _, _ => false
        let controlRawOk := !trace.controlRawBytes.isEmpty
        let controlTargetOk := trace.controlTarget == controlTarget
        let controlMethodOk := trace.controlMethod == "GET"
        let controlRequestOk := trace.controlRequestBytes == request
        let controlReplyOk := controlMessage == some reply
        let invalidAcceptedOk := !trace.invalidAccepted && trace.invalidAcceptedId == 0
        let invalidReadCompletedOk := !trace.invalidReadCompleted
        let typedOk :=
          match invalid with
          | .error (.websocket (.protocol message)) => message == expectedMessage
          | _ => false
        let noBytesOk := trace.invalidRawBytes.isEmpty
        let setup : Option String :=
          if !(controlRawOk && controlUpgradeOk && controlIdOk && controlTargetOk
              && controlMethodOk && controlRequestOk && controlReplyOk) then
            some "the control exchange did not hold its raw bytes, parsed Upgrade and reply"
          else none
        return {
          relations := [
            { name := "control-raw-bytes", holds := controlRawOk,
              detail := s!"the peer collected {trace.controlRawBytes.size} raw bytes on the \
control connection; expected nonzero" },
            { name := "control-upgrade", holds := controlUpgradeOk,
              detail := s!"the peer parsed the control Upgrade on \
{renderEvent trace.controlUpgrade} and sent its 101 on {renderEvent trace.controlResponse}" },
            { name := "control-target", holds := controlTargetOk,
              detail := s!"the peer parsed target \"{trace.controlTarget}\"; the caller \
requested \"{controlTarget}\"" },
            { name := "control-method", holds := controlMethodOk,
              detail := s!"the peer parsed method \"{trace.controlMethod}\"; the Upgrade \
request is a GET" },
            { name := "control-exchange", holds := controlRequestOk && controlReplyOk,
              detail := s!"the peer parsed {renderBytes trace.controlRequestBytes}; the caller \
wrote {renderBytes request}; the caller read \
{controlMessage.map renderBytes |>.getD "no message"}; the peer sent {renderBytes reply}" },
            { name := "invalid-accepted", holds := invalidAcceptedOk,
              detail := s!"the peer recorded the invalid-target connection as accepted \
({trace.invalidAccepted}, accepted id {trace.invalidAcceptedId}); expected zero accepted \
connections on the invalid target" },
            { name := "invalid-read-completed", holds := invalidReadCompletedOk,
              detail := s!"the peer recorded the invalid-target read as completed \
({trace.invalidReadCompleted}); expected no invalid-target connection to be accepted or read" },
            { name := "target-connect", holds := typedOk,
              detail := s!"the invalid target reported {renderChannelResult invalid}; expected \
Error.websocket (.protocol \"{expectedMessage}\")" },
            { name := "target-no-bytes", holds := noBytesOk,
              detail := s!"the peer recorded {trace.invalidRawBytes.size} raw bytes on the \
invalid-target connection ({renderBytes trace.invalidRawBytes}); expected zero" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS3"]
    (runOnOwnerLoop executor
      (ChannelPeers.Ws3Peer.start reply Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS3"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS3|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS3" observation

/-- `WS4`: a session whose peer injects a malformed frame. The public read
reports the protocol refusal, and the public write that follows reports the
closed transport instead of being admitted. -/
private def runWs4 : IO UInt32 := do
  let target := "/"
  let writeBytes := "C9/WS4/write".toUTF8
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.Ws4Peer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let channel ←
      match ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" peer.port target 3)) with
      | .ok channel => pure channel
      | .error error =>
        throw (IO.userError s!"the Channel.connect did not establish a channel \
({renderChannelError error})")
    let readResult ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel)
    let writeResult ← captureOperation
      (Nats.Transport.LeanIn.Channel.write channel writeBytes)
    let _ ← capture (liftOperation (Nats.Transport.LeanIn.Channel.close channel))
    let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
    awaitC2Peer "WS4" clock cell
    match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
    | some failure =>
      throw (IO.userError s!"the controlled peer reported: {failure.message}")
    | none =>
      let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
      let established := trace.acceptedId != 0 && trace.upgrade.isSome
        && trace.responseSent.isSome && !trace.responseKey.isEmpty
      let readOk :=
        match readResult with
        | .error (.websocket (.protocol _)) => true
        | _ => false
      let writeClosed :=
        match writeResult with
        | .error (.websocket (.transport .closed)) => true
        | _ => false
      let setup : Option String :=
        if !established then
          some "the peer did not parse the Upgrade and send its 101 on one accepted connection"
        else if !trace.faultSent then
          some "the peer could not inject the malformed server frame"
        else none
      return {
        relations := [
          { name := "peer-establishment", holds := established,
            detail := s!"accepted connection {trace.acceptedId}; Upgrade \
{renderEvent trace.upgrade}; 101 {renderEvent trace.responseSent}" },
          { name := "fatal-read", holds := readOk,
            detail := s!"the public read reported {renderOperationResult readResult}; expected \
OperationError.websocket (.protocol _)" },
          { name := "fatal-write", holds := writeClosed,
            detail := s!"the public write after the refusal reported \
{renderOperationResult writeResult}; the peer recorded {trace.postFaultBytes.size} post-fault \
bytes (read ended: {trace.postFaultEnded}); expected OperationError.websocket (.transport .closed)" } ],
        setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS4"]
    (runOnOwnerLoop executor
      (ChannelPeers.Ws4Peer.start Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS4"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS4|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS4" observation

/-! ## `WS18`–`WS22` — the adapter over the pinned `WebSocketLeanin` client -/

/-- Reveal the adapter's connect-stage failure as its `Except` value. -/
private def captureConnect {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.WebSocket.ConnectError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.WebSocket.ConnectError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Render one adapter connect result for a relation detail. -/
private def renderConnectOutcome {α : Type} :
    Except Nats.Transport.LeanIn.WebSocket.ConnectError α → String
  | .ok _ => "the connect returned a client"
  | .error error => s!"ConnectError {error}"

/-- Render one adapter view read result for a relation detail. -/
private def renderSocketReadResult :
    Except Nats.Transport.LeanIn.WebSocketError (Option ByteArray) → String
  | .ok none => "the end of the stream"
  | .ok (some bytes) => renderBytes bytes
  | .error error => s!"WebSocketError {error}"

/-- Render one adapter cancelable read result for a relation detail. -/
private def renderCancelableReadResult :
    Except Nats.Transport.LeanIn.WebSocketError (Option (Option ByteArray)) → String
  | .ok none => "the caller's stop (outer none)"
  | .ok (some none) => "the end of the stream"
  | .ok (some (some bytes)) => renderBytes bytes
  | .error error => s!"WebSocketError {error}"

/-- Render one adapter close result for a relation detail. -/
private def renderAdapterCloseResult :
    Except Nats.Transport.LeanIn.WebSocketError Unit → String
  | .ok () => "the close completed"
  | .error error => s!"WebSocketError {error}"

/-- Render one adapter view write result for a relation detail. -/
private def renderAdapterWriteResult :
    Except Nats.Transport.LeanIn.WebSocketError Nat → String
  | .ok count => s!"{count} bytes"
  | .error error => s!"WebSocketError {error}"

/-- Render one adapter message send result for a relation detail. -/
private def renderAdapterSendResult :
    Except Nats.Transport.LeanIn.WebSocketError Unit → String
  | .ok () => "the send completed"
  | .error error => s!"WebSocketError {error}"

/-- A fresh unresolved adapter stop token. -/
private def wsAdapterNewStop : IO (Task.Task Unit) := do
  let cell ← Task.Join.new
  let token ← Task.Cancel.new
  return ⟨cell, token⟩

/-- Resolve a caller stop, setting its cancellation flag and its cell. -/
private def wsAdapterCancelStop {ε : Type} (stop : Task.Task Unit) : Task.EAsync ε Unit :=
  ⟨fun k ctx => do
    stop.token.set
    Task.Join.resolveFirst stop.cell ctx.resume ()
    k (.ok ()) ctx⟩

/-- Resolve a join gate from inside a computation. -/
private def wsAdapterSignalJoin {ε : Type} (gate : Task.Join Unit) : Task.EAsync ε Unit :=
  ⟨fun k ctx => do
    Task.Join.resolveFirst gate ctx.resume ()
    k (.ok ()) ctx⟩

/-- Wait on a join gate from inside a computation. -/
private def wsAdapterAwaitJoin {ε : Type} (gate : Task.Join Unit) : Task.EAsync ε Unit :=
  Task.EAsync.ofAsync ⟨fun k ctx =>
    Task.Join.onReady gate ctx (fun () ctx' => k () ctx')⟩

/-- Await a spawned adapter operation under a setup bound; expiry is setup,
never a relation. -/
private def wsAdapterAwaitHandle {α : Type} (tag : String) (clock : Runtime.Clock)
    (handle : Task.Task (Except IO.Error α)) : Task.EAsync IO.Error α := do
  let wait : Task.EAsync IO.Error α := Task.MonadAwait.await handle
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) wait) with
  | none =>
    throw (IO.userError s!"{tag}: an adapter operation did not settle within its setup bound")
  | some (.ok value) => pure value
  | some (.error error) => throw error

/-- The plain loopback adapter configuration for one peer port. -/
private def wsAdapterConfig (port : UInt16) :
    Nats.Transport.LeanIn.WebSocket.Config :=
  { host := "127.0.0.1", port := port, target := "/" }

/-- Close one adapter client for scenario cleanup; a failed close is setup. -/
private def wsAdapterClose (tag : String)
    (client : Nats.Transport.LeanIn.WebSocket.Client) : Task.EAsync IO.Error Unit := do
  match ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"{tag}: the adapter close failed ({error})")

/-- Start one scripted loopback peer on the current carrier loop and spawn its
serving task. -/
private def wsAdapterStartPeer (script : ChannelPeers.WsAdapterScript)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error ChannelPeers.WsAdapterPeer := do
  let peer ← Task.EAsync.ofAsync (Task.Async.ofIO
    (ChannelPeers.WsAdapterPeer.start script Http.WebSocket.Handshake.acceptKey))
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  pure peer

/-- Await one adapter peer's settle cell and setup failure, returning its
trace. -/
private def wsAdapterFinishPeer (tag : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error ChannelPeers.WsAdapterTrace := do
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
  awaitC2Peer tag clock cell
  match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
  | some failure =>
    throw (IO.userError s!"{tag}: the controlled peer reported: {failure.message}")
  | none => Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)

/-- `WS18`: a loopback peer sends one binary message then a server Close with
code 1008 and a fixed reason. The view read delivers the message, then sticky
end of stream, and `peerCloseInfo?` returns the peer's own code and reason. -/
private def runWs18 : IO UInt32 := do
  let message := "L1/WS18/binary".toUTF8
  let closeCode : Nat := 1008
  let closeReason := "L1/WS18/policy"
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect (wsAdapterConfig peer.port) hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let first ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.read? client 0)
      let second ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.read? client 0)
      let info ← Task.EAsync.ofAsync (Task.Async.ofIO
        (Nats.Transport.LeanIn.WebSocket.peerCloseInfo? client))
      let later ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.read? client 0)
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS18" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let sentBinary := trace.sentFrames.findSome? fun frame =>
          if frame.1 == 0x2 then some frame.2 else none
        let messageOk :=
          match first, sentBinary with
          | .ok (some bytes), some sent => bytes == sent
          | _, _ => false
        let endOk := match second with | .ok none => true | _ => false
        let stickyOk := match later with | .ok none => true | _ => false
        let infoRendered :=
          match info with
          | some closeInfo => s!"code {repr closeInfo.code}, reason {repr closeInfo.reason}"
          | none => "none"
        let infoOk :=
          match info with
          | some closeInfo =>
            trace.sentClose && closeInfo.code == trace.sentCloseCode
              && closeInfo.reason == trace.sentCloseReason
              && closeInfo.code == some closeCode
          | none => false
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeRequested && trace.upgradeResponded
              && trace.sentClose && sentBinary.isSome) then
            some "the peer did not complete the Upgrade and send its binary and close frames"
          else none
        return {
          relations := [
            { name := "binary-message", holds := messageOk,
              detail := s!"the view read reported {renderSocketReadResult first}; the peer sent \
{sentBinary.map renderBytes |>.getD "no binary frame"}" },
            { name := "first-end", holds := endOk,
              detail := s!"the view read after the binary message reported \
{renderSocketReadResult second}; expected the end of the stream" },
            { name := "peer-close-info", holds := infoOk,
              detail := s!"peerCloseInfo? reported {infoRendered}; the peer sent code \
{repr trace.sentCloseCode} and reason {repr trace.sentCloseReason}; expected code some \
{closeCode} and reason {repr closeReason}" },
            { name := "sticky-end", holds := stickyOk,
              detail := s!"a later view read reported {renderSocketReadResult later}; expected \
the end of the stream" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS18"]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start
        (.binaryThenClose message closeCode closeReason)
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS18"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS18|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS18" observation

/-- `WS19`: concurrent adapter writes on one client, spawned at a start
barrier, all complete without transport or protocol error, and the peer's
parsed binary frames carry every caller buffer exactly once in a complete
frame. -/
private def runWs19 : IO UInt32 := do
  let buffers : Array ByteArray := #[
    "L1/WS19/alpha".toUTF8,
    "L1/WS19/beta-0123456789".toUTF8,
    "L1/WS19/gamma".toUTF8,
    "L1/WS19/delta-abcdefghijklmnop".toUTF8 ]
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect (wsAdapterConfig peer.port) hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let jobs ← Task.EAsync.ofAsync (Task.Async.ofIO do
        let mut arr := (#[] : Array (ByteArray × Task.Join Unit))
        for buffer in buffers do
          arr := arr.push (buffer, ← (Task.Join.new : IO (Task.Join Unit)))
        pure arr)
      let startGate ← Task.EAsync.ofAsync
        (Task.Async.ofIO (Task.Join.new : IO (Task.Join Unit)))
      let mut spawned : Array
          (ByteArray × Task.Task
            (Except IO.Error (Except Nats.Transport.LeanIn.WebSocketError Nat))) := #[]
      for job in jobs do
        let (buffer, cell) := job
        let task ← Task.MonadAsync.spawn (do
          wsAdapterSignalJoin cell
          wsAdapterAwaitJoin startGate
          captureWebSocket (Nats.Transport.LeanIn.WebSocket.write client buffer))
        spawned := spawned.push (buffer, task)
      for job in jobs do
        let (_, cell) := job
        wsAdapterAwaitJoin cell
      wsAdapterSignalJoin startGate
      let mut writeResults : Array
          (ByteArray × Except Nats.Transport.LeanIn.WebSocketError Nat) := #[]
      for item in spawned do
        let (buffer, handle) := item
        let result ← wsAdapterAwaitHandle "WS19" clock handle
        writeResults := writeResults.push (buffer, result)
      let closeResult ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS19" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let closeOk := match closeResult with | .ok () => true | _ => false
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let binaryFrames := trace.clientFrames.filter (fun frame =>
          match frame with | (_, opcode, _) => opcode == 0x2)
        let totalBytes := binaryFrames.foldl (fun acc frame =>
          match frame with | (_, _, payload) => acc + payload.size) 0
        let expectedBytes := buffers.foldl (fun acc buffer => acc + buffer.size) 0
        let writesOk :=
          writeResults.size == buffers.size &&
          writeResults.toList.all (fun item =>
            match item with
            | (buffer, .ok count) => count == buffer.size
            | (_, .error _) => false)
        let allComplete := trace.clientFrames.toList.all (fun frame =>
          match frame with
          | (fin, opcode, _) => if opcode == 0x2 then fin else opcode == 0x8)
        let countAndBytesOk := binaryFrames.size == buffers.size
          && totalBytes == expectedBytes
        let eachOnceOk := buffers.toList.all (fun buffer =>
          (binaryFrames.filter (fun frame =>
            match frame with | (_, _, payload) => payload == buffer)).size == 1)
        let renderedWrites :=
          String.intercalate ", " (writeResults.toList.map fun item =>
            match item with
            | (_, .ok count) => s!"{count} bytes"
            | (_, .error error) => s!"WebSocketError {error}")
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeResponded && closeOk) then
            some "the peer did not complete the Upgrade and the adapter close"
          else none
        return {
          relations := [
            { name := "writes-complete", holds := writesOk,
              detail := s!"the concurrent writes reported [{renderedWrites}] for buffers \
{buffers.toList.map (fun b => b.size)} bytes; expected each write to report its own buffer's \
length" },
            { name := "frame-count-and-bytes", holds := countAndBytesOk,
              detail := s!"the peer parsed {binaryFrames.size} binary frames totalling \
{totalBytes} payload bytes for {buffers.size} calls totalling {expectedBytes} bytes" },
            { name := "each-buffer-once-complete", holds := allComplete && eachOnceOk,
              detail := s!"complete frames only: {allComplete}; each caller buffer appears in \
exactly one parsed binary frame: {eachOnceOk}" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS19"]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start
        (.sendThenAnswerClose (#[] : Array (UInt8 × ByteArray)))
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS19"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS19|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS19" observation

/-- `WS20`: with the peer withholding frames, a cancelable view read is parked
and stopped; close then completes successfully (never `.busy`) and sends one
Close frame, and a second close succeeds without another frame. -/
private def runWs20 : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect (wsAdapterConfig peer.port) hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let readStop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
      let readStarted ← Task.EAsync.ofAsync
        (Task.Async.ofIO (Task.Join.new : IO (Task.Join Unit)))
      let readHandle ← Task.MonadAsync.spawn (do
        wsAdapterSignalJoin readStarted
        captureWebSocket
          (Nats.Transport.LeanIn.WebSocket.readWith? client readStop none 0))
      wsAdapterAwaitJoin readStarted
      wsAdapterCancelStop readStop
      let firstClose ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
      let readResult ← wsAdapterAwaitHandle "WS20" clock readHandle
      let secondClose ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS20" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let readOk := match readResult with | .ok none => true | _ => false
        let firstOk := match firstClose with | .ok () => true | _ => false
        let secondOk := match secondClose with | .ok () => true | _ => false
        let framesOk := trace.clientFrames.size == 1
          && trace.clientCloseCount == 1
          && trace.closeReplySent
          && trace.clientEnded
          && trace.clientFrames.toList.all (fun frame =>
            match frame with | (_, opcode, _) => opcode == 0x8)
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeResponded) then
            some "the peer did not complete the Upgrade"
          else none
        return {
          relations := [
            { name := "stop-read-settled", holds := readOk,
              detail := s!"the parked cancelable view read reported \
{renderCancelableReadResult readResult}; expected the caller's stop (outer none)" },
            { name := "first-close", holds := firstOk,
              detail := s!"the close over the parked read reported \
{renderAdapterCloseResult firstClose}; expected success, never .busy" },
            { name := "second-close", holds := secondOk,
              detail := s!"the second close reported {renderAdapterCloseResult secondClose}; \
expected success" },
            { name := "one-close-frame", holds := framesOk,
              detail := s!"the peer parsed close frames {trace.clientCloseCount} across \
{trace.clientFrames.size} client frames, replied {trace.closeReplySent}, and saw the \
connection end {trace.clientEnded}; expected exactly one Close frame and one reply" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS20"]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start .withholdUntilClose Http.WebSocket.Handshake.acceptKey)
      body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS20"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS20|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS20" observation

/-- `WS21`: a loopback peer sends text frames on the binary route; both the
message and view reads refuse each as a non-fatal `.protocol` without
delivering bytes, and the next binary read returns the peer's next message. -/
private def runWs21 : IO UInt32 := do
  let textOne := "L1/WS21/text-one"
  let binaryOne := "L1/WS21/binary-one".toUTF8
  let textTwo := "L1/WS21/text-two"
  let binaryTwo := "L1/WS21/binary-two".toUTF8
  let frames : Array (UInt8 × ByteArray) := #[
    (0x1, textOne.toUTF8), (0x2, binaryOne),
    (0x1, textTwo.toUTF8), (0x2, binaryTwo) ]
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect (wsAdapterConfig peer.port) hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let messageRefusal ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.recv? client stop none)
      let messageBinary ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.recv? client stop none)
      let viewRefusal ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.read? client 0)
      let viewBinary ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.read? client 0)
      wsAdapterClose "WS21" client
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS21" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let sentBinary := trace.sentFrames.filter (fun frame =>
          match frame with | (opcode, _) => opcode == 0x2)
        let sentFirst := sentBinary.toList.head? |>.map (fun frame => frame.2)
        let sentSecond := sentBinary.toList.drop 1 |>.head? |>.map (fun frame => frame.2)
        let messageTextOk := match messageRefusal with
          | .error (.protocol _) => true
          | _ => false
        let messageBinaryOk :=
          match messageBinary, sentFirst with
          | .ok (some (some bytes)), some expected => bytes == expected
          | _, _ => false
        let viewTextOk := match viewRefusal with
          | .error (.protocol _) => true
          | _ => false
        let viewBinaryOk :=
          match viewBinary, sentSecond with
          | .ok (some bytes), some expected => bytes == expected
          | _, _ => false
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeResponded
              && sentBinary.size == 2) then
            some "the peer did not complete the Upgrade and send its text and binary frames"
          else none
        return {
          relations := [
            { name := "message-text-refused", holds := messageTextOk,
              detail := s!"the message read of the text frame reported \
{renderCancelableReadResult messageRefusal}; expected WebSocketError.protocol" },
            { name := "message-next-binary", holds := messageBinaryOk,
              detail := s!"the next message read reported \
{renderCancelableReadResult messageBinary}; the peer sent \
{sentFirst.map renderBytes |>.getD "no binary frame"}" },
            { name := "view-text-refused", holds := viewTextOk,
              detail := s!"the view read of the text frame reported \
{renderSocketReadResult viewRefusal}; expected WebSocketError.protocol" },
            { name := "view-next-binary", holds := viewBinaryOk,
              detail := s!"the next view read reported {renderSocketReadResult viewBinary}; \
the peer sent {sentSecond.map renderBytes |>.getD "no binary frame"}" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS21"]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start
        (.sendThenAnswerClose frames) Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS21"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS21|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS21" observation

/-- `WS22` refused TCP connect and rejected Upgrade on one loopback carrier
loop. -/
private def ws22RefusedAndReject (refusedPort : UInt16) :
    IO (Except IO.Error (List C2Relation)) := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) :
      Task.EAsync IO.Error (List C2Relation) := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let refusedStop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let refused ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect
        (wsAdapterConfig refusedPort) hooks clock refusedStop)
    let refusedOk := match refused with
      | .error (.connect _) => true
      | _ => false
    let refusedRelation : C2Relation := {
      name := "tcp-connect-refused", holds := refusedOk,
      detail := s!"the refused loopback connect reported {renderConnectOutcome refused}; \
expected ConnectError.connect" }
    let rejectStop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let rejected ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect
        (wsAdapterConfig peer.port) hooks clock rejectStop)
    let rejectTrace ← wsAdapterFinishPeer "WS22" clock peer
    let rejectOk :=
      (match rejected with
        | .error (.websocket (.protocol _)) => true
        | _ => false)
      && rejectTrace.upgradeRequested && rejectTrace.upgradeRejected
    let rejectRelation : C2Relation := {
      name := "upgrade-protocol-refused", holds := rejectOk,
      detail := s!"the rejected Upgrade reported {renderConnectOutcome rejected}; peer \
parsed request {rejectTrace.upgradeRequested} and sent 400 {rejectTrace.upgradeRejected}; \
expected ConnectError.websocket (.protocol _)" }
    pure [refusedRelation, rejectRelation]
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start .rejectUpgrade
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool]
  pure outcome

/-- `WS22` untrusted TLS chain refusal against a loopback TLS peer. -/
private def ws22TlsRefusal (trustedCert untrustedCert untrustedKey : System.FilePath) :
    IO (Except IO.Error (List C2Relation)) := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WssRefusalPeer) :
      Task.EAsync IO.Error (List C2Relation) := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let tlsConfig : Nats.Transport.LeanIn.WebSocket.Config :=
      { host := "127.0.0.1", port := peer.port, target := "/",
        tls := some ({ caFile := some trustedCert } : Nats.Transport.LeanIn.Tls.Config) }
    let untrusted ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect tlsConfig hooks clock stop)
    let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
    awaitC2Peer "WS22" clock cell
    match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
    | some failure =>
      throw (IO.userError s!"WS22: the TLS refusal peer reported: {failure.message}")
    | none => pure ()
    let chainMessage := "the server's certificate chain did not verify"
    let tlsOk := match untrusted with
      | .error (.tls (.connect text)) => text == chainMessage
      | _ => false
    pure [{ name := "tls-chain-refused", holds := tlsOk,
            detail := s!"the untrusted wss connect reported \
{renderConnectOutcome untrusted}; expected ConnectError.tls (.connect \"{chainMessage}\")" }]
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool]
    (runOnOwnerLoop executor
      (ChannelPeers.WssRefusalPeer.start untrustedCert untrustedKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool]
  pure outcome

/-- `WS22` oversize frame announcement mapping to `WebSocketError.messageLimit`. -/
private def ws22Oversize (announced messageBound : Nat) :
    IO (Except IO.Error (List C2Relation)) := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) :
      Task.EAsync IO.Error (List C2Relation) := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect
        (wsAdapterConfig peer.port) hooks clock stop)
    let read ← match connect with
      | .ok client => captureWebSocket (Nats.Transport.LeanIn.WebSocket.read? client 0)
      | .error _ =>
        throw (IO.userError s!"WS22: the oversize peer connect failed \
({renderConnectOutcome connect})")
    let trace ← wsAdapterFinishPeer "WS22" clock peer
    let ok := match read with
      | .error (.messageLimit bound) =>
        bound == messageBound && trace.sentOversizeAnnouncement == announced
      | _ => false
    pure [{ name := "message-limit-refused", holds := ok,
            detail := s!"the oversize frame read reported {renderSocketReadResult read}; the peer \
announced {trace.sentOversizeAnnouncement}; expected WebSocketError.messageLimit \
{messageBound}" }]
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start (.oversizeMessage announced)
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool]
  pure outcome

/-- `WS22` over-fragmented message mapping to `WebSocketError.fragmentLimit`. -/
private def ws22Fragments (continuations fragmentBound : Nat) :
    IO (Except IO.Error (List C2Relation)) := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) :
      Task.EAsync IO.Error (List C2Relation) := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect
        (wsAdapterConfig peer.port) hooks clock stop)
    let read ← match connect with
      | .ok client => captureWebSocket (Nats.Transport.LeanIn.WebSocket.read? client 0)
      | .error _ =>
        throw (IO.userError s!"WS22: the fragment peer connect failed \
({renderConnectOutcome connect})")
    let trace ← wsAdapterFinishPeer "WS22" clock peer
    let ok := match read with
      | .error (.fragmentLimit bound) =>
        bound == fragmentBound && trace.sentFragmentCount == continuations + 1
      | _ => false
    pure [{ name := "fragment-limit-refused", holds := ok,
            detail := s!"the over-fragmented message read reported \
{renderSocketReadResult read}; the peer sent {trace.sentFragmentCount} fragment frames; \
expected WebSocketError.fragmentLimit {fragmentBound}" }]
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start (.overFragmented continuations)
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool]
  pure outcome

/-- `WS22` concurrent receive admission mapping to `WebSocketError.busy`. -/
private def ws22Busy : IO (Except IO.Error (List C2Relation)) := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) :
      Task.EAsync IO.Error (List C2Relation) := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect
        (wsAdapterConfig peer.port) hooks clock stop)
    let outcome ← match connect with
      | .ok client => do
        let firstStop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
        let firstStarted ← Task.EAsync.ofAsync
          (Task.Async.ofIO (Task.Join.new : IO (Task.Join Unit)))
        let firstHandle ← Task.MonadAsync.spawn (do
          wsAdapterSignalJoin firstStarted
          captureWebSocket
            (Nats.Transport.LeanIn.WebSocket.readWith? client firstStop none 0))
        wsAdapterAwaitJoin firstStarted
        let secondStop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
        let second ← captureWebSocket
          (Nats.Transport.LeanIn.WebSocket.recv? client secondStop none)
        wsAdapterCancelStop firstStop
        let first ← wsAdapterAwaitHandle "WS22" clock firstHandle
        let closeResult ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
        let firstOk := match first with | .ok none => true | _ => false
        let closeOk := match closeResult with | .ok () => true | _ => false
        let busyOk := match second with | .error .busy => true | _ => false
        pure (busyOk && firstOk && closeOk, second, first)
      | .error _ =>
        throw (IO.userError s!"WS22: the busy peer connect failed \
({renderConnectOutcome connect})")
    let trace ← wsAdapterFinishPeer "WS22" clock peer
    let ok := outcome.1 && trace.closeReplySent
    pure [{ name := "concurrent-read-busy", holds := ok,
            detail := s!"the second read while the first was parked reported \
{renderCancelableReadResult outcome.2.1}; the first read settled as \
{renderCancelableReadResult outcome.2.2}; peer close reply {trace.closeReplySent}; expected \
WebSocketError.busy and a stopped first read" }]
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start .withholdUntilClose
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool]
  pure outcome

private partial def ws22RunAll (cleanup : IO Unit)
    (runs : List (IO (Except IO.Error (List C2Relation))))
    (acc : List C2Relation) : IO UInt32 := do
  match runs with
  | [] => do
    cleanup
    reportC5 "WS22" { relations := acc, setup := none }
  | run :: rest => do
    match ← run with
    | .error error => do
      cleanup
      IO.eprintln s!"WS22|setup|the scenario computation failed: {error}"
      (← IO.getStdout).flush
      return 2
    | .ok relations => ws22RunAll cleanup rest (acc ++ relations)

/-- `WS22`: the adapter's public connect and WebSocket error mapping binds the
refused TCP connect to `ConnectError.connect`, the rejected Upgrade to
`ConnectError.websocket (.protocol _)`, the untrusted TLS chain to
`ConnectError.tls (.connect "the server's certificate chain did not verify")`,
the oversize and over-fragmented frames to `WebSocketError.messageLimit` and
`WebSocketError.fragmentLimit`, and a second concurrent read to
`WebSocketError.busy`. -/
private def runWs22 : IO UInt32 := do
  unless ← checkC2OpenSsl "WS22" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "WS22" dir
  match ← generateC2Certificate "WS22" dir "trusted" with
  | none =>
    cleanup
    return 2
  | some (trustedCert, _) =>
    match ← generateC2Certificate "WS22" dir "untrusted" with
    | none =>
      cleanup
      return 2
    | some (untrustedCert, untrustedKey) =>
      let refusedPort ← retireLoopbackPort
      let messageBound : Nat := 8 * 1024 * 1024
      let fragmentBound : Nat := 65536
      let announced := messageBound + 1
      let continuations := fragmentBound
      let code ← ws22RunAll cleanup [
        ws22RefusedAndReject refusedPort,
        ws22TlsRefusal trustedCert untrustedCert untrustedKey,
        ws22Oversize announced messageBound,
        ws22Fragments continuations fragmentBound,
        ws22Busy ] []
      stopRuntime "WS22"
      pure code

/-- `WS23`: the adapter Config knobs drive the ordered chunk/fragment frame
shape, the typed non-fatal outbound message bound, a queue bounded to one
message, and an ordinary close. -/
private def runWs23 : IO UInt32 := do
  let chunked : ByteArray := "L1/WS23/24-octets-fixed!".toUTF8
  let oversize : ByteArray := "L1/WS23/over-bound-message-41-octets-ayzx".toUTF8
  let small : ByteArray := "L1WS23/8".toUTF8
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let config : Nats.Transport.LeanIn.WebSocket.Config :=
      { host := "127.0.0.1", port := peer.port, target := "/",
        socketWriteChunkBytes := 16, outboundFragmentBytes := 8,
        maxOutboundMessageBytes := some 40,
        writeQueue := { maxQueuedMessages := 1 } }
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect config hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let writeResult ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.write client chunked)
      let boundResult ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.sendBinary client oversize)
      let smallResult ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.sendBinary client small)
      let closeResult ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS23" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let frames := trace.clientFrames
        let firstThree := frames.toList.take 3
        let expectedFrames : List (Bool × UInt8 × ByteArray) := [
          (false, 0x2, chunked.extract 0 8),
          (true, 0x0, chunked.extract 8 16),
          (true, 0x2, chunked.extract 16 24) ]
        let concat := firstThree.foldl (fun acc frame =>
          match frame with
          | (_, _, payload) => acc.append payload) ByteArray.empty
        let writeOk :=
          match writeResult with
          | .ok count => count == chunked.size
          | _ => false
        let framesOk := firstThree == expectedFrames && concat == chunked
        let boundOk :=
          match boundResult with
          | .error (.messageLimit 40) => true
          | _ => false
        let fourth := frames.toList.drop 3 |>.head?
        let expectedSmall : Bool × UInt8 × ByteArray := (true, 0x2, small)
        let usableOk :=
          (match smallResult with | .ok () => true | _ => false)
            && fourth == some expectedSmall
        let closeOk :=
          (match closeResult with | .ok () => true | _ => false)
            && trace.clientCloseCount == 1 && trace.closeReplySent
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeResponded) then
            some "the peer did not complete the Upgrade"
          else none
        return {
          relations := [
            { name := "chunked-write-count", holds := writeOk,
              detail := s!"the public write reported \
{renderAdapterWriteResult writeResult}; expected {chunked.size} bytes for the \
{chunked.size}-byte buffer" },
            { name := "chunk-fragment-frames", holds := framesOk,
              detail := s!"the peer's first {firstThree.length} client frames matched the expected \
non-final binary, continuation and final binary fragments at the 8-octet fragment bound and \
their payloads concatenated to the caller buffer: {framesOk}; the peer parsed \
{frames.size} client frames in total" },
            { name := "outbound-bound-refused", holds := boundOk,
              detail := s!"the {oversize.size}-byte sendBinary reported \
{renderAdapterSendResult boundResult}; expected WebSocketError.messageLimit 40" },
            { name := "usable-after-bound", holds := usableOk,
              detail := s!"the {small.size}-byte sendBinary reported \
{renderAdapterSendResult smallResult}; the peer's client frame after the three chunked frames \
is {if fourth == some expectedSmall then "the matching complete binary frame" else "absent or \
different"}" },
            { name := "close-succeeds", holds := closeOk,
              detail := s!"the close reported {renderAdapterCloseResult closeResult}; the peer \
parsed {trace.clientCloseCount} Close frame(s) and replied {trace.closeReplySent}" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS23"]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start
        (.sendThenAnswerClose (#[] : Array (UInt8 × ByteArray)))
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS23"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS23|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS23" observation

/-- `WS24`: with an explicit 5000 ms close budget on the harness clock and a
peer that never answers the Close frame, close returns the typed transport
deadline after exactly the configured budget and releases the carrier. -/
private def runWs24 : IO UInt32 := do
  let harness ← Runtime.HarnessClock.new
  let hooks ← Runtime.Hooks.new
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let clock := Runtime.HarnessClock.clock harness
    let config : Nats.Transport.LeanIn.WebSocket.Config :=
      { host := "127.0.0.1", port := peer.port, target := "/",
        closeTimeout := some (Std.Time.Millisecond.Offset.ofNat 5000) }
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect config hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
      let closeResult ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
      let finish ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      Task.EAsync.ofAsync (Task.Async.await cell)
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let deadlineOk :=
          match closeResult with
          | .error (.transport .deadline) => true
          | _ => false
        let elapsed := finish - start
        let elapsedOk := elapsed == 5000000000
        let oneCloseOk := trace.clientCloseCount == 1 && trace.clientFrames.size == 1
          && (match trace.clientFrames.toList.head? with
              | some (_, opcode, _) => opcode == 0x8
              | none => false)
        let releaseOk := !trace.closeReplySent && trace.clientEnded
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeResponded) then
            some "the peer did not complete the Upgrade"
          else none
        return {
          relations := [
            { name := "close-typed-deadline", holds := deadlineOk,
              detail := s!"the close reported {renderAdapterCloseResult closeResult}; expected \
WebSocketError.transport .deadline" },
            { name := "elapsed-binds-budget", holds := elapsedOk,
              detail := s!"the harness clock advanced {elapsed} ns from {start} to {finish}; \
expected 5000000000 ns" },
            { name := "one-close-frame", holds := oneCloseOk,
              detail := s!"the peer parsed {trace.clientCloseCount} Close frame(s) across \
{trace.clientFrames.size} client frame(s); expected exactly one Close frame" },
            { name := "peer-withheld-release", holds := releaseOk,
              detail := s!"the peer recorded close reply {trace.closeReplySent} and client \
connection end {trace.clientEnded}; expected no reply and the client end" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [stopRuntime "WS24"]
    (runVirtualOnOwnerLoop harness executor
      (ChannelPeers.WsAdapterPeer.start .withholdClose Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, stopRuntime "WS24"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS24|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS24" observation

/-- `WS25`: with the default Config queue byte bound (1 MiB), a 1,048,577-byte
view write and a 1,048,577-byte `sendBinary` both complete and the peer sees the
same two ordered complete binary frames (1 MiB and 1 byte) whose payloads
concatenate byte-for-byte to the caller buffer; a 512-byte `sendBinary` stays
one complete binary frame; close sends one Close frame, the sixth client frame,
and the peer answers it. -/
private def runWs25 : IO UInt32 := do
  let frameBound := 1048576
  let largeSize := frameBound + 1
  let smallSize := 512
  let large : ByteArray :=
    ByteArray.mk (Array.ofFn (fun (i : Fin largeSize) => (i.val % 251).toUInt8))
  let small : ByteArray :=
    ByteArray.mk (Array.ofFn (fun (i : Fin smallSize) => ((i.val * 7 + 3) % 251).toUInt8))
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsAdapterPeer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let stop ← Task.EAsync.ofAsync (Task.Async.ofIO wsAdapterNewStop)
    let connect ← captureConnect
      (Nats.Transport.LeanIn.WebSocket.connect (wsAdapterConfig peer.port) hooks clock stop)
    match connect with
    | .error _ =>
      return { relations := [],
               setup := some s!"the adapter connect failed ({renderConnectOutcome connect})" }
    | .ok client => do
      let writeResult ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.write client large)
      let largeSendResult ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.sendBinary client large)
      let smallSendResult ← captureWebSocket
        (Nats.Transport.LeanIn.WebSocket.sendBinary client small)
      let closeResult ← captureWebSocket (Nats.Transport.LeanIn.WebSocket.close client)
      let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
      awaitC2Peer "WS25" clock cell
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        return { relations := [],
                 setup := some s!"the controlled peer reported: {failure.message}" }
      | none => do
        let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
        let frames := trace.clientFrames.toList
        let expectedLarge : List (Bool × UInt8 × ByteArray) := [
          (true, 0x2, large.extract 0 frameBound),
          (true, 0x2, large.extract frameBound largeSize) ]
        let payloadSizes : List (Bool × UInt8 × ByteArray) → List Nat :=
          fun observed => observed.map fun frame =>
            match frame with | (_, _, payload) => payload.size
        let concatenatesToLarge (observed : List (Bool × UInt8 × ByteArray)) : Bool :=
          observed.foldl (fun acc frame =>
            match frame with | (_, _, payload) => acc.append payload) ByteArray.empty == large
        let largeFramesOk (observed : List (Bool × UInt8 × ByteArray)) : Bool :=
          observed == expectedLarge && concatenatesToLarge observed
        let writeOk :=
          (match writeResult with
            | .ok count => count == largeSize
            | _ => false)
            && large.size == largeSize
        let writeFrames := frames.take 2
        let writeFramesOk := largeFramesOk writeFrames
        let sendFrames := (frames.drop 2).take 2
        let sendFramesOk :=
          (match largeSendResult with | .ok () => true | _ => false)
            && largeFramesOk sendFrames
        let smallFrames := frames.drop 4
        let fifth := smallFrames.head?
        let expectedSmall : Bool × UInt8 × ByteArray := (true, 0x2, small)
        let smallOk :=
          (match smallSendResult with | .ok () => true | _ => false)
            && fifth == some expectedSmall
            && small.size == smallSize
        let sixth := frames.drop 5 |>.head?
        let closeOk :=
          (match closeResult with | .ok () => true | _ => false)
            && trace.clientCloseCount == 1
            && trace.clientFrames.size == 6
            && (match sixth with | some (_, opcode, _) => opcode == 0x8 | none => false)
            && trace.closeReplySent
        let setup : Option String :=
          if !(trace.acceptedId == 1 && trace.upgradeResponded) then
            some "the peer did not complete the Upgrade"
          else none
        return {
          relations := [
            { name := "large-write-completes", holds := writeOk,
              detail := s!"the {large.size}-byte public write reported \
{renderAdapterWriteResult writeResult}; expected {largeSize} bytes" },
            { name := "large-write-frames", holds := writeFramesOk,
              detail := s!"the peer's first {writeFrames.length} client frames had payload sizes \
{payloadSizes writeFrames} and concatenated to the caller buffer byte-for-byte: \
{writeFramesOk}; expected exactly two complete FIN-set binary frames of sizes [{frameBound}, 1]" },
            { name := "large-sendBinary-frames", holds := sendFramesOk,
              detail := s!"the {large.size}-byte sendBinary reported \
{renderAdapterSendResult largeSendResult}; the peer's next {sendFrames.length} client frames had \
payload sizes {payloadSizes sendFrames} and concatenated to the caller buffer byte-for-byte: \
{sendFramesOk}; expected the same two complete binary frames of sizes [{frameBound}, 1]" },
            { name := "small-sendBinary-single-frame", holds := smallOk,
              detail := s!"the {small.size}-byte sendBinary reported \
{renderAdapterSendResult smallSendResult}; the peer's next client frame is \
{if fifth == some expectedSmall then "one matching complete binary frame" else "absent or different"}; \
expected one complete binary frame equal to the recorded {smallSize}-byte buffer" },
            { name := "close-succeeds", holds := closeOk,
              detail := s!"the close reported {renderAdapterCloseResult closeResult}; the peer \
parsed {trace.clientCloseCount} Close frame(s) across {trace.clientFrames.size} client \
frame(s), replied {trace.closeReplySent}, and the sixth client frame \
{if (match sixth with | some (_, opcode, _) => opcode == 0x8 | none => false) then "is a Close frame" else "is not a Close frame"}" } ],
          setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WS25"]
    (runOnOwnerLoop executor
      (ChannelPeers.WsAdapterPeer.start
        (.sendThenAnswerClose (#[] : Array (UInt8 × ByteArray)))
        Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WS25"]
  match outcome with
  | .error error =>
    IO.eprintln s!"WS25|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 "WS25" observation

/-- `WSS3`: the trusted control's exact binary reply, then an abrupt transport
truncation on an established fault connection, reported as
`OperationError.websocket (.transport (.io _))`. -/
private def runWss3With (cleanup : IO Unit) (cert key : System.FilePath) : IO UInt32 := do
  let target := "/"
  let controlRequest := "C5/WSS3/control".toUTF8
  let faultRequest := "C5/WSS3/fault".toUTF8
  let reply := "C5/WSS3/reply".toUTF8
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
  let body (peer : ChannelPeers.Wss3Peer) : Task.EAsync IO.Error C5Outcome := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
    let control ←
      match ← captureChannel
          (Nats.Transport.LeanIn.Channel.connect (.wss "127.0.0.1" peer.port config target 3)) with
      | .ok channel => pure channel
      | .error error =>
        throw (IO.userError s!"the control Channel.connect did not establish a trusted \
channel ({renderChannelError error})")
    match ← captureOperation (Nats.Transport.LeanIn.Channel.write control controlRequest) with
    | .error error =>
      throw (IO.userError s!"the control Channel.write did not complete \
({renderOperationError error})")
    | .ok () =>
      let message ←
        match ← readOneMessage control with
        | .ok message => pure message
        | .error message => throw (IO.userError message)
      closeQuietly "WSS3 control" control
      let fault ←
        match ← captureChannel
            (Nats.Transport.LeanIn.Channel.connect
              (.wss "127.0.0.1" peer.port config target 3)) with
        | .ok channel => pure channel
        | .error error =>
          throw (IO.userError s!"the fault Channel.connect did not establish a trusted channel \
({renderChannelError error})")
      match ← captureOperation
          (Nats.Transport.LeanIn.Channel.write fault faultRequest) with
      | .error error =>
        throw (IO.userError s!"the fault Channel.write did not complete \
({renderOperationError error})")
      | .ok () =>
        let faultRead ← captureOperation (Nats.Transport.LeanIn.Channel.read? fault)
        let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
        awaitC2Peer "WSS3" clock cell
        match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
        | some failure =>
          throw (IO.userError s!"the controlled peer reported: {failure.message}")
        | none =>
          let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
          let controlEventsOk :=
            (trace.findEvent .tlsHandshake 1).isSome
              && (trace.findEvent .upgradeRequested 1).isSome
              && (trace.findEvent .upgradeResponseSent 1).isSome
              && (trace.findEvent .requestReceived 1).isSome
          let controlRequestOk := trace.controlRequestBytes == controlRequest
          let controlReplyOk := message == some reply && reply.size > 3
          let faultRequestOk := trace.faultRequestBytes == faultRequest
          let faultEvents :=
            [ trace.findEvent .tlsHandshake 2,
              trace.findEvent .upgradeRequested 2,
              trace.findEvent .upgradeResponseSent 2,
              trace.findEvent .requestReceived 2,
              trace.findEvent .expectedTruncation 2 ]
          let faultEventsOk :=
            faultEvents.all (fun event => event.isSome)
              && (match faultEvents with
                  | [some handshake, some upgrade, some response, some requestEvent, some truncation] =>
                    handshake.order < upgrade.order && upgrade.order < response.order
                      && response.order < requestEvent.order && requestEvent.order < truncation.order
                  | _ => false)
          let faultReadOk :=
            match faultRead with
            | .error (.websocket (.transport (.io _))) => true
            | _ => false
          let faultReadRelation : C2Relation :=
            { name := "fault-read", holds := faultReadOk,
              detail := if faultReadOk then
                s!"the established fault channel's read reported \
OperationError.websocket (.transport (.io _)) ({renderOperationResult faultRead})"
              else
                s!"the established fault channel's read reported \
{renderOperationResult faultRead}, not OperationError.websocket (.transport (.io _))" }
          let setup : Option String :=
            if !(controlEventsOk && controlRequestOk && controlReplyOk) then
              some "the control exchange did not hold its events and exact reply"
            else if !(faultRequestOk && faultEventsOk) then
              some "the peer did not record the fault connection's ordered events and its fixed write"
            else none
          return {
            relations := [
              { name := "control-events", holds := controlEventsOk,
                detail := s!"the peer recorded the handshake, Upgrade request and response, and \
request on the control connection" },
              { name := "control-request-bytes", holds := controlRequestOk,
                detail := s!"the peer parsed {renderBytes trace.controlRequestBytes}; the caller \
wrote {renderBytes controlRequest}" },
              { name := "control-reply-bytes", holds := controlReplyOk,
                detail := s!"the caller read {message.map renderBytes |>.getD "no message"}; the \
peer sent {renderBytes reply} as one message larger than readSize 3" },
              { name := "fault-request-bytes", holds := faultRequestOk,
                detail := s!"the peer parsed {renderBytes trace.faultRequestBytes}; the caller \
wrote {renderBytes faultRequest}" },
              { name := "fault-events", holds := faultEventsOk,
                detail := "the peer recorded the fault connection's handshake, Upgrade \
request/response, request and expected truncation in order on one accepted connection" },
              faultReadRelation ],
            setup := setup }
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "WSS3"]
    (runOnOwnerLoop executor
      (ChannelPeers.Wss3Peer.start cert key reply Http.WebSocket.Handshake.acceptKey) body)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime "WSS3"]
  let code ←
    match outcome with
    | .error error =>
      IO.eprintln s!"WSS3|setup|the scenario computation failed: {error}"
      pure 2
    | .ok observation => reportC5 "WSS3" observation
  cleanup
  pure code

/-- The `WSS3` assessment over one fixed-validity trusted certificate. -/
private def runWss3 : IO UInt32 := do
  unless ← checkC2OpenSsl "WSS3" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "WSS3" dir
  match ← generateC2Certificate "WSS3" dir "trusted" with
  | none =>
    cleanup
    return 2
  | some (cert, key) => runWss3With cleanup cert key

/-! ## `TLS4`–`TLS8` — the direct-TLS refusal scenarios

Each mode produces a trusted control connection and one deliberately different
fault connection through the public `Channel.connect` boundary. The control's
same-connection handshake marker and, where the fault is a TLS stage, the
caller's typed refusal are the observations; the peer assigns the accepted
connection IDs, so the caller result is bound to the connection the peer saw.
Missing events, a control failure, and a setup-bound expiry are setup (exit `2`),
never the red. -/

/-- Connect one direct-TLS endpoint through the public channel, preserving the
typed establishment failure. -/
private def connectTls (host : String) (port : UInt16) (trust : System.FilePath) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) :=
  captureChannel
    (Nats.Transport.LeanIn.Channel.connect (.tls host port { caFile := some trust } 3))

/-- Establish the trusted control connection, or report it as setup. -/
private def tlsControlChannel (tag : String) (peer : ChannelPeers.TlsFailurePeer)
    (trust : System.FilePath) : Task.EAsync IO.Error Nats.Transport.LeanIn.Channel := do
  match ← connectTls "127.0.0.1" peer.port trust with
  | .ok channel => pure channel
  | .error error =>
    throw (IO.userError s!"{tag}: the control Channel.connect did not establish a trusted \
channel ({renderChannelError error})")

/-- Await the peer's final trace, reporting its own setup failure instead of an
incomplete observation. -/
private def awaitTlsFailurePeer (tag : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsFailurePeer) : Task.EAsync IO.Error ChannelPeers.TlsFailureTrace := do
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
  awaitC2Peer tag clock cell
  match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
  | some failure => throw (IO.userError s!"{tag}: the controlled peer reported: {failure.message}")
  | none => Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)

/-- Run a scenario body against one bound fault peer, then report its relations
or its setup failure. The peer is created on the scenario's carrier loop, so its
listener, its serving task and the channel it serves share one driver. -/
private def withTlsFailurePeer (tag : String) (start : IO ChannelPeers.TlsFailurePeer)
    (body : ChannelPeers.TlsFailurePeer → Runtime.Hooks → Runtime.Clock →
      Runtime.BlockingPool → Task.EAsync IO.Error C5Outcome) : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime tag]
    (runOnOwnerLoop executor start fun peer => do
      let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
      body peer hooks clock pool)
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime tag]
  match outcome with
  | .error error =>
    IO.eprintln s!"{tag}|setup|the scenario computation failed: {error}"
    (← IO.getStdout).flush
    return 2
  | .ok observation => reportC5 tag observation

/-- The `TLS4`/`TLS5` shape: a trusted control handshake and a certificate the
caller must refuse. The fault's typed result is `Error.tls (.connect _)`; no
message text is asserted. -/
private def tlsRefusalOutcome (tag : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsFailurePeer) (trust : System.FilePath) :
    Task.EAsync IO.Error C5Outcome := do
  let control ← tlsControlChannel tag peer trust
  let fault ← connectTls "127.0.0.1" peer.port trust
  match fault with
  | .ok channel => closeQuietly (s!"{tag} fault") channel
  | .error _ => pure ()
  let trace ← awaitTlsFailurePeer tag clock peer
  closeQuietly (s!"{tag} control") control
  let controlInfoOk := trace.controlInfo.isSome
  let controlHandshakeOk := trace.controlHandshake.isSome
  let controlIdOk :=
    match trace.controlInfo, trace.controlHandshake with
    | some info, some handshake => info.id == handshake.id
    | _, _ => false
  let faultBound :=
    match trace.controlInfo, trace.faultInfo with
    | some info, some faultInfo => faultInfo.id != info.id
    | _, _ => false
  let faultRelation : C2Relation :=
    match fault with
    | .error (.tls (.connect _)) =>
      { name := "fault-connect", holds := true,
        detail := "the fault endpoint reported Error.tls (.connect _) for its refused \
certificate; the message text is not asserted" }
    | other =>
      { name := "fault-connect", holds := false,
        detail := s!"the fault endpoint reported {renderChannelResult other}, not \
Error.tls (.connect _)" }
  let setup : Option String :=
    if !(controlInfoOk && controlHandshakeOk && controlIdOk) then
      some "the control's greeting and handshake were not recorded on one connection"
    else if !faultBound then
      some "the peer did not record a distinct fault connection's INFO send"
    else
      match fault with
      | .error (.tls _) => none
      | .ok _ => none
      | .error _ => some "the fault endpoint did not reach the TLS stage"
  return {
    relations := [
      { name := "control-connect", holds := true,
        detail := "the public Channel.connect returned a trusted control channel" },
      { name := "control-info", holds := controlInfoOk,
        detail := s!"the peer sent its plaintext INFO line on {renderEvent trace.controlInfo}" },
      { name := "control-handshake", holds := controlHandshakeOk,
        detail := s!"the control child completed TLS_AES_256_GCM_SHA384 on \
{renderEvent trace.controlHandshake}" },
      { name := "control-connection-id", holds := controlIdOk,
        detail := s!"INFO {renderEvent trace.controlInfo}; handshake \
{renderEvent trace.controlHandshake}" },
      { name := "fault-connection", holds := faultBound,
        detail := s!"the fault connection's INFO was recorded on {renderEvent trace.faultInfo}" },
      faultRelation ],
    setup := setup }

/-- The `TLS6` shape: the fault sends `INFO` and leaves the `ClientHello`
unanswered, so the caller's handshake deadline reports `Error.tls .timeout`.
The 20,000 ms bound around the fault call, the peer's settle, and cleanup is
setup-only; its expiry is never a relation. -/
private def tlsStalledOutcome (tag : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsFailurePeer) (trust : System.FilePath) :
    Task.EAsync IO.Error C5Outcome := do
  let control ← tlsControlChannel tag peer trust
  let phase : Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) := do
    let fault ← connectTls "127.0.0.1" peer.port trust
    match fault with
    | .ok channel => closeQuietly (s!"{tag} fault") channel
    | .error _ => pure ()
    let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
    awaitC2Peer tag clock cell
    return fault
  let bounded ← Task.EAsync.ofAsync
    (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 20000) phase)
  let fault ←
    match bounded with
    | none =>
      throw (IO.userError "the fault connection did not settle within its setup bound")
    | some (.error error) => throw error
    | some (.ok fault) => pure fault
  let trace ←
    match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
    | some failure =>
      throw (IO.userError s!"{tag}: the controlled peer reported: {failure.message}")
    | none => Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  closeQuietly (s!"{tag} control") control
  let controlInfoOk := trace.controlInfo.isSome
  let controlHandshakeOk := trace.controlHandshake.isSome
  let controlIdOk :=
    match trace.controlInfo, trace.controlHandshake with
    | some info, some handshake => info.id == handshake.id
    | _, _ => false
  let faultInfoOk := trace.faultInfo.isSome
  let faultUnanswered :=
    match trace.faultInfo, trace.faultAbsent with
    | some info, some absent =>
      info.id == absent.id && trace.faultHandshake.isNone && !trace.faultChildStarted
    | _, _ => false
  let faultClientHelloOk :=
    match trace.faultInfo, trace.faultAbsent with
    | some info, some absent => info.id == absent.id && trace.faultHelloBytes > 0
    | _, _ => false
  let faultRelation : C2Relation :=
    match fault with
    | .error (.tls .timeout) =>
      { name := "fault-connect", holds := true,
        detail := "the unanswered handshake reported Error.tls .timeout" }
    | other =>
      { name := "fault-connect", holds := false,
        detail := s!"the unanswered handshake reported {renderChannelResult other}, not \
Error.tls .timeout" }
  let setup : Option String :=
    if !(controlInfoOk && controlHandshakeOk && controlIdOk) then
      some "the control's greeting and handshake were not recorded on one connection"
    else if !(faultInfoOk && trace.faultAbsent.isSome) then
      some "the peer did not record the fault connection's INFO and unanswered end"
    else if trace.faultHelloBytes == 0 then
      some "the fault socket received no ClientHello bytes before the handshake deadline"
    else
      match fault with
      | .error (.tls _) => none
      | .ok _ => none
      | .error _ => some "the fault endpoint did not reach the TLS stage"
  return {
    relations := [
      { name := "control-connect", holds := true,
        detail := "the public Channel.connect returned a trusted control channel" },
      { name := "control-info", holds := controlInfoOk,
        detail := s!"the peer sent its plaintext INFO line on {renderEvent trace.controlInfo}" },
      { name := "control-handshake", holds := controlHandshakeOk,
        detail := s!"the control child completed TLS_AES_256_GCM_SHA384 on \
{renderEvent trace.controlHandshake}" },
      { name := "control-connection-id", holds := controlIdOk,
        detail := s!"INFO {renderEvent trace.controlInfo}; handshake \
{renderEvent trace.controlHandshake}" },
      { name := "fault-info", holds := faultInfoOk,
        detail := s!"the fault connection sent its complete INFO line on \
{renderEvent trace.faultInfo} and then sent {trace.faultHelloBytes} more bytes" },
      { name := "fault-clienthello", holds := faultClientHelloOk,
        detail := s!"the fault socket received {trace.faultHelloBytes} ClientHello bytes before \
the deadline on {renderEvent trace.faultInfo}; the fault connection ended on \
{renderEvent trace.faultAbsent}" },
      { name := "fault-unanswered", holds := faultUnanswered,
        detail := s!"INFO {renderEvent trace.faultInfo}; no handshake event; ended without a \
child on {renderEvent trace.faultAbsent}" },
      faultRelation ],
    setup := setup }

/-- The `TLS7` shape: the fault sends `INFO` plus a plaintext tail in one buffer
and starts no TLS child, so the preface reader refuses before TLS with
`Error.tls (.connect _)`. The sender's recorded buffers are compared with the
tail the run passed, never with a retyped concatenation. -/
private def tlsPlaintextTailOutcome (tag : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsFailurePeer) (trust : System.FilePath)
    (tailBytes : ByteArray) : Task.EAsync IO.Error C5Outcome := do
  let control ← tlsControlChannel tag peer trust
  let fault ← connectTls "127.0.0.1" peer.port trust
  match fault with
  | .ok channel => closeQuietly (s!"{tag} fault") channel
  | .error _ => pure ()
  let trace ← awaitTlsFailurePeer tag clock peer
  closeQuietly (s!"{tag} control") control
  let controlInfoOk := trace.controlInfo.isSome
  let controlHandshakeOk := trace.controlHandshake.isSome
  let controlIdOk :=
    match trace.controlInfo, trace.controlHandshake with
    | some info, some handshake => info.id == handshake.id
    | _, _ => false
  let faultSentOk := trace.faultInfo.isSome
    && trace.faultTailBytes.size > 0
    && trace.faultTailBytes == tailBytes
    && trace.faultSentBytes == trace.faultInfoBytes.append trace.faultTailBytes
  let faultNoChild :=
    match trace.faultInfo, trace.faultAbsent with
    | some info, some absent =>
      info.id == absent.id && !trace.faultChildStarted && trace.faultHandshake.isNone
    | _, _ => false
  let faultRelation : C2Relation :=
    match fault with
    | .error (.tls (.connect _)) =>
      { name := "fault-connect", holds := true,
        detail := "the plaintext tail reported Error.tls (.connect _); the message text is \
not asserted" }
    | other =>
      { name := "fault-connect", holds := false,
        detail := s!"the plaintext tail reported {renderChannelResult other}, not \
Error.tls (.connect _)" }
  let setup : Option String :=
    if !(controlInfoOk && controlHandshakeOk && controlIdOk) then
      some "the control's greeting and handshake were not recorded on one connection"
    else if !(trace.faultInfo.isSome && trace.faultAbsent.isSome) then
      some "the peer did not record the fault connection's send and no-child outcome"
    else
      match fault with
      | .error (.tls _) => none
      | .ok _ => none
      | .error _ => some "the fault endpoint did not reach the TLS stage"
  return {
    relations := [
      { name := "control-connect", holds := true,
        detail := "the public Channel.connect returned a trusted control channel" },
      { name := "control-info", holds := controlInfoOk,
        detail := s!"the peer sent its plaintext INFO line on {renderEvent trace.controlInfo}" },
      { name := "control-handshake", holds := controlHandshakeOk,
        detail := s!"the control child completed TLS_AES_256_GCM_SHA384 on \
{renderEvent trace.controlHandshake}" },
      { name := "control-connection-id", holds := controlIdOk,
        detail := s!"INFO {renderEvent trace.controlInfo}; handshake \
{renderEvent trace.controlHandshake}" },
      { name := "fault-send", holds := faultSentOk,
        detail := s!"the fault connection sent {renderBytes trace.faultSentBytes} on \
{renderEvent trace.faultInfo}, made of {renderBytes trace.faultInfoBytes} plus \
{renderBytes trace.faultTailBytes}" },
      { name := "fault-no-child", holds := faultNoChild,
        detail := s!"no TLS child started; no handshake event; ended on \
{renderEvent trace.faultAbsent}" },
      faultRelation ],
    setup := setup }

/-- Drain the control child's HTTP response through public `read?` until the
stream ends. The response body is not compared; the `Then` asserts only that the
response was nonempty (`controlChunks > 0`) and that the terminal public read
reports `none`. -/
private partial def drainControlResponse (channel : Nats.Transport.LeanIn.Channel)
    (fuel : Nat) (chunks : Nat) : Task.EAsync IO.Error (Except String Nat) := do
  if fuel == 0 then
    return .error "the control's response did not end within the read budget"
  else
    match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
    | .error error => return .error (renderOperationError error)
    | .ok none => return .ok chunks
    | .ok (some _) => drainControlResponse channel (fuel - 1) (chunks + 1)

/-- Close the `TLS8` fault channel after the scenario's expected truncated read.
The fault socket was cut without a `close_notify`, so its TLS session cannot
finish its own shutdown; a close failure is therefore cleanup once the captured
fault read has already reported exactly the typed truncation, whatever the
close's message. Every other close failure, and this close when the captured
read is anything else, remains a setup failure carrying the channel's tag. -/
private def closeTlsTruncationFault (tag : String) (faultTruncationObserved : Bool)
    (channel : Nats.Transport.LeanIn.Channel) : Task.EAsync IO.Error Unit := do
  match ← captureOperation (Nats.Transport.LeanIn.Channel.close channel) with
  | .error error =>
    if faultTruncationObserved then
      pure ()
    else
      throw (IO.userError s!"{tag}: the channel close failed ({renderOperationError error})")
  | .ok () => pure ()

/-- The `TLS8` shape: both handshakes complete, the control's child leaves with
`close_notify`, and the fault's TCP socket is closed without it. The control's
public `read?` reports `none`; the fault's reports
`OperationError.transport (.io _)`. The read phase's 20,000 ms bound is
setup-only. -/
private def tlsTruncationOutcome (tag : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsFailurePeer) (trust : System.FilePath) :
    Task.EAsync IO.Error C5Outcome := do
  let control ← tlsControlChannel tag peer trust
  let fault ←
    match ← connectTls "127.0.0.1" peer.port trust with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"{tag}: the fault Channel.connect did not establish a trusted \
channel ({renderChannelError error})")
  let phase : Task.EAsync IO.Error (ChannelPeers.TlsFailureTrace × Nat ×
      Except Nats.Transport.LeanIn.OperationError (Option ByteArray) ×
      Except Nats.Transport.LeanIn.OperationError (Option ByteArray)) := do
    let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
    awaitC2Peer tag clock cell
    let trace ←
      match ← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure) with
      | some failure =>
        throw (IO.userError s!"{tag}: the controlled peer reported: {failure.message}")
      | none => Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface control trace.controlInfoBytes
    drainPreface fault trace.faultInfoBytes
    -- The control child is the HTTP responder: its clean shutdown follows this
    -- request, and a failed write is setup rather than an observation.
    match ← captureOperation (Nats.Transport.LeanIn.Channel.write control
        "GET / HTTP/1.0\r\n\r\n".toUTF8) with
    | .error error =>
      throw (IO.userError s!"{tag}: the control GET write did not complete ({renderOperationError error})")
    | .ok () => pure ()
    let controlChunks ←
      match ← drainControlResponse control 8192 0 with
      | .error message => throw (IO.userError s!"{tag}: the control's response did not drain ({message})")
      | .ok chunks => pure chunks
    -- The tested When reads the control once more, after the Given response
    -- drain; only an actual terminal `none` holds.
    let controlRead ← captureOperation (Nats.Transport.LeanIn.Channel.read? control)
    let faultRead ← captureOperation (Nats.Transport.LeanIn.Channel.read? fault)
    return (trace, controlChunks, controlRead, faultRead)
  let bounded ← Task.EAsync.ofAsync
    (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 20000) phase)
  -- The truncation leaves the fault's TLS session unable to finish its own
  -- shutdown, so its close is suppressed only when the captured fault read
  -- already reported the typed truncation; the control's close and every other
  -- close failure stay strict.
  let faultTruncationObserved :=
    match bounded with
    | some (.ok (_, _, _, .error (.transport (.io _)))) => true
    | _ => false
  closeQuietly (s!"{tag} control") control
  closeTlsTruncationFault (s!"{tag} fault") faultTruncationObserved fault
  let (trace, controlChunks, controlRead, faultRead) ←
    match bounded with
    | none =>
      throw (IO.userError "the read phase did not settle within its setup bound")
    | some (.error error) => throw error
    | some (.ok result) => pure result
  let controlInfoOk := trace.controlInfo.isSome
  let controlHandshakeOk := trace.controlHandshake.isSome
  let controlIdOk :=
    match trace.controlInfo, trace.controlHandshake with
    | some info, some handshake => info.id == handshake.id
    | _, _ => false
  let faultInfoOk := trace.faultInfo.isSome
  let faultHandshakeOk := trace.faultHandshake.isSome
  let faultIdOk :=
    match trace.faultInfo, trace.faultHandshake with
    | some info, some handshake => info.id == handshake.id
    | _, _ => false
  let distinctOk :=
    match trace.controlInfo, trace.faultInfo with
    | some controlInfo, some faultInfo => controlInfo.id != faultInfo.id
    | _, _ => false
  let controlReadOk :=
    match controlRead with
    | .ok none => true
    | _ => false
  let controlReadDetail :=
    match controlRead with
    | .ok none => "none"
    | .ok (some bytes) => s!"{bytes.size} bytes instead of none"
    | .error error => renderOperationError error
  let faultReadOk :=
    match faultRead with
    | .error (.transport (.io _)) => true
    | _ => false
  let setup : Option String :=
    if !(controlInfoOk && controlHandshakeOk && controlIdOk) then
      some "the control's greeting and handshake were not recorded on one connection"
    else if !(faultInfoOk && faultHandshakeOk && faultIdOk && distinctOk) then
      some "the fault's greeting and handshake were not recorded on its own connection"
    else none
  return {
    relations := [
      { name := "control-connect", holds := true,
        detail := "the public Channel.connect returned a trusted control channel" },
      { name := "fault-connect", holds := true,
        detail := "the public Channel.connect returned a trusted fault channel" },
      { name := "control-info", holds := controlInfoOk,
        detail := s!"the peer sent its plaintext INFO line on {renderEvent trace.controlInfo}" },
      { name := "control-handshake", holds := controlHandshakeOk,
        detail := s!"the control child completed TLS_AES_256_GCM_SHA384 on \
{renderEvent trace.controlHandshake}" },
      { name := "control-connection-id", holds := controlIdOk,
        detail := s!"INFO {renderEvent trace.controlInfo}; handshake \
{renderEvent trace.controlHandshake}" },
      { name := "fault-info", holds := faultInfoOk,
        detail := s!"the peer sent its plaintext INFO line on {renderEvent trace.faultInfo}" },
      { name := "fault-handshake", holds := faultHandshakeOk,
        detail := s!"the fault child completed TLS_AES_256_GCM_SHA384 on \
{renderEvent trace.faultHandshake}" },
      { name := "fault-connection-id", holds := faultIdOk && distinctOk,
        detail := s!"fault INFO {renderEvent trace.faultInfo}; fault handshake \
{renderEvent trace.faultHandshake}; control {renderEvent trace.controlInfo}" },
      { name := "control-response", holds := controlChunks > 0,
        detail := s!"the control's HTTP response carried {controlChunks} chunks before the \
terminal read" },
      { name := "control-read", holds := controlReadOk,
        detail := s!"the control's terminal public read? after draining {controlChunks} response chunks reported {controlReadDetail}" },
      { name := "fault-read", holds := faultReadOk,
        detail := s!"the fault's public read? reported {renderOperationResult faultRead}" } ],
    setup := setup }

/-- Run one `openssl` command in the certificate directory, returning its stderr
on failure. -/
private def runOpenSsl (dir : System.FilePath) (args : Array String) : IO (Option String) := do
  let outcome ← IO.Process.output {
    cmd := "openssl", args, stdin := .null, cwd := some dir }
  if outcome.exitCode == 0 then return none
  else return some outcome.stderr.trimAscii.toString

/-- Issue one CA-signed server leaf with the given subject alternative names. -/
private def tls5Leaf (dir : System.FilePath) (caCert caKey : System.FilePath)
    (stem : String) (san : String) : IO (Option (System.FilePath × System.FilePath)) := do
  let cert := dir / s!"tls5-{stem}-cert.pem"
  let key := dir / s!"tls5-{stem}-key.pem"
  let csr := dir / s!"tls5-{stem}.csr"
  let ext := dir / s!"tls5-{stem}.ext"
  IO.FS.writeFile ext s!"subjectAltName={san}\n\
basicConstraints=critical,CA:FALSE\n\
keyUsage=critical,digitalSignature,keyEncipherment\n\
extendedKeyUsage=serverAuth\n"
  match ← runOpenSsl dir #["req", "-newkey", "rsa:2048", "-nodes", "-sha256",
      "-keyout", key.toString, "-out", csr.toString, "-subj", "/CN=localhost"] with
  | some message =>
    IO.eprintln s!"TLS5|setup|openssl could not create the {stem} key and request: {message}"
    return none
  | none =>
    match ← runOpenSsl dir #["x509", "-req", "-in", csr.toString,
        "-CA", caCert.toString, "-CAkey", caKey.toString,
        "-set_serial", if stem == "control" then "1001" else "1002",
        "-sha256", "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
        "-extfile", ext.toString, "-out", cert.toString] with
    | some message =>
      IO.eprintln s!"TLS5|setup|openssl could not sign the {stem} certificate: {message}"
      return none
    | none =>
      match ← runOpenSsl dir #["verify", "-CAfile", caCert.toString, cert.toString] with
      | some message =>
        IO.eprintln s!"TLS5|setup|the {stem} certificate did not verify against the test CA: \
{message}"
        return none
      | none => return some (cert, key)

/-- Create the TLS5 trust material: one fixed-validity CA and two leaves signed by
it, the control one carrying both `DNS:localhost` and `IP:127.0.0.1`, the fault
one carrying `DNS:localhost` alone. The fault endpoint connects to `127.0.0.1`,
so the identity the caller verifies is not among the fault certificate's names. -/
private def generateTls5Material (dir : System.FilePath) :
    IO (Option (System.FilePath × System.FilePath × System.FilePath ×
                System.FilePath × System.FilePath)) := do
  let caCert := dir / "tls5-ca-cert.pem"
  let caKey := dir / "tls5-ca-key.pem"
  match ← runOpenSsl dir #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
      "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
      "-keyout", caKey.toString, "-out", caCert.toString,
      "-subj", "/CN=transport-leanin-tls5-ca",
      "-addext", "basicConstraints=critical,CA:TRUE",
      "-addext", "keyUsage=critical,keyCertSign,cRLSign"] with
  | some message =>
    IO.eprintln s!"TLS5|setup|openssl could not create the test CA: {message}"
    return none
  | none =>
    match ← tls5Leaf dir caCert caKey "control" "DNS:localhost,IP:127.0.0.1" with
    | none => return none
    | some (controlCert, controlKey) =>
      match ← tls5Leaf dir caCert caKey "fault" "DNS:localhost" with
      | none => return none
      | some (faultCert, faultKey) =>
        return some (caCert, controlCert, controlKey, faultCert, faultKey)

/-- `TLS4`: a trusted control certificate and an unrecognised second certificate
with the same identity. -/
private def runTls4With (cleanup : IO Unit) (controlCert controlKey
    faultCert faultKey : System.FilePath) : IO UInt32 := do
  let code ← withTlsFailurePeer "TLS4"
    (ChannelPeers.TlsFailurePeer.start controlCert controlKey faultCert faultKey
      .refusedHandshake ByteArray.empty)
    fun peer _hooks clock _pool => tlsRefusalOutcome "TLS4" clock peer controlCert
  cleanup
  pure code

/-- `TLS4`: one trusted control certificate and one untrusted same-identity
certificate. -/
private def runTls4 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS4" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS4" dir
  match ← generateC2Certificate "TLS4" dir "control" with
  | none => cleanup; return 2
  | some (controlCert, controlKey) =>
    match ← generateC2Certificate "TLS4" dir "fault" with
    | none => cleanup; return 2
    | some (faultCert, faultKey) =>
      runTls4With cleanup controlCert controlKey faultCert faultKey

/-- `TLS5`: a trusted CA, a control leaf carrying both loopback names, and a
fault leaf carrying only `DNS:localhost` reached at `127.0.0.1`. -/
private def runTls5With (cleanup : IO Unit) (caCert controlCert controlKey
    faultCert faultKey : System.FilePath) : IO UInt32 := do
  let code ← withTlsFailurePeer "TLS5"
    (ChannelPeers.TlsFailurePeer.start controlCert controlKey faultCert faultKey
      .refusedHandshake ByteArray.empty)
    fun peer _hooks clock _pool => tlsRefusalOutcome "TLS5" clock peer caCert
  cleanup
  pure code

/-- `TLS5`: the CA-signed name-mismatch scenario. -/
private def runTls5 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS5" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS5" dir
  match ← generateTls5Material dir with
  | none => cleanup; return 2
  | some (caCert, controlCert, controlKey, faultCert, faultKey) =>
    runTls5With cleanup caCert controlCert controlKey faultCert faultKey

/-- `TLS6`: the stalled fault sends `INFO` and answers no handshake. -/
private def runTls6With (cleanup : IO Unit) (cert key : System.FilePath) : IO UInt32 := do
  let code ← withTlsFailurePeer "TLS6"
    (ChannelPeers.TlsFailurePeer.start cert key cert key .stalledHandshake ByteArray.empty)
    fun peer _hooks clock _pool => tlsStalledOutcome "TLS6" clock peer cert
  cleanup
  pure code

/-- `TLS6`: the handshake-timeout scenario over one trusted certificate. -/
private def runTls6 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS6" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS6" dir
  match ← generateC2Certificate "TLS6" dir "trusted" with
  | none => cleanup; return 2
  | some (cert, key) => runTls6With cleanup cert key

/-- `TLS7`: the plaintext-tail fault sends `INFO` and a tail in one buffer. -/
private def runTls7With (cleanup : IO Unit) (cert key : System.FilePath) : IO UInt32 := do
  let tail := "TAIL/not-tls".toUTF8
  let code ← withTlsFailurePeer "TLS7"
    (ChannelPeers.TlsFailurePeer.start cert key cert key .plaintextTail tail)
    fun peer _hooks clock _pool => tlsPlaintextTailOutcome "TLS7" clock peer cert tail
  cleanup
  pure code

/-- `TLS7`: the plaintext-tail scenario over one trusted certificate. -/
private def runTls7 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS7" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS7" dir
  match ← generateC2Certificate "TLS7" dir "trusted" with
  | none => cleanup; return 2
  | some (cert, key) => runTls7With cleanup cert key

/-- `TLS8`: the control receives `close_notify`, the fault's socket is truncated. -/
private def runTls8With (cleanup : IO Unit) (cert key : System.FilePath) : IO UInt32 := do
  let code ← withTlsFailurePeer "TLS8"
    (ChannelPeers.TlsFailurePeer.start cert key cert key .truncated ByteArray.empty)
    fun peer _hooks clock _pool => tlsTruncationOutcome "TLS8" clock peer cert
  cleanup
  pure code

/-- `TLS8`: the truncation scenario over one trusted certificate. -/
private def runTls8 : IO UInt32 := do
  unless ← checkC2OpenSsl "TLS8" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "TLS8" dir
  match ← generateC2Certificate "TLS8" dir "trusted" with
  | none => cleanup; return 2
  | some (cert, key) => runTls8With cleanup cert key

/-! ## `CAN5` — two sequential public closes on one channel per carrier -/

/-- Connect one carrier's controlled endpoint through the public channel,
reporting an establishment failure as setup. -/
private def can5Connect (tag : String) (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Channel := do
  match ← captureChannel (Nats.Transport.LeanIn.Channel.connect endpoint) with
  | .ok channel => pure channel
  | .error error =>
    throw (IO.userError
      s!"CAN5 {tag}: the public Channel.connect did not establish a channel \
({renderChannelError error})")

/-- Invoke public `Channel.close` twice on one channel. The first result is
checked here: a first-close failure is setup, so the relation's second operand
is only observed after the first close succeeded. -/
private def can5ClosePair (tag : String) (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.OperationError Unit
        × Except Nats.Transport.LeanIn.OperationError Unit) := do
  let first ← captureOperation (Nats.Transport.LeanIn.Channel.close channel)
  match first with
  | .error error =>
    throw (IO.userError
      s!"{tag}: the first public Channel.close failed ({renderOperationError error})")
  | .ok () =>
    let second ← captureOperation (Nats.Transport.LeanIn.Channel.close channel)
    pure (first, second)

/-- Await the peer's final trace and report its setup failure, if any. -/
private def can5AwaitPeer (tag : String) (clock : Runtime.Clock) (cell : Task.Task Unit)
    (failure : IO (Option ChannelPeers.Failure)) : Task.EAsync IO.Error Unit := do
  awaitC2Peer tag clock cell
  match ← Task.EAsync.ofAsync (Task.Async.ofIO failure) with
  | some reported =>
    throw (IO.userError s!"{tag}: the controlled peer reported: {reported.message}")
  | none => pure ()

/-- One route's relation: both close results must be `.ok ()` and the peer's
structured observation must hold. -/
private def can5Relation (route : String)
    (first second : Except Nats.Transport.LeanIn.OperationError Unit)
    (body : Bool) (bodyDetail : String) : C2Relation :=
  let firstOk := match first with | .ok () => true | .error _ => false
  let secondOk := match second with | .ok () => true | .error _ => false
  { name := route
    holds := firstOk && secondOk && body
    detail := s!"first close {renderOperationResult first}; second close \
{renderOperationResult second}; {bodyDetail}" }

/-- Stop one route phase after its peer settled and its trace was read. -/
private def can5FinishPhase {α : Type} (tag : String) (peerShutdown : IO Unit)
    (poolShutdown : IO Unit) (outcome : Except IO.Error α) : IO α := do
  cleanUpSteps [peerShutdown, poolShutdown, stopRuntime tag]
  match outcome with
  | .error error => throw (IO.userError s!"{tag}: {error}")
  | .ok value => pure value

/-- `CAN5` plain TCP: one accepted connection and the caller's orderly end. -/
private def can5TcpPhase : IO C2Relation := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.TcpClosePeer) : Task.EAsync IO.Error C2Relation := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let channel ← can5Connect "tcp" (.tcp "127.0.0.1" peer.port 3)
    let (first, second) ← can5ClosePair "CAN5 tcp" channel
    can5AwaitPeer "CAN5 tcp" clock
      (← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)) peer.failure
    let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    unless trace.accepted.isSome do
      throw (IO.userError "CAN5 tcp: the peer recorded no accepted connection")
    let body :=
      match trace.accepted, trace.orderlyEnd with
      | some accepted, some ended => ended.id == accepted.id
      | _, _ => false
    let detail :=
      s!"the peer recorded the caller's orderly end on {renderEvent trace.orderlyEnd} \
(accepted {renderEvent trace.accepted})"
    pure (can5Relation "tcp" first second body detail)
  let (peer, outcome) ← runOnOwnerLoop executor ChannelPeers.TcpClosePeer.start body
  can5FinishPhase "CAN5 tcp" peer.shutdown (pure ()) outcome

/-- `CAN5` direct TLS: one accepted connection and the close-notify exchange. -/
private def can5TlsPhase (cert key : System.FilePath) : IO C2Relation := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
  let body (peer : ChannelPeers.TlsClosePeer) : Task.EAsync IO.Error C2Relation := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
    let channel ← can5Connect "tls" (.tls "127.0.0.1" peer.port config 3)
    let (first, second) ← can5ClosePair "CAN5 tls" channel
    can5AwaitPeer "CAN5 tls" clock
      (← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)) peer.failure
    let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    unless trace.accepted.isSome && trace.handshake.isSome do
      throw (IO.userError
        "CAN5 tls: the peer recorded no accepted connection with a completed handshake")
    let body :=
      match trace.accepted, trace.receivedCloseNotify, trace.sentCloseNotify,
          trace.terminalEof with
      | some accepted, some received, some sent, some ended =>
        received.id == accepted.id && sent.id == accepted.id && ended.id == accepted.id
          && received.order < sent.order
          && trace.receivedCloseNotifyCount == 1
          && trace.sentCloseNotifyCount == 1
          && trace.anomalies.isEmpty
      | _, _, _, _ => false
    let detail :=
      s!"the peer recorded {trace.receivedCloseNotifyCount} close_notify received \
({renderEvent trace.receivedCloseNotify}) and {trace.sentCloseNotifyCount} sent \
({renderEvent trace.sentCloseNotify}) in that order, {trace.anomalies.size} other alerts, \
and the bounded terminal EOF {renderEvent trace.terminalEof} (accepted \
{renderEvent trace.accepted})"
    pure (can5Relation "tls" first second body detail)
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "CAN5 tls"]
    (runOnOwnerLoop executor (ChannelPeers.TlsClosePeer.start cert key) body)
  can5FinishPhase "CAN5 tls" peer.shutdown
    (Runtime.BlockingPool.shutdown pool) outcome

/-- `CAN5` plain WebSocket: one Upgrade and one close-frame exchange. -/
private def can5WsPhase : IO C2Relation := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let body (peer : ChannelPeers.WsClosePeer) : Task.EAsync IO.Error C2Relation := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let channel ← can5Connect "ws" (.ws "127.0.0.1" peer.port "/")
    let (first, second) ← can5ClosePair "CAN5 ws" channel
    can5AwaitPeer "CAN5 ws" clock
      (← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)) peer.failure
    let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    unless trace.accepted.isSome && trace.upgrade.isSome && trace.upgradeResponse.isSome do
      throw (IO.userError
        "CAN5 ws: the peer recorded no completed Upgrade on its accepted connection")
    let body :=
      match trace.accepted, trace.closeRequest, trace.closeReply, trace.extraCloseRequest with
      | some accepted, some request, some reply, none =>
        request.id == accepted.id && reply.id == accepted.id && request.order < reply.order
      | _, _, _, _ => false
    let detail :=
      s!"the peer parsed the close frame on {renderEvent trace.closeRequest} and replied on \
{renderEvent trace.closeReply} (accepted {renderEvent trace.accepted}; extra request \
{renderEvent trace.extraCloseRequest})"
    pure (can5Relation "ws" first second body detail)
  let (peer, outcome) ← runOnOwnerLoop executor
    (ChannelPeers.WsClosePeer.start Http.WebSocket.Handshake.acceptKey) body
  can5FinishPhase "CAN5 ws" peer.shutdown (pure ()) outcome

/-- `CAN5` secure WebSocket: verified TLS, one Upgrade and one close-frame
exchange. -/
private def can5WssPhase (cert key : System.FilePath) : IO C2Relation := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
  let body (peer : ChannelPeers.WssClosePeer) : Task.EAsync IO.Error C2Relation := do
    let _ ← Task.MonadAsync.spawn (peer.serve hooks pool clock)
    let channel ← can5Connect "wss" (.wss "127.0.0.1" peer.port config "/")
    let (first, second) ← can5ClosePair "CAN5 wss" channel
    can5AwaitPeer "CAN5 wss" clock
      (← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)) peer.failure
    let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    unless trace.accepted.isSome && trace.handshake.isSome
        && trace.upgrade.isSome && trace.upgradeResponse.isSome do
      throw (IO.userError
        "CAN5 wss: the peer recorded no completed handshake and Upgrade on its accepted \
connection")
    let body :=
      match trace.accepted, trace.closeRequest, trace.closeReply,
          trace.receivedCloseNotify, trace.sentCloseNotify, trace.terminalEof with
      | some accepted, some request, some reply, some received, some sent, some ended =>
        request.id == accepted.id && reply.id == accepted.id && request.order < reply.order
          && received.id == accepted.id && sent.id == accepted.id && received.order < sent.order
          && ended.id == accepted.id
          && trace.receivedCloseNotifyCount == 1
          && trace.sentCloseNotifyCount == 1
          && trace.anomalies.isEmpty
          && trace.closeNotifyFollowsApplication
          && trace.callerApplicationBytes == trace.upgradeBytes + trace.closeRequestBytes
      | _, _, _, _, _, _ => false
    let detail :=
      s!"the peer parsed the close frame on {renderEvent trace.closeRequest} and replied on \
{renderEvent trace.closeReply}; the child reported {trace.receivedCloseNotifyCount} \
close_notify received and {trace.sentCloseNotifyCount} sent, {trace.anomalies.size} other \
alerts; the caller's {trace.callerApplicationBytes} application bytes account for the \
{trace.upgradeBytes}-byte Upgrade and the {trace.closeRequestBytes}-byte close frame; bounded \
terminal EOF {renderEvent trace.terminalEof} (accepted {renderEvent trace.accepted})"
    pure (can5Relation "wss" first second body detail)
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime "CAN5 wss"]
    (runOnOwnerLoop executor
      (ChannelPeers.WssClosePeer.start cert key Http.WebSocket.Handshake.acceptKey) body)
  can5FinishPhase "CAN5 wss" peer.shutdown
    (Runtime.BlockingPool.shutdown pool) outcome

/-- `CAN5`: one route phase per carrier. The runtime shim serves one loopback
listener at a time, so each carrier binds its own listener, opens one public
channel to it, invokes public `Channel.close` twice on that channel, and reads
that peer's structured close trace before the next route binds. The four route
relations are printed together. -/
private def runCan5 : IO UInt32 := do
  unless ← checkC2OpenSsl "CAN5" do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir "CAN5" dir
  match ← generateC2Certificate "CAN5" dir "trusted" with
  | none =>
    cleanup
    return 2
  | some (cert, key) =>
    try
      let relations ← do
        let tcp ← can5TcpPhase
        let tls ← can5TlsPhase cert key
        let ws ← can5WsPhase
        let wss ← can5WssPhase cert key
        pure [tcp, tls, ws, wss]
      cleanup
      reportC5 "CAN5" { relations, setup := none }
    catch error =>
      IO.eprintln s!"CAN5|setup|{error}"
      (← IO.getStdout).flush
      cleanup
      pure 2

/-! ## `LBC1`, `LBC2`, `LBC4` — cancelable channel reads

Each scenario runs one computation on a carrier loop the driver owns, with a
harness clock. The controlled peer completes its carrier first, while no timer
is armed; the scenario then arms the caller's stop or deadline instant and the
peer's payload release on the harness clock, and only then starts the public
read. The driver advances the clock on an idle round, so the stop or deadline
instant cannot fire until the read has registered its lower readiness wait, and
the payload release is strictly later. Nothing here sleeps, polls or reads a
wall clock.

The relations bind each operand to its source: the result shape to the caller's
own stop or deadline, the return instant to the scheduled cancellation instant,
the following public reads to the peer's recorded payload — in `readSize`-
bounded prefix and exact suffix on the byte carriers, as one whole message on
the WebSocket carriers — and — for the Ping scenarios — the peer's parsed Pong
to the payload it sent. A setup failure is exit `2` and is never a relation. -/

/-- The virtual instant, in harness milliseconds from the read's start, at which
the caller's stop or deadline resolves. -/
private def lbcCancelOffset : Nat := 250

/-- The virtual instant, in harness milliseconds from the read's start, at which
the controlled peer releases its payload. -/
private def lbcReleaseOffset : Nat := 1500

/-- The deterministic binary message the WebSocket peers withhold: 513 bytes,
one more than the endpoints' `readSize` of 512. The `readSize` does not bound
the WebSocket layer's internal reads, so the whole-message read proves the
message is delivered unsplit rather than split at 512. -/
private def lbcLargeMessage : ByteArray := Id.run do
  let mut out := ByteArray.empty
  for i in [0:513] do
    out := out.push (UInt8.ofNat (0x41 + i % 26))
  return out

/-- The `readSize` the TCP/TLS cancellation endpoints give `Channel.connect`.
The public reads after the cancellation result must honour it, so the peer's
payload arrives as a `lbcByteReadSize`-byte prefix and the exact suffix after
it, never as one oversized chunk. -/
private def lbcByteReadSize : UInt64 := 3

/-- The deterministic ASCII payload the TCP/TLS peers withhold: one byte more
than `lbcByteReadSize`, so a public read that ignored the bound would take the
whole payload instead of the bounded prefix, and the byte after the bound is
the exact suffix the next read must return. -/
private def lbcBytePayload : ByteArray := "L1B!".toUTF8

/-- An unresolved handle a public cancelable read can accept as its stop when the
scenario's cancellation input is the deadline instead. -/
private def newCancelTask : IO (Task.Task Unit) := do
  let cell ← Task.Join.new
  let token ← Task.Cancel.new
  return ⟨cell, token⟩

/-- A millisecond offset in the harness clock's nanosecond instants. -/
private def lbcNanos (milliseconds : Nat) : Nat := milliseconds * 1000000

/-- Arm one harness-clock fire at an absolute virtual instant. The harness
clock's instants are nanoseconds, so the millisecond offsets above are scaled
before they are added to a reading. -/
private def lbcArm (harness : Runtime.HarnessClock) (instant : Nat) (fire : IO Unit) : IO Unit :=
  Runtime.HarnessClock.schedule harness instant fire

/-- Report a scenario's relations, or its setup failure. -/
private def reportLbc (tag : String) (outcome : Except IO.Error (List C2Relation)) : IO UInt32 :=
  match outcome with
  | .error error => do
    IO.eprintln s!"{tag}|setup|{error}"
    (← IO.getStdout).flush
    return 2
  | .ok relations => reportC2 tag relations

/-- One cancelable-read scenario at the public channel boundary.

The connection is established first, with no timer armed. The scenario then
arms the stop instant (when the scenario supplies one), the release instant and
— for a deadline scenario — passes the deadline to the public read itself, and
observes the result, its instant, the peer's trace at that instant, the
following public reads and the peer's final trace. When `byteBound` names a
`readSize`, the first following read must return exactly that many bytes and
the second the exact remaining suffix; otherwise one whole WebSocket message
is expected. -/
private def lbcScenario (tag : String) (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (peer : ChannelPeers.CancelPeer)
    (connect : Task.EAsync Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (stopAt : Option Nat) (deadline : Option Std.Time.Millisecond.Offset)
    (expect : Except Nats.Transport.LeanIn.OperationError (Option (Option ByteArray)) → Bool)
    (expectDetail : String) (checkPong : Bool) (byteBound : Option Nat) (large : Bool) :
    Task.EAsync IO.Error (List C2Relation) := do
  let channel ←
    match ← captureChannel connect with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError
        s!"{tag}: the public channel did not establish ({renderChannelError error})")
  if drain then
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface channel before.infoBytes
  let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let stop ← Task.EAsync.ofAsync (Task.Async.ofIO newCancelTask)
  match stopAt with
  | some offset =>
    -- A stop resolution enqueues the read's own continuation when the read is
    -- pending. This second waiter keeps that resolution an observable event for
    -- the virtual driver even when the read has already ended another way, so
    -- the driver reaches the later release instant instead of parking.
    let _ ← Task.MonadAsync.spawn
      (Task.EAsync.ofAsync (Task.Async.await stop))
    Task.EAsync.ofAsync (Task.Async.ofIO (lbcArm harness (start + lbcNanos offset)
      (Task.Join.resolve stop.cell push ())))
  | none => pure ()
  Task.EAsync.ofAsync (Task.Async.ofIO (lbcArm harness (start + lbcNanos lbcReleaseOffset)
    (Task.Join.resolve peer.releaseCell push ())))
  let result ← captureOperation
    (Nats.Transport.LeanIn.Channel.readCancelable? channel stop deadline)
  let atResult ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let traceAtResult ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let shapeHolds := expect result
  let nextRead : Option (Except String (Option ByteArray)) ←
    if shapeHolds then
      match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
      | .ok value => pure (some (.ok value))
      | .error error => pure (some (.error (renderOperationError error)))
    else pure none
  let suffixRead : Option (Except String (Option ByteArray)) ←
    match byteBound, nextRead with
    | some bound, some (.ok (some first)) =>
      if first.size == bound then
        match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
        | .ok value => pure (some (.ok value))
        | .error error => pure (some (.error (renderOperationError error)))
      else pure none
    | _, _ => pure none
  closeQuietly tag channel
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
  Task.EAsync.ofAsync (Task.Async.await cell)
  match (← Task.EAsync.ofAsync (Task.Async.ofIO peer.failure)) with
  | some failure =>
    throw (IO.userError s!"{tag}: the controlled peer reported: {failure.message}")
  | none => pure ()
  let traceAfter ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let cancelRelation : C2Relation :=
    { name := "cancel", holds := shapeHolds,
      detail := s!"the public read returned {renderOperationResult result}; expected \
{expectDetail}" }
  let beforeRelation : C2Relation :=
    { name := "before-release",
      holds := atResult == start + lbcNanos lbcCancelOffset && traceAtResult.payloadSent.isNone,
      detail := s!"the public read returned at virtual {(atResult - start) / 1000000} ms with the peer's \
payload event {traceAtResult.payloadSent.isSome}; the cancellation instant was \
{lbcCancelOffset} ms and the peer's release {lbcReleaseOffset} ms" }
  let payloadRelation : C2Relation :=
    match byteBound with
    | some bound =>
      let recorded := traceAfter.payloadBytes
      match nextRead with
      | some (.ok (some first)) =>
        if first.size != bound then
          { name := "payload", holds := false,
            detail := s!"the next public read returned {first.size} bytes for readSize \
{bound}; the peer recorded {renderBytes recorded} after its release, so the bounded \
prefix and its exact suffix were not delivered" }
        else
          match suffixRead with
          | some (.ok (some second)) =>
            { name := "payload",
              holds := traceAfter.payloadSent.isSome
                && first.size == bound
                && first == recorded.extract 0 bound
                && second.size == recorded.size - bound
                && second == recorded.extract bound recorded.size
                && first.append second == recorded,
              detail := s!"the next public reads returned {renderBytes first} and then \
{renderBytes second} for readSize {bound}; the peer recorded {renderBytes recorded} \
after its release" }
          | some (.ok none) =>
            { name := "payload", holds := false,
              detail := s!"the bounded public read returned {renderBytes first}, then the \
stream ended instead of returning the peer's suffix; the peer recorded \
{renderBytes recorded}" }
          | some (.error message) =>
            { name := "payload", holds := false,
              detail := s!"the second public read failed ({message}) instead of returning the \
peer's suffix; the peer recorded {renderBytes recorded}" }
          | none =>
            { name := "payload", holds := false,
              detail := "the bounded public read was not followed by the suffix read" }
      | some (.ok none) =>
        { name := "payload", holds := false,
          detail := "the next public read ended the stream instead of returning the peer's \
payload prefix" }
      | some (.error message) =>
        { name := "payload", holds := false,
          detail := s!"the next public read failed ({message}) instead of returning the \
peer's payload prefix" }
      | none =>
        { name := "payload", holds := false,
          detail := s!"the first read did not stop or reach the typed deadline, so it consumed \
the peer's payload and left no byte for the next reads (peer payload \
{renderBytes recorded})" }
    | none =>
      match nextRead with
      | some (.ok (some bytes)) =>
        { name := "payload",
          holds := traceAfter.payloadSent.isSome && bytes.size > 0
            && bytes == traceAfter.payloadBytes
            && (if large then bytes.size > 512 && traceAfter.payloadBytes.size > 512 else true),
          detail := s!"the next public read returned {renderBytes bytes}; the peer recorded \
{renderBytes traceAfter.payloadBytes} after its release" ++
            (if large then s!"; the read is one whole message larger than 512 bytes" else "") }
      | some (.ok none) =>
        { name := "payload", holds := false,
          detail := "the next public read ended the stream instead of returning the peer's payload" }
      | some (.error message) =>
        { name := "payload", holds := false,
          detail := s!"the next public read failed ({message}) instead of returning the peer's \
payload" }
      | none =>
        { name := "payload", holds := false,
          detail := s!"the first read did not stop or reach the typed deadline, so it consumed \
the peer's payload and left no byte for the next read (peer payload \
{renderBytes traceAfter.payloadBytes})" }
  let pongRelation : C2Relation :=
    let expectedPing := peer.pingPayload.getD ByteArray.empty
    let ordered :=
      match traceAfter.pongReceived, traceAfter.payloadSent with
      | some pong, some payload => pong.order < payload.order
      | _, _ => false
    let orderDetail :=
      match traceAfter.pongReceived, traceAfter.payloadSent with
      | some pong, some payload =>
        s!"the Pong was learned at order {pong.order} and the payload was sent at order \
{payload.order}"
      | _, _ => "the trace is missing the Pong or the payload release"
    { name := "pong",
      holds := traceAfter.pingSent.isSome && traceAfter.pongReceived.isSome
        && traceAfter.pongBytes == expectedPing && ordered,
      detail := s!"during the exchange, before the peer released its payload, it sent Ping \
{renderBytes traceAfter.pingBytes} and parsed Pong {renderBytes traceAfter.pongBytes}; {orderDetail}" }
  if checkPong then
    return [cancelRelation, beforeRelation, pongRelation, payloadRelation]
  else
    return [cancelRelation, beforeRelation, payloadRelation]

/-- Run one cancelable-read scenario on a fresh executor, harness clock, carrier
loop and blocking pool, creating its peer on that loop and serving it in the
same virtual computation. -/
private def lbcRun (tag : String) (start : IO ChannelPeers.CancelPeer)
    (body : ChannelPeers.CancelPeer → Runtime.HarnessClock → (Task.Item → BaseIO Unit) →
      Task.EAsync IO.Error (List C2Relation)) : IO UInt32 := do
  let harness ← Runtime.HarnessClock.new
  let hooks ← Runtime.Hooks.new
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let (peer, outcome) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool, stopRuntime tag]
    (runVirtualOnOwnerLoop harness executor start fun peer => do
      let _ ← Task.MonadAsync.spawn (peer.serve hooks pool)
      body peer harness (Runtime.sharedPush executor))
  cleanUpSteps [peer.shutdown, Runtime.BlockingPool.shutdown pool, stopRuntime tag]
  reportLbc tag outcome

/-- Run a TLS scenario over one fixed-validity trusted certificate, removing the
temporary directory however the scenario ends. -/
private def withLbcCertificate (tag : String)
    (action : System.FilePath → System.FilePath → IO UInt32) : IO UInt32 := do
  unless ← checkC2OpenSsl tag do return 2
  let dir ← IO.FS.createTempDir
  let cleanup : IO Unit := removeScenarioDir tag dir
  match ← generateC2Certificate tag dir "trusted" with
  | none =>
    cleanup
    return 2
  | some (cert, key) =>
    try
      let code ← action cert key
      cleanup
      pure code
    catch error =>
      IO.eprintln s!"{tag}|setup|{error}"
      (← IO.getStdout).flush
      cleanup
      pure 2

/-- `LBC1TCP`: a stop-cancelled plain TCP read returns `none` and leaves the
peer's payload for the next bounded public reads. -/
private def runLbc1Tcp : IO UInt32 := do
  lbcRun "LBC1TCP"
    (ChannelPeers.CancelPeer.start .tcp none lbcBytePayload none
      Http.WebSocket.Handshake.acceptKey)
    fun peer harness push =>
      lbcScenario "LBC1TCP" harness push peer
        (Nats.Transport.LeanIn.Channel.connect
          (.tcp "127.0.0.1" peer.port lbcByteReadSize))
        false (some lbcCancelOffset) none
        (fun result => match result with
          | .ok none => true
          | _ => false)
        "outer none (the caller's stop)" false (some lbcByteReadSize.toNat) false

/-- `LBC1TLS`: a stop-cancelled direct-TLS read, after the plaintext preface is
drained, leaves the application payload for the next bounded public reads. -/
private def runLbc1Tls : IO UInt32 := do
  withLbcCertificate "LBC1TLS" fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    lbcRun "LBC1TLS"
      (ChannelPeers.CancelPeer.start .tls (some (cert, key)) lbcBytePayload none
        Http.WebSocket.Handshake.acceptKey)
      fun peer harness push =>
        lbcScenario "LBC1TLS" harness push peer
          (Nats.Transport.LeanIn.Channel.connect
            (.tls "127.0.0.1" peer.port config lbcByteReadSize))
          true (some lbcCancelOffset) none
          (fun result => match result with
            | .ok none => true
            | _ => false)
          "outer none (the caller's stop)" false (some lbcByteReadSize.toNat) false

/-- `LBC1WS`: a stop-cancelled plain WebSocket read leaves the whole message for
the next public read. -/
private def runLbc1Ws : IO UInt32 := do
  lbcRun "LBC1WS"
    (ChannelPeers.CancelPeer.start .ws none lbcLargeMessage none
      Http.WebSocket.Handshake.acceptKey)
    fun peer harness push =>
      lbcScenario "LBC1WS" harness push peer
        (Nats.Transport.LeanIn.Channel.connect (.ws "127.0.0.1" peer.port "/" 512))
        false (some lbcCancelOffset) none
        (fun result => match result with
          | .ok none => true
          | _ => false)
        "outer none (the caller's stop)" false none true

/-- `LBC1WSS`: a stop-cancelled verified-WebSocket read leaves the whole message
for the next public read. -/
private def runLbc1Wss : IO UInt32 := do
  withLbcCertificate "LBC1WSS" fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    lbcRun "LBC1WSS"
      (ChannelPeers.CancelPeer.start .wss (some (cert, key)) lbcLargeMessage none
        Http.WebSocket.Handshake.acceptKey)
      fun peer harness push =>
        lbcScenario "LBC1WSS" harness push peer
          (Nats.Transport.LeanIn.Channel.connect (.wss "127.0.0.1" peer.port config "/" 512))
          false (some lbcCancelOffset) none
          (fun result => match result with
            | .ok none => true
            | _ => false)
          "outer none (the caller's stop)" false none true

/-- `LBC2TCP`: a plain-TCP deadline read reports `.transport .deadline` and
leaves the peer's payload for the next bounded public reads. -/
private def runLbc2Tcp : IO UInt32 := do
  lbcRun "LBC2TCP"
    (ChannelPeers.CancelPeer.start .tcp none lbcBytePayload none
      Http.WebSocket.Handshake.acceptKey)
    fun peer harness push =>
      lbcScenario "LBC2TCP" harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.tcp "127.0.0.1" peer.port lbcByteReadSize))
        false none (some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset))
        (fun result => match result with
          | .error (.transport .deadline) => true
          | _ => false)
        "OperationError.transport .deadline" false (some lbcByteReadSize.toNat) false

/-- `LBC2TLS`: a direct-TLS deadline read, after the preface is drained, reports
`.transport .deadline` and leaves the application payload for the next bounded
public reads. -/
private def runLbc2Tls : IO UInt32 := do
  withLbcCertificate "LBC2TLS" fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    lbcRun "LBC2TLS"
      (ChannelPeers.CancelPeer.start .tls (some (cert, key)) lbcBytePayload none
        Http.WebSocket.Handshake.acceptKey)
      fun peer harness push =>
        lbcScenario "LBC2TLS" harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.tls "127.0.0.1" peer.port config lbcByteReadSize))
          true none (some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset))
          (fun result => match result with
            | .error (.transport .deadline) => true
            | _ => false)
          "OperationError.transport .deadline" false (some lbcByteReadSize.toNat) false

/-- `LBC2WS`: a plain-WebSocket deadline read reports
`.websocket (.transport .deadline)` and leaves the whole message for the next
public read. -/
private def runLbc2Ws : IO UInt32 := do
  lbcRun "LBC2WS"
    (ChannelPeers.CancelPeer.start .ws none lbcLargeMessage none
      Http.WebSocket.Handshake.acceptKey)
    fun peer harness push =>
      lbcScenario "LBC2WS" harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.ws "127.0.0.1" peer.port "/" 512))
        false none (some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset))
        (fun result => match result with
          | .error (.websocket (.transport .deadline)) => true
          | _ => false)
        "OperationError.websocket (.transport .deadline)" false none true

/-- `LBC2WSS`: a verified-WebSocket deadline read reports
`.websocket (.transport .deadline)` and leaves the whole message for the next
public read. -/
private def runLbc2Wss : IO UInt32 := do
  withLbcCertificate "LBC2WSS" fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    lbcRun "LBC2WSS"
      (ChannelPeers.CancelPeer.start .wss (some (cert, key)) lbcLargeMessage none
        Http.WebSocket.Handshake.acceptKey)
      fun peer harness push =>
        lbcScenario "LBC2WSS" harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.wss "127.0.0.1" peer.port config "/" 512))
          false none (some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset))
          (fun result => match result with
            | .error (.websocket (.transport .deadline)) => true
            | _ => false)
          "OperationError.websocket (.transport .deadline)" false none true

/-- `LBC4WS`: a caller deadline across a real Ping/Pong reports the typed
WebSocket deadline, the peer parsed the matching Pong, and the next public read
returns the whole message. -/
private def runLbc4Ws : IO UInt32 := do
  lbcRun "LBC4WS"
    (ChannelPeers.CancelPeer.start .ws none lbcLargeMessage
      (some "L1B PING".toUTF8) Http.WebSocket.Handshake.acceptKey)
    fun peer harness push =>
      lbcScenario "LBC4WS" harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.ws "127.0.0.1" peer.port "/" 512))
        false none (some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset))
        (fun result => match result with
          | .error (.websocket (.transport .deadline)) => true
          | _ => false)
        "OperationError.websocket (.transport .deadline)" true none true

/-- `LBC4WSS`: the same caller deadline across a Ping/Pong on a verified
WebSocket. -/
private def runLbc4Wss : IO UInt32 := do
  withLbcCertificate "LBC4WSS" fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    lbcRun "LBC4WSS"
      (ChannelPeers.CancelPeer.start .wss (some (cert, key)) lbcLargeMessage
        (some "L1B PING".toUTF8) Http.WebSocket.Handshake.acceptKey)
      fun peer harness push =>
        lbcScenario "LBC4WSS" harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.wss "127.0.0.1" peer.port config "/" 512))
          false none (some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset))
          (fun result => match result with
            | .error (.websocket (.transport .deadline)) => true
            | _ => false)
          "OperationError.websocket (.transport .deadline)" true none true

/-! ## `L1C1`–`L1C4` — the read-admission contracts

Each selector drives its scenario on the four routes TCP, TLS, WS and WSS:
`L1C1`, `L1C3` and `L1C4` each drive four route cases, while `L1C2` drives the
stop and the deadline variant on every route, eight route/mode cases in all.
The actor is a package caller established through the test-only
`Channel.Testing.connectWithHarnessClock` seam rather than the production
`Channel.connect`, and uses public `Channel.read?`, `Channel.write` or
`Channel.readCancelable?` against a controlled loopback peer.
The peer records every exact payload array before sending it; a TCP/TLS relation
collects public-read bytes until the
peer-recorded length is reached and compares the concatenation, while a
WebSocket relation compares one whole binary message per read. A setup failure
is exit `2` and never a relation.

The overlapping-read refusal is asserted on every route in every selector. On
the archived base the TLS overlapping read does not report the required
`OperationError.transport .busy`, and its observed result differs by selector:
`L1C1` and `L1C3` observe the carrier's single-consumer
`OperationError.transport .io`, whereas `L1C2`'s TLS overlapping read is
admitted and returns `ok` — an `.ok` admission, not an `.io` observation and not
the required `.busy` — and `L1C4`'s admitted TLS overlapping read observes the
peer's TLS-truncation `OperationError.transport .io`. That TLS `.busy`
assertion is the expected red; every other relation is reported separately and
is not red evidence. -/

/-- Render an operation result for a relation detail. -/
private def l1cRenderOp {α : Type}
    (result : Except Nats.Transport.LeanIn.OperationError α) : String :=
  match result with
  | .ok _ => "ok"
  | .error error => renderOperationError error

/-- Normalize a cancelable read's result to the ordinary read shape: a stop or
an end of stream is `none`, data is its bytes. -/
private def l1cNormalizeCancelable
    (result : Except Nats.Transport.LeanIn.OperationError (Option (Option ByteArray))) :
    Except Nats.Transport.LeanIn.OperationError (Option ByteArray) :=
  match result with
  | .ok none => .ok none
  | .ok (some none) => .ok none
  | .ok (some (some bytes)) => .ok (some bytes)
  | .error error => .error error

/-- The TCP/TLS read-admission refusal. -/
private def l1cTcpBusy : Nats.Transport.LeanIn.OperationError → Bool
  | .transport .busy => true
  | _ => false

/-- The WebSocket read-admission refusal. -/
private def l1cWsBusy : Nats.Transport.LeanIn.OperationError → Bool
  | .websocket .busy => true
  | _ => false

/-- Any read-admission refusal, on either layer. A public read taken after the
carrier reported its terminal result must not report a refusal at all, and the
route-specific `l1cTcpBusy` and `l1cWsBusy` each admit the other layer's `.busy`
as if it were a post-terminal outcome. -/
private def l1cAnyBusy : Nats.Transport.LeanIn.OperationError → Bool
  | .transport .busy => true
  | .websocket .busy => true
  | .websocket (.transport .busy) => true
  | _ => false

/-- The TCP/TLS deadline result. -/
private def l1cTcpDeadline : Nats.Transport.LeanIn.OperationError → Bool
  | .transport .deadline => true
  | _ => false

/-- The WebSocket deadline result. -/
private def l1cWsDeadline : Nats.Transport.LeanIn.OperationError → Bool
  | .websocket (.transport .deadline) => true
  | _ => false

/-- A 1 MiB caller write leaves a bounded unread remainder at the reset peer,
which closes without a shutdown so the kernel answers the pending read with a
reset rather than a clean end of stream. -/
private def l1cResetWrite : ByteArray :=
  ByteArray.mk (Array.replicate 1048576 (0x52 : UInt8))

/-- The distinct binary message a WebSocket error peer sends after its text
frame, which the next public read must bind exactly. -/
private def l1cPostError (tag : String) : ByteArray :=
  s!"L1C-{tag}-post-error".toUTF8

/-- One gated admission payload. -/
private def l1cPayload (tag label : String) : ByteArray :=
  s!"L1C-{tag}-{label}".toUTF8

/-- Release a channel whose terminal result is the relation under test. A close
that fails after an EOF or an operation error is not part of the relation and
does not turn the scenario into a setup failure. -/
private def l1cCloseIgnoring (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error Unit := do
  match ← captureOperation (Nats.Transport.LeanIn.Channel.close channel) with
  | .ok _ => pure ()
  | .error _ => pure ()

/-- Collect public `read?` bytes until exactly `need` bytes have arrived. The
peer records its payload before sending it, so the comparison is against that
record; no assumption is made about how many bytes one carrier read returns. -/
private partial def l1cCollect (channel : Nats.Transport.LeanIn.Channel)
    (need : Nat) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String ByteArray) := do
  if acc.size > need then
    return .error s!"the public reads returned {acc.size} bytes for a {need}-byte peer payload"
  else if acc.size == need then
    return .ok acc
  else if fuel == 0 then
    return .error "the peer payload was not completed within the read budget"
  else
    match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
    | .error error => return .error s!"the public read failed ({renderOperationError error})"
    | .ok none => return .error "the stream ended before the peer payload was complete"
    | .ok (some bytes) => l1cCollect channel need (acc.append bytes) (fuel - 1)

/-- Read one whole WebSocket binary message and compare its ownership to the
caller, leaving the comparison to the relation. -/
private def l1cReadWhole (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error (Except String ByteArray) := do
  match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
  | .ok (some bytes) => pure (.ok bytes)
  | .ok none => pure (.error "the stream ended instead of returning the peer's message")
  | .error error => pure (.error s!"the public read failed ({renderOperationError error})")

/-- Run one `L1C` scenario on a fresh executor and virtual clock, on a carrier
loop the driver owns, with a selector-wide setup bound. The scenario's peer is
created on that loop, so its listener, its serving task and the channel it
serves share one driver. A body that does not finish is reported as setup, so
the peer's child cleanup below always runs rather than leaving a live child or
writer after a wrapper timeout. One live setup clock is created here and
threaded to every setup-only wait; its deadline is armed off the loop so the
loop's wheel keeps the scenario's harness clock, and the scenario's scheduled
stop/deadline actions keep the harness clock. -/
private def l1cRunBounded {Peer : Type} (tag : String)
    (start : IO Peer)
    (serve : Peer → Runtime.Hooks → Runtime.BlockingPool → Task.EAsync IO.Error Unit)
    (body : Peer → Runtime.Clock → Runtime.HarnessClock → (Task.Item → BaseIO Unit) →
      Task.EAsync IO.Error (List C2Relation))
    (shutdown : Peer → IO Unit) : IO UInt32 := do
  let harness ← Runtime.HarnessClock.new
  let hooks ← Runtime.Hooks.new
  let setupClock := liveSetupClock hooks
  let pool ← Runtime.BlockingPool.new 4
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let (peer, wrapped) ← runOrCleanUp
    [Runtime.BlockingPool.shutdown pool]
    (runVirtualOnOwnerLoop harness executor start fun peer => do
      let bounded : Task.EAsync IO.Error (Except IO.Error (List C2Relation)) := do
        match ← Task.EAsync.ofAsync
            (Runtime.Time.withTimeout setupClock
              (Std.Time.Millisecond.Offset.ofNat 120000)
              (body peer setupClock harness (Runtime.sharedPush executor))) with
        | none =>
          pure (.error (IO.userError
            s!"{tag}: the scenario did not finish within its setup bound"))
        | some result => pure result
      let _ ← Task.MonadAsync.spawn (serve peer hooks pool)
      bounded)
  let outcome : Except IO.Error (List C2Relation) :=
    match wrapped with
    | .ok result => result
    | .error error => .error error
  cleanUpSteps [shutdown peer, Runtime.BlockingPool.shutdown pool]
  -- A selector may run several routes in one process (L1C1 and L1C2 run four
  -- each), so the default context stays up across them — the setup bounds are
  -- armed on it — and the process exit retires it.
  reportLbc tag outcome

/-- Run one admission peer scenario on a fresh executor and virtual clock,
creating the peer on the scenario's carrier loop. -/
private def l1cRunAdmission (tag : String) (start : IO ChannelPeers.AdmissionPeer)
    (body : ChannelPeers.AdmissionPeer → Runtime.Clock → Runtime.HarnessClock →
      (Task.Item → BaseIO Unit) → Task.EAsync IO.Error (List C2Relation)) : IO UInt32 :=
  l1cRunBounded tag start
    (fun peer hooks pool => peer.serve hooks pool)
    body
    (fun peer => peer.shutdown)

/-- Await a peer's settle cell under a setup bound. -/
private def l1cAwaitSettled (tag : String) (setupClock : Runtime.Clock)
    (settled : IO (Task.Task Unit)) : Task.EAsync IO.Error Unit := do
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO settled)
  awaitC2Peer tag setupClock cell

/-- Await a spawned public operation under a setup bound. Expiry is a setup
failure, never a relation and never an unbounded hang. -/
private def l1cAwaitSpawnBounded {α : Type} (tag : String) (setupClock : Runtime.Clock)
    (handle : Task.Task (Except IO.Error α)) : Task.EAsync IO.Error α := do
  let wait : Task.EAsync IO.Error α :=
    ⟨fun k ctx => (Task.Async.await handle).step k ctx⟩
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout setupClock
        (Std.Time.Millisecond.Offset.ofNat 30000) wait) with
  | none =>
    throw (IO.userError s!"{tag}: a public operation did not settle within its setup bound")
  | some (.ok value) => pure value
  | some (.error error) => throw error

/-- Bounded await for a spawned public `read?`. -/
private def l1cAwaitReadBounded (tag : String) (setupClock : Runtime.Clock)
    (handle : Task.Task (Except IO.Error
      (Except Nats.Transport.LeanIn.OperationError (Option ByteArray)))) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.OperationError (Option ByteArray)) :=
  l1cAwaitSpawnBounded tag setupClock handle

/-- Bounded await for a spawned public `readCancelable?`. -/
private def l1cAwaitCancelBounded (tag : String) (setupClock : Runtime.Clock)
    (handle : Task.Task (Except IO.Error
      (Except Nats.Transport.LeanIn.OperationError (Option (Option ByteArray))))) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.OperationError (Option (Option ByteArray))) :=
  l1cAwaitSpawnBounded tag setupClock handle

/-- Bounded await for a spawned public `write`. -/
private def l1cAwaitWriteBounded (tag : String) (setupClock : Runtime.Clock)
    (handle : Task.Task (Except IO.Error
      (Except Nats.Transport.LeanIn.OperationError Unit))) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.OperationError Unit) :=
  l1cAwaitSpawnBounded tag setupClock handle

/-- Arm and await one harness-clock gate, so a spawned public operation has run
its admission step before the scenario releases the peer. -/
private def l1cGate (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (instant : Nat) : Task.EAsync IO.Error Unit := do
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.new : IO (Task.Join Unit)))
  let token ← Task.EAsync.ofAsync (Task.Async.ofIO (Task.Cancel.new : IO Task.Cancel))
  Task.EAsync.ofAsync (Task.Async.ofIO
    (lbcArm harness instant (Task.Join.resolve cell push ())))
  Task.EAsync.ofAsync (Task.Async.await ⟨cell, token⟩)

/-- Start a public `read?` without awaiting it, so the peer's release can follow
the admission attempt. -/
private def l1cSpawnRead (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error (Task.Task (Except IO.Error
      (Except Nats.Transport.LeanIn.OperationError (Option ByteArray)))) :=
  Task.MonadAsync.spawn (captureOperation (Nats.Transport.LeanIn.Channel.read? channel))

/-- Close a channel under a setup bound; only a close that both settled and
reported success is setup-clean. A typed close failure, an `IO` failure of the
capture, and a close that did not settle are all setup failures carrying the
channel's tag. -/
private def l1cCloseBounded (tag : String) (setupClock : Runtime.Clock)
    (channel : Nats.Transport.LeanIn.Channel) : Task.EAsync IO.Error Unit := do
  let close : Task.EAsync IO.Error (Except Nats.Transport.LeanIn.OperationError Unit) :=
    captureOperation (Nats.Transport.LeanIn.Channel.close channel)
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout setupClock
        (Std.Time.Millisecond.Offset.ofNat 30000) close) with
  | none =>
    throw (IO.userError s!"{tag}: the channel close did not settle within its setup bound")
  | some (.ok (.ok ())) => pure ()
  | some (.ok (.error error)) =>
    throw (IO.userError s!"{tag}: the channel close failed ({renderOperationError error})")
  | some (.error error) =>
    throw (IO.userError s!"{tag}: the channel close failed ({error})")

/-- Check a peer's first setup failure after its settle. -/
private def l1cCheckFailure (tag : String) (failure : IO (Option ChannelPeers.Failure)) :
    Task.EAsync IO.Error Unit := do
  match (← Task.EAsync.ofAsync (Task.Async.ofIO failure)) with
  | some failure => throw (IO.userError s!"{tag}: the controlled peer reported: {failure.message}")
  | none => pure ()

/-- **`L1C1`:** a second overlapping read is route-typed `.busy`; the first
reader's collected bytes equal the peer's exact payload A; the sequential
control consumes the distinct peer payloads B and C. `bytesRoute` selects the
byte collector for TCP/TLS and one whole message per read for WS/WSS. -/
private def l1c1Scenario (tag : String) (setupClock : Runtime.Clock)
    (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (peer : ChannelPeers.AdmissionPeer)
    (connect : Task.EAsync Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (bytesRoute : Bool)
    (isBusy : Nats.Transport.LeanIn.OperationError → Bool) :
    Task.EAsync IO.Error (List C2Relation) := do
  let channel ←
    match ← captureChannel connect with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"{tag}: the public Channel.connect failed ({renderChannelError error})")
  if drain then
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface channel before.infoBytes
  let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let firstHandle ← Task.MonadAsync.spawn
    (captureOperation (Nats.Transport.LeanIn.Channel.read? channel))
  l1cGate harness push (start + 1)
  let secondHandle ← l1cSpawnRead channel
  l1cGate harness push (start + 2)
  let beforeSecond ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let cellA ← Task.EAsync.ofAsync (Task.Async.ofIO (peer.releaseCell 0))
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolve cellA push ()))
  let second ← l1cAwaitReadBounded tag setupClock secondHandle
  let firstResult ← l1cAwaitReadBounded tag setupClock firstHandle
  let traceA ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let aExpected? : Option ByteArray :=
    if traceA.payloads.size >= 1 then some traceA.payloads[0]! else none
  let firstChunk? : Option ByteArray :=
    match firstResult with
    | .ok (some bytes) => some bytes
    | _ => none
  let firstFailure? : Option String :=
    match firstResult with
    | .error error => some s!"the first public read failed ({renderOperationError error})"
    | .ok none => some "the first public read returned end of stream"
    | .ok (some _) => none
  let aOutcome ←
    match firstFailure?, firstChunk?, aExpected? with
    | some message, _, _ => pure (.error message)
    | none, some bytes, some expected =>
      if bytesRoute then
        if bytes.size > expected.size then
          pure (.error s!"the first public read returned {bytes.size} bytes for the \
peer's {expected.size}-byte payload")
        else l1cCollect channel expected.size bytes 64
      else pure (.ok bytes)
    | none, none, _ => pure (.error "the first public read returned no bytes")
    | none, _, none => pure (.error "the peer recorded no payload for the first read")
  let firstHolds :=
    match aExpected?, aOutcome with
    | some expected, .ok bytes => bytes == expected
    | _, .ok _ => false
    | _, .error _ => false
  let firstDetail :=
    match aExpected?, aOutcome with
    | some expected, .ok bytes =>
      s!"the first public reader collected {renderBytes bytes}; the peer recorded \
{renderBytes expected}"
    | some expected, .error message =>
      s!"{message}; the peer recorded {renderBytes expected}"
    | none, _ => "the peer recorded no payload for the first read"
  -- Sequential control: B and C are gated and recorded separately.
  let bExpected? ← Task.EAsync.ofAsync (Task.Async.ofIO (peer.payloadAt 1))
  let bExpected ←
    match bExpected? with
    | some bytes => pure bytes
    | none => throw (IO.userError s!"{tag}: the peer has no gated payload B")
  let cellB ← Task.EAsync.ofAsync (Task.Async.ofIO (peer.releaseCell 1))
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolve cellB push ()))
  let bOutcome ←
    if bytesRoute then l1cCollect channel bExpected.size ByteArray.empty 64
    else l1cReadWhole channel
  let traceB ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let bHolds :=
    match bOutcome with
    | .ok bytes =>
      traceB.payloads.size >= 2 && bytes == traceB.payloads[1]! && traceB.payloads[1]! == bExpected
    | .error _ => false
  let bDetail :=
    match bOutcome with
    | .ok bytes =>
      s!"the public reads collected {renderBytes bytes}; the peer recorded \
{renderBytes bExpected}"
    | .error message => s!"{message}; the peer recorded {renderBytes bExpected}"
  let cExpected? ← Task.EAsync.ofAsync (Task.Async.ofIO (peer.payloadAt 2))
  let cExpected ←
    match cExpected? with
    | some bytes => pure bytes
    | none => throw (IO.userError s!"{tag}: the peer has no gated payload C")
  let cellC ← Task.EAsync.ofAsync (Task.Async.ofIO (peer.releaseCell 2))
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolve cellC push ()))
  let cOutcome ←
    if bytesRoute then l1cCollect channel cExpected.size ByteArray.empty 64
    else l1cReadWhole channel
  let traceC ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let cHolds :=
    match cOutcome with
    | .ok bytes =>
      traceC.payloads.size >= 3 && bytes == traceC.payloads[2]! && traceC.payloads[2]! == cExpected
    | .error _ => false
  let cDetail :=
    match cOutcome with
    | .ok bytes =>
      s!"the public reads collected {renderBytes bytes}; the peer recorded \
{renderBytes cExpected}"
    | .error message => s!"{message}; the peer recorded {renderBytes cExpected}"
  let distinctHolds :=
    traceC.payloads.size >= 3 && traceC.payloads[1]! != traceC.payloads[2]!
  let sequenceHolds := bHolds && cHolds && distinctHolds
  let busyHolds :=
    match second with
    | .error error => isBusy error
    | .ok _ => false
  let busyDetail :=
    s!"the second public read returned {l1cRenderOp second}; the peer had recorded \
{beforeSecond.payloads.size} payload(s) when it was attempted"
  let releaseSuccessHolds :=
    match bOutcome with
    | .ok _ => true
    | .error _ => false
  l1cAwaitSettled tag setupClock peer.settled
  l1cCheckFailure tag peer.failure
  l1cCloseBounded tag setupClock channel
  return [ { name := "busy", holds := busyHolds, detail := busyDetail },
      { name := "first-reader", holds := firstHolds, detail := firstDetail },
      { name := "sequence", holds := sequenceHolds,
        detail := s!"{bDetail}; then {cDetail}; the peer's two records differ: \
{distinctHolds}" },
      { name := "release-after-success", holds := releaseSuccessHolds,
        detail := s!"the read after the successful first read was admitted with result \
{bDetail}" } ]

/-- **`L1C2`:** a pending public cancelable read refuses an overlapping read
with the route's `.busy`; the supported stop or deadline result is the
prescribed one; the admission is released after the carrier read settles and a
later public read recovers the peer's exact payload. `bytesRoute` selects the
bounded prefix/suffix recovery for TCP/TLS and one whole message for WS/WSS. -/
private def l1c2Scenario (tag : String) (setupClock : Runtime.Clock)
    (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (peer : ChannelPeers.CancelPeer)
    (connect : Task.EAsync Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (bytesRoute : Bool) (readSize : Nat) (stopMode : Bool)
    (isBusy : Nats.Transport.LeanIn.OperationError → Bool)
    (isDeadline : Nats.Transport.LeanIn.OperationError → Bool) :
    Task.EAsync IO.Error (List C2Relation) := do
  let channel ←
    match ← captureChannel connect with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"{tag}: the public Channel.connect failed ({renderChannelError error})")
  if drain then
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface channel before.infoBytes
  let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let stop ← Task.EAsync.ofAsync (Task.Async.ofIO newCancelTask)
  if stopMode then
    let _ ← Task.MonadAsync.spawn
      (Task.EAsync.ofAsync (Task.Async.await stop))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (lbcArm harness (start + lbcNanos lbcCancelOffset) (Task.Join.resolve stop.cell push ())))
  else
    pure ()
  Task.EAsync.ofAsync (Task.Async.ofIO
    (lbcArm harness (start + lbcNanos lbcReleaseOffset)
      (Task.Join.resolve peer.releaseCell push ())))
  let deadline :=
    if stopMode then none else some (Std.Time.Millisecond.Offset.ofNat lbcCancelOffset)
  let readHandle ← Task.MonadAsync.spawn
    (captureOperation (Nats.Transport.LeanIn.Channel.readCancelable? channel stop deadline))
  l1cGate harness push (start + 1)
  let secondHandle ← l1cSpawnRead channel
  l1cGate harness push (start + 2)
  let result ← l1cAwaitCancelBounded tag setupClock readHandle
  let returnedAt ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let traceAt ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let second ← l1cAwaitReadBounded tag setupClock secondHandle
  let busyHolds :=
    match second with
    | .error error => isBusy error
    | .ok _ => false
  let recordedAtBusy := if traceAt.payloadSent.isSome then 1 else 0
  let busyDetail :=
    s!"the second public read returned {l1cRenderOp second}; the peer had recorded \
{recordedAtBusy} payload(s) when it was attempted"
  let cancelHolds :=
    match result with
    | .ok none => stopMode
    | .error error => !stopMode && isDeadline error
    | _ => false
  let cancelDetail :=
    match result with
    | .ok none => "outer none (the caller's stop)"
    | .ok (some none) => "end of stream"
    | .ok (some (some bytes)) => s!"data {renderBytes bytes}"
    | .error error => renderOperationError error
  let instantHolds := returnedAt == start + lbcNanos lbcCancelOffset && traceAt.payloadSent.isNone
  let instantDetail :=
    s!"the public cancelable read returned at virtual {(returnedAt - start) / 1000000} ms with the peer's \
payload event {traceAt.payloadSent.isSome}; the cancellation instant was \
{lbcCancelOffset} ms and the peer's release {lbcReleaseOffset} ms"
  let after1 ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel)
  let after2? ←
    if bytesRoute then
      match after1 with
      | .ok (some first) => do
        if first.size == readSize then
          let second ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel)
          pure (some second)
        else pure none
      | _ => pure none
    else
      pure none
  -- The peer records its payload after its send returns and resolves its settle
  -- cell after that record, while the recovered public reads can finish first.
  -- Sample the trace only once the peer's own settlement has made it final.
  l1cAwaitSettled tag setupClock peer.settled
  l1cCheckFailure tag peer.failure
  let traceAfter ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let expected := traceAfter.payloadBytes
  let recoveredHolds :=
    if bytesRoute then
      match after1, after2? with
      | .ok (some first), some (.ok (some second)) =>
        first.size == readSize
          && second.size == expected.size - readSize
          && first == expected.extract 0 readSize
          && second == expected.extract readSize expected.size
          && first.append second == expected
      | _, _ => false
    else
      match after1 with
      | .ok (some bytes) => bytes.size > 0 && bytes == expected
      | _ => false
  let recoveredDetail :=
    if bytesRoute then
      match after1, after2? with
      | .ok (some first), some (.ok (some second)) =>
        s!"the later public reads returned {renderBytes first} and then \
{renderBytes second}; the peer recorded {renderBytes expected}"
      | .ok (some first), some (.error message) =>
        s!"the later suffix read failed ({renderOperationError message}); the peer recorded \
{renderBytes expected}"
      | .ok (some first), some (.ok none) =>
        s!"the later suffix read ended the stream after the prefix {renderBytes first}; the \
peer recorded {renderBytes expected}"
      | .ok (some first), none =>
        s!"the later prefix read returned {renderBytes first}; no suffix read followed; the \
peer recorded {renderBytes expected}"
      | .ok none, _ => s!"the later read ended the stream; the peer recorded \
{renderBytes expected}"
      | .error error, _ => s!"the later read failed ({renderOperationError error}); the peer \
recorded {renderBytes expected}"
    else
      match after1 with
      | .ok (some bytes) => s!"the later public read returned {renderBytes bytes}; the peer \
recorded {renderBytes expected}"
      | .ok none => s!"the later public read ended the stream; the peer recorded \
{renderBytes expected}"
      | .error error => s!"the later public read failed ({renderOperationError error}); the \
peer recorded {renderBytes expected}"
  l1cAwaitSettled tag setupClock peer.settled
  l1cCheckFailure tag peer.failure
  l1cCloseBounded tag setupClock channel
  return [ { name := "busy", holds := busyHolds, detail := busyDetail },
      { name := "cancel-result", holds := cancelHolds, detail := cancelDetail },
      { name := "cancel-instant", holds := instantHolds, detail := instantDetail },
      { name := "recovered-bytes", holds := recoveredHolds, detail := recoveredDetail } ]

/-- **`L1C3`:** a pending public read refuses an overlapping read with the
route's `.busy`; the peer then ends the stream cleanly and the admitted read's
EOF is `none` on TCP, WS and WSS. A later public read is not `.busy`: TCP
reports `none`, while WS/WSS observe their terminal
`OperationError.websocket (.transport .closed)` rather than `none`. -/
private def l1c3Scenario (tag : String) (setupClock : Runtime.Clock)
    (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (peer : ChannelPeers.AdmissionPeer)
    (connect : Task.EAsync Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (wsRoute : Bool)
    (isBusy : Nats.Transport.LeanIn.OperationError → Bool) :
    Task.EAsync IO.Error (List C2Relation) := do
  let channel ←
    match ← captureChannel connect with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"{tag}: the public Channel.connect failed ({renderChannelError error})")
  if drain then
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface channel before.infoBytes
  let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let firstHandle ← Task.MonadAsync.spawn
    (captureOperation (Nats.Transport.LeanIn.Channel.read? channel))
  l1cGate harness push (start + 1)
  let secondHandle ← l1cSpawnRead channel
  l1cGate harness push (start + 2)
  let beforeSecond ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  Task.EAsync.ofAsync (Task.Async.ofIO (peer.triggerTerminal push))
  let second ← l1cAwaitReadBounded tag setupClock secondHandle
  let firstResult ← l1cAwaitReadBounded tag setupClock firstHandle
  l1cAwaitSettled tag setupClock peer.settled
  l1cCheckFailure tag peer.failure
  let after ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel)
  let busyHolds :=
    match second with
    | .error error => isBusy error
    | .ok _ => false
  let busyDetail :=
    s!"the second public read returned {l1cRenderOp second}; the peer had recorded \
{beforeSecond.payloads.size} payload(s) when it was attempted"
  let eofHolds :=
    match firstResult with
    | .ok none => true
    | _ => false
  let eofDetail :=
    match firstResult with
    | .ok none => "the admitted public read returned end of stream (none)"
    | .ok (some bytes) => s!"the admitted public read returned data {renderBytes bytes} instead of end of stream"
    | .error error => s!"the admitted public read failed ({renderOperationError error})"
  let afterHolds :=
    match after with
    | .ok none => !wsRoute
    | .error (.websocket (.transport .closed)) => wsRoute
    | _ => false
  let afterDetail :=
    match after with
    | .ok none => "the subsequent public read returned end of stream (none)"
    | .ok (some bytes) => s!"the subsequent public read returned data {renderBytes bytes}"
    | .error error => s!"the subsequent public read failed ({renderOperationError error})"
  -- The admitted read observed the route's terminal result: on WS/WSS that read
  -- already released the transport, so `Channel.close` reports the recorded
  -- success, and on TCP the caller still owns an open socket. Success is the
  -- only expected outcome here; any failure is a setup failure, not a detail to
  -- drop.
  l1cCloseBounded tag setupClock channel
  return [ { name := "busy", holds := busyHolds, detail := busyDetail },
      { name := "eof-read", holds := eofHolds, detail := eofDetail },
      { name := "after-eof", holds := afterHolds, detail := afterDetail } ]

/-- Collect public `read?` bytes until the stream ends, reporting whether the
terminal `none` was observed. -/
private partial def l1cCollectUntilEof (channel : Nats.Transport.LeanIn.Channel)
    (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (ByteArray × Bool)) := do
  if fuel == 0 then
    return .error "the response did not end within the read budget"
  match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
  | .error error => return .error s!"the public read failed ({renderOperationError error})"
  | .ok none => return .ok (acc, true)
  | .ok (some bytes) => l1cCollectUntilEof channel (acc.append bytes) (fuel - 1)

/-- **`L1C3` direct TLS:** the pending read refuses an overlapping read; the
caller's public request releases the pinned `-www` response and `close_notify`;
the response is collected and bound to the peer's handshake/terminal trace, a
later read is EOF (`none`), and the read after that EOF is not `.busy`. -/
private def l1c3TlsScenario (tag : String) (setupClock : Runtime.Clock)
    (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (peer : ChannelPeers.AdmissionPeer)
    (connect : Task.EAsync Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (isBusy : Nats.Transport.LeanIn.OperationError → Bool) :
    Task.EAsync IO.Error (List C2Relation) := do
  let channel ←
    match ← captureChannel connect with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"{tag}: the public Channel.connect failed ({renderChannelError error})")
  if drain then
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface channel before.infoBytes
  let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let firstHandle ← Task.MonadAsync.spawn
    (captureOperation (Nats.Transport.LeanIn.Channel.read? channel))
  l1cGate harness push (start + 1)
  let secondHandle ← l1cSpawnRead channel
  l1cGate harness push (start + 2)
  let beforeSecond ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  Task.EAsync.ofAsync (Task.Async.ofIO (peer.triggerTerminal push))
  let request := "GET / HTTP/1.0\r\n\r\n".toUTF8
  match ← captureOperation (Nats.Transport.LeanIn.Channel.write channel request) with
  | .error error =>
    throw (IO.userError s!"{tag}: the public request write failed ({renderOperationError error})")
  | .ok () =>
    let second ← l1cAwaitReadBounded tag setupClock secondHandle
    let firstResult ← l1cAwaitReadBounded tag setupClock firstHandle
    let firstChunk? : Option ByteArray :=
      match firstResult with
      | .ok (some bytes) => some bytes
      | _ => none
    let firstFailure? : Option String :=
      match firstResult with
      | .error error => some s!"the first public read failed ({renderOperationError error})"
      | .ok none => some "the first public read returned end of stream before the response"
      | .ok (some _) => none
    let response ←
      match firstFailure? with
      | some message => pure (.error message)
      | none => l1cCollectUntilEof channel (firstChunk?.getD ByteArray.empty) 64
    let trace ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    l1cAwaitSettled tag setupClock peer.settled
    l1cCheckFailure tag peer.failure
    let after ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel)
    let busyHolds :=
      match second with
      | .error error => isBusy error
      | .ok _ => false
    let busyDetail :=
      s!"the second public read returned {l1cRenderOp second}; the peer had recorded {beforeSecond.payloads.size} payload(s) when it was attempted"
    let responseHolds :=
      match response with
      | .ok (bytes, true) =>
        bytes.size > 0 && trace.handshake.isSome && trace.terminal.isSome
      | _ => false
    let responseDetail :=
      match response with
      | .ok (bytes, sawEof) =>
        s!"the public reads collected {bytes.size} bytes and then the end of the stream {sawEof}; the peer recorded its handshake {trace.handshake.isSome} and terminal {trace.terminal.isSome}"
      | .error message => message
    let eofHolds :=
      match response with
      | .ok (_, true) => true
      | _ => false
    let eofDetail :=
      match response with
      | .ok (_, true) => "a public read after the response returned end of stream (none)"
      | .ok (_, false) => "the response collection did not reach end of stream"
      | .error message => message
    let afterHolds :=
      match after with
      | .ok _ => true
      | .error error => !l1cAnyBusy error
    let afterDetail :=
      match after with
      | .ok none => "the read after EOF returned end of stream (none)"
      | .ok (some bytes) => s!"the read after EOF returned {renderBytes bytes}"
      | .error error => s!"the read after EOF failed ({renderOperationError error})"
    -- The close_notify ended the admitted read's stream while the caller's own
    -- connection was still open, so releasing it is expected to succeed; a
    -- failure is a setup failure, not a terminal result to drop.
    l1cCloseBounded tag setupClock channel
    return [ { name := "busy", holds := busyHolds, detail := busyDetail },
        { name := "response-read", holds := responseHolds, detail := responseDetail },
        { name := "eof-read", holds := eofHolds, detail := eofDetail },
        { name := "after-eof", holds := afterHolds, detail := afterDetail } ]

/-- **`L1C4`:** a pending public read refuses an overlapping read with the
route's `.busy`; the peer then produces a controlled read error; the subsequent
public read is not `.busy`, and on a WebSocket route it binds the peer's
post-error binary message exactly. -/
private def l1c4Scenario (tag : String) (setupClock : Runtime.Clock)
    (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) (peer : ChannelPeers.AdmissionPeer)
    (connect : Task.EAsync Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (bytesRoute : Bool) (resetWrite : Bool)
    (isBusy : Nats.Transport.LeanIn.OperationError → Bool)
    (expectError : Nats.Transport.LeanIn.OperationError → Bool) :
    Task.EAsync IO.Error (List C2Relation) := do
  let channel ←
    match ← captureChannel connect with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"{tag}: the public Channel.connect failed ({renderChannelError error})")
  if drain then
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
    drainPreface channel before.infoBytes
  let start ← Task.EAsync.ofAsync (Task.Async.ofIO (Runtime.HarnessClock.now harness))
  let firstHandle ← Task.MonadAsync.spawn
    (captureOperation (Nats.Transport.LeanIn.Channel.read? channel))
  l1cGate harness push (start + 1)
  let secondHandle ← l1cSpawnRead channel
  l1cGate harness push (start + 2)
  let beforeSecond ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let writeHandle? ←
    if resetWrite then
      let handle ← Task.MonadAsync.spawn
        (captureOperation (Nats.Transport.LeanIn.Channel.write channel l1cResetWrite))
      pure (some handle)
    else pure none
  Task.EAsync.ofAsync (Task.Async.ofIO (peer.triggerTerminal push))
  let second ← l1cAwaitReadBounded tag setupClock secondHandle
  let firstResult ← l1cAwaitReadBounded tag setupClock firstHandle
  -- The reset write is a setup action, not a relation. It is joined after the
  -- reset so a passing selector cannot leave a live writer behind.
  match writeHandle? with
  | some handle =>
    let _ ← l1cAwaitWriteBounded tag setupClock handle
    pure ()
  | none => pure ()
  l1cAwaitSettled tag setupClock peer.settled
  l1cCheckFailure tag peer.failure
  let afterRead : Option (Except Nats.Transport.LeanIn.OperationError
      (Option ByteArray)) ←
    if bytesRoute then
      -- The carrier is dead; a public cancelable read with an already-resolved
      -- caller stop proves admission without depending on the carrier's
      -- terminal wakeup.
      let stop ← Task.EAsync.ofAsync (Task.Async.ofIO newCancelTask)
      Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolve stop.cell push ()))
      let result ← captureOperation
        (Nats.Transport.LeanIn.Channel.readCancelable? channel stop none)
      pure (some (l1cNormalizeCancelable result))
    else
      let result ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel)
      pure (some result)
  let busyHolds :=
    match second with
    | .error error => isBusy error
    | .ok _ => false
  let busyDetail :=
    s!"the second public read returned {l1cRenderOp second}; the peer had recorded \
{beforeSecond.payloads.size} payload(s) when it was attempted"
  let errorHolds :=
    match firstResult with
    | .error error => expectError error
    | _ => false
  let errorDetail :=
    match firstResult with
    | .error error => s!"the admitted public read failed \
({renderOperationError error})"
    | .ok none => "the admitted public read returned end of stream (none), not a \
controlled read error"
    | .ok (some bytes) => s!"the admitted public read returned data \
{renderBytes bytes}, not a controlled read error"
  let traceAfter ← Task.EAsync.ofAsync (Task.Async.ofIO peer.trace)
  let afterHolds :=
    match afterRead with
    | some (.ok _) => true
    | some (.error error) => !l1cAnyBusy error
    | none => false
  let afterDetail :=
    match afterRead with
    | some (.ok (some bytes)) => s!"the subsequent public read returned \
{renderBytes bytes}"
    | some (.ok none) =>
      if bytesRoute then
        "the subsequent public read was admitted and returned the caller's stop (outer none)"
      else
        "the subsequent public read returned end of stream (none)"
    | some (.error error) => s!"the subsequent public read failed \
({renderOperationError error})"
    | none => "the subsequent public read was not made"
  let postErrorHolds :=
    match traceAfter.postErrorSent, afterRead with
    | some _, some (.ok (some bytes)) => bytes == traceAfter.postErrorBytes
    | _, _ => false
  let postErrorDetail :=
    match traceAfter.postErrorSent, afterRead with
    | some _, some (.ok (some bytes)) =>
      s!"the subsequent public read returned {renderBytes bytes}; the peer recorded \
{renderBytes traceAfter.postErrorBytes} after its text frame"
    | _, _ => "the peer sent no post-error binary message, or the subsequent read did not \
return one"
  -- The carrier is already dead; closing it is not part of the relation and a
  -- terminal close is not awaited.
  if bytesRoute then
    return [ { name := "busy", holds := busyHolds, detail := busyDetail },
        { name := "error-read", holds := errorHolds, detail := errorDetail },
        { name := "after-error", holds := afterHolds, detail := afterDetail } ]
  else
    return [ { name := "busy", holds := busyHolds, detail := busyDetail },
        { name := "error-read", holds := errorHolds, detail := errorDetail },
        { name := "after-error", holds := afterHolds, detail := afterDetail },
        { name := "post-error-bytes", holds := postErrorHolds, detail := postErrorDetail } ]

/-- The worst status of a selector's route runs. -/
private def l1cWorst (codes : List UInt32) : UInt32 :=
  codes.foldl (fun worst code =>
    if code == 2 || worst == 2 then 2
    else if code == 1 || worst == 1 then 1
    else 0) 0

/-- Report a selector's aggregate status. -/
private def l1cReportSelector (tag : String) (codes : List UInt32) : IO UInt32 := do
  let worst := l1cWorst codes
  IO.println s!"{tag}|result|exit={worst}"
  (← IO.getStdout).flush
  -- All of a batched selector's routes are complete; retire the loop so the
  -- process exits instead of leaving the default pump alive.
  stopRuntime tag
  pure worst

/-- Run one `L1C2` stop or deadline scenario over a `CancelPeer` created on the
scenario's carrier loop. -/
private def l1cRunCancel (tag : String) (start : IO ChannelPeers.CancelPeer)
    (connect : ChannelPeers.CancelPeer → Runtime.HarnessClock → Task.EAsync
      Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel)
    (drain : Bool) (bytesRoute : Bool) (readSize : Nat) (stopMode : Bool)
    (isBusy : Nats.Transport.LeanIn.OperationError → Bool)
    (isDeadline : Nats.Transport.LeanIn.OperationError → Bool) : IO UInt32 :=
  l1cRunBounded tag start
    (fun peer hooks pool => peer.serve hooks pool)
    (fun peer setupClock harness push =>
      l1c2Scenario tag setupClock harness push peer (connect peer harness) drain bytesRoute
        readSize stopMode isBusy isDeadline)
    (fun peer => peer.shutdown)

/-! ### `L1C1` route runs -/

private def l1c1Tcp : IO UInt32 := do
  let tag := "L1C1/TCP"
  let payloads := #[l1cPayload "L1C1" "A", l1cPayload "L1C1" "B", l1cPayload "L1C1" "C"]
  l1cRunAdmission tag
    (ChannelPeers.AdmissionPeer.start .tcp none payloads .none none
      Http.WebSocket.Handshake.acceptKey)
    fun peer setupClock harness push =>
      l1c1Scenario tag setupClock harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.tcp "127.0.0.1" peer.port 64))
        false true l1cTcpBusy

private def l1c1Tls : IO UInt32 := do
  let tag := "L1C1/TLS"
  withLbcCertificate tag fun cert key => do
    let payloads := #[l1cPayload "L1C1" "A", l1cPayload "L1C1" "B", l1cPayload "L1C1" "C"]
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunAdmission tag
      (ChannelPeers.AdmissionPeer.start .tls (some (cert, key)) payloads .none none
        Http.WebSocket.Handshake.acceptKey)
      fun peer setupClock harness push =>
        l1c1Scenario tag setupClock harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.tls "127.0.0.1" peer.port config 64))
          true true l1cTcpBusy

private def l1c1Ws : IO UInt32 := do
  let tag := "L1C1/WS"
  let payloads := #[l1cPayload "L1C1" "A", l1cPayload "L1C1" "B", l1cPayload "L1C1" "C"]
  l1cRunAdmission tag
    (ChannelPeers.AdmissionPeer.start .ws none payloads .none none
      Http.WebSocket.Handshake.acceptKey)
    fun peer setupClock harness push =>
      l1c1Scenario tag setupClock harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.ws "127.0.0.1" peer.port "/" 512))
        false false l1cWsBusy

private def l1c1Wss : IO UInt32 := do
  let tag := "L1C1/WSS"
  withLbcCertificate tag fun cert key => do
    let payloads := #[l1cPayload "L1C1" "A", l1cPayload "L1C1" "B", l1cPayload "L1C1" "C"]
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunAdmission tag
      (ChannelPeers.AdmissionPeer.start .wss (some (cert, key)) payloads .none none
        Http.WebSocket.Handshake.acceptKey)
      fun peer setupClock harness push =>
        l1c1Scenario tag setupClock harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.wss "127.0.0.1" peer.port config "/" 512))
          false false l1cWsBusy

/-! ### `L1C2` route runs -/

private def l1c2Tcp (stopMode : Bool) : IO UInt32 := do
  let tag := if stopMode then "L1C2/TCP/stop" else "L1C2/TCP/deadline"
  l1cRunCancel tag
    (ChannelPeers.CancelPeer.start .tcp none lbcBytePayload none
      Http.WebSocket.Handshake.acceptKey)
    (fun peer harness => Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
      (.tcp "127.0.0.1" peer.port lbcByteReadSize))
    false true lbcByteReadSize.toNat stopMode l1cTcpBusy l1cTcpDeadline

private def l1c2Tls (stopMode : Bool) : IO UInt32 := do
  let tag := if stopMode then "L1C2/TLS/stop" else "L1C2/TLS/deadline"
  withLbcCertificate tag fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunCancel tag
      (ChannelPeers.CancelPeer.start .tls (some (cert, key)) lbcBytePayload none
        Http.WebSocket.Handshake.acceptKey)
      (fun peer harness => Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
        (.tls "127.0.0.1" peer.port config lbcByteReadSize))
      true true lbcByteReadSize.toNat stopMode l1cTcpBusy l1cTcpDeadline

private def l1c2Ws (stopMode : Bool) : IO UInt32 := do
  let tag := if stopMode then "L1C2/WS/stop" else "L1C2/WS/deadline"
  l1cRunCancel tag
    (ChannelPeers.CancelPeer.start .ws none lbcLargeMessage none
      Http.WebSocket.Handshake.acceptKey)
    (fun peer harness => Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
      (.ws "127.0.0.1" peer.port "/" 512))
    false false 512 stopMode l1cWsBusy l1cWsDeadline

private def l1c2Wss (stopMode : Bool) : IO UInt32 := do
  let tag := if stopMode then "L1C2/WSS/stop" else "L1C2/WSS/deadline"
  withLbcCertificate tag fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunCancel tag
      (ChannelPeers.CancelPeer.start .wss (some (cert, key)) lbcLargeMessage none
        Http.WebSocket.Handshake.acceptKey)
      (fun peer harness => Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
        (.wss "127.0.0.1" peer.port config "/" 512))
      false false 512 stopMode l1cWsBusy l1cWsDeadline

/-! ### `L1C3` route runs -/

private def l1c3Tcp : IO UInt32 := do
  let tag := "L1C3/TCP"
  l1cRunAdmission tag
    (ChannelPeers.AdmissionPeer.start .tcp none (#[] : Array ByteArray) .eof none
      Http.WebSocket.Handshake.acceptKey)
    fun peer setupClock harness push =>
      l1c3Scenario tag setupClock harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.tcp "127.0.0.1" peer.port 64))
        false false l1cTcpBusy

private def l1c3Tls : IO UInt32 := do
  let tag := "L1C3/TLS"
  withLbcCertificate tag fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunAdmission tag
      (ChannelPeers.AdmissionPeer.start .tls (some (cert, key))
        (#[] : Array ByteArray) .www none Http.WebSocket.Handshake.acceptKey)
      fun peer setupClock harness push =>
        l1c3TlsScenario tag setupClock harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.tls "127.0.0.1" peer.port config 65536))
          true l1cTcpBusy

private def l1c3Ws : IO UInt32 := do
  let tag := "L1C3/WS"
  l1cRunAdmission tag
    (ChannelPeers.AdmissionPeer.start .ws none (#[] : Array ByteArray) .eof none
      Http.WebSocket.Handshake.acceptKey)
    fun peer setupClock harness push =>
      l1c3Scenario tag setupClock harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.ws "127.0.0.1" peer.port "/" 512))
        false true l1cWsBusy

private def l1c3Wss : IO UInt32 := do
  let tag := "L1C3/WSS"
  withLbcCertificate tag fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunAdmission tag
      (ChannelPeers.AdmissionPeer.start .wss (some (cert, key))
        (#[] : Array ByteArray) .eof none Http.WebSocket.Handshake.acceptKey)
      fun peer setupClock harness push =>
        l1c3Scenario tag setupClock harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.wss "127.0.0.1" peer.port config "/" 512))
          false true l1cWsBusy

/-! ### `L1C4` route runs -/

private def l1c4Tcp : IO UInt32 := do
  let tag := "L1C4/TCP"
  l1cRunAdmission tag
    (ChannelPeers.AdmissionPeer.start .tcp none (#[] : Array ByteArray) .error none
      Http.WebSocket.Handshake.acceptKey)
    fun peer setupClock harness push =>
      l1c4Scenario tag setupClock harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.tcp "127.0.0.1" peer.port 64))
        false true true l1cTcpBusy
        (fun error => match error with
          | .transport (.io _) => true
          | _ => false)

private def l1c4Tls : IO UInt32 := do
  let tag := "L1C4/TLS"
  withLbcCertificate tag fun cert key => do
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunAdmission tag
      (ChannelPeers.AdmissionPeer.start .tls (some (cert, key))
        (#[] : Array ByteArray) .error none Http.WebSocket.Handshake.acceptKey)
      fun peer setupClock harness push =>
        l1c4Scenario tag setupClock harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.tls "127.0.0.1" peer.port config 64))
          true true false l1cTcpBusy
          (fun error => match error with
            | .transport (.io _) => true
            | _ => false)

private def l1c4Ws : IO UInt32 := do
  let tag := "L1C4/WS"
  let post := l1cPostError tag
  l1cRunAdmission tag
    (ChannelPeers.AdmissionPeer.start .ws none (#[] : Array ByteArray) .error
      (some post) Http.WebSocket.Handshake.acceptKey)
    fun peer setupClock harness push =>
      l1c4Scenario tag setupClock harness push peer
        (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
          (.ws "127.0.0.1" peer.port "/" 512))
        false false false l1cWsBusy
        (fun error => match error with
          | .websocket (.protocol _) => true
          | _ => false)

private def l1c4Wss : IO UInt32 := do
  let tag := "L1C4/WSS"
  withLbcCertificate tag fun cert key => do
    let post := l1cPostError tag
    let config : Nats.Transport.LeanIn.Tls.Config := { caFile := some cert }
    l1cRunAdmission tag
      (ChannelPeers.AdmissionPeer.start .wss (some (cert, key))
        (#[] : Array ByteArray) .error (some post) Http.WebSocket.Handshake.acceptKey)
      fun peer setupClock harness push =>
        l1c4Scenario tag setupClock harness push peer
          (Nats.Transport.LeanIn.Channel.Testing.connectWithHarnessClock harness
            (.wss "127.0.0.1" peer.port config "/" 512))
          false false false l1cWsBusy
          (fun error => match error with
            | .websocket (.protocol _) => true
            | _ => false)

/-- `l1c1`: concurrent admission, the first reader's bytes, and a distinct
sequential control on all four routes. -/
private def runL1c1 : IO UInt32 := do
  let c1 ← l1c1Tcp
  let c2 ← l1c1Tls
  let c3 ← l1c1Ws
  let c4 ← l1c1Wss
  l1cReportSelector "L1C1" [c1, c2, c3, c4]

/-- `l1c2`: stop and deadline admission recovery on all four routes. -/
private def runL1c2 : IO UInt32 := do
  let c1 ← l1c2Tcp true
  let c2 ← l1c2Tcp false
  let c3 ← l1c2Tls true
  let c4 ← l1c2Tls false
  let c5 ← l1c2Ws true
  let c6 ← l1c2Ws false
  let c7 ← l1c2Wss true
  let c8 ← l1c2Wss false
  l1cReportSelector "L1C2" [c1, c2, c3, c4, c5, c6, c7, c8]

/-- `l1c3`: server-initiated EOF releases admission on all four routes. -/
private def runL1c3 : IO UInt32 := do
  let c1 ← l1c3Tcp
  let c2 ← l1c3Tls
  let c3 ← l1c3Ws
  let c4 ← l1c3Wss
  l1cReportSelector "L1C3" [c1, c2, c3, c4]

/-- `l1c4`: a controlled operation error releases admission on all four routes. -/
private def runL1c4 : IO UInt32 := do
  let c1 ← l1c4Tcp
  let c2 ← l1c4Tls
  let c3 ← l1c4Ws
  let c4 ← l1c4Wss
  l1cReportSelector "L1C4" [c1, c2, c3, c4]

/-! ## `WSF` — the raw WebSocket framing-tolerance probe

This selector makes no `Channel` object and drives no pump: it opens a raw
LeanIn loopback TCP connection to a real plaintext WebSocket listener, sends a
hand-built RFC 6455 Upgrade and masked binary frames itself, and reads the
server's WebSocket frames directly. The three probes reuse the pre-PUB
`SUB wsf.subject 1` subscription on the same connection and terminate each probe
with a protocol `PING`, so the server's `PONG` is the ordered sentinel after
every delivery the probe caused. -/

private structure WsRawState where
  buffer : ByteArray := ByteArray.empty
  stream : ByteArray := ByteArray.empty

private def wsfLiftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Parse every complete server frame in `buf`, appending binary payloads to
`acc`, and return the accumulated bytes with the incomplete tail. -/
private partial def wsRawParse (buf : ByteArray) (acc : ByteArray) :
    Except String (ByteArray × ByteArray) := do
  if buf.size < 2 then return (acc, buf)
  let b0 := buf.get! 0
  let b1 := buf.get! 1
  let opcode := b0 &&& 0x0F
  if b1 &&& 0x80 != 0 then throw "the server sent a masked WebSocket frame"
  let len7 := b1 &&& 0x7F
  let extended : Nat ←
    if len7 < 126 then pure 2
    else if len7 == 126 then
      if buf.size < 4 then return (acc, buf)
      pure 4
    else
      if buf.size < 10 then return (acc, buf)
      pure 10
  let len : Nat ←
    if len7 < 126 then pure len7.toNat
    else if len7 == 126 then
      pure ((buf.get! 2).toNat * 256 + (buf.get! 3).toNat)
    else
      let mut n := 0
      for i in [0:8] do
        n := (n <<< 8) ||| (buf.get! (2 + i)).toNat
      pure n
  if buf.size < extended + len then return (acc, buf)
  let payload := buf.extract extended (extended + len)
  let rest := buf.extract (extended + len) buf.size
  let nextAcc := if opcode == 0x2 || opcode == 0x0 then acc ++ payload else acc
  wsRawParse rest nextAcc

private def wsRawFeed (state : WsRawState) (bytes : ByteArray) :
    Except String WsRawState := do
  let (added, rest) ← wsRawParse (state.buffer ++ bytes) ByteArray.empty
  return { buffer := rest, stream := state.stream ++ added }

/-- One masked client frame with a fixed mask key. -/
private def wsfFrame (opcode : UInt8) (payload : ByteArray) : ByteArray := Id.run do
  let mask : Array UInt8 := #[0x37, 0xfa, 0x21, 0x3d]
  let n := payload.size
  let mut out := ByteArray.empty
  out := out.push (0x80 ||| opcode)
  if n ≤ 125 then
    out := out.push (0x80 ||| n.toUInt8)
  else if n ≤ 65535 then
    out := out.push (0x80 ||| 126)
    out := out.push ((n >>> 8).toUInt8)
    out := out.push (n.toUInt8)
  else
    out := out.push (0x80 ||| 127)
    for i in [0:8] do
      out := out.push ((n >>> (56 - i * 8)).toUInt8)
  for i in [0:4] do
    out := out.push mask[i]!
  for i in [0:n] do
    out := out.push (payload.get! i ^^^ mask[i % 4]!)
  return out

private def wsfRecv (conn : Runtime.Conn) :
    Task.EAsync IO.Error (Option (Option ByteArray)) :=
  Runtime.Io.recvStall conn (Std.Time.Millisecond.Offset.ofNat 3000) 65536

private partial def wsfReadUntil (conn : Runtime.Conn) (state : WsRawState)
    (ready : WsRawState → Bool) (fuel : Nat) :
    Task.EAsync IO.Error WsRawState := do
  if ready state then return state
  if fuel == 0 then return state
  match ← wsfRecv conn with
  | none => return state
  | some none => return state
  | some (some bytes) =>
    match wsRawFeed state bytes with
    | .error message => throw (IO.userError message)
    | .ok next => wsfReadUntil conn next ready (fuel - 1)

private partial def wsfReadHeader (conn : Runtime.Conn) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (String × ByteArray) := do
  let text := (String.fromUTF8? acc).getD ""
  if text.contains "\r\n\r\n" then
    let head := (text.splitOn "\r\n\r\n").headD ""
    let headerBytes := (head ++ "\r\n\r\n").toUTF8
    return (head, acc.extract headerBytes.size acc.size)
  if fuel == 0 then
    throw (IO.userError "the WebSocket Upgrade response head did not arrive")
  match ← wsfRecv conn with
  | none => throw (IO.userError "the WebSocket Upgrade response head stalled")
  | some none =>
    throw (IO.userError "the WebSocket Upgrade response ended before its head")
  | some (some bytes) => wsfReadHeader conn (acc ++ bytes) (fuel - 1)

private def wsfCount (text needle : String) : Nat :=
  (text.splitOn needle).length - 1

private def wsfStreamText (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD ""

private def wsfPongCount (bytes : ByteArray) : Nat :=
  wsfCount (wsfStreamText bytes) "PONG\r\n"

private def wsfSegmentText (stream : ByteArray) (baseline : Nat) : String :=
  wsfStreamText (stream.extract baseline stream.size)

private def wsfHasSegmentPong (stream : ByteArray) (baseline : Nat) : Bool :=
  (wsfSegmentText stream baseline).contains "PONG\r\n"

private def wsfScenario (broker : Broker) : Task.EAsync IO.Error (List C2Relation) := do
  let conn ← Runtime.Io.connect (Runtime.loopback broker.port) 5000
  let upgrade :=
    s!"GET / HTTP/1.1\r\nHost: 127.0.0.1:{broker.port}\r\nUpgrade: websocket\r\n" ++
      "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" ++
      "Sec-WebSocket-Version: 13\r\n\r\n"
  Runtime.Io.send conn upgrade.toUTF8
  let (head, leftover) ← wsfReadHeader conn ByteArray.empty 64
  if !(head.startsWith "HTTP/1.1 101") then
    throw (IO.userError s!"the WebSocket Upgrade response was not 101: {repr head}")
  let state0 ← match wsRawFeed {} leftover with
    | .error message => throw (IO.userError message)
    | .ok next => pure next
  -- Read the post-upgrade greeting binary frame before sending any protocol.
  let stateInfo ← wsfReadUntil conn state0
    (fun state => (wsfStreamText state.stream).contains "INFO ") 16
  if !((wsfStreamText stateInfo.stream).contains "INFO ") then
    throw (IO.userError "the broker sent no INFO frame after the WebSocket Upgrade")
  let connect :=
    "CONNECT {\"verbose\":false,\"pedantic\":false,\"tls_required\":false," ++
      "\"name\":\"wsf-raw\",\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1}\r\n"
  Runtime.Io.send conn (wsfFrame 0x2 connect.toUTF8)
  Runtime.Io.send conn (wsfFrame 0x2 "PING\r\n".toUTF8)
  let state1 ← wsfReadUntil conn stateInfo
    (fun state => wsfPongCount state.stream ≥ 1) 32
  if wsfPongCount state1.stream < 1 then
    throw (IO.userError "the broker answered no PONG for the raw CONNECT handshake")
  Runtime.Io.send conn (wsfFrame 0x2 "SUB wsf.subject 1\r\nPING\r\n".toUTF8)
  let state2 ← wsfReadUntil conn state1
    (fun state => wsfPongCount state.stream ≥ 2) 32
  if wsfPongCount state2.stream < 2 then
    throw (IO.userError "the broker answered no PONG for the raw SUB setup")
  let expectedMsg := "MSG wsf.subject 1 4\r\nabcd\r\n"
  -- A1: the PUB protocol frame split mid-protocol-header across two binary
  -- WebSocket messages.
  let baseA1 := state2.stream.size
  Runtime.Io.send conn (wsfFrame 0x2 "PUB wsf.subject ".toUTF8)
  wsfLiftIO (brokerSleep 50)
  Runtime.Io.send conn (wsfFrame 0x2 "4\r\nabcd\r\n".toUTF8)
  Runtime.Io.send conn (wsfFrame 0x2 "PING\r\n".toUTF8)
  let stateA1 ← wsfReadUntil conn state2 (fun state => wsfHasSegmentPong state.stream baseA1) 64
  let segmentA1 := wsfSegmentText stateA1.stream baseA1
  let countA1 := wsfCount segmentA1 expectedMsg
  -- A2: the PUB protocol frame split mid-payload.
  let baseA2 := stateA1.stream.size
  Runtime.Io.send conn (wsfFrame 0x2 "PUB wsf.subject 4\r\nab".toUTF8)
  wsfLiftIO (brokerSleep 50)
  Runtime.Io.send conn (wsfFrame 0x2 "cd\r\n".toUTF8)
  Runtime.Io.send conn (wsfFrame 0x2 "PING\r\n".toUTF8)
  let stateA2 ← wsfReadUntil conn stateA1 (fun state => wsfHasSegmentPong state.stream baseA2) 64
  let segmentA2 := wsfSegmentText stateA2.stream baseA2
  let countA2 := wsfCount segmentA2 expectedMsg
  -- B: PUB and PING batched in one binary WebSocket message; the MSG must
  -- precede the PONG in the server's ordered response bytes.
  let baseB := stateA2.stream.size
  Runtime.Io.send conn (wsfFrame 0x2 "PUB wsf.subject 4\r\nabcd\r\nPING\r\n".toUTF8)
  let stateB ← wsfReadUntil conn stateA2 (fun state => wsfHasSegmentPong state.stream baseB) 64
  let segmentB := wsfSegmentText stateB.stream baseB
  let countB := wsfCount segmentB expectedMsg
  let orderedB :=
    match segmentB.splitOn expectedMsg with
    | _ :: after :: _ => after.contains "PONG\r\n"
    | _ => false
  Runtime.Io.closeWait conn
  pure
    [ { name := "a1-mid-header",
        holds := countA1 == 1,
        detail := s!"two binary WS messages splitting the PUB header; the stream after the \
probe baseline carried {countA1} exact MSG frame(s): {repr segmentA1}" },
      { name := "a2-mid-payload",
        holds := countA2 == 1,
        detail := s!"two binary WS messages splitting the PUB payload; the stream after the \
probe baseline carried {countA2} exact MSG frame(s): {repr segmentA2}" },
      { name := "b-pub-ping-order",
        holds := countB == 1 && orderedB,
        detail := s!"one binary WS message batching PUB and PING; the stream after the probe \
baseline carried {countB} exact MSG frame(s), MSG before PONG = {orderedB}: {repr segmentB}" } ]

/-- `wsf`: the raw WebSocket framing-tolerance probes against a real plaintext
WebSocket listener. -/
private def runWsf : IO UInt32 :=
  runBrokerScenario "WSF" "ws" "" "" wsfScenario

/-! ## Client TLS configuration contracts (`TLS10`–`TLS15`)

These contracts drive public `Channel.connect` and `Connection.startOn` over
direct TLS with the client TLS configuration fields: a client certificate and
key for mTLS, a server-name override, the refused insecure-skip-verify switch,
and the per-session certificate and trust-anchor reload path. Every authority,
leaf and client identity is generated into the run's temporary directory by the
pinned OpenSSL; brokers listen on loopback only and are stopped before the
selector returns. -/

/-- Run one `IO` action on the scenario's computation channel. -/
private def tlsTaskIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Sleep on the installed clock. -/
private def tlsSleep (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Runtime.Time.sleep clock
    (Std.Time.Millisecond.Offset.ofNat milliseconds))

/-- Poll an observation at 10 ms spacing until it produces a value or the fuel
runs out. Fuel exhaustion returns `none`, never a value. -/
private partial def tlsPoll {α : Type} (clock : Runtime.Clock) (fuel : Nat)
    (probe : IO (Option α)) : Task.EAsync IO.Error (Option α) := do
  match ← tlsTaskIO probe with
  | some value => pure (some value)
  | none =>
    if fuel == 0 then pure none
    else do
      tlsSleep clock 10
      tlsPoll clock (fuel - 1) probe

/-- Reveal a `Connection.startOn` failure as its typed `Except` value. -/
private def captureConnectionResult {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Close a channel for cleanup without asserting on the close result. -/
private def closeBestEffort (channel : Nats.Transport.LeanIn.Channel) :
    Task.EAsync IO.Error Unit := do
  let _ ← captureOperation (Nats.Transport.LeanIn.Channel.close channel)
  pure ()

/-- Connect one direct-TLS endpoint with a configured `Tls.Config`, preserving
the typed establishment failure. -/
private def connectTlsConfig (port : UInt16)
    (config : Nats.Transport.LeanIn.Tls.Config) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) :=
  captureChannel
    (Nats.Transport.LeanIn.Channel.connect (.tls "127.0.0.1" port config 65536))

/-- A subscriber and publisher on one channel: `CONNECT`, `SUB`, `PUB`, `PING`
and the returned `MSG` frame, with the greeting's parsed connection id. -/
private def selfExchange (channel : Nats.Transport.LeanIn.Channel) (subject : String)
    (tlsRequired : Bool) : Task.EAsync IO.Error (Nats.Info.Info × Nats.Wire.Msg) := do
  let (info, state) ← awaitInfo channel
  sendCommand channel (.connect (connectOptions tlsRequired))
  sendCommand channel (.sub subject none "1")
  sendCommand channel (.pub subject none contractPayload)
  sendCommand channel .ping
  let state ← awaitPong channel state
  match ← awaitFrame channel state (fun frame => match frame with
      | .msg _ => true
      | _ => false) 64 with
  | .error message => throw (IO.userError message)
  | .ok (.msg message, _) => return (info, message)
  | .ok (_, _) => throw (IO.userError "the awaited delivery was not a MSG frame")

/-- Capture the self-subscription exchange's first failure as a value. -/
private def captureSelfExchange (channel : Nats.Transport.LeanIn.Channel)
    (subject : String) (tlsRequired : Bool) :
    Task.EAsync IO.Error
      (Except String (Nats.Info.Info × Nats.Wire.Msg)) := do
  try
    let result ← selfExchange channel subject tlsRequired
    pure (.ok result)
  catch error =>
    pure (.error (toString error))

/-- Create one fixed-validity test certificate authority. -/
private def newTlsTestAuthority (dir : System.FilePath) (stem : String) (cn : String) :
    IO (System.FilePath × System.FilePath) := do
  let key := dir / s!"{stem}-key.pem"
  let cert := dir / s!"{stem}-cert.pem"
  match ← runOpenSsl dir #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
      "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
      "-keyout", key.toString, "-out", cert.toString,
      "-subj", s!"/CN={cn}",
      "-addext", "basicConstraints=critical,CA:TRUE",
      "-addext", "keyUsage=critical,keyCertSign,cRLSign"] with
  | some message =>
      throw (IO.userError s!"openssl could not create the {stem} test CA: {message}")
  | none => pure (cert, key)

/-- Issue one CA-signed leaf carrying the supplied extension block. -/
private def issueTlsTestLeaf (dir : System.FilePath) (stem : String)
    (caCert caKey : System.FilePath) (cn ext : String) :
    IO (System.FilePath × System.FilePath) := do
  let cert := dir / s!"{stem}-cert.pem"
  let key := dir / s!"{stem}-key.pem"
  let csr := dir / s!"{stem}.csr"
  let extPath := dir / s!"{stem}.ext"
  IO.FS.writeFile extPath ext
  match ← runOpenSsl dir #["req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
      "-keyout", key.toString, "-out", csr.toString, "-subj", s!"/CN={cn}"] with
  | some message =>
      throw (IO.userError s!"openssl could not create the {stem} leaf key and request: {message}")
  | none =>
      match ← runOpenSsl dir #["x509", "-req", "-in", csr.toString,
          "-CA", caCert.toString, "-CAkey", caKey.toString,
          "-CAserial", (dir / s!"{stem}.srl").toString, "-CAcreateserial",
          "-sha256", "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
          "-extfile", extPath.toString, "-out", cert.toString] with
      | some message =>
          throw (IO.userError s!"openssl could not sign the {stem} leaf: {message}")
      | none =>
          match ← runOpenSsl dir #["verify", "-CAfile", caCert.toString, cert.toString] with
          | some message =>
              throw (IO.userError
                s!"the {stem} leaf did not verify against its test CA: {message}")
          | none => pure (cert, key)

/-- The server-authentication extension block for a leaf carrying `san`. -/
private def serverLeafExt (san : String) : String :=
  "basicConstraints=critical,CA:FALSE\n" ++
  "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
  "extendedKeyUsage=serverAuth\n" ++
  s!"subjectAltName={san}\n"

/-- The client-authentication extension block for a client leaf. -/
private def clientLeafExt : String :=
  "basicConstraints=critical,CA:FALSE\n" ++
  "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
  "extendedKeyUsage=clientAuth\n"

/-- Read the RFC 2253 subject of a generated certificate as OpenSSL prints it. -/
private def certSubjectRfc2253 (cert : System.FilePath) : IO String := do
  let outcome ← IO.Process.output {
    cmd := "openssl"
    args := #["x509", "-in", cert.toString, "-noout", "-subject", "-nameopt", "RFC2253"]
    stdin := .null }
  if outcome.exitCode != 0 then
    throw (IO.userError
      s!"openssl could not read the certificate subject: {outcome.stderr.trimAscii.toString}")
  let line := outcome.stdout.trimAscii.toString
  pure (match line.splitOn "subject=" with
    | _ :: after :: _ => after.trimAscii.toString
    | _ => line)

/-- A `tls` configuration block carrying extra listener fields. -/
private def tlsBlockWithFields (certFile keyFile : System.FilePath) (fields : String) :
    String :=
  "tls {\n  cert_file: \"" ++ certFile.toString ++ "\"\n  key_file: \"" ++
    keyFile.toString ++ "\"\n" ++ fields ++ "}\n"

/-- Run `action` against a freshly started loopback broker with the given TLS
configuration block, stopping the server on every exit. -/
private def withConfiguredTlsBroker {α : Type} (tlsConfig : String)
    (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath
      ("host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
        "log_file: \"" ++ logFile.toString ++ "\"\n" ++ tlsConfig)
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
      let port ← waitForPort directory logFile child (schemeUrlPrefix "tls") 1500
      action { port, log, stop }
    finally
      stop

/-- The exact wording the TLS layer reports when the peer required a client
certificate the session did not present. -/
private def clientCertRequiredText : String :=
  "the TLS peer required a client certificate the session did not present"

/-- The exact wording the TLS layer reports for a chain that did not verify. -/
private def chainRefusalTextC : String :=
  "the server's certificate chain did not verify"

/-- The exact wording the TLS layer reports for a refused insecure-skip-verify
switch. -/
private def insecureRefusalText : String :=
  "the insecure-skip-verify switch is not supported: the pinned TLS session always verifies the server certificate and name"

/-- The exact wording the TLS layer reports for a client certificate/key pair
with only one side supplied. -/
private def clientPairText : String :=
  "the TLS client certificate and private key must be supplied together"

/-- The exact wording the TLS layer reports for a certificate naming another
endpoint name. -/
private def hostMismatchText (host : String) : String :=
  s!"the server's certificate does not match {host}"

/-- How the absent-client-certificate attempt ended. -/
private inductive TlsClientCertAbsence where
  | establishmentRefused (message : String)
  | otherEstablishment (rendered : String)
  | operationRefused (message : String)
  | otherOperation (rendered : String)
  | exchangeCompleted

private def renderClientCertAbsence : TlsClientCertAbsence → String
  | .establishmentRefused message => s!"Error.tls (.connect {repr message})"
  | .otherEstablishment rendered => s!"another establishment failure: {rendered}"
  | .operationRefused message => s!"OperationError.transport (.io {repr message})"
  | .otherOperation rendered => s!"another operation failure: {rendered}"
  | .exchangeCompleted => "an exchange completed (a PONG arrived)"

private partial def readAbsencePong (channel : Nats.Transport.LeanIn.Channel)
    (buffer : ByteArray) (pending : List Nats.Wire.ServerMessage) (fuel : Nat) :
    Task.EAsync IO.Error TlsClientCertAbsence := do
  match pending.find? (fun frame => match frame with | .pong => true | _ => false) with
  | some _ => pure .exchangeCompleted
  | none =>
    if fuel == 0 then
      pure (.otherOperation
        "the client observed no PONG and no refusal within the read budget")
    else
      match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
      | .error (.transport (.io message)) => pure (.operationRefused message)
      | .error error => pure (.otherOperation (renderOperationError error))
      | .ok none =>
          pure (.otherOperation "the channel ended before a PONG or a refusal")
      | .ok (some bytes) =>
          match decodeFrames (buffer ++ bytes) [] with
          | .error message =>
              pure (.otherOperation s!"the channel bytes did not decode: {message}")
          | .ok (frames, rest) =>
              readAbsencePong channel rest (pending ++ frames) (fuel - 1)

/-- Try a direct-TLS endpoint without a client identity and classify the first
public failure (or unexpected completion) it produces. -/
private def attemptAbsentCertExchange (port : UInt16)
    (config : Nats.Transport.LeanIn.Tls.Config) :
    Task.EAsync IO.Error TlsClientCertAbsence := do
  match ← connectTlsConfig port config with
  | .error (.tls (.connect message)) => pure (.establishmentRefused message)
  | .error error => pure (.otherEstablishment (renderChannelError error))
  | .ok channel => do
      match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
      | .error (.transport (.io message)) => do
          closeBestEffort channel
          pure (.operationRefused message)
      | .error error => do
          closeBestEffort channel
          pure (.otherOperation (renderOperationError error))
      | .ok none => do
          closeBestEffort channel
          pure (.otherOperation "the channel ended before its preface or a refusal")
      | .ok (some _preface) =>
          match ← captureOperation
              (Nats.Transport.LeanIn.Channel.write channel (Nats.Wire.encode .ping)) with
          | .error (.transport (.io message)) => do
              closeBestEffort channel
              pure (.operationRefused message)
          | .error error => do
              closeBestEffort channel
              pure (.otherOperation (renderOperationError error))
          | .ok () => do
              let result ← readAbsencePong channel ByteArray.empty [] 8
              closeBestEffort channel
              pure result

private def tls10AbsentRelations (absent : TlsClientCertAbsence) : List C2Relation :=
  let exact := match absent with
    | .establishmentRefused message => message == clientCertRequiredText
    | .operationRefused message => message == clientCertRequiredText
    | _ => false
  let completed := match absent with
    | .exchangeCompleted => true
    | _ => false
  [ { name := "absent-cert-refused", holds := exact,
      detail := s!"the endpoint without a client certificate produced \
{renderClientCertAbsence absent}; expected the exact wording {repr clientCertRequiredText}" },
    { name := "absent-cert-no-exchange", holds := !completed,
      detail := s!"the endpoint without a client identity produced \
{renderClientCertAbsence absent}; no NATS exchange completed = {!completed}" } ]

private def tls10Scenario (broker : Broker) (serverCa clientCert clientKey : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let subject := "l1a.tls10.mtls"
  let mtlsConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, clientCertFile := some clientCert,
      clientKeyFile := some clientKey }
  let absent ← attemptAbsentCertExchange broker.port { caFile := some serverCa }
  match ← connectTlsConfig broker.port mtlsConfig with
  | .error error => do
      tlsTaskIO (brokerSleep 150)
      let rows ← tlsTaskIO (do return traceRows (← broker.log))
      let noTraceConnect := !rows.any TraceRow.connect
      pure ([
        { name := "mtls-accepted-connect", holds := false,
          detail := s!"the public Channel.connect returned {renderChannelError error}" },
        { name := "mtls-accepted-exchange", holds := false,
          detail := "no accepted mTLS channel existed for the exchange" },
        { name := "mtls-handshake-before-connect", holds := false,
          detail := "no accepted mTLS connection reached the broker" },
        { name := "mtls-broker-only-accepted", holds := noTraceConnect,
          detail := s!"after the refused accepted call the broker trace carried a CONNECT row: \
{!noTraceConnect}" }] ++ tls10AbsentRelations absent)
  | .ok channel => do
      let exchange ← captureSelfExchange channel subject true
      match exchange with
      | .error message => do
          closeBestEffort channel
          tlsTaskIO (brokerSleep 150)
          let rows ← tlsTaskIO (do return traceRows (← broker.log))
          pure ([
            { name := "mtls-accepted-connect", holds := true,
              detail := "the public Channel.connect returned the mTLS channel" },
            { name := "mtls-accepted-exchange", holds := false,
              detail := s!"the mTLS exchange failed: {message}" },
            { name := "mtls-handshake-before-connect", holds := false,
              detail := "the mTLS exchange did not complete" },
            { name := "mtls-broker-only-accepted", holds := !rows.any TraceRow.connect,
              detail := s!"the broker trace carried no parsed CONNECT for the completed call: \
{rows.any TraceRow.connect}" }] ++ tls10AbsentRelations absent)
      | .ok (info, message) => do
          closeQuietly "TLS10 client" channel
          tlsTaskIO (brokerSleep 150)
          let cid := info.clientId.getD 0
          let ready := fun (rows : List TraceRow) =>
            let bound := rowsOf rows cid
            bound.any TraceRow.tlsComplete && bound.any TraceRow.connect &&
              bound.any TraceRow.msg && rows.any (fun row => (row.pub).isSome)
          let rows ← tlsTaskIO (pollTrace broker ready 3000)
          let bound := rowsOf rows cid
          let handshakeIdx := firstIndexOf bound TraceRow.tlsComplete
          let connectIdx := firstIndexOf bound TraceRow.connect
          let handshakeFirst := match handshakeIdx, connectIdx with
            | some handshake, some connect => decide (handshake < connect)
            | _, _ => false
          let connectRows := rows.filter TraceRow.connect
          let otherRows := rows.filter (fun row => !(row.cid == cid))
          let otherCommand := otherRows.any (fun row =>
            row.connect || row.sub || row.msg || (row.pub).isSome ||
              row.text == "->> [PONG]")
          let onlyAccepted := connectRows.length == 1 &&
            connectRows.all (fun row => row.cid == cid) && !otherCommand
          let bodyOk := message.payload.toByteArray == contractPayload
          let subjectOk := String.fromUTF8? message.subject.toByteArray == some subject
          let exchangeRelation : C2Relation :=
            { name := "mtls-accepted-exchange", holds := bodyOk && subjectOk,
              detail := s!"the mTLS channel's MSG carried \
{renderBytes message.payload.toByteArray} on \
{repr (String.fromUTF8? message.subject.toByteArray)}; published \
{renderBytes contractPayload} on {repr (some subject)}" }
          pure ([
            { name := "mtls-accepted-connect", holds := true,
              detail := "the public Channel.connect returned the mTLS channel" },
            exchangeRelation,
            { name := "mtls-handshake-before-connect", holds := handshakeFirst,
              detail := s!"on accepted connection {cid} the broker completed TLS at index \
{handshakeIdx} and parsed CONNECT at index {connectIdx}" },
            { name := "mtls-broker-only-accepted", holds := onlyAccepted,
              detail := s!"the broker trace has {connectRows.length} CONNECT row(s), all on \
connection {cid} = {connectRows.all (fun row => row.cid == cid)}; other connections carry \
commands = {otherCommand}" }] ++ tls10AbsentRelations absent)

private def runTls10 : IO UInt32 := do
  if !(← checkC2OpenSsl "TLS10") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (serverCa, serverCaKey) ← newTlsTestAuthority dir "tls10-server" "tls10-server-ca"
      let (clientCa, clientCaKey) ← newTlsTestAuthority dir "tls10-client" "tls10-client-ca"
      let (serverCert, serverKey) ← issueTlsTestLeaf dir "tls10-server-leaf"
        serverCa serverCaKey "127.0.0.1" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      let (clientCert, clientKey) ← issueTlsTestLeaf dir "tls10-client-leaf"
        clientCa clientCaKey "tls10-client" clientLeafExt
      let tlsConfig := tlsBlockWithFields serverCert serverKey
        ("  ca_file: \"" ++ clientCa.toString ++ "\"\n  verify: true\n")
      withConfiguredTlsBroker tlsConfig fun broker => do
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let outcome ← Runtime.run executor
          (tls10Scenario broker serverCa clientCert clientKey)
        stopRuntime "TLS10"
        match outcome with
        | .error error =>
            IO.eprintln s!"TLS10|setup|{error}"
            (← IO.getStdout).flush
            return 2
        | .ok relations => reportC2 "TLS10" relations
  catch error =>
    IO.eprintln s!"TLS10|setup|{error}"
    (← IO.getStdout).flush
    return 2

/-- The TLS11 material: the two pair-only configurations, the three malformed or
mismatched configurations, the trusted control and the peer's expected subject. -/
private structure Tls11Material where
  certOnly : Nats.Transport.LeanIn.Tls.Config
  keyOnly : Nats.Transport.LeanIn.Tls.Config
  malformedCert : Nats.Transport.LeanIn.Tls.Config
  malformedKey : Nats.Transport.LeanIn.Tls.Config
  mismatch : Nats.Transport.LeanIn.Tls.Config
  trusted : Nats.Transport.LeanIn.Tls.Config
  expectedSubject : String
  reply : ByteArray

private def tlsPairRefusalRelation (name : String)
    (result : Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) :
    C2Relation :=
  match result with
  | .error (.tls .clientIdentityPair) =>
      let message := Nats.Transport.LeanIn.Tls.Error.message .clientIdentityPair
      { name := name, holds := message == clientPairText,
        detail := s!"the public Channel.connect returned Error.tls (.clientIdentityPair); \
message {repr message}, expected {repr clientPairText}" }
  | .error error =>
      { name := name, holds := false,
        detail := s!"the public Channel.connect returned {renderChannelError error}, expected \
Error.tls (.clientIdentityPair)" }
  | .ok _ =>
      { name := name, holds := false,
        detail := "the public Channel.connect returned a channel, expected \
Error.tls (.clientIdentityPair)" }

private partial def awaitPeerNewConnections (clock : Runtime.Clock) (fuel : Nat)
    (peer : ChannelPeers.TlsServerPeer)
    (before : Array ChannelPeers.TlsServerConnection) :
    Task.EAsync IO.Error (Array ChannelPeers.TlsServerConnection) := do
  let conns ← tlsTaskIO peer.trace
  let fresh := conns.filter (fun conn =>
    !(before.toList.any (fun prev => prev.id == conn.id)))
  if fresh.size > 0 && fresh.toList.all (fun conn => conn.finished) then pure fresh
  else if fuel == 0 then pure fresh
  else do
    tlsSleep clock 10
    awaitPeerNewConnections clock (fuel - 1) peer before

private def tls11MalformedRelation (name : String) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsServerPeer) (port : UInt16)
    (config : Nats.Transport.LeanIn.Tls.Config) (expected : String) :
    Task.EAsync IO.Error C2Relation := do
  let before ← tlsTaskIO peer.trace
  let result ← connectTlsConfig port config
  match result with
  | .ok channel => do
      closeBestEffort channel
      pure { name := name, holds := false,
             detail := "the public Channel.connect unexpectedly established a TLS channel" }
  | .error error => do
      let typedOk := match error with
        | .tls (.connect message) => message == expected
        | _ => false
      let fresh ← awaitPeerNewConnections clock 100 peer before
      let noHello := fresh.toList.all (fun conn =>
        conn.bytesReceived == 0 && !conn.handshakeCompleted)
      let observed := fresh.toList.map (fun conn =>
        s!"connection {conn.id}: {conn.bytesReceived} TLS bytes, handshake \
{conn.handshakeCompleted}")
      pure { name := name, holds := typedOk && noHello,
             detail := s!"the public Channel.connect returned {renderChannelError error}, \
expected Error.tls (.connect {repr expected}); after the greeting the peer recorded \
{String.intercalate ", " observed}" }

private def tlsPeerExchange (tag : String) (channel : Nats.Transport.LeanIn.Channel)
    (request reply : ByteArray) :
    Task.EAsync IO.Error (Except String ByteArray) := do
  match ← captureOperation (Nats.Transport.LeanIn.Channel.write channel request) with
  | .error error =>
      pure (.error s!"{tag}: the public Channel.write failed \
({renderOperationError error})")
  | .ok () =>
      match ← readChunksUntil channel reply.size (#[]) 0 64 with
      | .error message => pure (.error s!"{tag}: {message}")
      | .ok chunks =>
          pure (.ok (chunks.foldl (fun acc chunk => acc.append chunk) ByteArray.empty))

private def awaitTlsPeerConnection (clock : Runtime.Clock) (fuel : Nat)
    (peer : ChannelPeers.TlsServerPeer) (id : Nat)
    (predicate : ChannelPeers.TlsServerConnection → Bool) :
    Task.EAsync IO.Error (Option ChannelPeers.TlsServerConnection) := do
  let probe : IO (Option ChannelPeers.TlsServerConnection) := do
    let conns ← peer.trace
    match conns.find? (fun conn => conn.id == id) with
    | some conn => if predicate conn then pure (some conn) else pure none
    | none => pure none
  tlsPoll clock fuel probe

private def tls11TrustedRelations (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsServerPeer) (port : UInt16)
    (material : Tls11Material) :
    Task.EAsync IO.Error (List C2Relation) := do
  let before ← tlsTaskIO peer.trace
  match ← connectTlsConfig port material.trusted with
  | .error error =>
      pure [ { name := "trusted-control", holds := false,
               detail := s!"the trusted matching control returned \
{renderChannelError error}" } ]
  | .ok channel => do
      drainPreface channel ChannelPeers.tlsServerPeerInfoLine
      let request := "TLS11/trusted-request".toUTF8
      let exchanged ← tlsPeerExchange "TLS11 trusted" channel request material.reply
      closeQuietly "TLS11 trusted control" channel
      let id := before.size + 1
      let connOpt ← awaitTlsPeerConnection clock 500 peer id (fun conn =>
        conn.handshakeCompleted && conn.peerSubject.isSome &&
          conn.appRequests.size >= 1 && conn.finished)
      match exchanged, connOpt with
      | .ok replyBytes, some conn =>
          let subjectOk := conn.peerSubject == some material.expectedSubject
          let replyOk := replyBytes == material.reply
          let requestOk := conn.appRequests.toList.any (fun chunk => chunk == request)
          pure [
            { name := "trusted-control-handshake", holds := subjectOk && requestOk,
              detail := s!"connection {conn.id} completed the mTLS handshake; \
peerSubject = {repr conn.peerSubject}, expected {repr (some material.expectedSubject)}; \
parsed requests = {conn.appRequests.size}" },
            { name := "trusted-control-exchange", holds := replyOk,
              detail := s!"the caller read {renderBytes replyBytes}, the peer sent \
{renderBytes material.reply}" } ]
      | .error message, _ =>
          pure [ { name := "trusted-control-handshake", holds := false,
                   detail := s!"the trusted exchange failed: {message}" },
                 { name := "trusted-control-exchange", holds := false,
                   detail := s!"the trusted exchange failed: {message}" } ]
      | _, none =>
          pure [ { name := "trusted-control-handshake", holds := false,
                   detail := s!"the peer recorded no completed mTLS connection {id}" },
                 { name := "trusted-control-exchange", holds := false,
                   detail := s!"the peer recorded no completed mTLS connection {id}" } ]

private def tls11PairBody (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (countPeer : ChannelPeers.TcpControlPeer) (material : Tls11Material) :
    Task.EAsync IO.Error (List C2Relation) := do
  let _ ← Task.MonadAsync.spawn (countPeer.serve hooks)
  let certOnlyResult ← connectTlsConfig countPeer.port material.certOnly
  match certOnlyResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let keyOnlyResult ← connectTlsConfig countPeer.port material.keyOnly
  match keyOnlyResult with | .ok ch => closeBestEffort ch | _ => pure ()
  tlsSleep clock 100
  let countTrace ← tlsTaskIO countPeer.trace
  let pairRelations : List C2Relation := [
    tlsPairRefusalRelation "identity-pair-certificate" certOnlyResult,
    tlsPairRefusalRelation "identity-pair-key" keyOnlyResult,
    { name := "identity-pair-zero-accepts", holds := countTrace.acceptedId == 0,
      detail := s!"the counting listener accepted {countTrace.acceptedId} connection(s) \
before the pair-only calls returned" } ]
  let controlResult ← captureChannel
    (Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" countPeer.port 3))
  match controlResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let controlAccepted ← tlsPoll clock 200 (do
    let trace ← countPeer.trace
    if trace.acceptedId >= 1 then pure (some trace.acceptedId) else pure none)
  let controlRelation : C2Relation :=
    { name := "counting-listener-control",
      holds := controlAccepted.isSome,
      detail := s!"after one public TCP connection the counting listener recorded \
{repr controlAccepted}" }
  pure (pairRelations ++ [controlRelation])

private def tls11PeerBody (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsServerPeer) (material : Tls11Material) :
    Task.EAsync IO.Error (List C2Relation) := do
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let malformedCertRel ← tls11MalformedRelation "malformed-certificate-refused" clock peer
    peer.port material.malformedCert
    "the TLS session could not load the configured client certificate"
  let malformedKeyRel ← tls11MalformedRelation "malformed-key-refused" clock peer
    peer.port material.malformedKey
    "the TLS session could not load the configured client private key"
  let mismatchRel ← tls11MalformedRelation "mismatched-key-refused" clock peer
    peer.port material.mismatch
    "the TLS client private key does not match the client certificate"
  let trustedRels ← tls11TrustedRelations clock peer peer.port material
  pure ([malformedCertRel, malformedKeyRel, mismatchRel] ++ trustedRels)

private def runTls11 : IO UInt32 := do
  if !(← checkC2OpenSsl "TLS11") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (serverCa, serverCaKey) ← newTlsTestAuthority dir "tls11-server" "tls11-server-ca"
      let (clientCa, clientCaKey) ← newTlsTestAuthority dir "tls11-client" "tls11-client-ca"
      let (serverCert, serverKey) ← issueTlsTestLeaf dir "tls11-server-leaf"
        serverCa serverCaKey "127.0.0.1" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      let (clientCert, clientKey) ← issueTlsTestLeaf dir "tls11-client-leaf"
        clientCa clientCaKey "tls11-client" clientLeafExt
      let (_, otherKey) ← issueTlsTestLeaf dir "tls11-other-leaf"
        clientCa clientCaKey "tls11-other-client" clientLeafExt
      let malformedCert := dir / "tls11-malformed-cert.pem"
      let malformedKey := dir / "tls11-malformed-key.pem"
      IO.FS.writeFile malformedCert "not a PEM certificate\n"
      IO.FS.writeFile malformedKey "not a PEM private key\n"
      let expectedSubject ← certSubjectRfc2253 clientCert
      let reply := "TLS11/reply".toUTF8
      let caConfig := some serverCa
      let material : Tls11Material := {
        certOnly := { caFile := caConfig, clientCertFile := some clientCert }
        keyOnly := { caFile := caConfig, clientKeyFile := some clientKey }
        malformedCert := { caFile := caConfig, clientCertFile := some malformedCert, clientKeyFile := some clientKey }
        malformedKey := { caFile := caConfig, clientCertFile := some clientCert, clientKeyFile := some malformedKey }
        mismatch := { caFile := caConfig, clientCertFile := some clientCert, clientKeyFile := some otherKey }
        trusted := { caFile := caConfig, clientCertFile := some clientCert, clientKeyFile := some clientKey }
        expectedSubject := expectedSubject
        reply := reply }
      -- The runtime shim serves one loopback listener at a time, so the counting
      -- listener phase and the Tls.Server peer phase run sequentially.
      let pairRels ← do
        let hooks ← Runtime.Hooks.new
        let clock := Runtime.Clock.live hooks
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let (_, outcome) ← runOrCleanUp [stopRuntime "TLS11 pair"]
          (runOnOwnerLoop executor
            (ChannelPeers.TcpControlPeer.start 1 ByteArray.empty) fun countPeer =>
              tls11PairBody hooks clock countPeer material)
        cleanUpSteps [stopRuntime "TLS11 pair"]
        match outcome with
        | .error error => throw (IO.userError s!"TLS11 pair phase: {error}")
        | .ok relations => pure relations
      let peerRels ← do
        let hooks ← Runtime.Hooks.new
        let clock := Runtime.Clock.live hooks
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let (peer, outcome) ← runOrCleanUp [stopRuntime "TLS11 peer"]
          (runOnOwnerLoop executor
            (ChannelPeers.TlsServerPeer.start serverCert serverKey clientCa reply) fun peer =>
              tls11PeerBody hooks clock peer material)
        cleanUpSteps [stopRuntime "TLS11 peer", peer.shutdown]
        match outcome with
        | .error error => throw (IO.userError s!"TLS11 peer phase: {error}")
        | .ok relations => pure relations
      reportC2 "TLS11" (pairRels ++ peerRels)
  catch error =>
    IO.eprintln s!"TLS11|setup|{error}"
    (← IO.getStdout).flush
    return 2

private def tlsHostnameRefusalRelation (name : String) (host : String)
    (result : Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) :
    C2Relation :=
  let expected := hostMismatchText host
  match result with
  | .error (.tls (.connect message)) =>
      { name := name, holds := message == expected,
        detail := s!"the public Channel.connect returned Error.tls (.connect {repr message}); \
expected {repr expected}" }
  | .error error =>
      { name := name, holds := false,
        detail := s!"the public Channel.connect returned {renderChannelError error}; expected \
Error.tls (.connect {repr expected})" }
  | .ok _ =>
      { name := name, holds := false,
        detail := "the public Channel.connect returned a channel; expected \
Error.tls (.connect hostname mismatch)" }

private def tls12Scenario (broker : Broker) (caCert : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let overrideConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some caCert, serverName := some "nats.test.invalid" }
  let wrongConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some caCert, serverName := some "other.test.invalid" }
  let defaultConfig : Nats.Transport.LeanIn.Tls.Config := { caFile := some caCert }
  let defaultResult ← connectTlsConfig broker.port defaultConfig
  match defaultResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let wrongResult ← connectTlsConfig broker.port wrongConfig
  match wrongResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let refusalRelations : List C2Relation := [
    tlsHostnameRefusalRelation "default-name-refused" "127.0.0.1" defaultResult,
    tlsHostnameRefusalRelation "wrong-override-refused" "other.test.invalid" wrongResult ]
  match ← connectTlsConfig broker.port overrideConfig with
  | .error error =>
      tlsTaskIO (brokerSleep 150)
      let rows ← tlsTaskIO (do return traceRows (← broker.log))
      pure (refusalRelations ++ [
        { name := "override-accepted", holds := false,
          detail := s!"the public Channel.connect returned {renderChannelError error}" },
        { name := "override-exchange", holds := false,
          detail := "no accepted override channel existed for the exchange" },
        { name := "override-handshake-before-connect", holds := false,
          detail := "no accepted override connection reached the broker" },
        { name := "only-override-connect", holds := !rows.any TraceRow.connect,
          detail := s!"the broker trace carried a CONNECT row for a refused override: \
{rows.any TraceRow.connect}" } ])
  | .ok channel =>
      let subject := "l1a.tls12.name"
      let exchange ← captureSelfExchange channel subject true
      match exchange with
      | .error message => do
          closeBestEffort channel
          pure (refusalRelations ++ [
            { name := "override-accepted", holds := true,
              detail := "the public Channel.connect returned the override channel" },
            { name := "override-exchange", holds := false,
              detail := s!"the override exchange failed: {message}" },
            { name := "override-handshake-before-connect", holds := false,
              detail := "the override exchange did not complete" },
            { name := "only-override-connect", holds := false,
              detail := "the trace could not be bound to a completed override exchange" } ])
      | .ok (info, message) => do
          closeQuietly "TLS12 override" channel
          let cid := info.clientId.getD 0
          let ready := fun (rows : List TraceRow) =>
            let bound := rowsOf rows cid
            bound.any TraceRow.tlsComplete && bound.any TraceRow.connect
          let rows ← tlsTaskIO (pollTrace broker ready 3000)
          let bound := rowsOf rows cid
          let handshakeIdx := firstIndexOf bound TraceRow.tlsComplete
          let connectIdx := firstIndexOf bound TraceRow.connect
          let handshakeFirst := match handshakeIdx, connectIdx with
            | some handshake, some connect => decide (handshake < connect)
            | _, _ => false
          let connectRows := rows.filter TraceRow.connect
          let bodyOk := message.payload.toByteArray == contractPayload
          let subjectOk := String.fromUTF8? message.subject.toByteArray == some subject
          pure (refusalRelations ++ [
            { name := "override-accepted", holds := true,
              detail := "the public Channel.connect returned the override channel at \
127.0.0.1 verified as nats.test.invalid" },
            { name := "override-exchange", holds := bodyOk && subjectOk,
              detail := s!"the override channel's MSG carried \
{renderBytes message.payload.toByteArray} on \
{repr (String.fromUTF8? message.subject.toByteArray)}" },
            { name := "override-handshake-before-connect", holds := handshakeFirst,
              detail := s!"on accepted connection {cid} the broker completed TLS at index \
{handshakeIdx} and parsed CONNECT at index {connectIdx}" },
            { name := "only-override-connect", holds := connectRows.length == 1 &&
                connectRows.all (fun row => row.cid == cid),
              detail := s!"the broker trace has {connectRows.length} CONNECT row(s), all on \
connection {cid} = {connectRows.all (fun row => row.cid == cid)}" } ])

private def runTls12 : IO UInt32 := do
  if !(← checkC2OpenSsl "TLS12") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (caCert, caKey) ← newTlsTestAuthority dir "tls12" "tls12-server-ca"
      let (serverCert, serverKey) ← issueTlsTestLeaf dir "tls12-server-leaf"
        caCert caKey "nats.test.invalid" (serverLeafExt "DNS:nats.test.invalid")
      let tlsConfig := tlsBlockWithFields serverCert serverKey ""
      withConfiguredTlsBroker tlsConfig fun broker => do
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let outcome ← Runtime.run executor (tls12Scenario broker caCert)
        stopRuntime "TLS12"
        match outcome with
        | .error error =>
            IO.eprintln s!"TLS12|setup|{error}"
            (← IO.getStdout).flush
            return 2
        | .ok relations => reportC2 "TLS12" relations
  catch error =>
    IO.eprintln s!"TLS12|setup|{error}"
    (← IO.getStdout).flush
    return 2

private def tls13Scenario (executor : Runtime.Executor 1024)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (countPeer : ChannelPeers.TcpControlPeer)
    (trustedBroker untrustedBroker : Broker)
    (trustedCa : System.FilePath) : Task.EAsync IO.Error (List C2Relation) := do
  let _ ← Task.MonadAsync.spawn (countPeer.serve hooks)
  let insecureConfig : Nats.Transport.LeanIn.Tls.Config := { insecureSkipVerify := true }
  let channelResult ← connectTlsConfig countPeer.port insecureConfig
  match channelResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let connectionResult ← captureConnectionResult
    (Nats.Transport.LeanIn.Connection.startOn executor
      { endpoint := .tls "127.0.0.1" countPeer.port insecureConfig 65536,
        connectTimeoutMs := 5000 })
  match connectionResult with
  | .ok connection =>
      let _ ← captureConnectionResult
        (Nats.Transport.LeanIn.Connection.close connection)
      pure ()
  | .error _ => pure ()
  tlsSleep clock 100
  let countTrace ← tlsTaskIO countPeer.trace
  let channelTyped := match channelResult with
    | .error (.tls .insecureSkipVerify) => true
    | _ => false
  let connectionTyped := match connectionResult with
    | .error (.tls .insecureSkipVerify) => true
    | _ => false
  let messageOk := Nats.Transport.LeanIn.Tls.Error.message .insecureSkipVerify ==
      insecureRefusalText &&
    Nats.Transport.LeanIn.ConnectionError.message (.tls .insecureSkipVerify) ==
      insecureRefusalText
  let channelDetail := match channelResult with
    | .error error => renderChannelError error
    | .ok _ => "the call returned a channel"
  let connectionDetail := match connectionResult with
    | .error error => error.message
    | .ok _ => "the call returned a connection"
  let controlResult ← captureChannel
    (Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" countPeer.port 3))
  match controlResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let controlAccepted ← tlsPoll clock 200 (do
    let trace ← countPeer.trace
    if trace.acceptedId >= 1 then pure (some trace.acceptedId) else pure none)
  let trustedConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some trustedCa, insecureSkipVerify := false }
  let trustedResult ← connectTlsConfig trustedBroker.port trustedConfig
  let trustedRelations ← match trustedResult with
    | .error error =>
        pure [
          { name := "default-false-accepted", holds := false,
            detail := s!"the trusted endpoint with insecureSkipVerify := false returned \
{renderChannelError error}" },
          { name := "default-false-exchange", holds := false,
            detail := "no accepted trusted channel existed for the exchange" },
          { name := "default-false-handshake-before-connect", holds := false,
            detail := "no accepted trusted connection reached the broker" } ]
    | .ok channel =>
        let exchange ← captureSelfExchange channel "l1a.tls13.trusted" true
        match exchange with
        | .error message => do
            closeBestEffort channel
            pure [
              { name := "default-false-accepted", holds := true,
                detail := "the trusted endpoint with insecureSkipVerify := false returned a \
channel" },
              { name := "default-false-exchange", holds := false,
                detail := s!"the trusted exchange failed: {message}" },
              { name := "default-false-handshake-before-connect", holds := false,
                detail := "the trusted exchange did not complete" } ]
        | .ok (info, message) => do
            closeQuietly "TLS13 trusted" channel
            let cid := info.clientId.getD 0
            let rows ← tlsTaskIO (pollTrace trustedBroker (fun rows =>
              let bound := rowsOf rows cid
              bound.any TraceRow.tlsComplete && bound.any TraceRow.connect) 3000)
            let bound := rowsOf rows cid
            let handshakeIdx := firstIndexOf bound TraceRow.tlsComplete
            let connectIdx := firstIndexOf bound TraceRow.connect
            let handshakeFirst := match handshakeIdx, connectIdx with
              | some handshake, some connect => decide (handshake < connect)
              | _, _ => false
            let bodyOk := message.payload.toByteArray == contractPayload
            let subjectOk :=
              String.fromUTF8? message.subject.toByteArray == some "l1a.tls13.trusted"
            pure [
              { name := "default-false-accepted", holds := true,
                detail := "the trusted endpoint with insecureSkipVerify := false returned a \
channel" },
              { name := "default-false-exchange", holds := bodyOk && subjectOk,
                detail := s!"the trusted channel's MSG carried \
{renderBytes message.payload.toByteArray} on \
{repr (String.fromUTF8? message.subject.toByteArray)}" },
              { name := "default-false-handshake-before-connect", holds := handshakeFirst,
                detail := s!"on accepted connection {cid} the broker completed TLS at index \
{handshakeIdx} and parsed CONNECT at index {connectIdx}" } ]
  let untrustedConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some trustedCa, insecureSkipVerify := false }
  let untrustedResult ← connectTlsConfig untrustedBroker.port untrustedConfig
  match untrustedResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let untrustedRelation : C2Relation := match untrustedResult with
    | .error (.tls (.connect message)) =>
        { name := "default-untrusted-refused", holds := message == chainRefusalTextC,
          detail := s!"the untrusted listener with default settings returned Error.tls \
(.connect {repr message}); expected {repr chainRefusalTextC}" }
    | .error error =>
        { name := "default-untrusted-refused", holds := false,
          detail := s!"the untrusted listener returned {renderChannelError error}, expected \
Error.tls (.connect {repr chainRefusalTextC})" }
    | .ok _ =>
        { name := "default-untrusted-refused", holds := false,
          detail := "the untrusted listener returned a channel; default verification accepted \
an unrelated certificate" }
  pure ([
    { name := "channel-insecure-refused", holds := channelTyped,
      detail := s!"the public Channel.connect returned {channelDetail}; expected \
Error.tls .insecureSkipVerify" },
    { name := "connection-insecure-refused", holds := connectionTyped,
      detail := s!"the public Connection.startOn returned {connectionDetail}; expected \
ConnectionError.tls .insecureSkipVerify" },
    { name := "insecure-message-exact", holds := messageOk,
      detail := s!"Tls.Error.message and ConnectionError.message are the expected \
{repr insecureRefusalText}: {messageOk}" },
    { name := "insecure-predial-zero-accepts",
      holds := countTrace.acceptedId == 0 && channelTyped && connectionTyped,
      detail := s!"the counting listener recorded {countTrace.acceptedId} accepted \
connection(s) after both refused calls returned" },
    { name := "counting-listener-control", holds := controlAccepted.isSome,
      detail := s!"after one public TCP connection the counting listener recorded \
{repr controlAccepted}" }] ++ trustedRelations ++ [untrustedRelation])

private def runTls13 : IO UInt32 := do
  if !(← checkC2OpenSsl "TLS13") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (caCert, caKey) ← newTlsTestAuthority dir "tls13" "tls13-server-ca"
      let (serverCert, serverKey) ← issueTlsTestLeaf dir "tls13-server-leaf"
        caCert caKey "127.0.0.1" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      match ← generateC2Certificate "TLS13" dir "untrusted" with
      | none => return 2
      | some (untrustedCert, untrustedKey) =>
        withConfiguredTlsBroker (tlsBlockWithFields serverCert serverKey "") fun trustedBroker =>
          withConfiguredTlsBroker (tlsBlockWithFields untrustedCert untrustedKey "") fun untrustedBroker => do
            let hooks ← Runtime.Hooks.new
            let clock := Runtime.Clock.live hooks
            let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
            let (peer, outcome) ← runOrCleanUp [stopRuntime "TLS13"]
              (runOnOwnerLoop executor
                (ChannelPeers.TcpControlPeer.start 1 ByteArray.empty) fun peer =>
                tls13Scenario executor hooks clock peer trustedBroker untrustedBroker caCert)
            cleanUpSteps [stopRuntime "TLS13"]
            match outcome with
            | .error error =>
                IO.eprintln s!"TLS13|setup|the scenario computation failed: {error}"
                (← IO.getStdout).flush
                return 2
            | .ok relations => reportC2 "TLS13" relations
  catch error =>
    IO.eprintln s!"TLS13|setup|{error}"
    (← IO.getStdout).flush
    return 2

private def tlsReloadFailure (name detail : String) : List C2Relation :=
  [ { name := name, holds := false, detail := detail } ]

private def tls15Body (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (peer : ChannelPeers.TlsServerPeer)
    (caPath certPath keyPath : System.FilePath)
    (ca2Text certBText keyBText : String)
    (subjectA subjectB : String) (reply : ByteArray)
    : Task.EAsync IO.Error (List C2Relation) := do
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some caPath, clientCertFile := some certPath, clientKeyFile := some keyPath }
  match ← connectTlsConfig peer.port config with
  | .error error =>
      pure (tlsReloadFailure "reload-first-connect"
        s!"the first connection with client identity A returned {renderChannelError error}")
  | .ok channel1 => do
      drainPreface channel1 ChannelPeers.tlsServerPeerInfoLine
      let request1 := "TLS15/request-a-1".toUTF8
      let exchange1 ← tlsPeerExchange "TLS15 first" channel1 request1 reply
      let firstConn ← awaitTlsPeerConnection clock 500 peer 1 (fun conn =>
        conn.handshakeCompleted && conn.peerSubject.isSome &&
          conn.appRequests.size >= 1)
      match exchange1, firstConn with
      | .ok reply1, some conn1 =>
          let subjectOk := conn1.peerSubject == some subjectA
          let replyOk := reply1 == reply
          if !subjectOk || !replyOk then
            closeQuietly "TLS15 first" channel1
            pure [
              { name := "reload-first-identity-a", holds := subjectOk,
                detail := s!"connection 1 peerSubject = {repr conn1.peerSubject}, expected \
{repr (some subjectA)}" },
              { name := "reload-first-exchange", holds := replyOk,
                detail := s!"the first caller read {renderBytes reply1}, peer sent \
{renderBytes reply}" } ]
          else do
            -- Rotate the configured client identity files to B.
            tlsTaskIO do
              IO.FS.writeFile certPath certBText
              IO.FS.writeFile keyPath keyBText
            match ← connectTlsConfig peer.port config with
            | .error error =>
                closeQuietly "TLS15 first" channel1
                pure [
                  { name := "reload-first-identity-a", holds := true,
                    detail := s!"connection 1 verified peerSubject = {repr conn1.peerSubject}" },
                  { name := "reload-first-exchange", holds := true,
                    detail := "the first exchange matched the peer's fixed reply" },
                  { name := "reload-new-session-identity-b", holds := false,
                    detail := s!"the new session after rotating the client files returned \
{renderChannelError error}" } ]
            | .ok channel2 => do
                drainPreface channel2 ChannelPeers.tlsServerPeerInfoLine
                let request2 := "TLS15/request-b-1".toUTF8
                let exchange2 ← tlsPeerExchange "TLS15 rotated client" channel2 request2 reply
                let secondConn ← awaitTlsPeerConnection clock 500 peer 2 (fun conn =>
                  conn.handshakeCompleted && conn.peerSubject.isSome &&
                    conn.appRequests.size >= 1)
                let secondOk := match exchange2, secondConn with
                  | .ok bytes, some conn =>
                      bytes == reply && conn.peerSubject == some subjectB
                  | _, _ => false
                let secondDetail := match exchange2, secondConn with
                  | .ok bytes, some conn =>
                      s!"connection 2 peerSubject = {repr conn.peerSubject}, expected \
{repr (some subjectB)}; reply {renderBytes bytes}"
                  | .error message, _ => s!"the second exchange failed: {message}"
                  | _, none => "the peer recorded no second completed connection"
                -- Keep the first connection alive and exchange on it under A.
                let request3 := "TLS15/request-a-2".toUTF8
                let exchange3 ← tlsPeerExchange "TLS15 existing" channel1 request3 reply
                let conn1Later ← awaitTlsPeerConnection clock 500 peer 1 (fun conn =>
                  conn.appRequests.size >= 2)
                let existingOk := match exchange3, conn1Later with
                  | .ok bytes, some conn =>
                      bytes == reply && conn.peerSubject == some subjectA
                  | _, _ => false
                let existingDetail := match exchange3, conn1Later with
                  | .ok bytes, some conn =>
                      s!"connection 1 still reports peerSubject = {repr conn.peerSubject} and \
answered a second exchange with {renderBytes bytes}"
                  | .error message, _ => s!"the existing connection exchange failed: {message}"
                  | _, none => "the peer recorded no second application chunk on connection 1"
                -- Rotate the trust anchor from CA1 to CA2.
                tlsTaskIO (IO.FS.writeFile caPath ca2Text)
                tlsTaskIO (peer.selectSecondContext true)
                let thirdPhase ← match ← connectTlsConfig peer.port config with
                  | .error error => do
                      closeQuietly "TLS15 first" channel1
                      pure (tlsReloadFailure "reload-ca-new-session-ca2"
                        s!"the CA2-signed peer returned {renderChannelError error}")
                  | .ok channel3 => do
                      drainPreface channel3 ChannelPeers.tlsServerPeerInfoLine
                      let request4 := "TLS15/request-ca2".toUTF8
                      let exchange4 ← tlsPeerExchange "TLS15 ca2" channel3 request4 reply
                      let conn3 ← awaitTlsPeerConnection clock 500 peer 3 (fun conn =>
                        conn.handshakeCompleted && conn.peerSubject.isSome &&
                          conn.appRequests.size >= 1)
                      closeQuietly "TLS15 ca2" channel3
                      let ca2Ok := match exchange4, conn3 with
                        | .ok bytes, some conn =>
                            bytes == reply && conn.peerSubject == some subjectB
                        | _, _ => false
                      let ca2Detail := match exchange4, conn3 with
                        | .ok bytes, some conn =>
                            s!"the CA2-signed peer verified client subject \
{repr conn.peerSubject} and answered {renderBytes bytes}"
                        | .error message, _ => s!"the CA2 exchange failed: {message}"
                        | _, none => "the CA2 peer recorded no completed connection"
                      -- The CA1-only peer must now be refused by the rotated anchor.
                      tlsTaskIO (peer.selectSecondContext false)
                      let ca1Result ← connectTlsConfig peer.port config
                      match ca1Result with | .ok ch => closeBestEffort ch | _ => pure ()
                      let ca1Relation : C2Relation := match ca1Result with
                        | .error (.tls (.connect message)) =>
                            { name := "reload-ca-ca1-peer-refused",
                              holds := message == chainRefusalTextC,
                              detail := s!"the CA1-only peer returned Error.tls \
(.connect {repr message}); expected {repr chainRefusalTextC}" }
                        | .error error =>
                            { name := "reload-ca-ca1-peer-refused", holds := false,
                              detail := s!"the CA1-only peer returned \
{renderChannelError error}" }
                        | .ok _ =>
                            { name := "reload-ca-ca1-peer-refused", holds := false,
                              detail := "the CA1-only peer returned a channel after the trust \
anchor rotated to CA2" }
                      -- The existing connection remains usable after the CA rotation.
                      let request5 := "TLS15/request-a-3".toUTF8
                      let exchange5 ← tlsPeerExchange "TLS15 existing after CA" channel1
                        request5 reply
                      let conn1After ← awaitTlsPeerConnection clock 500 peer 1 (fun conn =>
                        conn.appRequests.size >= 3)
                      let afterOk := match exchange5, conn1After with
                        | .ok bytes, some conn =>
                            bytes == reply && conn.peerSubject == some subjectA
                        | _, _ => false
                      closeQuietly "TLS15 first" channel1
                      let afterDetail := match exchange5, conn1After with
                        | .ok bytes, some conn =>
                            s!"connection 1 answered a third exchange with {renderBytes bytes} \
and still reports {repr conn.peerSubject}"
                        | .error message, _ =>
                            s!"the existing connection exchange failed: {message}"
                        | _, none => "connection 1 recorded no third application chunk"
                      pure [
                        { name := "reload-ca-new-session-ca2", holds := ca2Ok,
                          detail := ca2Detail },
                        ca1Relation,
                        { name := "reload-existing-after-ca-rotation", holds := afterOk,
                          detail := afterDetail } ]
                closeQuietly "TLS15 second" channel2
                -- Wait until connection 1's handler finished after closing it so the
                -- peer contexts can be freed safely.
                let _ ← awaitTlsPeerConnection clock 200 peer 1 (fun conn => conn.finished)
                pure ([
                  { name := "reload-first-identity-a", holds := true,
                    detail := s!"connection 1 verified peerSubject = {repr conn1.peerSubject}" },
                  { name := "reload-first-exchange", holds := true,
                    detail := "the first exchange matched the peer's fixed reply" },
                  { name := "reload-new-session-identity-b", holds := secondOk,
                    detail := secondDetail },
                  { name := "reload-existing-keeps-identity-a", holds := existingOk,
                    detail := existingDetail }] ++ thirdPhase)
      | .error message, _ =>
          closeQuietly "TLS15 first" channel1
          pure (tlsReloadFailure "reload-first-exchange"
            s!"the first exchange failed: {message}")
      | _, none =>
          closeQuietly "TLS15 first" channel1
          pure (tlsReloadFailure "reload-first-identity-a"
            "the peer recorded no completed first connection")

private def runTls15 : IO UInt32 := do
  if !(← checkC2OpenSsl "TLS15") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (ca1, ca1Key) ← newTlsTestAuthority dir "tls15-ca1" "tls15-server-ca-1"
      let (ca2, ca2Key) ← newTlsTestAuthority dir "tls15-ca2" "tls15-server-ca-2"
      let (clientCa, clientCaKey) ← newTlsTestAuthority dir "tls15-client" "tls15-client-ca"
      let (serverCert1, serverKey1) ← issueTlsTestLeaf dir "tls15-server1"
        ca1 ca1Key "127.0.0.1" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      let (serverCert2, serverKey2) ← issueTlsTestLeaf dir "tls15-server2"
        ca2 ca2Key "127.0.0.1" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      let (clientCertA, clientKeyA) ← issueTlsTestLeaf dir "tls15-client-a"
        clientCa clientCaKey "tls15-client-a" clientLeafExt
      let (clientCertB, clientKeyB) ← issueTlsTestLeaf dir "tls15-client-b"
        clientCa clientCaKey "tls15-client-b" clientLeafExt
      let subjectA ← certSubjectRfc2253 clientCertA
      let subjectB ← certSubjectRfc2253 clientCertB
      let caPath := dir / "tls15-config-ca.pem"
      let certPath := dir / "tls15-config-client-cert.pem"
      let keyPath := dir / "tls15-config-client-key.pem"
      IO.FS.writeFile caPath (← IO.FS.readFile ca1)
      IO.FS.writeFile certPath (← IO.FS.readFile clientCertA)
      IO.FS.writeFile keyPath (← IO.FS.readFile clientKeyA)
      let ca2Text ← IO.FS.readFile ca2
      let certBText ← IO.FS.readFile clientCertB
      let keyBText ← IO.FS.readFile clientKeyB
      let reply := "TLS15/reply".toUTF8
      let hooks ← Runtime.Hooks.new
      let clock := Runtime.Clock.live hooks
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let startPeer : IO ChannelPeers.TlsServerPeer :=
        ChannelPeers.TlsServerPeer.startWithSecond serverCert1 serverKey1
          serverCert2 serverKey2 clientCa reply
      let (peer, outcome) ← runOrCleanUp [stopRuntime "TLS15"]
        (runOnOwnerLoop executor startPeer fun peer =>
          tls15Body hooks clock peer caPath certPath keyPath
            ca2Text certBText keyBText subjectA subjectB reply)
      cleanUpSteps [stopRuntime "TLS15", peer.shutdown]
      match outcome with
      | .error error =>
          IO.eprintln s!"TLS15|setup|the scenario computation failed: {error}"
          (← IO.getStdout).flush
          return 2
      | .ok relations => reportC2 "TLS15" relations
  catch error =>
    IO.eprintln s!"TLS15|setup|{error}"
    (← IO.getStdout).flush
    return 2

/-! ## Secure WebSocket TLS configuration contracts (`WSS8`–`WSS9`)

These contracts drive public `Channel.connect` over `wss://` with the client TLS
configuration fields: a server-name override verified while the endpoint host
is reached (WSS8), and a client certificate/key pair for mTLS plus the refused
pair/insecure/server-name configurations before any dial (WSS9). Every
authority, leaf and client identity is generated into the run's temporary
directory by the pinned OpenSSL; brokers listen on loopback only and are
stopped before the selector returns. -/

/-- A loopback WebSocket TLS listener block carrying extra listener fields. -/
private def websocketTlsBlockWithFields (certFile keyFile : System.FilePath)
    (fields : String) : String :=
  "websocket {\n  host: \"127.0.0.1\"\n  port: -1\n  tls {\n    cert_file: \"" ++
    certFile.toString ++ "\"\n    key_file: \"" ++ keyFile.toString ++ "\"\n" ++
    fields ++ "  }\n}\n"

/-- Run `action` against a freshly started loopback WSS broker with the given
TLS listener fields, stopping the server on every exit. -/
private def withConfiguredWssBroker {α : Type} (certFile keyFile : System.FilePath)
    (fields : String) (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath
      ("host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
        "log_file: \"" ++ logFile.toString ++ "\"\n" ++
        websocketTlsBlockWithFields certFile keyFile fields)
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
      let port ← waitForPort directory logFile child (schemeUrlPrefix "wss") 1500
      action { port, log, stop }
    finally
      stop

/-- Connect one secure-WebSocket endpoint through the public boundary,
preserving the typed establishment failure. -/
private def connectWssConfig (port : UInt16)
    (config : Nats.Transport.LeanIn.Tls.Config) (target : String := "/") :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) :=
  captureChannel
    (Nats.Transport.LeanIn.Channel.connect (.wss "127.0.0.1" port config target))

/-- Whether a broker trace row records the accepted WebSocket connection. -/
private def TraceRow.connectionCreated (row : TraceRow) : Bool :=
  row.text.startsWith "Client connection created"

/-- Whether the broker log records its secure WebSocket listener line for the
endpoint port the caller used. -/
private def wssListenerLogged (broker : Broker) : IO Bool := do
  let raw ← broker.log
  let line := s!"Listening for websocket clients on wss://127.0.0.1:{broker.port}"
  pure ((raw.splitOn "\n").any (fun entry => (entry.splitOn line).length > 1))

/-- Report whether a public `Channel.connect` failed with the supplied TLS
configuration refusal. -/
private def channelConfigRefusalRelation (name : String)
    (accepts : Nats.Transport.LeanIn.Tls.Error → Bool) (expected : String)
    (result : Except Nats.Transport.LeanIn.Error Nats.Transport.LeanIn.Channel) :
    C2Relation :=
  match result with
  | .error (.tls error) =>
      { name := name, holds := accepts error,
        detail := s!"the public Channel.connect returned Error.tls \
({renderTlsError error}); expected {expected}" }
  | .error error =>
      { name := name, holds := false,
        detail := s!"the public Channel.connect returned {renderChannelError error}; expected \
{expected}" }
  | .ok _ =>
      { name := name, holds := false,
        detail := s!"the public Channel.connect returned a channel; expected {expected}" }

private def wss8BrokerScenario (broker : Broker) (caCert : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let overrideConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some caCert, serverName := some "nats.test.invalid" }
  let wrongConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some caCert, serverName := some "other.test.invalid" }
  let defaultConfig : Nats.Transport.LeanIn.Tls.Config := { caFile := some caCert }
  let defaultResult ← connectWssConfig broker.port defaultConfig
  match defaultResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let wrongResult ← connectWssConfig broker.port wrongConfig
  match wrongResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let refusalRelations : List C2Relation := [
    tlsHostnameRefusalRelation "wss-default-name-refused" "127.0.0.1" defaultResult,
    tlsHostnameRefusalRelation "wss-wrong-override-refused" "other.test.invalid"
      wrongResult ]
  match ← connectWssConfig broker.port overrideConfig "/" with
  | .error error =>
      tlsTaskIO (brokerSleep 150)
      pure (refusalRelations ++ [
        { name := "override-accepted", holds := false,
          detail := s!"the public Channel.connect returned {renderChannelError error}" },
        { name := "override-exchange", holds := false,
          detail := "no accepted override channel existed for the exchange" },
        { name := "override-wss-listener", holds := false,
          detail := "the override connection did not establish" },
        { name := "override-wss-connection-before-connect", holds := false,
          detail := "no accepted override connection reached the broker" },
        { name := "only-override-connect", holds := false,
          detail := "no accepted override connection reached the broker" } ])
  | .ok channel =>
      let subject := "l1a.wss8.name"
      let exchange ← captureSelfExchange channel subject true
      match exchange with
      | .error message => do
          closeBestEffort channel
          pure (refusalRelations ++ [
            { name := "override-accepted", holds := true,
              detail := "the public Channel.connect returned the override channel at \
127.0.0.1 verified as nats.test.invalid" },
            { name := "override-exchange", holds := false,
              detail := s!"the override exchange failed: {message}" },
            { name := "override-wss-listener", holds := false,
              detail := "the override exchange did not complete" },
            { name := "override-wss-connection-before-connect", holds := false,
              detail := "the override exchange did not complete" },
            { name := "only-override-connect", holds := false,
              detail := "the override exchange did not complete" } ])
      | .ok (info, message) => do
          closeQuietly "WSS8 override" channel
          let cid := info.clientId.getD 0
          let ready := fun (rows : List TraceRow) =>
            let bound := rowsOf rows cid
            bound.any TraceRow.connectionCreated && bound.any TraceRow.connect
          let rows ← tlsTaskIO (pollTrace broker ready 3000)
          let bound := rowsOf rows cid
          let createdIdx := firstIndexOf bound TraceRow.connectionCreated
          let connectIdx := firstIndexOf bound TraceRow.connect
          let createdFirst := match createdIdx, connectIdx with
            | some created, some connect => decide (created < connect)
            | _, _ => false
          let connectRows := rows.filter TraceRow.connect
          let otherRows := rows.filter (fun row => !(row.cid == cid))
          let otherCommand := otherRows.any (fun row =>
            row.connect || row.sub || row.msg || (row.pub).isSome ||
              row.text == "->> [PONG]")
          let onlyAccepted := connectRows.length == 1 &&
            connectRows.all (fun row => row.cid == cid) && !otherCommand
          let listenerOk ← tlsTaskIO (wssListenerLogged broker)
          let bodyOk := message.payload.toByteArray == contractPayload
          let subjectOk := String.fromUTF8? message.subject.toByteArray == some subject
          pure (refusalRelations ++ [
            { name := "override-accepted", holds := true,
              detail := "the public Channel.connect returned the override channel at \
127.0.0.1 verified as nats.test.invalid" },
            { name := "override-exchange", holds := bodyOk && subjectOk,
              detail := s!"the override channel's MSG carried \
{renderBytes message.payload.toByteArray} on \
{repr (String.fromUTF8? message.subject.toByteArray)}; published \
{renderBytes contractPayload} on {repr (some subject)}" },
            { name := "override-wss-listener", holds := listenerOk,
              detail := s!"the broker logged «Listening for websocket clients on \
wss://127.0.0.1:{broker.port}» = {listenerOk}" },
            { name := "override-wss-connection-before-connect", holds := createdFirst,
              detail := s!"on accepted connection {cid} the broker created the WebSocket \
connection at index {createdIdx} and parsed CONNECT at index {connectIdx}" },
            { name := "only-override-connect", holds := onlyAccepted,
              detail := s!"the broker trace has {connectRows.length} CONNECT row(s), all on \
connection {cid} = {connectRows.all (fun row => row.cid == cid)}; other connections carry \
commands = {otherCommand}" } ])

private def wss8PeerScenario (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (peer : ChannelPeers.WssUpgradeHostPeer) (caCert : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some caCert, serverName := some "nats.test.invalid" }
  match ← connectWssConfig peer.port config "/" with
  | .error error =>
      pure [
        { name := "controlled-peer-accepted", holds := false,
          detail := s!"the public Channel.connect to the controlled peer returned \
{renderChannelError error}" },
        { name := "controlled-upgrade-host-authority", holds := false,
          detail := "no Upgrade request reached the controlled peer" } ]
  | .ok _channel => do
      let expectedHost := s!"127.0.0.1:{peer.port}"
      let trace? ← tlsPoll clock 500 (do
        let trace ← peer.trace
        if trace.upgradeResponseSent || trace.failure.isSome then pure (some trace)
        else pure none)
      match trace? with
      | none =>
          let failure ← tlsTaskIO peer.failure
          pure [
            { name := "controlled-peer-accepted", holds := false,
              detail := s!"the controlled peer did not finish the Upgrade; failure = \
{repr failure}" },
            { name := "controlled-upgrade-host-authority", holds := false,
              detail := "no Upgrade response was sent" } ]
      | some trace =>
          let hostOk := trace.hostAuthority == some expectedHost
          let upgradeOk := trace.handshakeCompleted && trace.upgradeRequested &&
            trace.upgradeResponseSent && trace.acceptedId >= 1
          pure [
            { name := "controlled-peer-accepted", holds := upgradeOk,
              detail := s!"the peer recorded acceptedId={trace.acceptedId}, TLS handshake \
complete={trace.handshakeCompleted}, Upgrade parsed={trace.upgradeRequested}, 101 sent=\
{trace.upgradeResponseSent}; failure={repr trace.failure}" },
            { name := "controlled-upgrade-host-authority", holds := hostOk,
              detail := s!"the peer parsed the Upgrade Host authority as \
{repr trace.hostAuthority} and target {repr trace.target}; expected \
{repr (some expectedHost)}" } ]

private def runWss8 : IO UInt32 := do
  if !(← checkC2OpenSsl "WSS8") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (caCert, caKey) ← newTlsTestAuthority dir "wss8" "wss8-server-ca"
      let (serverCert, serverKey) ← issueTlsTestLeaf dir "wss8-server-leaf"
        caCert caKey "nats.test.invalid" (serverLeafExt "DNS:nats.test.invalid")
      let brokerRels ← withConfiguredWssBroker serverCert serverKey "" fun broker => do
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let outcome ← Runtime.run executor (wss8BrokerScenario broker caCert)
        stopRuntime "WSS8 broker"
        match outcome with
        | .error error => throw (IO.userError s!"the broker phase failed: {error}")
        | .ok relations => pure relations
      let peerRels ← do
        let hooks ← Runtime.Hooks.new
        let clock := Runtime.Clock.live hooks
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let (peer, outcome) ← runOrCleanUp [stopRuntime "WSS8 peer"]
          (runOnOwnerLoop executor
            (ChannelPeers.WssUpgradeHostPeer.start serverCert serverKey
              Http.WebSocket.Handshake.acceptKey)
            (fun peer => wss8PeerScenario hooks clock peer caCert))
        cleanUpSteps [stopRuntime "WSS8 peer", peer.shutdown]
        match outcome with
        | .error error => throw (IO.userError s!"the controlled peer phase failed: {error}")
        | .ok relations => pure relations
      reportC2 "WSS8" (brokerRels ++ peerRels)
  catch error =>
    IO.eprintln s!"WSS8|setup|{error}"
    (← IO.getStdout).flush
    return 2

/-- How an absent-client-certificate WSS attempt ended. -/
private inductive WssAbsentObservation where
  | establishmentRefused (rendered : String)
  | operationRefused (message : String)
  | exchangeCompleted

private def renderWssAbsent : WssAbsentObservation → String
  | .establishmentRefused rendered => s!"Error {rendered}"
  | .operationRefused message => s!"the channel failed before a completed exchange ({message})"
  | .exchangeCompleted => "a NATS exchange completed (a PONG arrived)"

private def attemptWssAbsent (port : UInt16)
    (config : Nats.Transport.LeanIn.Tls.Config) :
    Task.EAsync IO.Error WssAbsentObservation := do
  match ← connectWssConfig port config "/" with
  | .error error => pure (.establishmentRefused (renderChannelError error))
  | .ok channel =>
      match ← captureSelfExchange channel "l1a.wss9.absent" true with
      | .ok _ => do
          closeBestEffort channel
          pure .exchangeCompleted
      | .error message => do
          closeBestEffort channel
          pure (.operationRefused message)

private def wssAbsentRefused : WssAbsentObservation → Bool
  | .exchangeCompleted => false
  | _ => true

private def wssAbsentCompleted : WssAbsentObservation → Bool
  | .exchangeCompleted => true
  | _ => false

private def wss9CountingBody (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (countPeer : ChannelPeers.TcpControlPeer)
    (serverCa clientCert clientKey : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let _ ← Task.MonadAsync.spawn (countPeer.serve hooks)
  let certOnly : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, clientCertFile := some clientCert }
  let keyOnly : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, clientKeyFile := some clientKey }
  let insecureConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, insecureSkipVerify := true }
  let invalidName : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, serverName := some "" }
  let certOnlyResult ← connectWssConfig countPeer.port certOnly
  match certOnlyResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let keyOnlyResult ← connectWssConfig countPeer.port keyOnly
  match keyOnlyResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let insecureResult ← connectWssConfig countPeer.port insecureConfig
  match insecureResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let invalidNameResult ← connectWssConfig countPeer.port invalidName
  match invalidNameResult with | .ok ch => closeBestEffort ch | _ => pure ()
  tlsSleep clock 100
  let countTrace ← tlsTaskIO countPeer.trace
  let pairCertOk := match certOnlyResult with
    | .error (.tls .clientIdentityPair) => true
    | _ => false
  let pairKeyOk := match keyOnlyResult with
    | .error (.tls .clientIdentityPair) => true
    | _ => false
  let insecureOk := match insecureResult with
    | .error (.tls .insecureSkipVerify) => true
    | _ => false
  let invalidNameOk := match invalidNameResult with
    | .error (.tls .invalidServerName) => true
    | _ => false
  let controlResult ← captureChannel
    (Nats.Transport.LeanIn.Channel.connect (.tcp "127.0.0.1" countPeer.port 3))
  match controlResult with | .ok ch => closeBestEffort ch | _ => pure ()
  let controlAccepted ← tlsPoll clock 200 (do
    let trace ← countPeer.trace
    if trace.acceptedId >= 1 then pure (some trace.acceptedId) else pure none)
  pure [
    channelConfigRefusalRelation "pair-certificate-refused"
      (fun error => error == .clientIdentityPair) "Error.tls .clientIdentityPair"
      certOnlyResult,
    channelConfigRefusalRelation "pair-key-refused"
      (fun error => error == .clientIdentityPair) "Error.tls .clientIdentityPair"
      keyOnlyResult,
    channelConfigRefusalRelation "insecure-refused"
      (fun error => error == .insecureSkipVerify) "Error.tls .insecureSkipVerify"
      insecureResult,
    channelConfigRefusalRelation "invalid-server-name-refused"
      (fun error => error == .invalidServerName) "Error.tls .invalidServerName"
      invalidNameResult,
    { name := "preflight-zero-accepts",
      holds := countTrace.acceptedId == 0 && pairCertOk && pairKeyOk &&
        insecureOk && invalidNameOk,
      detail := s!"the counting listener recorded {countTrace.acceptedId} accepted \
connection(s) after the pair, insecure and invalid-server-name calls returned; typed results = \
{pairCertOk && pairKeyOk && insecureOk && invalidNameOk}" },
    { name := "counting-listener-control", holds := controlAccepted.isSome,
      detail := s!"after one public TCP connection the counting listener recorded \
{repr controlAccepted}" } ]

private def wss9MtlsBrokerScenario (broker : Broker)
    (serverCa clientCert clientKey : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let missingConfig : Nats.Transport.LeanIn.Tls.Config := { caFile := some serverCa }
  let mtlsConfig : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, clientCertFile := some clientCert,
      clientKeyFile := some clientKey }
  let absent ← attemptWssAbsent broker.port missingConfig
  tlsTaskIO (brokerSleep 150)
  let rowsBefore ← tlsTaskIO broker.log
  let rowsBeforeTrace := traceRows rowsBefore
  let noConnectBefore := !rowsBeforeTrace.any TraceRow.connect
  let noPongBefore := !rowsBeforeTrace.any (fun row => row.text == "->> [PONG]")
  let absentRelations : List C2Relation := [
    { name := "absent-cert-refused", holds := wssAbsentRefused absent,
      detail := s!"the endpoint without a client identity produced {renderWssAbsent absent}" },
    { name := "absent-cert-no-exchange", holds := !wssAbsentCompleted absent,
      detail := s!"the endpoint without a client identity produced {renderWssAbsent absent}; \
no NATS exchange completed = {!wssAbsentCompleted absent}" },
    { name := "absent-cert-no-broker-connect",
      holds := noConnectBefore && noPongBefore,
      detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore} and no sent PONG = {noPongBefore}" } ]
  match ← connectWssConfig broker.port mtlsConfig "/" with
  | .error error =>
      pure (absentRelations ++ [
        { name := "mtls-accepted-connect", holds := false,
          detail := s!"the public Channel.connect returned {renderChannelError error}" },
        { name := "mtls-accepted-exchange", holds := false,
          detail := "no accepted mTLS channel existed for the exchange" },
        { name := "mtls-wss-listener", holds := false,
          detail := "no accepted mTLS connection reached the broker" },
        { name := "mtls-connection-before-connect", holds := false,
          detail := "no accepted mTLS connection reached the broker" },
        { name := "mtls-broker-only-accepted", holds := false,
          detail := "no accepted mTLS connection reached the broker" } ])
  | .ok channel =>
      let subject := "l1a.wss9.mtls"
      let exchange ← captureSelfExchange channel subject true
      match exchange with
      | .error message => do
          closeBestEffort channel
          pure (absentRelations ++ [
            { name := "mtls-accepted-connect", holds := true,
              detail := "the public Channel.connect returned the mTLS channel" },
            { name := "mtls-accepted-exchange", holds := false,
              detail := s!"the mTLS exchange failed: {message}" },
            { name := "mtls-wss-listener", holds := false,
              detail := "the mTLS exchange did not complete" },
            { name := "mtls-connection-before-connect", holds := false,
              detail := "the mTLS exchange did not complete" },
            { name := "mtls-broker-only-accepted", holds := false,
              detail := "the mTLS exchange did not complete" } ])
      | .ok (info, message) => do
          closeQuietly "WSS9 mTLS" channel
          let cid := info.clientId.getD 0
          let ready := fun (rows : List TraceRow) =>
            let bound := rowsOf rows cid
            bound.any TraceRow.connectionCreated && bound.any TraceRow.connect &&
              bound.any TraceRow.msg && rows.any (fun row => (row.pub).isSome)
          let rows ← tlsTaskIO (pollTrace broker ready 3000)
          let bound := rowsOf rows cid
          let createdIdx := firstIndexOf bound TraceRow.connectionCreated
          let connectIdx := firstIndexOf bound TraceRow.connect
          let createdFirst := match createdIdx, connectIdx with
            | some created, some connect => decide (created < connect)
            | _, _ => false
          let connectRows := rows.filter TraceRow.connect
          let otherRows := rows.filter (fun row => !(row.cid == cid))
          let otherCommand := otherRows.any (fun row =>
            row.connect || row.sub || row.msg || (row.pub).isSome ||
              row.text == "->> [PONG]")
          let onlyAccepted := connectRows.length == 1 &&
            connectRows.all (fun row => row.cid == cid) && !otherCommand
          let listenerOk ← tlsTaskIO (wssListenerLogged broker)
          let bodyOk := message.payload.toByteArray == contractPayload
          let subjectOk := String.fromUTF8? message.subject.toByteArray == some subject
          pure (absentRelations ++ [
            { name := "mtls-accepted-connect", holds := true,
              detail := "the public Channel.connect returned the mTLS channel" },
            { name := "mtls-accepted-exchange", holds := bodyOk && subjectOk,
              detail := s!"the mTLS channel's MSG carried \
{renderBytes message.payload.toByteArray} on \
{repr (String.fromUTF8? message.subject.toByteArray)}; published \
{renderBytes contractPayload} on {repr (some subject)}" },
            { name := "mtls-wss-listener", holds := listenerOk,
              detail := s!"the broker logged «Listening for websocket clients on \
wss://127.0.0.1:{broker.port}» = {listenerOk}" },
            { name := "mtls-connection-before-connect", holds := createdFirst,
              detail := s!"on accepted connection {cid} the broker created the WebSocket \
connection at index {createdIdx} and parsed CONNECT at index {connectIdx}" },
            { name := "mtls-broker-only-accepted", holds := onlyAccepted,
              detail := s!"the broker trace has {connectRows.length} CONNECT row(s), all on \
connection {cid} = {connectRows.all (fun row => row.cid == cid)}; other connections carry \
commands = {otherCommand}" } ])

private def wss9TrustedBrokerScenario (broker : Broker) (serverCa : System.FilePath) :
    Task.EAsync IO.Error (List C2Relation) := do
  let config : Nats.Transport.LeanIn.Tls.Config :=
    { caFile := some serverCa, insecureSkipVerify := false }
  match ← connectWssConfig broker.port config "/" with
  | .error error =>
      pure [
        { name := "trusted-default-false-accepted", holds := false,
          detail := s!"the trusted WSS endpoint with insecureSkipVerify := false returned \
{renderChannelError error}" },
        { name := "trusted-default-false-exchange", holds := false,
          detail := "no accepted trusted channel existed for the exchange" },
        { name := "trusted-wss-trace", holds := false,
          detail := "no accepted trusted connection reached the broker" } ]
  | .ok channel =>
      let subject := "l1a.wss9.trusted"
      let exchange ← captureSelfExchange channel subject true
      match exchange with
      | .error message => do
          closeBestEffort channel
          pure [
            { name := "trusted-default-false-accepted", holds := true,
              detail := "the trusted WSS endpoint with insecureSkipVerify := false returned a \
channel" },
            { name := "trusted-default-false-exchange", holds := false,
              detail := s!"the trusted exchange failed: {message}" },
            { name := "trusted-wss-trace", holds := false,
              detail := "the trusted exchange did not complete" } ]
      | .ok (info, message) => do
          closeQuietly "WSS9 trusted" channel
          let cid := info.clientId.getD 0
          let ready := fun (rows : List TraceRow) =>
            let bound := rowsOf rows cid
            bound.any TraceRow.connectionCreated && bound.any TraceRow.connect
          let rows ← tlsTaskIO (pollTrace broker ready 3000)
          let bound := rowsOf rows cid
          let createdIdx := firstIndexOf bound TraceRow.connectionCreated
          let connectIdx := firstIndexOf bound TraceRow.connect
          let createdFirst := match createdIdx, connectIdx with
            | some created, some connect => decide (created < connect)
            | _, _ => false
          let listenerOk ← tlsTaskIO (wssListenerLogged broker)
          let bodyOk := message.payload.toByteArray == contractPayload
          let subjectOk := String.fromUTF8? message.subject.toByteArray == some subject
          pure [
            { name := "trusted-default-false-accepted", holds := true,
              detail := "the trusted WSS endpoint with insecureSkipVerify := false returned a \
channel" },
            { name := "trusted-default-false-exchange", holds := bodyOk && subjectOk,
              detail := s!"the trusted channel's MSG carried \
{renderBytes message.payload.toByteArray} on \
{repr (String.fromUTF8? message.subject.toByteArray)}; published \
{renderBytes contractPayload} on {repr (some subject)}" },
            { name := "trusted-wss-trace", holds := listenerOk && createdFirst,
              detail := s!"the broker logged its wss listener = {listenerOk} and created the \
WebSocket connection at index {createdIdx} before CONNECT at index {connectIdx}" } ]

private def runWss9 : IO UInt32 := do
  if !(← checkC2OpenSsl "WSS9") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (serverCa, serverCaKey) ← newTlsTestAuthority dir "wss9-server" "wss9-server-ca"
      let (clientCa, clientCaKey) ← newTlsTestAuthority dir "wss9-client" "wss9-client-ca"
      let (serverCert, serverKey) ← issueTlsTestLeaf dir "wss9-server-leaf"
        serverCa serverCaKey "127.0.0.1" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      let (clientCert, clientKey) ← issueTlsTestLeaf dir "wss9-client-leaf"
        clientCa clientCaKey "wss9-client" clientLeafExt
      let countingRels ← do
        let hooks ← Runtime.Hooks.new
        let clock := Runtime.Clock.live hooks
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        let (_, outcome) ← runOrCleanUp [stopRuntime "WSS9 counting"]
          (runOnOwnerLoop executor
            (ChannelPeers.TcpControlPeer.start 1 ByteArray.empty)
            (fun countPeer => wss9CountingBody hooks clock countPeer
              serverCa clientCert clientKey))
        cleanUpSteps [stopRuntime "WSS9 counting"]
        match outcome with
        | .error error => throw (IO.userError s!"the counting-listener phase failed: {error}")
        | .ok relations => pure relations
      let mtlsFields :=
        "    ca_file: \"" ++ clientCa.toString ++ "\"\n    verify: true\n"
      let brokerRels ← withConfiguredWssBroker serverCert serverKey mtlsFields fun mtlsBroker =>
        withConfiguredWssBroker serverCert serverKey "" fun trustedBroker => do
          let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
          let phase : Task.EAsync IO.Error (List C2Relation) := do
            let mtlsRels ← wss9MtlsBrokerScenario mtlsBroker serverCa clientCert clientKey
            let trustedRels ← wss9TrustedBrokerScenario trustedBroker serverCa
            pure (mtlsRels ++ trustedRels)
          let outcome ← Runtime.run executor phase
          stopRuntime "WSS9 broker"
          match outcome with
          | .error error => throw (IO.userError s!"the broker phase failed: {error}")
          | .ok relations => pure relations
      reportC2 "WSS9" (countingRels ++ brokerRels)
  catch error =>
    IO.eprintln s!"WSS9|setup|{error}"
    (← IO.getStdout).flush
    return 2

/-! ## Negotiated TLS facts on the channel (`TLS14`)

`TLS14` drives public `Channel.connect` across all four routes and reads
`Channel.tlsFacts?` while the channel is open: `some { serverName, verified }`
naming the effective verified server name after a `tls://` or `wss://`
establishment (including a `serverName` override) and `none` for `tcp://` and
`ws://`; a failed establishment returns no channel value. Every authority and
leaf is generated into the run's temporary directory by the pinned OpenSSL;
brokers listen on loopback only and are stopped before the selector returns. -/

/-- Connect once through the public channel boundary, read `Channel.tlsFacts?`
while the channel is open, close the channel, and report the expected facts. -/
private def tls14ConnectFacts (name : String) (endpoint : Nats.Transport.LeanIn.Endpoint)
    (expected : Option Nats.Transport.LeanIn.Tls.Facts) :
    Task.EAsync IO.Error (List C2Relation) := do
  match ← captureChannel (Nats.Transport.LeanIn.Channel.connect endpoint) with
  | .error error =>
      pure [ { name := name, holds := false,
               detail := s!"the public Channel.connect returned {renderChannelError error}; \
expected Channel.tlsFacts? = {repr expected}" } ]
  | .ok channel => do
      let observed := Nats.Transport.LeanIn.Channel.tlsFacts? channel
      closeQuietly "TLS14" channel
      pure [ { name := name, holds := observed == expected,
               detail := s!"the public Channel.tlsFacts? returned {repr observed}; expected \
{repr expected}" } ]

/-- A failed establishment returns no channel value, so no facts are observable. -/
private def tls14FailedFacts (name : String) (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Task.EAsync IO.Error (List C2Relation) := do
  match ← captureChannel (Nats.Transport.LeanIn.Channel.connect endpoint) with
  | .error (.tls (.connect message)) =>
      pure [ { name := name, holds := message == chainRefusalTextC,
               detail := s!"the public Channel.connect returned Error.tls (.connect \
{repr message}) and no channel value; expected Error.tls (.connect \
{repr chainRefusalTextC})" } ]
  | .error error =>
      pure [ { name := name, holds := false,
               detail := s!"the public Channel.connect returned {renderChannelError error}; \
expected Error.tls (.connect {repr chainRefusalTextC}) and no channel value" } ]
  | .ok _ =>
      pure [ { name := name, holds := false,
               detail := "the public Channel.connect returned a channel for an unrelated trust \
anchor" } ]

/-- Run one TLS14 connection case against a freshly started loopback broker. -/
private def runTls14Case (tag scheme : String) (certFile keyFile : System.FilePath)
    (body : Broker → Task.EAsync IO.Error (List C2Relation)) :
    IO (List C2Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← withBroker scheme certFile keyFile fun broker =>
    Runtime.run executor (body broker)
  stopRuntime tag
  match outcome with
  | .error error => throw (IO.userError s!"{tag}: {error}")
  | .ok relations => pure relations

/-- The `tls-facts` selector: TLS14 negotiated TLS facts on `Channel.tlsFacts?`. -/
private def runTls14 : IO UInt32 := do
  if !(← checkC2OpenSsl "TLS14") then return 2
  try
    IO.FS.withTempDir fun dir => do
      let (caCert, caKey) ← newTlsTestAuthority dir "tls14" "tls14-server-ca"
      let (otherCaCert, _) ← newTlsTestAuthority dir "tls14-other" "tls14-other-ca"
      let (defaultCert, defaultKey) ← issueTlsTestLeaf dir "tls14-default-leaf"
        caCert caKey "localhost" (serverLeafExt "DNS:localhost,IP:127.0.0.1")
      let (overrideCert, overrideKey) ← issueTlsTestLeaf dir "tls14-override-leaf"
        caCert caKey "nats.test.invalid" (serverLeafExt "DNS:nats.test.invalid")
      let defaultConfig : Nats.Transport.LeanIn.Tls.Config := { caFile := some caCert }
      let overrideConfig : Nats.Transport.LeanIn.Tls.Config :=
        { caFile := some caCert, serverName := some "nats.test.invalid" }
      let defaultFacts : Option Nats.Transport.LeanIn.Tls.Facts :=
        some { serverName := "127.0.0.1", verified := true }
      let overrideFacts : Option Nats.Transport.LeanIn.Tls.Facts :=
        some { serverName := "nats.test.invalid", verified := true }
      let tlsRels ← runTls14Case "TLS14 tls" "tls" defaultCert defaultKey fun broker =>
        tls14ConnectFacts "facts-tls"
          (.tls "127.0.0.1" broker.port defaultConfig 65536) defaultFacts
      let wssRels ← runTls14Case "TLS14 wss" "wss" defaultCert defaultKey fun broker =>
        tls14ConnectFacts "facts-wss"
          (.wss "127.0.0.1" broker.port defaultConfig "/" 65536) defaultFacts
      let tlsOverrideRels ← runTls14Case "TLS14 tls override" "tls"
          overrideCert overrideKey fun broker =>
        tls14ConnectFacts "facts-tls-override"
          (.tls "127.0.0.1" broker.port overrideConfig 65536) overrideFacts
      let wssOverrideRels ← runTls14Case "TLS14 wss override" "wss"
          overrideCert overrideKey fun broker =>
        tls14ConnectFacts "facts-wss-override"
          (.wss "127.0.0.1" broker.port overrideConfig "/" 65536) overrideFacts
      let tcpRels ← runTls14Case "TLS14 tcp" "tcp" "" "" fun broker =>
        tls14ConnectFacts "facts-tcp-none" (.tcp "127.0.0.1" broker.port 65536) none
      let wsRels ← runTls14Case "TLS14 ws" "ws" "" "" fun broker =>
        tls14ConnectFacts "facts-ws-none"
          (.ws "127.0.0.1" broker.port "/" 65536) none
      let failedRels ← runTls14Case "TLS14 failed" "tls" defaultCert defaultKey fun broker =>
        tls14FailedFacts "facts-failed-no-channel"
          (.tls "127.0.0.1" broker.port { caFile := some otherCaCert } 65536)
      reportC2 "TLS14"
        (tlsRels ++ wssRels ++ tlsOverrideRels ++ wssOverrideRels ++ tcpRels ++
          wsRels ++ failedRels)
  catch error =>
    IO.eprintln s!"TLS14|setup|{error}"
    (← IO.getStdout).flush
    return 2

private def worstExitCode (a b : UInt32) : UInt32 :=
  if a == 2 || b == 2 then 2
  else if a == 1 || b == 1 then 1
  else 0

/-- The `tls-mtls` selector: TLS10 accepted/absent-certificate mTLS and TLS11
client-identity configuration refusals. -/
private def runTlsMtls : IO UInt32 := do
  let first ← runTls10
  let second ← runTls11
  pure (worstExitCode first second)

end NatsTransportLeanInTest.ContractChannel

open NatsTransportLeanInTest.ContractChannel

/-- Run each contract in order and keep the worst exit status. -/
private partial def runAll : List (String × IO UInt32) → UInt32 → IO UInt32
  | [], worst => pure worst
  | (name, action) :: rest, worst => do
    let code ← action
    IO.println s!"channel-contract|{name}|exit={code}"
    let next : UInt32 :=
      if code == 2 || worst == 2 then 2
      else if code == 1 || worst == 1 then 1
      else 0
    runAll rest next

/-- The driver's entry point: no argument runs the four scheme success
contracts; a named selector runs that one scenario. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] =>
    runAll [("tcp1", runTcp1), ("tls1", runTls1), ("ws1", runWs1), ("wss1", runWss1)] 0
  | ["tcp1"] => runTcp1
  | ["tcp2"] => runTcp2
  | ["tcp3"] => runTcp3
  | ["tls1"] => runTls1
  | ["tls2"] => runTls2
  | ["tls3"] => runTls3
  | ["tls4"] => runTls4
  | ["tls5"] => runTls5
  | ["tls6"] => runTls6
  | ["tls7"] => runTls7
  | ["tls8"] => runTls8
  | ["tls-mtls"] => runTlsMtls
  | ["tls-server-name"] => runTls12
  | ["tls-insecure-refused"] => runTls13
  | ["tls-facts"] => runTls14
  | ["tls-reload"] => runTls15
  | ["ws1"] => runWs1
  | ["ws2"] => runWs2
  | ["ws3"] => runWs3
  | ["ws4"] => runWs4
  | ["ws18"] => runWs18
  | ["ws19"] => runWs19
  | ["ws20"] => runWs20
  | ["ws21"] => runWs21
  | ["ws22"] => runWs22
  | ["ws23"] => runWs23
  | ["ws24"] => runWs24
  | ["ws25"] => runWs25
  | ["wss1"] => runWss1
  | ["wss2"] => runWss2
  | ["wss3"] => runWss3
  | ["wss-server-name"] => runWss8
  | ["wss-mtls"] => runWss9
  | ["can5"] => runCan5
  | ["lbc1tcp"] => runLbc1Tcp
  | ["lbc1tls"] => runLbc1Tls
  | ["lbc1ws"] => runLbc1Ws
  | ["lbc1wss"] => runLbc1Wss
  | ["lbc2tcp"] => runLbc2Tcp
  | ["lbc2tls"] => runLbc2Tls
  | ["lbc2ws"] => runLbc2Ws
  | ["lbc2wss"] => runLbc2Wss
  | ["lbc4ws"] => runLbc4Ws
  | ["lbc4wss"] => runLbc4Wss
  | ["l1c1"] => runL1c1
  | ["l1c2"] => runL1c2
  | ["l1c3"] => runL1c3
  | ["l1c4"] => runL1c4
  | ["wsf"] => runWsf
  | selector => do
    IO.eprintln s!"channel-contract|setup|unknown selector {selector}"
    return 2
