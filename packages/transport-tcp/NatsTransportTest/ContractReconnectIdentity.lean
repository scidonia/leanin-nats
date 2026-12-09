/-
  TCP11a — the CONNECT each accepted connection carries declares the caller's
  configured identity.

  Actor: a NATS application caller using only the public
  `Nats.Transport.TCP.start` and `Config`, configured with `clientName` and an
  NKey credential whose signer answers the server's nonce.

  Boundary: the peer's parsed CONNECT for the connection the public `start`
  established, paired by connection id with the INFO nonce the peer sent on
  that same socket.  The peer parses the client's CONNECT line's options object
  with `Nats.Info.members`, so the scenario reads a structured member map
  rather than the line's text.  The scripted INFO bytes are always the peer's
  own sent data; the asserted fields always come from the client's CONNECT.

  Two selectors configure their own carrier independently: `TCP11a-nats` uses
  the plaintext carrier and `TCP11a-tls` a verified TLS connection to a local
  certificate authority, reached through a loopback `socat` terminator in front
  of the peer's plaintext backend.

  Exit status: `0` every relation held; `1` an assertion failed — the parsed
  `CONNECT.name = Config.clientName` relation on the established connection,
  or a replacement-connection relation after that held; `2` a setup or
  positive-control failure (acceptance, CONNECT parse, local TLS, or a
  same-connection `lang`/`tls_required`/`nkey`/`sig` control); `3` an invalid
  selector.  Only `1` is an assertion failure.
-/
import Nats.Info
import NatsTransport.Client
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer
import Std.Sync.Channel

namespace Tcp11aIdentity

open Std
open Std.Async
open Nats.Transport.TCP

/-! ## Bounded helpers

Every bounded wait below is a setup guard, never an observed outcome: its
expiry reports that the scenario never reached the point it asserts. -/

private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    return false
  sleepMillis 5
  pollUntil deadline ready

private partial def awaitTask {α : Type} (task : Task α) (deadline : Nat) : IO Bool := do
  if ← IO.hasFinished task then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    return false
  sleepMillis 5
  awaitTask task deadline

/-! ## The inline scripted peer -/

/-- One connection's recorded CONNECT: the peer's connection id, the INFO nonce
the peer sent on that socket, and the client's CONNECT options object as the
member map `Nats.Info.members` parsed from it. -/
private structure ConnectRecord where
  connection : Nat
  nonce : String
  objectText : String
  members : Except String (List (String × ByteArray))

private def loopback (port : UInt16) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port }

/-- The `INFO` a connection's id selects, with the peer's own nonce. -/
private def infoLine (tlsRequired : Bool) (nonce : String) : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"TCP11A-IDENTITY-PEER\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"headers\":false"
    , "\"max_payload\":1048576"
    , s!"\"nonce\":\"{nonce}\""
    , s!"\"tls_required\":{if tlsRequired then "true" else "false"}" ] ++ "}\r\n"

private def nonceFor (connection : Nat) : String := s!"nonce-{connection}"

private def peerStdio : IO.Process.StdioConfig :=
  { stdin := .null, stdout := .null, stderr := .piped }

private abbrev SocatChild := IO.Process.Child peerStdio

/-- The furthest stage a TLS front connection's terminator reached.  A failed
public start reports this so a spawn, port-announcement, bridge-connect or
handshake failure is distinguishable from the start's own timeout. -/
private inductive TlsStage where
  | accepted
  | infoFailed
  | spawning
  | awaitingPort
  | connectingBridge (port : UInt16)
  | bridgeConnected
  | spawnFailed (detail : String)
  | portNotAnnounced
  | stderrEnded
  | bridgeFailed
  | unprepared (detail : String)

private def TlsStage.describe : TlsStage → String
  | .accepted => "the front connection was accepted and its INFO sent"
  | .infoFailed => "sending the front connection's INFO failed"
  | .spawning => "spawning the socat terminator"
  | .awaitingPort => "socat spawned; awaiting its listening-port announcement"
  | .connectingBridge port =>
    s!"socat announced listening port {port}; connecting the peer bridge"
  | .bridgeConnected =>
    "the peer bridge connected, so the peer-side TLS setup completed and the \
     start's own error names the stage that failed after it"
  | .spawnFailed detail => s!"socat did not spawn: {detail}"
  | .portNotAnnounced => "socat did not announce a listening port within its 5000 ms bound"
  | .stderrEnded => "socat's stderr ended without a listening-port announcement"
  | .bridgeFailed => "the peer bridge could not connect to socat's listening port"
  | .unprepared detail => s!"the TLS peer was not prepared: {detail}"

private structure PeerState where
  tls : Bool
  records : IO.Ref (List ConnectRecord)
  accepted : IO.Ref Nat
  stop : IO.Ref Bool
  pendingFront : IO.Ref (List Nat)
  backendPort : IO.Ref (Option UInt16)
  serverCertificate : IO.Ref (Option System.FilePath)
  serverKey : IO.Ref (Option System.FilePath)
  /-- Each TLS front connection: its id, its terminator's kill, and its socket. -/
  terminators : IO.Ref (List (Nat × IO.Ref (Option (IO Unit)) × Async.TCP.Socket.Client))
  /-- The accepted sockets this peer may shut down when it stops. -/
  sockets : IO.Ref (List (Nat × Async.TCP.Socket.Client))
  /-- Every task the peer started, so teardown joins them rather than leaving
  one parked behind a forced process exit. -/
  tasks : IO.Ref (List (Task (Except IO.Error Unit)))
  /-- Teardown problems observed while stopping: a terminator that did not exit,
  or a task that did not finish. -/
  cleanupFailures : IO.Ref (List String)
  /-- The stage each TLS front connection reached, so a failed public start can
  name the peer-side stage rather than only its own timeout. -/
  tlsStages : IO.Ref (List (Nat × TlsStage))
  /-- A bounded sample of the terminators' stderr, kept for a failed TLS setup
  report. -/
  tlsStderr : IO.Ref String

private structure Material where
  caFile : System.FilePath
  certificate : System.FilePath
  key : System.FilePath

private structure Peer where
  port : UInt16
  caFile : Option System.FilePath
  state : PeerState
  accepting : Task (Except IO.Error Unit)
  backendAccepting : Option (Task (Except IO.Error Unit))

/-- Read one connection's dialogue: record the first complete CONNECT line's
parsed options object, then keep the socket open until it ends or the peer
stops.  Bytes before the CONNECT line belong to earlier protocol commands and
are not themselves recorded. -/
private partial def readDialogueLoop (state : PeerState) (id : Nat) (nonce : String)
    (socket : Async.TCP.Socket.Client) (pending : IO.Ref String)
    (seen : IO.Ref Bool) : IO Unit := do
  match ← Async.block (Async.TCP.Socket.Client.recv? socket 65536) with
  | none => pure ()
  | some bytes =>
    let text := (String.fromUTF8? bytes).getD ""
    let all := (← pending.get) ++ text
    let parts := all.splitOn "\r\n"
    pending.set (parts.getLastD "")
    for line in parts.dropLast do
      if !(← seen.get) then
        match line.dropPrefix? "CONNECT " with
        | some options =>
          seen.set true
          let objectText := options.toString
          state.records.modify (· ++
            [{ connection := id, nonce, objectText,
               members := Nats.Info.members objectText.toUTF8 }])
        | none => pure ()
    readDialogueLoop state id nonce socket pending seen

private def readDialogue (state : PeerState) (id : Nat) (nonce : String)
    (socket : Async.TCP.Socket.Client) : IO Unit := do
  let pending ← IO.mkRef ""
  let seen ← IO.mkRef false
  readDialogueLoop state id nonce socket pending seen

/-- Serve one plaintext connection: send the scripted INFO, then parse the
dialogue on the accepted socket itself. -/
private def servePlain (state : PeerState) (id : Nat)
    (socket : Async.TCP.Socket.Client) : IO Unit := do
  let nonce := nonceFor id
  try
    Async.block (Async.TCP.Socket.Client.send socket (infoLine false nonce).toUTF8)
  catch _ => pure ()
  readDialogue state id nonce socket

/-- Copy bytes in one direction until the source ends, then close the
destination's write side. -/
private partial def relay (from_ to_ : Async.TCP.Socket.Client) : IO Unit := do
  try
    match ← Async.block (Async.TCP.Socket.Client.recv? from_ 65536) with
    | none =>
      (try Async.block (Async.TCP.Socket.Client.shutdown to_) catch _ => pure ())
    | some bytes =>
      Async.block (Async.TCP.Socket.Client.send to_ bytes)
      relay from_ to_
  catch _ => pure ()

/-- Record that `connection`'s TLS front reached `stage`, replacing its earlier
entry so a failure report names one stage per connection. -/
private def recordTlsStage (state : PeerState) (connection : Nat) (stage : TlsStage) :
    IO Unit :=
  state.tlsStages.modify (fun stages =>
    (stages.filter fun entry => entry.1 != connection) ++ [(connection, stage)])

/-- The number of stderr characters a failed TLS setup report keeps. -/
private def socatStderrSampleLimit : Nat := 4096

/-- Append a stderr chunk to a bounded sample, keeping the most recent
characters so a terminator cannot grow the report without limit. -/
private def sampleStderr (previous chunk : String) : String :=
  let all := previous ++ chunk
  if all.length ≤ socatStderrSampleLimit then all
  else (all.drop (all.length - socatStderrSampleLimit)).toString

/-- The loopback port a socat `-d -d` readiness line announces, when the line is
the `listening on AF=2 127.0.0.1:<port>` one. -/
private def socatPortOfLine (line : String) : Option UInt16 :=
  if (line.splitOn "listening on AF=2 127.0.0.1:").length > 1 then
    match (line.splitOn ":").reverse.head? with
    | some portText =>
      match portText.trimAscii.toString.toNat? with
      | some port => if port < 65536 then some port.toUInt16 else none
      | none => none
    | none => none
  else
    none

/-- The single reader of a terminator's stderr.  It announces the readiness
port once, keeps a bounded sample of the actual stderr for a failed setup
report, then keeps draining the pipe so it cannot fill; no second reader
competes for the same line.  End of stream is a read that returns no bytes, not
an empty line: a line can be empty and the stream can still be open. -/
private partial def pumpSocatStderr (child : SocatChild)
    (announcedPort : IO.Promise (Option UInt16)) (sample : IO.Ref String)
    (announced : Bool) : IO Unit := do
  try
    let line ← child.stderr.getLine
    if line.isEmpty then
      if !announced then
        IO.Promise.resolve none announcedPort
    else
      let mut announced := announced
      if !announced then
        match socatPortOfLine line.trimAscii.toString with
        | some port =>
          IO.Promise.resolve (some port) announcedPort
          announced := true
        | none => pure ()
      sample.modify (fun previous => sampleStderr previous line)
      pumpSocatStderr child announcedPort sample announced
  catch _ =>
    if !announced then
      IO.Promise.resolve none announcedPort

/-- Wait at most until `deadline` for a promise to resolve.  This bounds setup
only; a scenario's asserted outcome is never a timeout. -/
private partial def awaitResolved {α : Type} (promise : IO.Promise α)
    (deadline : Nat) : IO Bool := do
  if ← promise.isResolved then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    return false
  sleepMillis 5
  awaitResolved promise deadline

/-- Wait at most until `deadline` for a child to be reaped. -/
private partial def reapChild (child : SocatChild) (deadline : Nat) : IO Bool := do
  match ← child.tryWait with
  | some _ => return true
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      return false
    sleepMillis 5
    reapChild child deadline

/-- Terminate a terminator and join it.  A child that survives SIGTERM gets one
SIGKILL and a second bounded reap, so teardown reports rather than hides a
process that will not go away. -/
private def closeChild (child : SocatChild) : IO (Option String) := do
  try child.kill catch _ => pure ()
  if ← reapChild child ((← IO.monoMsNow) + 2000) then
    return none
  try
    let _ ← IO.Process.output
      { cmd := "bash", args := #["-c", "kill -KILL \"$1\"", "_", toString child.pid] }
    pure ()
  catch _ => pure ()
  if ← reapChild child ((← IO.monoMsNow) + 3000) then
    return none
  else
    return some "the socat terminator did not exit"

/-- Serve one TLS front connection: send the plaintext INFO first, start one
loopback `socat OPENSSL-LISTEN` terminator for this front, and relay its bytes
to the terminator.  The decrypted dialogue is parsed by the backend listener. -/
private def serveTlsFront (state : PeerState) (id : Nat)
    (front : Async.TCP.Socket.Client) : IO Unit := do
  let nonce := nonceFor id
  let infoSent ← try
      Async.block (Async.TCP.Socket.Client.send front (infoLine true nonce).toUTF8)
      pure true
    catch _ => pure false
  state.sockets.modify (· ++ [(id, front)])
  recordTlsStage state id (if infoSent then .accepted else .infoFailed)
  match ← state.backendPort.get, ← state.serverCertificate.get, ← state.serverKey.get with
  | some backendPort, some certificate, some key =>
    recordTlsStage state id .spawning
    let spawned ← try
        let child : SocatChild ← IO.Process.spawn
          { cmd := "socat"
            args := #["-d", "-d",
              s!"OPENSSL-LISTEN:0,bind=127.0.0.1,cert={certificate},key={key},verify=0,reuseaddr",
              s!"TCP:127.0.0.1:{backendPort}"]
            stdin := .null, stdout := .null, stderr := .piped }
        pure (some child)
      catch error =>
        recordTlsStage state id (.spawnFailed (toString error))
        pure none
    match spawned with
    | none => pure ()
    | some child =>
      recordTlsStage state id .awaitingPort
      let kill : IO Unit := do
        match ← closeChild child with
        | some detail => state.cleanupFailures.modify (· ++ [detail])
        | none => pure ()
      let killRef ← IO.mkRef (some kill : Option (IO Unit))
      state.terminators.modify (· ++ [(id, killRef, front)])
      -- One reader owns stderr: it announces the port, samples the child's
      -- actual output, and keeps draining.
      let announcedPort ←
        (IO.Promise.new : IO (IO.Promise (Option UInt16)))
      let reader ← IO.asTask
        (pumpSocatStderr child announcedPort state.tlsStderr false)
      state.tasks.modify (· ++ [reader])
      let resolved ← awaitResolved announcedPort ((← IO.monoMsNow) + 5000)
      if !resolved then
        -- No listener was announced within the setup bound: end the
        -- terminator and its reader instead of leaving either parked.
        recordTlsStage state id .portNotAnnounced
        kill
        pure ()
      else
        match ← IO.wait announcedPort.result? with
        | some (some port) =>
          recordTlsStage state id (.connectingBridge port)
          let upstream ← Async.TCP.Socket.Client.mk
          state.sockets.modify (· ++ [(id, upstream)])
          let connected ← try
              Async.block (Async.TCP.Socket.Client.connect upstream (loopback port))
              pure true
            catch _ => pure false
          if connected then
            recordTlsStage state id .bridgeConnected
            let forward ← IO.asTask (Async.block (relay front upstream))
            let backward ← IO.asTask (Async.block (relay upstream front))
            state.tasks.modify (· ++ [forward, backward])
            pure ()
          else
            recordTlsStage state id .bridgeFailed
            kill
        | _ =>
          recordTlsStage state id .stderrEnded
          kill
          pure ()
  | _, _, _ =>
    recordTlsStage state id
      (.unprepared "the backend port, certificate or key was missing")

/-- Accept the plaintext connections the terminator opens toward the backend,
bind each to the front connection that caused it, and parse its decrypted
dialogue. -/
private partial def backendAcceptLoop (server : Async.TCP.Socket.Server)
    (state : PeerState) : IO Unit := do
  if ← state.stop.get then
    return
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none =>
    sleepMillis 1
    backendAcceptLoop server state
  | some socket =>
    let id ← state.pendingFront.modifyGet fun ids =>
      match ids with
      | id :: rest => (id, rest)
      | [] => (0, [])
    let nonce := nonceFor id
    state.sockets.modify (· ++ [(id, socket)])
    let task ← IO.asTask (readDialogue state id nonce socket)
    state.tasks.modify (· ++ [task])
    backendAcceptLoop server state

/-- Accept front connections, give each its id, and serve its carrier. -/
private partial def acceptLoop (server : Async.TCP.Socket.Server) (state : PeerState)
    (nextId : IO.Ref Nat) : IO Unit := do
  if ← state.stop.get then
    return
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none =>
    sleepMillis 1
    acceptLoop server state nextId
  | some socket =>
    let id ← nextId.modifyGet fun next => (next, next + 1)
    state.accepted.modify (· + 1)
    if state.tls then
      state.pendingFront.modify (· ++ [id])
      let task ← IO.asTask (serveTlsFront state id socket)
      state.tasks.modify (· ++ [task])
    else
      state.sockets.modify (· ++ [(id, socket)])
      let task ← IO.asTask (servePlain state id socket)
      state.tasks.modify (· ++ [task])
    acceptLoop server state nextId

/-- Start the peer.  `tls` selects the verified-TLS carrier; `material` carries
the certificate, key and local authority the client trusts, and must be
present when `tls` is true. -/
private def Peer.start (tls : Bool) (material : Option Material) : IO Peer := do
  let records ← IO.mkRef ([] : List ConnectRecord)
  let accepted ← IO.mkRef 0
  let stop ← IO.mkRef false
  let pendingFront ← IO.mkRef ([] : List Nat)
  let backendPort ← IO.mkRef (none : Option UInt16)
  let serverCertificate ← IO.mkRef (none : Option System.FilePath)
  let serverKey ← IO.mkRef (none : Option System.FilePath)
  match material with
  | some item =>
    serverCertificate.set (some item.certificate)
    serverKey.set (some item.key)
  | none => pure ()
  let terminators ← IO.mkRef
    ([] : List (Nat × IO.Ref (Option (IO Unit)) × Async.TCP.Socket.Client))
  let sockets ← IO.mkRef ([] : List (Nat × Async.TCP.Socket.Client))
  let tasks ← IO.mkRef ([] : List (Task (Except IO.Error Unit)))
  let cleanupFailures ← IO.mkRef ([] : List String)
  let tlsStages ← IO.mkRef ([] : List (Nat × TlsStage))
  let tlsStderr ← IO.mkRef ""
  let state : PeerState :=
    { tls, records, accepted, stop, pendingFront, backendPort, serverCertificate,
      serverKey, terminators, sockets, tasks, cleanupFailures, tlsStages,
      tlsStderr }
  let backendAccepting ←
    if tls then
      let backendServer ← Async.TCP.Socket.Server.mk
      backendServer.bind (loopback 0)
      backendServer.listen 64
      let address ← backendServer.getSockName
      let port :=
        match address with
        | .v4 address => address.port
        | .v6 address => address.port
      backendPort.set (some port)
      let task ← IO.asTask (backendAcceptLoop backendServer state)
      pure (some task)
    else
      pure none
  let server ← Async.TCP.Socket.Server.mk
  server.bind (loopback 0)
  server.listen 64
  let address ← server.getSockName
  let port :=
    match address with
    | .v4 address => address.port
    | .v6 address => address.port
  let nextId ← IO.mkRef 0
  let accepting ← IO.asTask (acceptLoop server state nextId)
  return { port, caFile := material.map (·.caFile), state, accepting, backendAccepting }

private def Peer.records (peer : Peer) : IO (List ConnectRecord) :=
  peer.state.records.get

private def Peer.record (peer : Peer) (id : Nat) : IO (Option ConnectRecord) := do
  return (← peer.state.records.get).find? (fun record => record.connection == id)

private def Peer.accepted (peer : Peer) : IO Nat :=
  peer.state.accepted.get

/-- Drop one front connection.  On the TLS carrier the terminator is killed
first, so the stream ends without a `close_notify`. -/
private def Peer.dropConnection (peer : Peer) (id : Nat) : IO Unit := do
  for (other, kill, front) in ← peer.state.terminators.get do
    if other == id then
      match ← kill.get with
      | some stop => (try stop catch _ => pure ())
      | none => pure ()
      (try Async.block (Async.TCP.Socket.Client.shutdown front) catch _ => pure ())
  for (other, socket) in ← peer.state.sockets.get do
    if other == id then
      (try Async.block (Async.TCP.Socket.Client.shutdown socket) catch _ => pure ())

/-- Wait until every task in `tasksRef` has finished, or until `deadline`.
Returns the number still running.  The list is re-read on each pass so a task
registered by another task while this waits is included. -/
private partial def waitTasks (tasksRef : IO.Ref (List (Task (Except IO.Error Unit))))
    (deadline : Nat) : IO Nat := do
  let tasks ← tasksRef.get
  let mut unfinished := 0
  for task in tasks do
    if !(← IO.hasFinished task) then
      unfinished := unfinished + 1
  if unfinished == 0 then
    return 0
  if (← IO.monoMsNow) ≥ deadline then
    return unfinished
  sleepMillis 5
  waitTasks tasksRef deadline

/-- Stop the peer and join what it started.  A terminator is killed and reaped,
every socket is shut down, the accept loops are awaited, and every dialogue or
relay task is joined under a bound.  A child or task that survives is reported
rather than left for a forced process exit to hide. -/
private def Peer.stop (peer : Peer) : IO (Option String) := do
  if ← peer.state.stop.get then
    return none
  peer.state.stop.set true
  for (_, kill, front) in ← peer.state.terminators.get do
    match ← kill.get with
    | some stop => (try stop catch _ => pure ())
    | none => pure ()
    (try Async.block (Async.TCP.Socket.Client.shutdown front) catch _ => pure ())
  for (_, socket) in ← peer.state.sockets.get do
    (try Async.block (Async.TCP.Socket.Client.shutdown socket) catch _ => pure ())
  let deadline ← IO.monoMsNow
  let _ ← awaitTask peer.accepting (deadline + 2000)
  match peer.backendAccepting with
  | some task =>
    let _ ← awaitTask task (deadline + 2000)
    pure ()
  | none => pure ()
  let lingering ← waitTasks peer.state.tasks (deadline + 10000)
  if lingering > 0 then
    peer.state.cleanupFailures.modify (· ++ [s!"{lingering} peer task(s) did not finish"])
  let failures ← peer.state.cleanupFailures.get
  if failures.isEmpty then
    return none
  else
    return some (String.intercalate "; " failures)

/-- Format the TLS peer's recorded stages and bounded stderr sample for a
setup-failure report.  Each front's furthest stage names where the peer-side
setup stopped; a bridge-connected stage means the peer-side setup completed
before the start failure, and the sample shows what `socat` itself said. -/
private def Peer.tlsSetupReport (peer : Peer) : IO String := do
  let stages ← peer.state.tlsStages.get
  let sample ← peer.state.tlsStderr.get
  let stageLines ←
    if stages.isEmpty then
      pure ["TLS peer stages: none recorded (no front connection reached a terminator stage)"]
    else
      pure <| "TLS peer stages:" :: stages.map (fun (connection, stage) =>
        s!"  connection {connection}: {stage.describe}")
  let sampleText := sample.trimAscii.toString
  let sampleLines :=
    if sampleText.isEmpty then
      ["socat stderr: none captured"]
    else
      "socat stderr:" :: sampleText.splitOn "\n"
  return String.intercalate "\n" (stageLines ++ sampleLines)

/-- Prefix a public-start failure with the TLS peer's own observations; the
plaintext selector's failures are reported unaltered. -/
private def withTlsReport (tls : Bool) (peer : Peer) (detail : String) : IO String := do
  if tls then
    return detail ++ "\n" ++ (← peer.tlsSetupReport)
  else
    return detail

/-! ## Reading the parsed CONNECT

A field is read from the parsed member map; an absent member and a member
whose value does not decode are distinct observations. -/

private def membersOf (record : ConnectRecord) : Except String (List (String × ByteArray)) :=
  record.members

private def memberKeys (members : List (String × ByteArray)) : String :=
  String.intercalate ", " (members.map (·.1))

private def stringField? (record : ConnectRecord) (key : String) :
    Except String (Option String) := do
  let members ← membersOf record
  match members.find? (fun member => member.1 == key) with
  | some (_, value) => return some (← Nats.Info.decodeString value)
  | none => return none

private def boolField? (record : ConnectRecord) (key : String) :
    Except String (Option Bool) := do
  let members ← membersOf record
  match members.find? (fun member => member.1 == key) with
  | some (_, value) => return some (← Nats.Info.decodeBool value)
  | none => return none

/-- The same-connection positive controls: the peer parsed a CONNECT object,
and its `lang`, carrier `tls_required`, configured `nkey`, and `sig` for this
connection's own INFO nonce are the configured values.  These are setup
preconditions, not the asserted name relation. -/
private def verifyControls (config : Config) (record : ConnectRecord) :
    Except String Unit := do
  let members ← match record.members with
    | .ok members => pure members
    | .error message =>
      throw s!"the peer could not parse the CONNECT on connection {record.connection}: {message}"
  let some lang ← stringField? record "lang"
    | throw s!"the parsed CONNECT on connection {record.connection} has no lang member; it carried {memberKeys members}"
  if lang != "Lean" then
    throw s!"the parsed CONNECT on connection {record.connection} declared lang {repr lang}, not Lean"
  let some tlsRequired ← boolField? record "tls_required"
    | throw s!"the parsed CONNECT on connection {record.connection} has no tls_required member; it carried {memberKeys members}"
  if tlsRequired != config.tls.isSome then
    throw s!"the parsed CONNECT on connection {record.connection} declared tls_required {tlsRequired}, not (Config.tls.isSome) = {config.tls.isSome}"
  let some credential := config.credential
    | throw "the scenario's Config carries no credential"
  let (expectedKey, seed) ← match credential with
    | .nkey key seed => pure (key, seed)
    | _ => throw "the scenario's Config credential is not the configured NKey"
  let some nkey ← stringField? record "nkey"
    | throw s!"the parsed CONNECT on connection {record.connection} has no nkey member; it carried {memberKeys members}"
  if nkey != expectedKey then
    throw s!"the parsed CONNECT on connection {record.connection} carried nkey {repr nkey}, not the configured public key {repr expectedKey}"
  let expectedSignature ← match config.signer seed record.nonce with
    | .ok signature => pure signature
    | .error message =>
      throw s!"the configured signer failed for the INFO nonce {repr record.nonce} on connection {record.connection}: {message}"
  let some signature ← stringField? record "sig"
    | throw s!"the parsed CONNECT on connection {record.connection} has no sig member; it carried {memberKeys members}"
  if signature != expectedSignature then
    throw s!"the parsed CONNECT on connection {record.connection} carried sig {repr signature}, not the configured signer's result for its own INFO nonce {repr record.nonce}"

/-- The asserted relation: the parsed CONNECT's `name` equals
`Config.clientName`.  An absent member, an undecodable value and a different
string are all the same failed equality. -/
private def verifyName (config : Config) (record : ConnectRecord) :
    Except String Unit := do
  let members ← membersOf record
  let name ← match ← stringField? record "name" with
    | some name => pure name
    | none =>
      throw s!"the parsed CONNECT on connection {record.connection} has no name member; it carried {memberKeys members}"
  if name != config.clientName then
    throw s!"the parsed CONNECT on connection {record.connection} declared name {repr name}, not Config.clientName {repr config.clientName}"

/-! ## Certificate material for the verified carrier -/

private def runTool (command : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := command, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{command} exited with status {output.exitCode}:\n{output.stderr}")

private def generateMaterial (directory : System.FilePath) : IO Material := do
  let caKey := directory / "ca.key"
  let caCertificate := directory / "ca.pem"
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
    "-keyout", toString caKey, "-out", toString caCertificate,
    "-subj", "/CN=tcp11a-identity-ca",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  let key := directory / "server.key"
  let request := directory / "server.csr"
  let certificate := directory / "server.pem"
  let extensions := directory / "server.ext"
  IO.FS.writeFile extensions <|
    "basicConstraints=critical,CA:FALSE\n" ++
    "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
    "extendedKeyUsage=serverAuth\n" ++
    "subjectAltName=IP:127.0.0.1\n"
  runTool "openssl" #[
    "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", toString key, "-out", toString request,
    "-subj", "/CN=tcp11a-identity-server"]
  runTool "openssl" #[
    "x509", "-req", "-in", toString request,
    "-CA", toString caCertificate, "-CAkey", toString caKey,
    "-CAserial", toString (directory / "ca.srl"), "-CAcreateserial",
    "-days", "2", "-sha256", "-out", toString certificate,
    "-extfile", toString extensions]
  return { caFile := caCertificate, certificate, key }

/-! ## The caller -/

private def seed : Nats.Auth.Seed :=
  { seedType := Nats.Auth.userSeedType
    seed := ByteArray.mk (Array.replicate 32 (0x2A : UInt8)) }

private def publicKey : String := "UABC"

private def configSigner : Nats.Auth.Signer :=
  fun _ nonce => .ok s!"signature-for-{nonce}"

private def scenarioConfig (port : UInt16) (material : Option Material) : Config :=
  let tlsConfig : Option Nats.Transport.TLS.Config :=
    material.map fun item => { caFile := some item.caFile }
  { host := "127.0.0.1"
    port
    credential := some (.nkey publicKey seed)
    signer := configSigner
    clientName := "caller"
    connectTimeoutMs := 5000
    tls := tlsConfig }

private inductive Result where
  | passed
  | assertion (detail : String)
  | setup (detail : String)

private def Result.describe : Result → String
  | .passed => "every relation held"
  | .assertion detail => s!"assertion failed: {detail}"
  | .setup detail => s!"setup failed: {detail}"

private def finish (selector : String) (result : Result) : IO UInt32 := do
  match result with
  | .passed =>
    IO.println s!"PASS  {selector}"
    return 0
  | .assertion detail =>
    IO.println s!"ASSERTION-FAILURE  {selector}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    return 1
  | .setup detail =>
    IO.println s!"SETUP-FAILURE  {selector}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    return 2

private partial def waitRecordUntil (peer : Peer) (id : Nat) (deadline : Nat) :
    IO (Option ConnectRecord) := do
  match ← peer.record id with
  | some record => return some record
  | none =>
    if (← IO.monoMsNow) ≥ deadline then
      return none
    sleepMillis 5
    waitRecordUntil peer id deadline

private def waitRecord (peer : Peer) (id : Nat) (milliseconds : Nat) :
    IO (Option ConnectRecord) := do
  waitRecordUntil peer id ((← IO.monoMsNow) + milliseconds)

/-- Assert the established connection, and only then the replacement. -/
private def checkRelations (peer : Peer) (config : Config) : IO Result := do
  let accepted ← pollUntil ((← IO.monoMsNow) + 5000) (do return (← peer.accepted) ≥ 1)
  if !accepted then
    return .setup "the peer never accepted the client's connection"
  let some record0 ← waitRecord peer 0 5000
    | return .setup "the peer never parsed a CONNECT on connection 0"
  match verifyControls config record0 with
  | .error detail => return .setup detail
  | .ok () =>
    match verifyName config record0 with
    | .error detail => return .assertion detail
    | .ok () =>
      -- The initial name equality held.  The peer drops the established
      -- connection; the replacement carries its own distinct INFO nonce.
      peer.dropConnection 0
      let some record1 ← waitRecord peer 1 10000
        | return .setup "no replacement connection's CONNECT was parsed after connection 0 was dropped"
      match verifyControls config record1 with
      | .error detail => return .setup detail
      | .ok () =>
        match verifyName config record1 with
        | .error detail => return .assertion detail
        | .ok () =>
          let first? := stringField? record0 "sig"
          let second? := stringField? record1 "sig"
          match first?, second? with
          | .ok (some first), .ok (some second) =>
            if first == second then
              return .assertion
                "the replacement connection's CONNECT reused the first connection's signature"
            else
              return .passed
          | _, _ =>
            return .setup "the parsed signature relation could not be read back"

private def runScenario (selector : String) : IO UInt32 := do
  let tls := selector == "TCP11a-tls"
  IO.FS.withTempDir fun directory => do
    let material ← if tls then some <$> generateMaterial directory else pure none
    let peer ← Peer.start tls material
    let clientRef ← IO.mkRef (none : Option Client)
    let outcomeRef ← IO.mkRef (Result.setup "the scenario did not complete")
    try
      let config := scenarioConfig peer.port material
      match ← Nats.Transport.TCP.start config with
      | .error error =>
        let detail ← withTlsReport tls peer
          (s!"the public start returned {error} ({repr error})")
        outcomeRef.set (.setup detail)
      | .ok client => do
        clientRef.set (some client)
        outcomeRef.set (← checkRelations peer config)
    catch error =>
      let detail ← withTlsReport tls peer (s!"the scenario could not run: {error}")
      outcomeRef.set (.setup detail)
    match ← clientRef.get with
    | some client =>
      (try let _ ← client.close catch _ => pure ())
    | none => pure ()
    let cleanup ← peer.stop
    let outcome ← outcomeRef.get
    match cleanup with
    | none => finish selector outcome
    | some detail =>
      finish selector (.setup
        s!"teardown did not complete: {detail}; scenario outcome: {outcome.describe}")

/-- Run one selector.  Any exception the scenario setup itself raises — a
missing tool, a certificate, the peer, or the temporary directory — is reported
as its own setup failure; only an asserted relation's failure is exit 1. -/
private def runSelector (selector : String) : IO UInt32 := do
  try
    runScenario selector
  catch error =>
    IO.println s!"SETUP-FAILURE  {selector}"
    IO.println s!"      the scenario could not be set up: {error}"
    return 2

end Tcp11aIdentity

def main (args : List String) : IO UInt32 :=
  match args with
  | [selector] =>
    if selector == "TCP11a-nats" || selector == "TCP11a-tls" then do
      let status ← Tcp11aIdentity.runSelector selector
      -- The scenario's own waits are bounded, its peer is stopped and joined
      -- and its temporary directory is gone by the time this returns; the
      -- result is printed, so flush it and cross the final process boundary
      -- with that status rather than waiting on any library task.
      (← IO.getStdout).flush
      IO.Process.exit status.toUInt8
    else do
      IO.eprintln s!"unknown selector {repr selector}; expected TCP11a-nats or TCP11a-tls"
      return 3
  | _ => do
    IO.eprintln "usage: nats-transport-tcp-contract-reconnect-identity <TCP11a-nats|TCP11a-tls>"
    return 3
