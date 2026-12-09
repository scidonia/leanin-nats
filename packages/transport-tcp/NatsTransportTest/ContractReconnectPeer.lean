/-
  A deterministic TCP/NATS peer for the reconnect and TLS contracts.

  The peer binds loopback on an OS-chosen port and accepts any number of
  connections, each with its own id and scripted `INFO`.  It parses `CONNECT`,
  `SUB`, `UNSUB`, `PUB`, `HPUB` and `PING` with their operands and command order,
  records every command with the connection it arrived on, answers a `PING`
  with `PONG` when automatic answering is enabled, and can send `MSG`, `HMSG`,
  `PONG`, server `PING`, `-ERR` and raw bytes on a chosen connection, close that
  connection, or stop accepting.

  For TLS, the peer sends plaintext `INFO` on the accepted socket, then starts
  a local `socat OPENSSL-LISTEN` TLS terminator with the generated certificate
  and key; `socat` connects to the plaintext backend listener. The peer relays
  raw TLS bytes in both directions between the accepted socket and its loopback
  connection to `socat`; the backend parses the decrypted NATS dialogue and
  writes responses back through `socat` and that relay.
  `Peer.terminateTlsAbrupt` sends SIGKILL to `socat`, cutting the TLS stream
  without `close_notify`.

  Nothing here spawns `nats-server`, reads a system clock for a decision, or
  reaches a host outside loopback.  A watchdog is only a bound on waiting for a
  signal, never the observation a contract asserts.
-/
import Nats.Wire
import NatsTransport.Client
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer
import Std.Sync.Channel

namespace Nats.Transport.TCP.Test.Contract

open Std
open Std.Async

/-! ## Harness helpers -/

/-- Report one scenario under its own name, with the outcome it observed
instead when it did not hold.  A passing scenario carries no detail. -/
def report (name : String) (detail : Option String) : IO UInt32 := do
  match detail with
  | none => IO.println s!"PASS  {name}"; return 0
  | some text => do
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
    return 1

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Poll a predicate until it holds or `deadline` passes. -/
partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    return false
  sleepMillis 5
  pollUntil deadline ready

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
def awaitPromise (promise : IO.Promise Unit) (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + milliseconds) (do return ← promise.isResolved)

/-- Wait at most `milliseconds` for a task; `none` when the wait ran out. -/
def awaitWithin (task : Task α) (milliseconds : Nat) : IO (Option α) := do
  let deadline ← IO.monoMsNow
  if ← pollUntil (deadline + milliseconds) (do return ← IO.hasFinished task) then
    return some (← IO.wait task)
  else
    return none

/-! ## The scripted fake clock

`nowMs` is a value the driver sets; `waitUntil` records the absolute target and
returns a selector the driver releases.  Jitter samples and the bound they were
requested for are recorded the same way, so a scenario binds a retry schedule to
the clock's own observation rather than to elapsed time. -/

structure FakeClock where
  now : IO.Ref Nat
  waits : IO.Ref (List (Nat × IO.Promise Unit))
  jitterBounds : IO.Ref (List Nat)
  jitterSample : IO.Ref Nat
  /-- Every absolute target the client has asked `waitUntil` to arm, in order. -/
  arms : IO.Ref (List Nat)
  /-- Subscribers to new arm targets.  A subscriber registers after checking
  the list, so an arm recorded before registration is never lost. -/
  armWaiters : IO.Ref (List (IO.Promise Unit))
  /-- Pending `waitNextArm` observers, each with the cursor it resumes after.
  A registration and an arm check share the clock's lock, so a publication
  cannot slip between them. -/
  nextArmWaiters : IO.Ref (List (Nat × IO.Promise Nat))
  /-- Serializes wait registration, arm publication, selector subscription and
  `advanceTo`, so an observed arm always has a registered or already-resolved
  wait behind it. -/
  lock : Std.BaseMutex

def FakeClock.new (sample : Nat := 0) : IO FakeClock := do
  return { now := ← IO.mkRef 0
           waits := ← IO.mkRef []
           jitterBounds := ← IO.mkRef []
           jitterSample := ← IO.mkRef sample
           arms := ← IO.mkRef []
           armWaiters := ← IO.mkRef []
           nextArmWaiters := ← IO.mkRef []
           lock := ← Std.BaseMutex.new }

private def promiseSelector (promise : IO.Promise Unit) : Selector Unit :=
  { tryFn := do
      if ← promise.isResolved then return some () else return none
    registerFn := fun waiter => do
      let _ ← IO.asTask do
        let _ ← IO.wait promise.result?
        waiter.race (pure ()) fun resolved => resolved.resolve (.ok ())
      return ()
    unregisterFn := pure () }

/-- A selector that is ready once the task has finished. -/
def taskSelector {α : Type} (task : Task α) : Selector α :=
  { tryFn := do
      if ← IO.hasFinished task then return some task.get else return none
    registerFn := fun waiter => do
      let _ ← IO.chainTask task fun result =>
        waiter.race (pure ()) fun resolved => resolved.resolve (.ok result)
    unregisterFn := pure () }

private def FakeClock.withLock {α : Type} (fake : FakeClock) (action : IO α) : IO α := do
  fake.lock.lock
  try
    action
  finally
    fake.lock.unlock

/-- Read the first arm recorded after `cursor`, if any.  Callers hold the
clock's lock. -/
private def firstArmAfter (fake : FakeClock) (cursor : Nat) : IO (Option Nat) := do
  let arms ← fake.arms.get
  return (arms.drop cursor).head?

/-- A selector for the first arm recorded after `cursor`.  A subscription made
after that arm still observes it, and a registration racing an arm resolves
either way.  Registration and arm reads share the clock's lock with `waitUntil`
and `advanceTo`, so subscription cannot interleave with publication. -/
def FakeClock.armSelector (fake : FakeClock) (cursor : Nat) : Selector Nat :=
  { tryFn := do
      fake.withLock do
        match ← firstArmAfter fake cursor with
        | some target => return some target
        | none => return none
    registerFn := fun waiter => do
      let pending ← fake.withLock do
        match ← firstArmAfter fake cursor with
        | some target => return some target
        | none => do
          let promise ← IO.Promise.new
          fake.armWaiters.modify (· ++ [promise])
          match ← firstArmAfter fake cursor with
          | some target => return some target
          | none =>
            let _ ← IO.asTask do
              let _ ← IO.wait promise.result?
              let target ← fake.withLock do
                firstArmAfter fake cursor
              match target with
              | some target =>
                waiter.race (pure ()) fun resolved => resolved.resolve (.ok target)
              | none =>
                waiter.race (pure ()) fun resolved => resolved.resolve (.ok 0)
            return none
      match pending with
      | some target =>
        waiter.race (pure ()) fun resolved => resolved.resolve (.ok target)
      | none => pure ()
    unregisterFn := pure () }

/-- Observe the first arm recorded after `cursor`, waiting for one if none has
been published yet.  Checking the list and registering a waiter share the
clock's lock with `waitUntil`, so an arm is never published between the check
and the registration.  The result is that arm's exact recorded target. -/
def FakeClock.waitNextArm (fake : FakeClock) (cursor : Nat) : IO Nat := do
  let promise ← IO.Promise.new
  let published ← fake.withLock do
    match ← firstArmAfter fake cursor with
    | some target => return some target
    | none =>
      fake.nextArmWaiters.modify (· ++ [(cursor, promise)])
      return none
  match published with
  | some target => return target
  | none =>
    match ← IO.wait promise.result? with
    | some target => return target
    | none => throw (IO.userError "the arm observer promise was dropped")

/-- The race between a public task's result and the next retry-arm event. -/
inductive Race (α : Type) where
  | taskResult (value : α)
  | arm (target : Nat)
  deriving Repr

/-- Select between a task and the next arm after `cursor`, without a timeout. -/
def FakeClock.raceWithArm {α : Type} (fake : FakeClock) (cursor : Nat) (task : Task α) :
    IO (Race α) :=
  Async.block do
    let publicSel : Selectable (Race α) :=
      { selector := taskSelector task, cont := fun value => pure (.taskResult value) }
    let armSel : Selectable (Race α) :=
      { selector := fake.armSelector cursor, cont := fun target => pure (.arm target) }
    Selectable.one #[publicSel, armSel]

/-- The test-facing clock.  A wait's selector fires only when the driver
releases its target; nothing elapses on its own. -/
def FakeClock.clock (fake : FakeClock) : Client.Testing.FetchClock :=
  { nowMs := fake.now.get
    waitUntil := fun target => do
      fake.withLock do
        let promise ← IO.Promise.new
        if target ≤ (← fake.now.get) then
          promise.resolve ()
        else
          fake.waits.modify (· ++ [(target, promise)])
        -- Publish the arm only once the wait is registered, or already
        -- resolved when it was due at request time.
        fake.arms.modify (· ++ [target])
        let waiters ← fake.armWaiters.get
        fake.armWaiters.set []
        for waiter in waiters do waiter.resolve ()
        -- Observers that registered before this arm become observable now,
        -- after the wait above was registered or resolved.
        let observers ← fake.nextArmWaiters.get
        let mut pending : List (Nat × IO.Promise Nat) := []
        for observer in observers do
          match ← firstArmAfter fake observer.1 with
          | some target => observer.2.resolve target
          | none => pending := pending ++ [observer]
        fake.nextArmWaiters.set pending
        return promiseSelector promise
    jitterBelow := fun bound => do
      fake.jitterBounds.modify (· ++ [bound])
      fake.jitterSample.get }

/-- The first armed wait target, when one has been armed. -/
def FakeClock.nextWait (fake : FakeClock) : IO (Option Nat) := do
  let waits ← fake.waits.get
  match waits with
  | [] => return none
  | (target, _) :: _ => return some target

/-- Wait until the client has armed a wait, then report its target. -/
partial def FakeClock.waitArmedUntil (fake : FakeClock) (deadline : Nat) :
    IO (Option Nat) := do
  match ← fake.nextWait with
  | some target => return some target
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    else sleepMillis 5; fake.waitArmedUntil deadline

def FakeClock.waitArmed (fake : FakeClock) (milliseconds : Nat := 5000) :
    IO (Option Nat) := do
  let deadline ← IO.monoMsNow
  fake.waitArmedUntil (deadline + milliseconds)

/-- Wait until the client armed a wait whose absolute target is `target`.
Unlike `waitArmed`, this ignores an earlier unrelated deadline (a request's own
timeout, for example) so a scenario releases only the retry it names. -/
partial def FakeClock.waitTarget (fake : FakeClock) (target : Nat)
    (milliseconds : Nat := 4000) : IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    let waits ← fake.waits.get
    if waits.any (fun entry => entry.1 == target) then return true
    else if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
    else sleepMillis 5; go
  go

/-- Advance virtual time to `target` and release every wait due at or before it.
Shares the clock's lock with `waitUntil`, so a wait cannot be registered after
its target has already been advanced past. -/
def FakeClock.advanceTo (fake : FakeClock) (target : Nat) : IO Unit := do
  fake.withLock do
    fake.now.set target
    let waits ← fake.waits.get
    let (due, later) := waits.partition (fun entry => entry.1 ≤ target)
    fake.waits.set later
    for (_, promise) in due do
      promise.resolve ()

/-- Release every armed wait without changing the recorded jitter. -/
def FakeClock.releaseAll (fake : FakeClock) (target : Nat := 1000000000) : IO Unit :=
  fake.advanceTo target

/-- Repeatedly release the next armed wait until `stop` is set.  This is the
only scheduler a scenario uses; a wait is released at its recorded target, so
the client's own clock target is what the peer's accept follows. -/
partial def FakeClock.pumpUntilStopped (fake : FakeClock) (stop : IO.Ref Bool) : IO Unit := do
  if ← stop.get then return ()
  match ← fake.nextWait with
  | some target => do
    if target ≤ (← fake.now.get) then sleepMillis 2
    else fake.advanceTo target
  | none => sleepMillis 2
  fake.pumpUntilStopped stop

/-- Start a client on the peer with the fake clock. -/
def startWithClock (config : Config) (fake : FakeClock) :
    IO (Except ClientError Client) :=
  Client.Testing.startWithFetchClock config fake.clock

/-- Start a client on the peer with the fake clock, beside the opaque owner
token for the read/recovery loop it starts.  A scenario that closes during an
armed retry uses the token to join that loop after releasing its exact target;
the plain starter above discards the token. -/
def startWithClockAndOwner (config : Config) (fake : FakeClock) :
    IO (Except ClientError (Client × Client.Testing.ReconnectOwner)) :=
  Client.Testing.startWithFetchClockAndReconnectOwner config fake.clock

/-! ## Certificate material -/

private def runTool (command : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := command, args := args }
  if output.exitCode != 0 then
    throw (IO.userError s!"{command} exited with status {output.exitCode}:\n{output.stderr}")

private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

private def generateAuthority (directory : System.FilePath) : IO Authority := do
  let key := directory / "ca.key"
  let certificate := directory / "ca.pem"
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
    "-keyout", toString key, "-out", toString certificate, "-subj", "/CN=fake-peer-ca",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  return { key, certificate }

private def generateServerCertificate (directory : System.FilePath) (authority : Authority) :
    IO (System.FilePath × System.FilePath) := do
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
    "-keyout", toString key, "-out", toString request, "-subj", "/CN=fake-peer-server"]
  runTool "openssl" #[
    "x509", "-req", "-in", toString request,
    "-CA", toString authority.certificate, "-CAkey", toString authority.key,
    "-CAserial", toString (directory / "ca.srl"), "-CAcreateserial",
    "-days", "2", "-sha256", "-out", toString certificate, "-extfile", toString extensions]
  return (certificate, key)

/-! ## Peer records -/

inductive CommandKind where
  | connect
  | sub
  | unsub
  | pub
  | hpub
  | ping
  | pong
  deriving Repr, BEq, Inhabited

/-- A greeting that makes the peer hang up immediately after accepting: a
replacement attempt that fails without waiting for an `INFO` timeout. -/
def closeGreeting : String := "\u0000close"

structure Command where
  connection : Nat
  index : Nat
  kind : CommandKind
  subject : Option String := none
  queue : Option String := none
  sid : Option String := none
  reply : Option String := none
  maxMessages : Option Nat := none
  header : Option ByteArray := none
  payload : Option ByteArray := none
  line : String := ""
  deriving Inhabited

private def peerStdio : IO.Process.StdioConfig :=
  { stdin := .piped, stdout := .piped, stderr := .null }

private abbrev Child := IO.Process.Child peerStdio

private def socatStdio : IO.Process.StdioConfig :=
  { stdin := .null, stdout := .null, stderr := .piped }

private abbrev SocatChild := IO.Process.Child socatStdio

structure Connection where
  id : Nat
  front : Async.TCP.Socket.Client
  /-- Kill the TLS terminator, when this connection has one. -/
  child : IO.Ref (Option (IO Unit))
  backend : IO.Ref (Option Async.TCP.Socket.Client)
  closed : IO.Ref Bool

structure PeerState where
  tls : Bool
  caFile : IO.Ref (Option System.FilePath)
  serverCertificate : IO.Ref (Option System.FilePath)
  serverKey : IO.Ref (Option System.FilePath)
  backendPort : IO.Ref (Option UInt16)
  pendingFront : IO.Ref (List Nat)
  /-- Each TLS front connection: its id, its terminator's kill, and the socket
  the client connected on. -/
  terminators : IO.Ref (List (Nat × IO.Ref (Option (IO Unit)) × Async.TCP.Socket.Client))
  /-- Each TLS terminator's OS pid, for an abrupt SIGKILL. -/
  terminatorPids : IO.Ref (List (Nat × UInt32))
  greetings : IO.Ref (List String)
  connections : IO.Ref (List Connection)
  commands : IO.Ref (List Command)
  closes : IO.Ref (List Nat)
  nextIndex : IO.Ref Nat
  autoPong : IO.Ref Bool
  stop : IO.Ref Bool
  accepted : IO.Ref Nat

structure Peer where
  port : UInt16
  state : PeerState
  accepting : Task (Except IO.Error Unit)

/-- The plaintext `INFO` line a scenario scripts. -/
def infoLine (nonce : String) (headers : Bool := true) (payload : Nat := 1048576) : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-RECONNECT-PEER\""
    , "\"server_name\":\"reconnect-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"go\":\"go1.22.0\""
    , "\"host\":\"127.0.0.1\""
    , "\"port\":4222"
    , s!"\"headers\":{if headers then "true" else "false"}"
    , s!"\"max_payload\":{payload}"
    , s!"\"nonce\":\"{nonce}\"" ] ++ "}\r\n"

/-! ## Socket and child helpers -/

private def loopback (port : UInt16) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port }

private def sendFront (connection : Connection) (bytes : ByteArray) : IO Bool := do
  try
    Async.block (Async.TCP.Socket.Client.send connection.front bytes)
    return true
  catch _ => return false

/-- Send bytes on the connection's carrier.  A TLS connection's `front` is the
plaintext socket behind its `socat` terminator, so both carriers write there. -/
def Peer.send (peer : Peer) (connection : Nat) (bytes : ByteArray) : IO Bool := do
  match (← peer.state.connections.get).find? (fun c => c.id == connection) with
  | none => return false
  | some connection => sendFront connection bytes

/-- The `(subject, reply, size field)` a `PUB` line names. -/
private def pubFields (fields : List String) : Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

private def hpubFields (fields : List String) :
    Option (String × Option String × String × String) :=
  match fields with
  | ["HPUB", subject, headerField, totalField] =>
    some (subject, none, headerField, totalField)
  | ["HPUB", subject, reply, headerField, totalField] =>
    some (subject, some reply, headerField, totalField)
  | _ => none

private inductive FrameParse where
  | unknown
  | incomplete
  | malformed
  | complete (kind : CommandKind) (subject : String) (reply : Option String)
      (header : Option ByteArray) (payload : ByteArray) (after : ByteArray)

private def frameOf (line : String) (rest : ByteArray) : FrameParse :=
  let fields := line.splitOn " "
  match pubFields fields with
  | some (subject, reply, sizeField) =>
    match Nats.Wire.parseNat sizeField with
    | .error _ => .malformed
    | .ok size =>
      match Nats.Wire.takeBody rest size with
      | .error _ => .malformed
      | .ok none => .incomplete
      | .ok (some (payload, after)) =>
        .complete .pub subject reply none payload after
  | none =>
    match hpubFields fields with
    | none => .unknown
    | some (subject, reply, headerField, totalField) =>
      match Nats.Wire.parseNat headerField with
      | .error _ => .malformed
      | .ok headerSize =>
        match Nats.Wire.parseNat totalField with
        | .error _ => .malformed
        | .ok totalSize =>
          if totalSize < headerSize then
            .malformed
          else
            match Nats.Wire.takeBody rest totalSize with
            | .error _ => .malformed
            | .ok none => .incomplete
            | .ok (some (body, after)) =>
              let header := body.extract 0 headerSize
              let payload := body.extract headerSize totalSize
              .complete .hpub subject reply (some header) payload after

private def record (state : PeerState) (connection : Nat) (index : Nat)
    (kind : CommandKind) (line : String) (subject : Option String := none)
    (queue : Option String := none) (sid : Option String := none)
    (reply : Option String := none) (maxMessages : Option Nat := none)
    (header : Option ByteArray := none) (payload : Option ByteArray := none) :
    IO Unit := do
  let command : Command :=
    { connection := connection, index := index, kind := kind, subject := subject,
      queue := queue, sid := sid, reply := reply, maxMessages := maxMessages,
      header := header, payload := payload, line := line }
  state.commands.modify (fun commands => commands ++ [command])

/-- Parse every complete command in `buf`, recording it and answering a `PING`
when automatic answering is on.  Returns the unparsed remainder and whether the
dialogue must stop. -/
private partial def drive (state : PeerState) (connection : Connection)
    (buf : ByteArray) : IO (ByteArray × Bool) := do
  match Nats.Wire.lineEnd? buf with
  | none => return (buf, false)
  | some eol =>
    match Nats.Wire.toLine (buf.extract 0 eol) with
    | .error _ => return (buf, true)
    | .ok line =>
      let rest := buf.extract (eol + 2) buf.size
      let index ← state.nextIndex.modifyGet fun next => (next, next + 1)
      if line.startsWith "CONNECT " then do
        record state connection.id index .connect line
        drive state connection rest
      else if line == "PING" then do
        record state connection.id index .ping line
        if ← state.autoPong.get then
          if state.tls then
            let _ ← sendFront connection "PONG\r\n".toUTF8
            drive state connection rest
          else
            let _ ← sendFront connection "PONG\r\n".toUTF8
            drive state connection rest
        else
          drive state connection rest
      else if line == "PONG" then do
        record state connection.id index .pong line
        drive state connection rest
      else
        match line.splitOn " " with
        | ["SUB", subject, sid] => do
          record state connection.id index .sub line (some subject) (sid := some sid)
          drive state connection rest
        | ["SUB", subject, queue, sid] => do
          record state connection.id index .sub line (some subject) (some queue) (some sid)
          drive state connection rest
        | ["UNSUB", sid] => do
          record state connection.id index .unsub line (sid := some sid)
          drive state connection rest
        | ["UNSUB", sid, maxField] => do
          match Nats.Wire.parseNat maxField with
          | .ok maxMessages =>
            record state connection.id index .unsub line (sid := some sid)
              (maxMessages := some maxMessages)
          | .error _ =>
            record state connection.id index .unsub line (sid := some sid)
          drive state connection rest
        | _ =>
          match frameOf line rest with
          | .unknown => do
            if !line.isEmpty then
              record state connection.id index .pub line
            drive state connection rest
          | .incomplete => return (buf, false)
          | .malformed => return (rest, true)
          | .complete kind subject reply header payload after => do
            record state connection.id index kind line (some subject)
              (reply := reply) (header := header) (payload := some payload)
            drive state connection after

private partial def readFront (state : PeerState) (connection : Connection)
    (buf : ByteArray) : IO Unit := do
  match ← Async.block (Async.TCP.Socket.Client.recv? connection.front 65536) with
  | none =>
    unless ← connection.closed.get do
      connection.closed.set true
      state.closes.modify (· ++ [connection.id])
  | some bytes => do
    let (rest, stop) ← drive state connection (buf ++ bytes)
    if !stop then readFront state connection rest

private partial def relay (from_ to_ : Async.TCP.Socket.Client) : IO Unit := do
  try
    match ← Async.block (Async.TCP.Socket.Client.recv? from_ 65536) with
    | none => (try Async.block (Async.TCP.Socket.Client.shutdown to_) catch _ => pure ())
    | some bytes =>
      Async.block (Async.TCP.Socket.Client.send to_ bytes)
      relay from_ to_
  catch _ => pure ()

/-- Read socat's `listening on AF=2 127.0.0.1:<port>` line from its stderr. -/
private partial def socatPort (child : SocatChild) (remaining : Nat) :
    IO (Option UInt16) := do
  if remaining == 0 then return none
  match ← (try some <$> child.stderr.getLine catch _ => pure none) with
  | none => return none
  | some line =>
    if let some _ := line.splitOn "listening on AF=2 127.0.0.1:" |>.drop 1 |>.head? then
      match (line.splitOn ":").reverse.head? with
      | some portText =>
        match portText.trimAscii.toString.toNat? with
        | some port => if port < 65536 then return some port.toUInt16 else return none
        | none => socatPort child (remaining - 1)
      | none => socatPort child (remaining - 1)
    else
      socatPort child (remaining - 1)

/-- The `INFO` a connection's accept order selects. -/
private def greetingFor (state : PeerState) (id : Nat) : IO String := do
  let greetings ← state.greetings.get
  pure <| match greetings.drop id with
    | entry :: _ => entry
    | [] =>
      match greetings.reverse with
      | entry :: _ => entry
      | [] => infoLine s!"nonce-{id}"

/-- Serve one plaintext connection: greet it, then parse its dialogue. -/
private def servePlain (state : PeerState) (connection : Connection) : IO Unit := do
  let greeting ← greetingFor state connection.id
  if greeting == closeGreeting then
    (try Async.block (Async.TCP.Socket.Client.shutdown connection.front) catch _ => pure ())
    return ()
  if !(← sendFront connection greeting.toUTF8) then
    return ()
  Async.block (readFront state connection ByteArray.empty)

/-- Serve one TLS front connection: send the plaintext `INFO`, start a local
`socat` TLS terminator in front of the plaintext backend listener, and relay
the accepted socket's raw bytes to it.  The backend listener parses the
decrypted dialogue and writes responses back through the same terminator. -/
private def serveTlsFront (state : PeerState) (id : Nat)
    (front : Async.TCP.Socket.Client) : IO Unit := do
  let greeting ← greetingFor state id
  if greeting == closeGreeting then
    (try Async.block (Async.TCP.Socket.Client.shutdown front) catch _ => pure ())
    return ()
  try Async.block (Async.TCP.Socket.Client.send front greeting.toUTF8)
  catch _ => return ()
  match ← state.backendPort.get, ← state.serverCertificate.get, ← state.serverKey.get with
  | some backendPort, some certificate, some key =>
    match ← (try
        let child : SocatChild ← IO.Process.spawn
          { cmd := "socat"
            args := #["-d", "-d",
              s!"OPENSSL-LISTEN:0,bind=127.0.0.1,cert={certificate},key={key},verify=0,reuseaddr",
              s!"TCP:127.0.0.1:{backendPort}"]
            stdin := .null, stdout := .null, stderr := .piped }
        pure (some child)
      catch _ => pure none) with
    | none => pure ()
    | some child => do
      let kill : IO Unit := do
        try child.kill catch _ => pure ()
      let killRef ← IO.mkRef (some kill : Option (IO Unit))
      state.terminators.modify (· ++ [(id, killRef, front)])
      state.terminatorPids.modify (· ++ [(id, child.pid)])
      match ← socatPort child 256 with
      | none => pure ()
      | some port => do
        -- Keep the terminator's stderr drained so it never blocks on a full
        -- pipe after announcing its port.
        let _ ← IO.asTask do
          try
            while true do
              let _ ← child.stderr.getLine
              pure ()
          catch _ => pure ()
        let upstream ← Async.TCP.Socket.Client.mk
        try
          Async.block (Async.TCP.Socket.Client.connect upstream (loopback port))
          let _ ← IO.asTask (Async.block (relay front upstream))
          let _ ← IO.asTask (Async.block (relay upstream front))
          pure ()
        catch _ => pure ()
  | _, _, _ => pure ()

/-- Accept the plaintext connections `socat` opens toward the backend listener,
bind each to the front connection that caused it, and parse its dialogue. -/
private partial def backendAcceptLoop (server : Async.TCP.Socket.Server)
    (state : PeerState) : IO Unit := do
  if ← state.stop.get then return ()
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none => sleepMillis 1; backendAcceptLoop server state
  | some socket => do
    let id ← state.pendingFront.modifyGet fun ids =>
      match ids with
      | id :: rest => (id, rest)
      | [] => (0, [])
    let child ← IO.mkRef (none : Option (IO Unit))
    let backend ← IO.mkRef (none : Option Async.TCP.Socket.Client)
    let closed ← IO.mkRef false
    let connection : Connection := { id, front := socket, child, backend, closed }
    state.connections.modify (· ++ [connection])
    let _ ← IO.asTask (readFront state connection ByteArray.empty)
    backendAcceptLoop server state

/-! ## Peer construction and control -/

private partial def acceptLoop (server : Async.TCP.Socket.Server) (state : PeerState)
    (nextId : IO.Ref Nat) : IO Unit := do
  if ← state.stop.get then return ()
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none => sleepMillis 1; acceptLoop server state nextId
  | some socket => do
    let id ← nextId.modifyGet fun next => (next, next + 1)
    state.accepted.modify (· + 1)
    if state.tls then do
      state.pendingFront.modify (· ++ [id])
      let _ ← IO.asTask (serveTlsFront state id socket)
    else do
      let child ← IO.mkRef (none : Option (IO Unit))
      let backend ← IO.mkRef (none : Option Async.TCP.Socket.Client)
      let closed ← IO.mkRef false
      let connection : Connection := { id, front := socket, child, backend, closed }
      state.connections.modify (· ++ [connection])
      let _ ← IO.asTask (servePlain state connection)
    acceptLoop server state nextId

/-- Start a peer.  `tls` selects the verified-TLS carrier; `caFile` is the
authority the client trusts.  `greetings` scripts each connection's `INFO` by
its zero-based accept order, repeating the last entry. -/
def Peer.start (tls : Bool := false) (greetings : List String := [infoLine "nonce-0"]) :
    IO Peer := do
  let caFile ← IO.mkRef (none : Option System.FilePath)
  let serverCertificate ← IO.mkRef (none : Option System.FilePath)
  let serverKey ← IO.mkRef (none : Option System.FilePath)
  if tls then
    let directory : System.FilePath :=
      System.mkFilePath ["/tmp", s!"reconnect-peer-{← IO.monoMsNow}"]
    IO.FS.createDirAll directory
    let authority ← generateAuthority directory
    let (certificate, key) ← generateServerCertificate directory authority
    caFile.set (some authority.certificate)
    serverCertificate.set (some certificate)
    serverKey.set (some key)
  let greetingsRef ← IO.mkRef greetings
  let connections ← IO.mkRef ([] : List Connection)
  let commands ← IO.mkRef ([] : List Command)
  let closes ← IO.mkRef ([] : List Nat)
  let nextIndex ← IO.mkRef 0
  let autoPong ← IO.mkRef true
  let stop ← IO.mkRef false
  let accepted ← IO.mkRef 0
  let nextId ← IO.mkRef 0
  let backendPort ← IO.mkRef (none : Option UInt16)
  let pendingFront ← IO.mkRef ([] : List Nat)
  let terminators ← IO.mkRef
    ([] : List (Nat × IO.Ref (Option (IO Unit)) × Async.TCP.Socket.Client))
  let terminatorPids ← IO.mkRef ([] : List (Nat × UInt32))
  let state : PeerState :=
    { tls, caFile, serverCertificate, serverKey, backendPort, pendingFront,
      terminators, terminatorPids, greetings := greetingsRef, connections, commands,
      closes, nextIndex, autoPong, stop, accepted }
  if tls then
    let backendServer ← Async.TCP.Socket.Server.mk
    backendServer.bind (loopback 0)
    backendServer.listen 64
    let backendAddress ← backendServer.getSockName
    let backendPortValue := match backendAddress with
      | .v4 address => address.port
      | .v6 address => address.port
    backendPort.set (some backendPortValue)
    let _ ← IO.asTask (backendAcceptLoop backendServer state)
  let server ← Async.TCP.Socket.Server.mk
  server.bind (loopback 0)
  server.listen 64
  let address ← server.getSockName
  let port := match address with
    | .v4 address => address.port
    | .v6 address => address.port
  let accepting ← IO.asTask (acceptLoop server state nextId)
  return { port, state, accepting }

/-- End a TLS front connection abruptly: SIGKILL the socat terminator (not the
SIGTERM `Child.kill` sends).  The client's TLS read observes the cut stream as a
typed `.tls (.io _)`; the peer never treats its own backend EOF as a Client
FIN. -/
def Peer.terminateTlsAbrupt (peer : Peer) (connection : Nat) : IO Unit := do
  match (← peer.state.terminatorPids.get).find? (fun entry => entry.1 == connection) with
  | some (_, pid) => do
    let _ ← IO.Process.output
      { cmd := "bash"
        args := #["-c", "kill -KILL \"$1\"", "_", toString pid] }
  | none => pure ()
  for (id, kill, front) in ← peer.state.terminators.get do
    if id == connection then
      match ← kill.get with
      | some stop => (try stop catch _ => pure ())
      | none => pure ()
      (try Async.block (Async.TCP.Socket.Client.shutdown front) catch _ => pure ())

/-- The peer's accepted-connection count. -/
def Peer.accepted (peer : Peer) : IO Nat := peer.state.accepted.get

/-- The authority a TLS client trusts for this peer. -/
def Peer.caFile (peer : Peer) : IO (Option System.FilePath) := peer.state.caFile.get

/-- The connections the peer observed ending. -/
def Peer.closes (peer : Peer) : IO (List Nat) := peer.state.closes.get

/-- Every command the peer parsed, in order. -/
def Peer.commands (peer : Peer) : IO (List Command) := peer.state.commands.get

/-- The commands parsed on one connection. -/
def Peer.commandsOn (peer : Peer) (connection : Nat) : IO (List Command) := do
  return (← peer.commands).filter (fun command => command.connection == connection)

/-- Turn automatic `PONG` answering on or off. -/
def Peer.setAutoPong (peer : Peer) (value : Bool) : IO Unit := peer.state.autoPong.set value

/-- Script the greetings used by later accepts. -/
def Peer.setGreetings (peer : Peer) (greetings : List String) : IO Unit :=
  peer.state.greetings.set greetings

/-- Stop accepting new connections. -/
def Peer.shutdown (peer : Peer) : IO Unit := do
  if ← peer.state.stop.get then return ()
  peer.state.stop.set true
  for (_, kill, front) in ← peer.state.terminators.get do
    match ← kill.get with
    | some stop => (try stop catch _ => pure ())
    | none => pure ()
    (try Async.block (Async.TCP.Socket.Client.shutdown front) catch _ => pure ())
  for connection in ← peer.state.connections.get do
    (try Async.block (Async.TCP.Socket.Client.shutdown connection.front) catch _ => pure ())
  pure ()

/-! ## Server-side frames -/

private def msgFrame (subject sid : String) (payload : ByteArray) : ByteArray :=
  ("MSG " ++ subject ++ " " ++ sid ++ " " ++ toString payload.size ++ "\r\n").toUTF8
    ++ payload ++ "\r\n".toUTF8

private def hmsgFrame (subject sid : String) (header payload : ByteArray) : ByteArray :=
  let total := header.size + payload.size
  ("HMSG " ++ subject ++ " " ++ sid ++ " " ++ toString header.size ++ " "
    ++ toString total ++ "\r\n").toUTF8
    ++ header ++ payload ++ "\r\n".toUTF8

/-- Send one plain `MSG` on a connection. -/
def Peer.sendMsg (peer : Peer) (connection : Nat) (subject sid : String)
    (payload : ByteArray) : IO Bool :=
  peer.send connection (msgFrame subject sid payload)

/-- Send one request-bearing `MSG` with an explicit reply subject. -/
def Peer.sendMsgWithReply (peer : Peer) (connection : Nat) (subject sid reply : String)
    (payload : ByteArray) : IO Bool :=
  peer.send connection
    (("MSG " ++ subject ++ " " ++ sid ++ " " ++ reply ++ " "
        ++ toString payload.size ++ "\r\n").toUTF8 ++ payload ++ "\r\n".toUTF8)

/-- Send one `HMSG` on a connection. -/
def Peer.sendHMsg (peer : Peer) (connection : Nat) (subject sid : String)
    (header payload : ByteArray) : IO Bool :=
  peer.send connection (hmsgFrame subject sid header payload)

/-- Send one `PONG`. -/
def Peer.sendPong (peer : Peer) (connection : Nat) : IO Bool :=
  peer.send connection "PONG\r\n".toUTF8

/-- Send one server `PING`. -/
def Peer.sendPing (peer : Peer) (connection : Nat) : IO Bool :=
  peer.send connection "PING\r\n".toUTF8

/-- Send one `-ERR` line. -/
def Peer.sendErr (peer : Peer) (connection : Nat) (text : String) : IO Bool :=
  peer.send connection s!"-ERR '{text}'\r\n".toUTF8

/-- Send raw bytes on a connection. -/
def Peer.sendRaw (peer : Peer) (connection : Nat) (bytes : ByteArray) : IO Bool :=
  peer.send connection bytes

/-- Close one connection.  On the plaintext carrier this shuts the socket down;
on the TLS carrier it kills the child first, so the stream ends without
`close_notify`. -/
def Peer.closeConnection (peer : Peer) (connection : Nat) : IO Unit := do
  match (← peer.state.connections.get).find? (fun c => c.id == connection) with
  | none => pure ()
  | some target => do
    for (other, kill, front) in ← peer.state.terminators.get do
      if other == target.id then
        match ← kill.get with
        | some stop => (try stop catch _ => pure ())
        | none => pure ()
        (try Async.block (Async.TCP.Socket.Client.shutdown front) catch _ => pure ())
    match ← target.backend.get with
    | some backend => (try Async.block (Async.TCP.Socket.Client.shutdown backend) catch _ => pure ())
    | none => pure ()
    (try Async.block (Async.TCP.Socket.Client.shutdown target.front) catch _ => pure ())

/-- Wait until the peer has accepted at least `count` connections. -/
def Peer.waitAccepted (peer : Peer) (count : Nat) (watchdogMs : Nat := 5000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs) (do return (← peer.accepted) ≥ count)

/-- Wait until the peer's read side observed the client's own FIN on a
connection.  A peer-side half close is not this signal: only the client ending
its own write side appends the id. -/
def Peer.awaitClientFin (peer : Peer) (connection : Nat)
    (watchdogMs : Nat := 5000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs) (do return (← peer.closes).contains connection)

/-- Wait until a command matching `predicate` has been parsed. -/
def Peer.waitCommand (peer : Peer) (predicate : Command → Bool)
    (watchdogMs : Nat := 5000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs) (do return (← peer.commands).any predicate)

end Nats.Transport.TCP.Test.Contract
