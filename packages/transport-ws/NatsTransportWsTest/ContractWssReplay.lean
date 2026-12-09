/-
  The WSS5 fixture: an established `wss://` connection is lost, retried, and
  its retained state is replayed on a later replacement.

  The listener is a local `openssl s_server` TLS terminator whose plaintext
  side is this process's pipe pair: the peer writes the RFC 6455 upgrade
  response and NATS frames to the child's standard input, and reads the
  client's frames from its standard output.  The certificate material is
  generated for the run into a temporary directory whose only interface is
  loopback.  Ending the child abruptly ends the TLS stream without
  `close_notify`, which the client reports as a carrier TLS I/O failure rather
  than a WebSocket protocol refusal; a fresh child on the same port serves the
  next attempt.

  This is a test fixture, not a second supported implementation.  It parses
  exactly the masked client frames the pinned WebSocket client sends and
  records the NATS commands each connection carried.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Std.Async
import Std.Async.Timer

namespace Nats.Transport.WS.Test.WssReplay

open Std
open Std.Async

/-! ## The scenario's fixed values -/

/-- The property this check states, as the line a run reports. -/
def checkName : String :=
  "WSS5: an established wss client accepts the next publish, retries after a TLS stream failure, and replays the retained subscription before the buffered publication"

/-- The subject the caller retains an interest in and publishes on. -/
private def subject : String := "transport.contracts.wss5.reconnect.replay"

/-- The payload the caller publishes. -/
private def payloadText : String := "wss5-replayed-payload-91ba77"

/-- The published payload's bytes. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The client's default fixed retry wait, in milliseconds, which this scenario
uses by leaving the recovery configuration at its public defaults. -/
private def retryWaitMs : Nat := 2000

/-- The bound on one connection attempt's `INFO` wait, in milliseconds. -/
private def connectTimeoutMs : Nat := 5000

/-- The flush's finite timeout. -/
private def flushTimeoutMs : Nat := 5000

/-- The bound on any observation this check waits for. -/
private def waitBoundMs : Nat := 5000

/-- A client error with both its words and its structure. -/
private def describeError (error : ClientError) : String :=
  s!"{error.message} ({repr error})"

/-! ## The fake recovery clock

The client reads retry waits and greeting deadlines from a `RecoveryClock`.
This fake returns a fixed time and records each retry arm as a promise the case
releases one at a time.  A greeting deadline is a promise that is never
released: the peer's `INFO` is what completes that wait. -/

/-- The fake clock: its fixed reading, the retry arms not yet released, and
every retry target it armed, in order. -/
private structure FakeClock where
  now : IO.Ref Nat
  waits : Std.Mutex (List (IO.Promise Unit × Nat))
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
greeting deadline that only an arriving `INFO` completes. -/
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

/-- Wait at most `milliseconds` for a retry arm to be armed, without releasing
it. -/
private partial def awaitArmed (clock : FakeClock) (milliseconds : Nat) :
    IO (Option Nat) := do
  let present ← clock.waits.atomically do
    let waits ← get
    return waits.head?
  match present with
  | some (_, target) => return some target
  | none =>
    if (← IO.monoMsNow) ≥ milliseconds then
      return none
    else do
      sleepMillis 5
      awaitArmed clock milliseconds

/-- Release the oldest armed retry wait. -/
private def releaseArmed (clock : FakeClock) : IO (Option Nat) :=
  clock.releaseRetry

/-! ## Certificate material for the run -/

/-- A temporary certificate authority: its key and its self-signed certificate. -/
private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

/-- Run an external tool to completion, reporting its diagnostics when it fails. -/
private def runTool (command : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := command, args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{command} exited with status {output.exitCode}:\n{output.stderr}")

/-- Generate a self-signed certificate authority in `directory`. -/
private def generateAuthority (directory : System.FilePath) (stem : String) : IO Authority := do
  let key := directory / s!"{stem}.key"
  let certificate := directory / s!"{stem}.pem"
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
    "-keyout", toString key, "-out", toString certificate,
    "-subj", s!"/CN={stem}",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  return { key, certificate }

/-- Sign the listener's certificate with `authority`, naming only
`IP:127.0.0.1`. -/
private def generateServerCertificate (directory : System.FilePath)
    (authority : Authority) : IO (System.FilePath × System.FilePath) := do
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
    "-subj", "/CN=WSS5 fixture server"]
  runTool "openssl" #[
    "x509", "-req", "-in", toString request,
    "-CA", toString authority.certificate, "-CAkey", toString authority.key,
    "-CAserial", toString (directory / "ca.srl"), "-CAcreateserial",
    "-days", "2", "-sha256", "-out", toString certificate,
    "-extfile", toString extensions]
  return (certificate, key)

/-- The certificate material and the port the terminator listens on.  The port
is fixed by the first child and reused by every later attempt. -/
private structure Fixture where
  /-- The temporary directory the material lives in. -/
  directory : System.FilePath
  /-- The authority the client verifies the terminator against. -/
  caFile : System.FilePath
  /-- The certificate the terminator presents. -/
  certificate : System.FilePath
  /-- The private key matching that certificate. -/
  key : System.FilePath
  /-- The loopback port every attempt uses. -/
  port : IO.Ref Nat

/-! ## The TLS terminator process -/

/-- One spawned terminator's pipe pair and the way to end it. -/
private structure Pipes where
  /-- The child's standard input: plaintext the peer sends to the client. -/
  input : IO.FS.Handle
  /-- The child's standard output: plaintext the client sent. -/
  output : IO.FS.Handle
  /-- End the child abruptly and reap it.  Idempotent. -/
  stop : IO Unit

/-- One attempt's parsed NATS command, tagged by the attempt. -/
private structure Command where
  /-- The attempt number: 0 the initial session, 1 and 2 the replacements. -/
  connection : Nat
  /-- The command's position on that attempt. -/
  index : Nat
  /-- The command's keyword. -/
  kind : String
  /-- A `SUB`/`PUB` subject, when the command names one. -/
  subject : String := ""
  /-- A `SUB`'s subscription id. -/
  sid : String := ""
  /-- A `PUB`'s payload bytes. -/
  payload : ByteArray := ByteArray.empty

/-- How one attempt ends. -/
private inductive AttemptMode where
  /-- Answer the first flush, then withhold the second `PONG` and wait to be
  ended abruptly. -/
  | initial
  /-- Complete the upgrade and wait to be ended abruptly before `INFO`. -/
  | abortBeforeInfo
  /-- Send `INFO` and serve the replayed commands and the final flush. -/
  | serve

/-- A running attempt: its terminator, how the test ends it, and what it
parsed. -/
private structure Attempt where
  /-- The attempt number. -/
  index : Nat
  /-- Resolves once the upgrade response was written. -/
  upgraded : IO.Promise Unit
  /-- Resolves once the initial attempt parsed the withheld flush's `PING`. -/
  secondPing : IO.Promise Unit
  /-- The attempt's parsed command stream. -/
  commands : Std.Mutex (Array Command)
  /-- End this attempt abruptly and reap it.  Idempotent. -/
  stop : IO Unit

/-- The offset of the request head's final CRLF, when the buffer holds it. -/
private partial def headEnd (bytes : ByteArray) (index : Nat) : Option Nat :=
  if index + 3 ≥ bytes.size then
    none
  else if bytes.get! index == 13 && bytes.get! (index + 1) == 10 &&
      bytes.get! (index + 2) == 13 && bytes.get! (index + 3) == 10 then
    some (index + 4)
  else
    headEnd bytes (index + 1)

/-- Trim ASCII whitespace from both ends of a header field. -/
private def trimField (value : String) : String := value.trimAscii.toString

/-- One request header's value, matched case-insensitively. -/
private def headerValue (head : String) (name : String) : Option String :=
  (head.splitOn "\r\n").findSome? fun line =>
    match line.splitOn ":" with
    | key :: rest =>
      if (trimField key).toLower == name.toLower then
        some (trimField (String.intercalate ":" rest))
      else
        none
    | [] => none

/-- One decoded client frame. -/
private structure RawFrame where
  fin : Bool
  opcode : UInt8
  payload : ByteArray

/-- Read a big-endian unsigned integer of `count` octets starting at `offset`. -/
private def readBig (bytes : ByteArray) (offset count : Nat) : Nat := Id.run do
  let mut value := 0
  for index in [0:count] do
    value := (value <<< 8) ||| (bytes.get! (offset + index)).toNat
  return value

/-- Decode one masked client frame, or report that more bytes are needed. -/
private def decodeClient (bytes : ByteArray) : Except String (Option (RawFrame × ByteArray)) := do
  if bytes.size < 2 then return none
  let first := bytes.get! 0
  let fin := (first &&& 0x80) != 0
  let opcode := first &&& 0x0F
  let second := bytes.get! 1
  if (second &&& 0x80) == 0 then
    throw "a client frame arrived unmasked"
  let length7 := (second &&& 0x7F).toNat
  let (length, headerLength) ←
    if length7 < 126 then
      pure (length7, 2)
    else if length7 == 126 then
      if bytes.size < 4 then return none
      pure (readBig bytes 2 2, 4)
    else
      if bytes.size < 10 then return none
      pure (readBig bytes 2 8, 10)
  if bytes.size < headerLength + 4 + length then return none
  let mask := bytes.extract headerLength (headerLength + 4)
  let masked := bytes.extract (headerLength + 4) (headerLength + 4 + length)
  let payload := ByteArray.mk <|
    masked.data.mapIdx fun index octet => octet ^^^ mask.get! (index % 4)
  let rest := bytes.extract (headerLength + 4 + length) bytes.size
  return some (⟨fin, opcode, payload⟩, rest)

/-- Encode one unmasked server frame. -/
private def encodeServer (opcode : UInt8) (payload : ByteArray) : ByteArray := Id.run do
  let length := payload.size
  let mut header : Array UInt8 := #[0x80 ||| opcode]
  if length < 126 then
    header := header.push length.toUInt8
  else if length < 65536 then
    header := header.push 126
    header := header.push (length >>> 8).toUInt8
    header := header.push (length &&& 0xFF).toUInt8
  else
    header := header.push 127
    for shift in [56, 48, 40, 32, 24, 16, 8, 0] do
      header := header.push ((length >>> shift) &&& 0xFF).toUInt8
  return ByteArray.mk header ++ payload

/-- The parser's state over one attempt's NATS byte stream. -/
private structure ProtocolState where
  buffer : ByteArray := ByteArray.empty
  index : Nat := 0
  awaitingPub : Option (Nat × String × Nat) := none

/-- The offset of the next CRLF at or after `index`. -/
private partial def crlfFrom (bytes : ByteArray) (index : Nat) : Option Nat :=
  if index + 1 ≥ bytes.size then
    none
  else if bytes.get! index == 13 && bytes.get! (index + 1) == 10 then
    some index
  else
    crlfFrom bytes (index + 1)

/-- Append one parsed command to an attempt's stream. -/
private def recordCommand (records : Std.Mutex (Array Command)) (command : Command) :
    IO Unit :=
  records.atomically do
    let recorded ← get
    set (recorded.push command)

/-- Consume every complete NATS command in the state's buffer.  A retry wait
and a greeting deadline are never confused: only the initial attempt withholds
one `PONG`, and it announces the withheld `PING` before returning. -/
private partial def pumpBytes (connection : Nat) (records : Std.Mutex (Array Command))
    (sendPong onWithheld : IO Unit) (withholdSecond : Bool) (state : ProtocolState)
    (pingCount : Nat) : IO (ProtocolState × Nat × Bool) := do
  match state.awaitingPub with
  | some (commandIndex, pubSubject, size) =>
    if state.buffer.size ≥ size + 2 then
      let body := state.buffer.extract 0 size
      let rest := state.buffer.extract (size + 2) state.buffer.size
      recordCommand records
        { connection, index := commandIndex, kind := "PUB", subject := pubSubject, payload := body }
      pumpBytes connection records sendPong onWithheld withholdSecond
        { state with buffer := rest, index := commandIndex + 1, awaitingPub := none } pingCount
    else
      return (state, pingCount, false)
  | none =>
    match crlfFrom state.buffer 0 with
    | none => return (state, pingCount, false)
    | some stop =>
      let line := (String.fromUTF8? (state.buffer.extract 0 stop)).getD ""
      let rest := state.buffer.extract (stop + 2) state.buffer.size
      let next : ProtocolState := { state with buffer := rest, index := state.index + 1 }
      match line.splitOn " " with
      | ["PING"] =>
        recordCommand records { connection, index := state.index, kind := "PING" }
        let count := pingCount + 1
        if withholdSecond && connection == 0 && count == 2 then do
          onWithheld
          return (next, count, true)
        else
          sendPong
          pumpBytes connection records sendPong onWithheld withholdSecond next count
      | "SUB" :: subSubject :: sid :: _ =>
        recordCommand records
          { connection, index := state.index, kind := "SUB", subject := subSubject, sid }
        pumpBytes connection records sendPong onWithheld withholdSecond next pingCount
      | "PUB" :: pubSubject :: tail =>
        let size := (tail.getLast?).bind (fun field => field.toNat?) |>.getD 0
        pumpBytes connection records sendPong onWithheld withholdSecond
          { next with awaitingPub := some (state.index, pubSubject, size) } pingCount
      | kind :: _ =>
        recordCommand records { connection, index := state.index, kind }
        pumpBytes connection records sendPong onWithheld withholdSecond next pingCount
      | [] =>
        pumpBytes connection records sendPong onWithheld withholdSecond next pingCount

/-- Write bytes to the terminator and flush them, so the child relays them
without waiting for its standard-output buffer to fill. -/
private def writeBytes (input : IO.FS.Handle) (bytes : ByteArray) : IO Unit := do
  input.write bytes
  input.flush

/-- Read frames until the terminator ends, recording commands and answering
the pings the attempt's mode answers. -/
private partial def converseFrames (connection : Nat) (records : Std.Mutex (Array Command))
    (input output : IO.FS.Handle) (onWithheld : IO Unit) (withholdSecond : Bool)
    (pending : ByteArray) (state : ProtocolState) (pingCount : Nat) : IO Unit := do
  let sendPong : IO Unit := do
    writeBytes input (encodeServer 0x2 "PONG\r\n".toUTF8)
  match decodeClient pending with
  | .error message => throw (IO.userError s!"the WSS5 peer received a malformed frame: {message}")
  | .ok (some (frame, rest)) =>
    match frame.opcode with
    | 0x9 =>
      writeBytes input (encodeServer 0xA frame.payload)
      converseFrames connection records input output onWithheld withholdSecond rest state pingCount
    | 0xA =>
      converseFrames connection records input output onWithheld withholdSecond rest state pingCount
    | 0x8 =>
      writeBytes input (encodeServer 0x8 ByteArray.empty)
    | 0x2 =>
      let state := { state with buffer := state.buffer ++ frame.payload }
      match ← pumpBytes connection records sendPong onWithheld withholdSecond state pingCount with
      | (_state, _pingCount, true) => pure ()
      | (state, pingCount, false) =>
        converseFrames connection records input output onWithheld withholdSecond rest state pingCount
    | _ => pure ()
  | .ok none =>
    let chunk ← output.read 1
    if chunk.isEmpty then
      pure ()
    else
      converseFrames connection records input output onWithheld withholdSecond
        (pending ++ chunk) state pingCount

/-- Read the client's upgrade request head from the terminator's plaintext. -/
private partial def readHead (output : IO.FS.Handle) (buffer : ByteArray) :
    IO (Option (String × ByteArray)) := do
  match headEnd buffer 0 with
  | some stop =>
    let head := (String.fromUTF8? (buffer.extract 0 stop)).getD ""
    return some (head, buffer.extract stop buffer.size)
  | none =>
    let chunk ← output.read 1
    if chunk.isEmpty then return none
    else readHead output (buffer ++ chunk)

/-- Write the upgrade response for one request head, or report that it was not
an upgrade. -/
private def upgradeResponse (head : String) : Option String := do
  let key ← headerValue head "Sec-WebSocket-Key"
  let accept := Http.WebSocket.Handshake.acceptKey key
  return ("HTTP/1.1 101 Switching Protocols\r\n" ++
    "Upgrade: websocket\r\n" ++
    "Connection: Upgrade\r\n" ++
    s!"Sec-WebSocket-Accept: {accept}\r\n\r\n")

/-- The greeting this fixture speaks: the `INFO` line a NATS server sends,
carried as one binary WebSocket message. -/
private def greeting : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NATS-WSS5-PEER\""
    , "\"server_name\":\"wss5-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"headers\":true"
    , "\"max_payload\":1048576"
    , "\"tls_required\":true" ] ++ "}\r\n"

/-- One attempt's dialogue over the terminator's plaintext stream. -/
private def attemptDialogue (connection : Nat) (mode : AttemptMode)
    (records : Std.Mutex (Array Command)) (upgraded secondPing : IO.Promise Unit)
    (input output : IO.FS.Handle) : IO Unit := do
  match ← readHead output ByteArray.empty with
  | none => pure ()
  | some (head, rest) =>
    match upgradeResponse head with
    | none => pure ()
    | some response =>
      writeBytes input response.toUTF8
      IO.Promise.resolve () upgraded
      match mode with
      | .abortBeforeInfo => pure ()
      | .serve =>
        writeBytes input (encodeServer 0x2 greeting.toUTF8)
        converseFrames connection records input output (pure ()) false rest
          ({} : ProtocolState) 0
      | .initial =>
        writeBytes input (encodeServer 0x2 greeting.toUTF8)
        converseFrames connection records input output
          (IO.Promise.resolve () secondPing) true rest ({} : ProtocolState) 0

/-! ## Starting one terminator attempt -/

/-- Whether the terminator at `port` is ready: it completes the handshake a
`wss://` client needs, with its certificate verified against the run's
authority and its name `127.0.0.1`, then closes.  The probe opens a connection
of its own and sends no application data, so the client's own session is the
one the scenario drives. -/
private def probeHandshake (fixture : Fixture) (port : UInt16) : IO Bool := do
  try
    let output ← IO.Process.output
      { cmd := "timeout"
        args := #[
          "5", "openssl", "s_client",
          "-connect", s!"127.0.0.1:{port}",
          "-CAfile", toString fixture.caFile,
          "-verify_return_error"]
        stdin := .null }
    return output.exitCode == 0
  catch _ => return false

/-- Spawn one terminator on `port` and wait until it answers the handshake this
fixture's authority verifies.  Reports `none` when the child ended instead of
listening, so the caller can try another port. -/
private partial def spawnTerminator (fixture : Fixture) (port : UInt16) (remaining : Nat) :
    IO (Option Pipes) := do
  if remaining == 0 then return none
  let child ← IO.Process.spawn
    { cmd := "openssl"
      args := #[
        "s_server", "-accept", s!"127.0.0.1:{port}",
        "-cert", toString fixture.certificate, "-key", toString fixture.key,
        "-quiet", "-naccept", "64"]
      stdin := .piped
      stdout := .piped
      stderr := .inherit }
  let input := child.stdin
  let output := child.stdout
  -- A child status is read at most once by the platform, so every reader goes
  -- through this closure and an already-reaped child reports `none`.
  let childExited : IO (Option UInt32) := do
    try child.tryWait catch _ => pure none
  let stopped ← IO.mkRef false
  let stop : IO Unit := do
    if ← stopped.get then return ()
    stopped.set true
    (try
        let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
        pure ()
      catch _ => pure ())
    let rec reap (left : Nat) : IO Unit := do
      match ← childExited with
      | some _ => pure ()
      | none =>
        if left == 0 then pure ()
        else do
          sleepMillis 10
          reap (left - 1)
    reap 200
  -- Wait until the child answers the handshake, or report that it ended (a
  -- port the OS will not give this process) so the caller can try another.
  let rec listen (left : Nat) : IO (Option Pipes) := do
    match ← childExited with
    | some _ => return none
    | none =>
      if ← probeHandshake fixture port then
        return some { input, output, stop }
      else if left == 0 then do
        stop
        return none
      else do
        sleepMillis 20
        listen (left - 1)
  listen 250

/-- Spawn a terminator on `port`, retrying while the previous attempt's
listener releases the port. -/
private partial def spawnStored (fixture : Fixture) (port : UInt16) (remaining : Nat) :
    IO (Option Pipes) := do
  match ← spawnTerminator fixture port 250 with
  | some pipes => return some pipes
  | none =>
    if remaining == 0 then return none
    else do
      sleepMillis 50
      spawnStored fixture port (remaining - 1)

/-- Try candidate ports until a terminator binds and completes the handshake a
`wss://` client needs. -/
private partial def startOnCandidate (fixture : Fixture) (candidate : Nat)
    (remaining : Nat) : IO (Option (UInt16 × Pipes)) := do
  if remaining == 0 then return none
  let port := candidate.toUInt16
  match ← spawnTerminator fixture port 250 with
  | some pipes => do
    fixture.port.set candidate
    return some (port, pipes)
  | none => startOnCandidate fixture (candidate + 1) (remaining - 1)

/-- Start one attempt on the fixture's port, choosing it with the first child. -/
private def startAttempt (fixture : Fixture) (index : Nat) (mode : AttemptMode) :
    IO (Option Attempt) := do
  let stored ← fixture.port.get
  let pipes? ←
    if stored == 0 then do
      -- The first candidate is fixed, not derived from the clock: readiness is
      -- decided by the socket probe, which walks forward while a port is not
      -- this fixture's own listener.
      match ← startOnCandidate fixture 41000 64 with
      | some (_, pipes) => pure (some pipes)
      | none => pure none
    else
      spawnStored fixture stored.toUInt16 60
  match pipes? with
  | none => return none
  | some pipes =>
    let upgraded ← IO.Promise.new
    let secondPing ← IO.Promise.new
    let commands ← Std.Mutex.new (#[] : Array Command)
    let dialogue ← IO.asTask do
      try
        attemptDialogue index mode commands upgraded secondPing pipes.input pipes.output
      catch error =>
        IO.eprintln s!"the WSS5 peer's attempt {index} ended: {error}"
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      pipes.stop
      let _ := ← IO.wait dialogue
      pure ()
    return some { index, upgraded, secondPing, commands, stop }

/-- Wait for an attempt to write its upgrade response. -/
private def awaitUpgraded (attempt : Attempt) (milliseconds : Nat) : IO Bool :=
  Nats.Transport.WS.Test.awaitPromise attempt.upgraded milliseconds

/-- The attempt's parsed command stream. -/
private def Attempt.commandsOf (attempt : Attempt) : IO (Array Command) :=
  attempt.commands.atomically do
    return (← get)

/-- Wait at most `milliseconds` for the attempt's first parsed `PUB`. -/
private partial def awaitPub (attempt : Attempt) (milliseconds : Nat) :
    IO (Option Command) := do
  let commands ← attempt.commandsOf
  match commands.find? (fun command => command.kind == "PUB") with
  | some command => return some command
  | none =>
    if (← IO.monoMsNow) ≥ milliseconds then return none
    else do
      sleepMillis 5
      awaitPub attempt milliseconds

/-! ## The outcome's relation -/

/-- Bind the parsed streams to the caller's invocation. -/
private def verifyReplay (attempts : Array Attempt) (clock : FakeClock)
    (subscription : Subscription) (published : Command) (firstTarget secondTarget : Nat) :
    IO (Option String) := do
  let mut commands : Array Command := #[]
  for attempt in attempts do
    commands := commands ++ (← attempt.commandsOf)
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
          let arms ← clock.armed.get
          if arms.size != 2 then
            pure (some
              s!"the recovery clock released {arms.size} retry waits, not the two attempts the \
                 failed and later successful replacements required")
          else
            pure none

/-! ## The case -/

/-- Run the scenario against a fresh loopback TLS terminator. -/
private def replayCase : IO (Option String) := do
  IO.FS.withTempDir fun directory => do
    let authority ← generateAuthority directory "ca"
    let (certificate, key) ← generateServerCertificate directory authority
    let portRef ← IO.mkRef 0
    let fixture : Fixture :=
      { directory, caFile := authority.certificate, certificate, key, port := portRef }
    let clock ← FakeClock.new
    let config : Config :=
      { host := "127.0.0.1"
        scheme := .wss
        port := 0
        caFile := some authority.certificate
        connectTimeoutMs := connectTimeoutMs }
    let mut attempts : Array Attempt := #[]
    let attempt0 ← startAttempt fixture 0 .initial
    match attempt0 with
    | none => return some "the TLS terminator could not be started"
    | some attempt0 => do
      attempts := attempts.push attempt0
      let port := (← fixture.port.get).toUInt16
      let config := { config with port }
      match ← Client.Testing.startWithRecoveryClock config clock.recoveryClock with
      | .error error =>
        attempt0.stop
        return some s!"the client did not start against the loopback terminator: {describeError error}"
      | .ok client => do
        let result ← try
          match ← client.subscribe subject with
          | .error error =>
            pure (some s!"the retained subscription was refused: {describeError error}")
          | .ok subscription => do
            match ← client.flush flushTimeoutMs with
            | .error error =>
              pure (some s!"the establishing flush was refused: {describeError error}")
            | .ok () => do
              let flushed ← IO.asTask (client.flush flushTimeoutMs)
              let pinged ← Nats.Transport.WS.Test.awaitPromise attempt0.secondPing waitBoundMs
              if !pinged then
                pure (some "the terminator did not read the in-flight flush's PING")
              else do
                attempt0.stop
                match ← Nats.Transport.WS.Test.awaitWithin flushed flushTimeoutMs with
                | none =>
                  pure (some "the in-flight flush did not settle after the carrier ended")
                | some (.error error) =>
                  pure (some s!"the flush wait raised {error} instead of returning")
                | some (.ok (.ok ())) =>
                  pure (some
                    "the in-flight flush was acknowledged although the peer withheld its PONG")
                | some (.ok (.error _)) => do
                  match ← client.publish subject payload with
                  | .error error =>
                    pure (some
                      s!"the publication made after the established loss was refused: \
                         {describeError error}")
                  | .ok () => do
                    match ← awaitArmed clock ((← IO.monoMsNow) + waitBoundMs) with
                    | none =>
                      pure (some "the client armed no retry wait after the established loss")
                    | some firstTarget => do
                      let attempt1 ← startAttempt fixture 1 .abortBeforeInfo
                      match attempt1 with
                      | none => pure (some "the first replacement terminator could not be started")
                      | some attempt1 => do
                        attempts := attempts.push attempt1
                        match ← releaseArmed clock with
                        | none => pure (some "the first retry arm disappeared before release")
                        | some _ => do
                          let upgraded ← awaitUpgraded attempt1 waitBoundMs
                          if !upgraded then
                            pure (some "the first replacement did not complete its upgrade")
                          else do
                            attempt1.stop
                            match ← awaitArmed clock ((← IO.monoMsNow) + waitBoundMs) with
                            | none =>
                              pure (some
                                s!"the client did not arm a retry after its first replacement \
                                   failed (first retry target {firstTarget})")
                            | some secondTarget => do
                              let attempt2 ← startAttempt fixture 2 .serve
                              match attempt2 with
                              | none =>
                                pure (some "the later replacement terminator could not be started")
                              | some attempt2 => do
                                attempts := attempts.push attempt2
                                match ← releaseArmed clock with
                                | none =>
                                  pure (some "the second retry arm disappeared before release")
                                | some _ => do
                                  match ← awaitPub attempt2 ((← IO.monoMsNow) + waitBoundMs) with
                                  | none =>
                                    pure (some
                                      "the replacement connection carried no parsed publication")
                                  | some published => do
                                    match ← client.flush flushTimeoutMs with
                                    | .error error =>
                                      pure (some
                                        s!"the flush after the successful replacement was \
                                           refused: {describeError error}")
                                    | .ok () =>
                                      verifyReplay attempts clock subscription published
                                        firstTarget secondTarget
        finally
          let _ ← client.close
          pure ()
        for attempt in attempts do
          attempt.stop
        return result

/-- Report the case's outcome under its own name. -/
def run5 : IO UInt32 := do
  match ← Nats.Transport.WS.Test.tryIO replayCase with
  | .ok none => Nats.Transport.WS.Test.Contract.report checkName none
  | .ok (some detail) => Nats.Transport.WS.Test.Contract.report checkName (some detail)
  | .error failure =>
    Nats.Transport.WS.Test.Contract.report checkName (some s!"the case could not run: {failure}")

end Nats.Transport.WS.Test.WssReplay
