/-
  JS4: a broker-ended transport exits the pull server nonzero and reports the
  transport's cause on stderr instead of reporting successful completion.

  Actor: a service supervisor that runs the scenario through
  `nix develop -c bash examples/jetstream-service/scripts/test.sh JS4` and
  observes the actual pull-server command-line child it starts.

  Boundary: the actual `jetstream-service-pull-server` process — its exit status
  and the transport-end diagnostic it writes on stderr — against the isolated
  local real broker the harness starts.

  Given: the harness starts a fresh `nats-server` (v2.15.3) on a kernel-chosen
  loopback port with its own temporary store and no protocol trace, builds the
  example package, launches the built pull-server executable against that
  broker, and passes the broker's process id in
  `NATS_JETSTREAM_SERVICE_BROKER_PID`.  The driver waits for the ready line the
  executable flushes on stdout once the stream and the durable pull consumer
  are ensured.

  When: after that ready line, the driver sends `SIGKILL` to the broker process.

  Then: the child's exit status is asserted first and must be nonzero.  Only
  after a nonzero status is stderr asserted to carry the service's
  transport-end diagnostic whose cause is the exact literal
  `the server closed the connection`, so unrelated stderr text carrying the
  same words does not satisfy the relation.  A causeful transport end must not
  be reported as successful service completion, so a run that exits `0` while
  printing the cause fails on the status assertion.

  On the tested normal post-ready serving path, `servePull` returns without
  closing the client; the startup-error branches do close it, but they are
  outside this scenario.  The runtime's `.closed none` end is reached only by a
  caller-owned `Client.close` (the core's `Session.close`), so it is not
  reached through the tested command-line path and is not asserted here.
-/
import JetStreamServicePull

open Std
open Std.Async

namespace JetStreamServiceJS4Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream service (pull): a broker-ended transport exits the pull server nonzero and reports the cause the server closed the connection on stderr"

/-- The built pull-server executable, relative to the package root. -/
private def pullServerBinary : String :=
  ".lake/build/bin/jetstream-service-pull-server"

/-- The service's diagnostic for a transport end, ahead of the cause it
reports. -/
private def endDiagnosticPrefix : String :=
  "jetstream service (pull): the transport ended: "

/-- The first line the pull server flushes once the stream and consumer are
ensured and it is about to serve deliveries, for a broker on `port`. -/
private def readyPrefix (port : UInt16) : String :=
  s!"jetstream service (pull) on nats://127.0.0.1:{port}"

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Poll `ready` until it holds or `deadline` passes. -/
private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 10
  pollUntil deadline ready

/-- Wait for a captured stream for at most `milliseconds`; the text when it
finished. -/
private def awaitText (task : Task (Except IO.Error String)) (milliseconds : Nat)
    (fallback : String) : IO String := do
  if ← pollUntil ((← IO.monoMsNow) + milliseconds) (do return ← IO.hasFinished task) then
    match ← IO.wait task with
    | .ok text => pure text
    | .error _ => pure fallback
  else
    pure fallback

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_SERVICE_PORT`. -/
private def brokerPort (args : List String) : IO UInt16 := do
  let portOf : Option String → Option UInt16
    | some text => text.toNat?.map (·.toUInt16)
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_SERVICE_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_SERVICE_PORT")

/-! ## The observed pull server -/

/-- A started pull server, the line it flushed once ready, and the ways to stop
it and collect its diagnostics. -/
private structure Server where
  /-- Stop the child and reap it.  Idempotent. -/
  stop : IO Unit
  /-- The child's exit status, when it has exited. -/
  exitCode : IO (Option UInt32)
  /-- The ready line the child flushed on stdout. -/
  readyLine : Task (Except IO.Error String)
  /-- Everything the child wrote on stderr.  Read only after the exit status
  has been asserted. -/
  stderrText : IO String

/-- Start the actual pull-server executable against the broker. -/
private def startServer (port : UInt16) : IO Server := do
  let child ← IO.Process.spawn
    { cmd := pullServerBinary
      args := #[toString port]
      stdout := .piped
      stderr := .piped }
  let readyLine ← IO.asTask child.stdout.getLine
  let stopped ← IO.mkRef false
  let exitRef ← IO.mkRef (none : Option UInt32)
  let tryExit : IO (Option UInt32) := do
    match ← exitRef.get with
    | some code => return some code
    | none =>
      match ← child.tryWait with
      | some code =>
        exitRef.set (some code)
        return some code
      | none => return none
  let stop : IO Unit := do
    if ← stopped.get then return ()
    stopped.set true
    match ← tryExit with
    | some _ => pure ()
    | none =>
      child.kill
      sleepMillis 100
      match ← tryExit with
      | some _ => pure ()
      | none =>
        let code ← child.wait
        exitRef.set (some code)
  let stderrText : IO String := do
    let task ← IO.asTask child.stderr.readToEnd
    awaitText task 3000 ""
  return { stop, exitCode := tryExit, readyLine, stderrText }

/-- Wait for the pull server's ready line, which it flushes before serving. -/
private def awaitReady (server : Server) (milliseconds : Nat) : IO String := do
  if ← pollUntil ((← IO.monoMsNow) + milliseconds)
      (do return ← IO.hasFinished server.readyLine) then
    match ← IO.wait server.readyLine with
    | .ok line => pure line
    | .error error =>
      throw (IO.userError s!"the pull server's stdout could not be read: {error}")
  else
    throw (IO.userError s!"the pull server printed no ready line within {milliseconds} ms")

/-- Send `SIGKILL` to the broker process the harness started, so the connection
its client holds is cut rather than asked to shut down. -/
private def killBroker : IO Unit := do
  let pid ←
    match ← IO.getEnv "NATS_JETSTREAM_SERVICE_BROKER_PID" with
    | some pid => pure pid
    | none =>
      throw (IO.userError
        "no broker process: set NATS_JETSTREAM_SERVICE_BROKER_PID (scripts/test.sh JS4 does)")
  let child ← IO.Process.spawn { cmd := "kill", args := #["-KILL", pid] }
  let code ← child.wait
  if code != 0 then
    throw (IO.userError s!"SIGKILL to the broker process {pid} failed with status {code}")

/-- The bounded wait for the pull server child to exit. -/
private partial def awaitServerExit (server : Server) (deadline : Nat) :
    IO (Option UInt32) := do
  match ← server.exitCode with
  | some code => return some code
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    sleepMillis 10
    awaitServerExit server deadline

/-- Trim ASCII whitespace from both ends of a line. -/
private def trimmed (text : String) : String := text.trimAscii.toString

/-- The cause or causes the server's stderr reports in its transport-end
diagnostic, each read from its own line. -/
private def reportedCauses (stderrText : String) : List String :=
  ((stderrText.splitOn "\n").map trimmed).filterMap fun line =>
    match line.dropPrefix? endDiagnosticPrefix with
    | some cause => some cause.toString
    | none => none

/-- The relations the `Then` states for the causeful end, as the problems the
run observed.  Each diagnostic line's cause is compared with the exact literal
cause, so unrelated output carrying the same words does not satisfy it. -/
private def causeProblems (stderrText : String) : List String :=
  let causes := reportedCauses stderrText
  if causes.isEmpty then
    [s!"the pull server's stderr carries no transport-end diagnostic; observed stderr \
        {repr stderrText}"]
  else if causes.all (· == "the server closed the connection") then []
  else
    [s!"the pull server's transport-end diagnostic did not report the cause \
        {repr "the server closed the connection"}: observed causes {repr causes}"]

/-! ## The scenario -/

/-- Run the actual pull-server child against the harness's broker, end the
broker once the child is ready, and bind the child's status and diagnostic to
the causeful transport end. -/
private def runScenario (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let server ← startServer port
    try
      let ready ← awaitReady server 15000
      if !(trimmed ready).startsWith (readyPrefix port) then
        throw (IO.userError
          s!"the pull server's first stdout line was {repr ready}, not its ready line \
             for the broker on port {port}")
      killBroker
      let exitCode ←
        match ← awaitServerExit server ((← IO.monoMsNow) + 20000) with
        | some code => pure code
        | none =>
          throw (IO.userError
            "the pull server did not exit within 20000 ms after the broker was killed")
      if exitCode == 0 then
        throw (IO.userError
          s!"the pull server exited 0 after the broker was killed, so a transport end \
             carrying the cause {repr "the server closed the connection"} was reported \
             as successful service completion; observed stderr {repr (← server.stderrText)}")
      let stderrText ← server.stderrText
      let problems := causeProblems stderrText
      if !problems.isEmpty then
        throw (IO.userError
          s!"the pull server's failure exit did not report the transport cause: \
             {String.intercalate "; " problems}")
    finally
      server.stop
    IO.println s!"PASS  {checkName}"
    return 0
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamServiceJS4Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 := JetStreamServiceJS4Contract.runScenario args
