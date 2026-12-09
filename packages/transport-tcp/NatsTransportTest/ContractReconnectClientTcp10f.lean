/-
  TCP10f — the original client and subscription deliver the complete message
  that preceded a malformed tail in the same connection read.

  The scenario drives only the public `Nats.Transport.TCP` client and
  subscription API against the scripted loopback peer.  A test-only read
  adapter collapses the one raw peer write into one read of the connection, so
  the complete `MSG` and the malformed remainder reach the session's feed
  together; the adapter is a synchronization seam, not the outcome asserted.
  The peer's observation that the client ended its own write side is the
  barrier; the immediate public `Subscription.tryNext` result is the assertion,
  before replacement connection 2 is accepted or its `INFO` is sent.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeerTcp10f

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP10f: the original Subscription returns the complete message before a malformed tail is handled"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

private def findSid (commands : List Command) (connection : Nat)
    (subject : String) : Option String :=
  (commands.find? (fun command =>
    command.connection == connection && command.kind == .sub &&
      command.subject == some subject)).bind (fun command => command.sid)

private def tryIO (action : IO α) : IO (Except String α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error.toString

/-- TCP10f: collect one exact SID-bound target through the test-only adapter,
wait for the peer to observe the client's own `FIN` on connection 1, and read
the original public handle once. -/
private def scenarioMalformedTail : IO (Option String) := do
  let peer ← Peer.start (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let expected ← IO.mkRef (none : Option ByteArray)
    let bufferReady ← IO.Promise.new
    let adapter ← exactTargetAdapter expected bufferReady
    match ← Client.Testing.startWithConnectionReadAdapter (plainConfig peer) fake.clock
        adapter with
    | .error error => return some s!"setup: the client could not start: {error}"
    | .ok client => do
      let armCursor := (← fake.arms.get).length
      let detail ← (do
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .connect) 5000) then
          return some "setup: the peer never parsed the original CONNECT"
        match ← client.subscribe "foo" with
        | .error error => return some s!"setup: subscribe failed: {error}"
        | .ok subscription => do
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .sub &&
                command.subject == some "foo") 5000) then
            return some "setup: the peer never parsed the original SUB foo"
          match findSid (← peer.commands) 0 "foo" with
          | none => return some "setup: the original SUB carried no sid"
          | some sid => do
            if subscription.sid != sid then
              return some
                s!"setup: the parsed SUB sid {sid} is not the returned handle sid {subscription.sid}"
            let subject := "foo"
            let payload := "ok"
            let target :=
              ("MSG " ++ subject ++ " " ++ sid ++ " " ++ toString payload.toUTF8.size
                ++ "\r\n" ++ payload ++ "\r\nNOT A COMMAND\r\n").toUTF8
            -- Bind the target to the parsed SID before any bytes can arrive.
            expected.set (some target)
            if !(← peer.sendRaw 0 target) then
              return some "setup: the peer could not write the exact target"
            if !(← awaitPromise bufferReady 5000) then
              return some "setup: the read adapter did not confirm the target within its watchdog"
            match ← IO.wait (IO.Promise.result? bufferReady) with
            | some (.error reason) =>
              return some s!"setup: the read adapter refused the target: {reason}"
            | some (.ok ()) => pure ()
            | none => return some "setup: the read adapter confirmation was dropped"
            if !(← peer.awaitClientFin 0 5000) then
              return some "setup: the peer never observed the client's own FIN on connection 1"
            let accepted ← peer.accepted
            if accepted != 1 then
              return some
                s!"setup: the peer accepted {accepted} connections before the Then, not one"
            -- The Then: the same handle, immediately, with no replacement yet.
            match ← subscription.tryNext with
            | none =>
              return some
                s!"the original Subscription.tryNext returned none after the exact target and the client's FIN, not {subject}/{payload}"
            | some message => do
              if subjectText message != subject then
                return some
                  s!"the original handle returned the subject {subjectText message}, not {subject}"
              if payloadText message != payload then
                return some
                  s!"the original handle returned the payload {payloadText message}, not {payload}"
              -- The Then holds; only now observe the replacement connection.
              match ← fake.waitNextArmWithin armCursor 5000 with
              | none =>
                return some
                  "after the Then: the client recorded no retry wait after the loss"
              | some target => do
                fake.advanceTo target
                if !(← peer.waitAccepted 2 5000) then
                  return some
                    "after the Then: no replacement connection was accepted after the retry wait"
                if !(← peer.waitCommand (fun command =>
                    command.connection == 1 && command.kind == .sub &&
                      command.subject == some subject && command.sid == some sid) 5000) then
                  return some
                    "after the Then: the replacement connection did not replay the original SUB/SID"
                return none)
      let _ ← client.close
      peer.shutdown
      return detail
  finally
    peer.shutdown

private def run (name : String) (action : IO (Option String)) : IO Bool := do
  IO.println s!"RUN   {name}"
  (← IO.getStdout).flush
  match ← tryIO action with
  | .ok none =>
    IO.println s!"PASS  {name}"
    return true
  | .ok (some detail) => do
    IO.println s!"FAIL  {name}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return false
  | .error failure => do
    IO.println s!"FAIL  {name}"
    IO.println s!"      the scenario could not run: {failure}"
    (← IO.getStdout).flush
    return false

def main (args : List String) : IO UInt32 := do
  let scenarios : List (String × IO (Option String)) := [(scenarioName, scenarioMalformedTail)]
  let runAll : IO UInt32 := do
    let outcomes ← scenarios.mapM (fun (name, action) => run name action)
    let status := if outcomes.all (fun ok => ok) then 0 else 1
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  match args with
  | [] => runAll
  | ["TCP10f"] => runAll
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected TCP10f or no argument"
    IO.Process.exit 2
