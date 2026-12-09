/-
  TCP18 — stop operations during an active retry.

  The fake TCP peer completes the initial INFO/CONNECT exchange and closes
  that socket.  The client records reconnect attempt 1 and arms a fake-clock
  wait; advancing to its target permits one replacement dial.  This case
  observes drain while that retry waits.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioA : String :=
  "TCP18a: drain during an active retry reports ClientError.reconnecting"

/-- The result of reaching an armed retry: the live Client, its opaque
read/recovery owner token, and its exact retry target. -/
private inductive RetrySetup where
  | ready (client : Client) (owner : Client.Testing.ReconnectOwner) (target : Nat)
  | failed (detail : String)

private def configFor (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
    maxReconnect := 1, reconnectWaitMs := 100, reconnectJitterMs := 1 }

/-- Close after an arm has been observed: release exactly its target, then join
the read/recovery owner through its opaque token. -/
private def closeAtArm (client : Client) (owner : Client.Testing.ReconnectOwner)
    (fake : FakeClock) (target : Nat) : IO Unit := do
  let _ ← client.close
  fake.advanceTo target
  Client.Testing.joinReconnectOwner owner

/-- Reach an armed retry through the direct arm waiter.  `Client.start` has
already completed the protocol handshake, and `waitNextArm` blocks until the
arm is published, so the arm is the only loss-processing barrier.  Before an
arm is known the setup-failure path closes the client and joins the owner
without waiting for a target that does not exist; once the exact target is
known, every exit closes the client, releases that target, and joins the
owner. -/
private def establishRetry (peer : Peer) (fake : FakeClock) : IO RetrySetup := do
  match ← startWithClockAndOwner (configFor peer) fake with
  | .error error => return .failed s!"the client could not start: {error}"
  | .ok (client, owner) => do
    if !(← peer.waitCommand (fun command =>
        command.connection == 0 && command.kind == .connect) 4000) then
      let _ ← client.close
      Client.Testing.joinReconnectOwner owner
      return .failed "the peer did not parse the initial CONNECT (setup)"
    let cursor := (← fake.arms.get).length
    peer.closeConnection 0
    let target ← fake.waitNextArm cursor
    match ← client.nextReconnectEvent? with
    | some event =>
      match event.status with
      | .reconnecting 1 _ => return .ready client owner target
      | other =>
        closeAtArm client owner fake target
        return .failed
          s!"the first lifecycle event was {repr other}, not .reconnecting 1 (setup)"
    | none =>
      closeAtArm client owner fake target
      return .failed
        "the arm was published but the lifecycle retained no .reconnecting 1 event (setup)"

private def scenarioDrain : IO (Option String) := do
  let peer ← Peer.start false
  try
    let fake ← FakeClock.new 0
    match ← establishRetry peer fake with
    | .failed detail => return some detail
    | .ready client owner target => do
      let cleaned ← IO.mkRef false
      try
        let thenResult ← do
          let drained ← client.drain 5000
          let polled ← client.pollClosedDetailed
          match drained with
          | .error .reconnecting =>
            if ClientError.message .reconnecting != "nats: connection reconnecting" then
              pure (some "ClientError.reconnecting did not render the exact public message")
            else
              match polled with
              | some (some .reconnecting) => pure none
              | some other =>
                pure (some s!"the immediate poll reported {repr other}, not the reconnecting terminal cause")
              | none => pure (some "the immediate poll reported no terminal cause")
          | .error error =>
            pure (some s!"drain reported {error} ({repr error}), not ClientError.reconnecting")
          | .ok () =>
            pure (some "drain returned success while a retry was active")
        -- Cleanup only after the drain/poll Then.
        closeAtArm client owner fake target
        cleaned.set true
        return thenResult
      finally
        if !(← cleaned.get) then
          let _ ← client.close
          fake.advanceTo target
          Client.Testing.joinReconnectOwner owner
  finally
    peer.shutdown

private def run (name : String) (action : IO (Option String)) : IO Bool := do
  IO.println s!"RUN   {name}"
  (← IO.getStdout).flush
  match ← tryIO action with
  | .ok none => IO.println s!"PASS  {name}"; return true
  | .ok (some detail) => do
    IO.println s!"FAIL  {name}"
    for line in detail.splitOn "\n" do IO.println s!"      {line}"
    return false
  | .error failure => do
    IO.println s!"FAIL  {name}"
    IO.println s!"      the scenario could not run: {failure}"
    return false

def main : IO UInt32 := do
  let outcomes ← [run scenarioA scenarioDrain].mapM id
  let status := if outcomes.all (fun ok => ok) then 0 else 1
  (← IO.getStdout).flush
  IO.Process.exit status.toUInt8
