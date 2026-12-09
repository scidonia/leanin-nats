/-
  TCP16e — a heartbeat PONG cannot settle a later public flush.

  Each route starts its own loopback fake peer, fake clock and Client.  The
  peer withholds `PONG`, and the fake clock is the only scheduler: the default
  heartbeat interval is released at its recorded target, so a heartbeat `PING`
  is parsed before the caller submits `Client.flush`.  The peer then parses the
  flush `PING`, answers the heartbeat `PING` with `PONG1`, and uses its own
  server `PING` plus the client's parsed `PONG` as the read-loop barrier before
  the same `IO.hasFinished` test inspects the submitted task.  `PONG2` answers
  the flush `PING` and must settle it with `.ok ()`.

  The two routes are plaintext `nats://` and verified direct TLS `tls://`, each
  reported under its own label.  The driver accepts no argument or the selector
  `TCP16e`, runs both routes even when the first fails, and rejects any other
  argument before a route runs.  No `Then` uses elapsed time.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def natsRoute : String :=
  "TCP16e (nats://)"

private def tlsRoute : String :=
  "TCP16e (verified tls://)"

/-- The default heartbeat interval both routes release on the fake clock. -/
private def heartbeatIntervalMs : Nat := 120000

/-- A flush deadline long enough that only a `PONG`, never the fake clock,
settles it in this scenario. -/
private def flushTimeoutMs : Nat := 30000

private def pingCount (peer : Peer) (connection : Nat) : IO Nat := do
  return ((← peer.commands).filter (fun command =>
    command.connection == connection && command.kind == .ping)).length

private partial def waitPings (peer : Peer) (connection : Nat) (count : Nat)
    (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    if (← pingCount peer connection) ≥ count then return true
    else if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
    else Contract.sleepMillis 5; go
  go

private def pongCount (peer : Peer) (connection : Nat) : IO Nat := do
  return ((← peer.commands).filter (fun command =>
    command.connection == connection && command.kind == .pong)).length

private partial def waitPongs (peer : Peer) (connection : Nat) (count : Nat)
    (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    if (← pongCount peer connection) ≥ count then return true
    else if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
    else Contract.sleepMillis 5; go
  go

/-- Run the scenario body, reporting a raised exception as a setup failure so
the caller's close still runs on that path. -/
private def catchingBody (action : IO (Option String)) :
    IO (Except String (Option String)) := do
  match ← tryIO action with
  | .ok detail => return .ok detail
  | .error failure => return .error s!"setup: the scenario body raised {failure}"

/-- TCP16e on one route: a heartbeat `PONG` is consumed by the heartbeat
`PING`, and only the flush `PING`'s own `PONG` completes the submitted flush.

  The pending inspection after the read-loop barrier is the scenario's own
  assertion.  The run continues afterwards, so the post-`PONG2` positive
  observation is still made when that assertion fails. -/
private def scenarioRoute (tls : Bool) : IO (Option String) := do
  let peer ← Peer.start tls (greetings := [infoLine "tcp16e-heartbeat"])
  try
    let ca ← match tls with
      | true =>
        match ← peer.caFile with
        | some ca => pure (some ca)
        | none => return some "setup: the TLS peer produced no trust anchor"
      | false => pure none
    let config : Config :=
      { host := "127.0.0.1"
        port := peer.port
        pingIntervalMs := heartbeatIntervalMs
        maxPingsOut := 2
        tls := ca.map (fun file => { caFile := some file }) }
    let fake ← FakeClock.new
    -- Every PONG in this scenario is scripted by the peer, so a withheld PONG
    -- is an absent trace entry rather than a timer.
    peer.setAutoPong false
    match ← startWithClock config fake with
    | .error error =>
      return some s!"setup: the client could not start: {error} ({repr error})"
    | .ok client => do
      let bodyOutcome ← catchingBody (do
        -- Positive control: the peer parsed the client's CONNECT on the same
        -- connection every later command is bound to.
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .connect) 4000) then
          return some "setup: the peer never parsed CONNECT on connection 0"
        -- The heartbeat interval is the fake clock's recorded target, and its
        -- release is what writes the heartbeat PING.
        if !(← fake.waitTarget heartbeatIntervalMs 4000) then
          return some s!"setup: the client registered no {heartbeatIntervalMs} ms heartbeat deadline"
        fake.advanceTo heartbeatIntervalMs
        if !(← waitPings peer 0 1 2000) then
          return some "setup: no heartbeat PING appeared at the heartbeat target"
        match (← peer.commands).filter (fun command =>
            command.connection == 0 && command.kind == .ping) with
        | [_] =>
          -- Submit the flush and signal that submission before waiting for the
          -- peer to parse the next PING.
          let submitted ← (IO.Promise.new : IO (IO.Promise Unit))
          let flushTask ← IO.asTask (do
            submitted.resolve ()
            client.flush flushTimeoutMs)
          -- The one `IO.hasFinished` detector used after the read-loop barrier
          -- and again after PONG2 on the same submitted task.
          let flushFinished := fun () => IO.hasFinished flushTask
          if !(← awaitPromise submitted 4000) then
            return some "setup: the flush task did not start"
          if !(← waitPings peer 0 2 4000) then
            return some "setup: no flush PING followed the heartbeat PING on connection 0"
          match (← peer.commands).filter (fun command =>
              command.connection == 0 && command.kind == .ping) with
          | [heartbeat, flushPing] => do
            if flushPing.index ≤ heartbeat.index then
              return some "setup: the flush PING did not follow the heartbeat PING in the parsed trace"
            -- Binding control: with no PONG written yet, the submitted flush
            -- cannot have settled.
            if ← flushFinished () then
              return some "setup: the flush task settled before any PONG was sent"
            -- PONG1 is the reply owed to the heartbeat PING.  The server PING
            -- that follows it is a read-loop barrier: the client answers it
            -- after processing everything before it on this connection.
            let _ ← peer.sendPong 0
            let _ ← peer.sendPing 0
            if !(← waitPongs peer 0 1 4000) then
              return some "setup: the client did not answer the server PING as a read-loop barrier"
            let finishedAfterBarrier ← flushFinished ()
            let pendingAfterBarrier := !finishedAfterBarrier
            -- PONG2 answers the flush PING.  The affirmative check below uses
            -- the same detector as the pending Then, and the `.ok ()` result
            -- is required as well; the run continues either way.
            let _ ← peer.sendPong 0
            let finishDeadline ← IO.monoMsNow
            let finishedAfterPong2 ← pollUntil (finishDeadline + 3000) (flushFinished ())
            let positiveProblem : Option String ←
              if finishedAfterPong2 then
                match ← IO.wait flushTask with
                | .ok (.ok ()) => pure none
                | .ok (.error error) =>
                  pure (some s!"TCP16e Then: after PONG2 the flush finished with {error} ({repr error}), not .ok ()")
                | .error failure =>
                  pure (some s!"setup: the flush task raised {failure}")
              else
                pure (some "setup: the flush did not finish after PONG2 (watchdog)")
            let pendingProblem : Option String :=
              if pendingAfterBarrier then none
              else some "TCP16e Then: the heartbeat PING's PONG settled the public flush before its own PONG (the flush task was already finished at the read-loop barrier)"
            match pendingProblem, positiveProblem with
            | none, none => return none
            | some pending, none => return some pending
            | none, some positive => return some positive
            | some pending, some positive => return some s!"{pending}\n{positive}"
          | _ =>
            return some s!"setup: connection 0 carried {(← pingCount peer 0)} client PINGs before the barrier, not the heartbeat and flush PINGs"
        | _ =>
          return some s!"setup: connection 0 carried {(← pingCount peer 0)} client PINGs before the flush, not exactly the heartbeat PING")
      -- The close is attempted on every post-start body path, including a body
      -- that threw; its diagnostic is setup and is appended without masking
      -- the primary result.
      let closeProblem ← try
        match ← client.close with
        | .ok () => pure none
        | .error error => pure (some s!"setup: the public close failed: {error} ({repr error})")
        catch failure => pure (some s!"setup: the public close raised {failure}")
      match bodyOutcome, closeProblem with
      | .ok none, none => return none
      | .ok (some observation), none => return some observation
      | .ok (some observation), some closeDetail => return some s!"{observation}\n{closeDetail}"
      | .ok none, some closeDetail => return some closeDetail
      | .error observation, none => return some observation
      | .error observation, some closeDetail => return some s!"{observation}\n{closeDetail}"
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

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP16e"] =>
    let natsOk ← run natsRoute (scenarioRoute false)
    let tlsOk ← run tlsRoute (scenarioRoute true)
    (← IO.getStdout).flush
    IO.Process.exit (if natsOk && tlsOk then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln
      "usage: nats-transport-tcp-contract-reconnect-heartbeat-tcp16e [TCP16e]"
    return 2
