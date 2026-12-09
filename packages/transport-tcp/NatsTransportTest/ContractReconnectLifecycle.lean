/-
  TCP12a — the separate reconnect lifecycle stream for a recoverable NATS
  report.

  The scenario uses only the public `Client.nextEvent`,
  `Client.nextReconnectEvent?`, `Client.waitClosedDetailed`,
  `Client.pollClosedDetailed` and `Client.close` boundaries.  The scripted
  loopback peer and the fake clock are the external transport and scheduler; no
  `Then` depends on elapsed time.

  TCP12b retains one `Client.waitClosedDetailed` task across a finite outage
  whose single replacement fails, then reads the terminal lifecycle event from
  `Client.nextReconnectEvent?` on the same client.

  TCP12c keeps that same retained task and mailbox unread across three failed
  replacements and reads the single terminal event only after the third one.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioA : String :=
  "TCP12a: NATS reports and reconnect lifecycle events are independent and attempts restart"

private partial def waitReconnect (client : Client)
    (predicate : ReconnectStatus → Bool) (milliseconds : Nat) : IO (Option ReconnectEvent) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectEvent) := do
    match ← client.nextReconnectEvent? with
    | some event => if predicate event.status then return some event else go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else Contract.sleepMillis 5; go
  go

private def isReconnected : ReconnectStatus → Bool
  | .reconnected => true
  | _ => false

/-- TCP12a: the same public terminal wait stays pending across both retry arms,
each outage reports attempt one with the server's EOF cause, and a clean close
settles that task. -/
private def scenarioIndependentStreams : IO (Option String) := do
  let peer ← Peer.start false
    (greetings := [infoLine "nonce-1", infoLine "nonce-2", infoLine "nonce-3"])
  try
    let fake ← FakeClock.new
    match ← startWithClock
        { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 } fake with
    | .error error => return some s!"setup: the client could not start: {error}"
    | .ok client => do
      let detail ← (do
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .connect) 4000) then
          return some "setup: the peer never parsed the initial CONNECT"
        let report ← IO.asTask client.nextEvent
        let _ ← peer.sendErr 0 "Invalid Subject"
        match ← awaitWithin report 4000 with
        | some (.ok (some (.report text))) =>
          if text != "Invalid Subject" then
            return some s!"setup: the NATS stream reported {repr text}, not the server's text"
          else pure ()
        | some (.ok (some other)) =>
          return some s!"setup: the NATS stream yielded {repr other}, not the server report"
        | some (.ok none) =>
          return some "setup: the NATS stream ended instead of yielding the server report"
        | some (.error failure) =>
          return some s!"setup: the NATS stream task failed: {failure}"
        | none =>
          return some "setup: the NATS stream yielded no report event within the watchdog"
        match ← client.pollClosedDetailed with
        | none => pure ()
        | some cause =>
          return some s!"setup: the active client already polled {repr cause}, not none"
        let cursor := (← fake.arms.get).length
        let closedTask ← IO.asTask client.waitClosedDetailed
        peer.closeConnection 0
        match ← fake.raceWithArm cursor closedTask with
        | .taskResult (.ok (some (.transport "the server closed the connection"))) =>
          return some "the retained waitClosedDetailed task settled with the server's EOF before any retry arm"
        | .taskResult (.ok (some cause)) =>
          return some s!"the retained waitClosedDetailed task settled with {repr cause} before any retry arm"
        | .taskResult (.ok none) =>
          return some "the retained waitClosedDetailed task settled as none before any retry arm"
        | .taskResult (.error failure) =>
          return some s!"the retained waitClosedDetailed task failed before any retry arm: {failure}"
        | .arm target => do
          if ← IO.hasFinished closedTask then
            match ← IO.wait closedTask with
            | .ok none =>
              return some "the first retry arm won although the wait task had already settled as none"
            | .ok (some cause) =>
              return some s!"the first retry arm won although the wait task had already settled with {repr cause}"
            | .error failure =>
              return some s!"the first retry arm won although the wait task had already failed: {failure}"
          match ← client.nextReconnectEvent? with
          | none => return some "the first retry arm won but no .reconnecting event was retained"
          | some event =>
            match event.status with
            | .reconnecting 1 cause =>
              if cause != .transport "the server closed the connection" then
                return some s!"the first retry carried cause {repr cause}, not the server's EOF"
            | .reconnecting attempt cause =>
              return some s!"the first retry reported attempt {attempt} with {repr cause}, not attempt 1 with the server's EOF"
            | other =>
              return some s!"the lifecycle reported {repr other}, not .reconnecting 1"
          match ← client.pollClosedDetailed with
          | none => pure ()
          | some cause =>
            return some s!"the reconnecting client polled {repr cause}, not none"
          fake.advanceTo target
          if !(← peer.waitAccepted 2 4000) then
            return some "no replacement connection was accepted after the first arm"
          if !(← peer.waitCommand (fun command =>
              command.connection == 1 && command.kind == .connect) 4000) then
            return some "the peer never parsed the first replacement CONNECT"
          match ← waitReconnect client isReconnected 4000 with
          | none => return some "no .reconnected event appeared after the first replacement"
          | some _ => pure ()
          let cursor := (← fake.arms.get).length
          peer.closeConnection 1
          match ← fake.raceWithArm cursor closedTask with
          | .taskResult (.ok (some (.transport "the server closed the connection"))) =>
            return some "the retained waitClosedDetailed task settled with the server's EOF before the second retry arm"
          | .taskResult (.ok (some cause)) =>
            return some s!"the retained waitClosedDetailed task settled with {repr cause} before the second retry arm"
          | .taskResult (.ok none) =>
            return some "the retained waitClosedDetailed task settled as none before the second retry arm"
          | .taskResult (.error failure) =>
            return some s!"the retained waitClosedDetailed task failed before the second retry arm: {failure}"
          | .arm target => do
            if ← IO.hasFinished closedTask then
              match ← IO.wait closedTask with
              | .ok none =>
                return some "the second retry arm won although the wait task had already settled as none"
              | .ok (some cause) =>
                return some s!"the second retry arm won although the wait task had already settled with {repr cause}"
              | .error failure =>
                return some s!"the second retry arm won although the wait task had already failed: {failure}"
            match ← client.nextReconnectEvent? with
            | none => return some "the second retry arm won but no .reconnecting event was retained"
            | some event =>
              match event.status with
              | .reconnecting 1 cause =>
                if cause != .transport "the server closed the connection" then
                  return some s!"the second outage carried cause {repr cause}, not the server's EOF"
              | .reconnecting attempt cause =>
                return some s!"the second outage began at attempt {attempt} with {repr cause}, not attempt 1"
              | other =>
                return some s!"the lifecycle reported {repr other}, not .reconnecting 1 for the second outage"
            match ← client.pollClosedDetailed with
            | none => pure ()
            | some cause =>
              return some s!"the second reconnecting client polled {repr cause}, not none"
            fake.advanceTo target
            if !(← peer.waitAccepted 3 4000) then
              return some "no second replacement connection was accepted"
            if !(← peer.waitCommand (fun command =>
                command.connection == 2 && command.kind == .connect) 4000) then
              return some "the peer never parsed the second replacement CONNECT"
            match ← waitReconnect client isReconnected 4000 with
            | none => return some "no .reconnected event appeared after the second replacement"
            | some _ => pure ()
            match ← client.close with
            | .error error =>
              return some s!"the explicit close failed: {error}"
            | .ok () => pure ()
            match ← client.nextReconnectEvent? with
            | some event =>
              match event.status with
              | .closed none 0 => pure ()
              | .closed cause attempts =>
                return some s!"the clean close reported .closed {repr cause} {attempts}, not .closed none 0"
              | other =>
                return some s!"the clean close reported {repr other}, not .closed none 0"
            | none =>
              return some "the clean close retained no terminal .closed event"
            match ← IO.wait closedTask with
            | .ok none => pure ()
            | .ok (some cause) =>
              return some s!"the retained waitClosedDetailed task resolved {repr cause}, not none"
            | .error failure =>
              return some s!"the retained waitClosedDetailed task failed: {failure}"
            match ← client.pollClosedDetailed with
            | some none => return none
            | some cause =>
              return some s!"the clean close polled {repr cause}, not some none"
            | none =>
              return some "the clean close polled no terminal snapshot")
      return detail
  finally
    peer.shutdown

private def scenarioB : String :=
  "TCP12b: one failed replacement ends the retained terminal wait with noServers"

/-- TCP12b: the caller's single retained terminal wait spans one finite outage;
its one failed replacement settles that task with `.noServers`, and the
terminal lifecycle event agrees without a second event. -/
private def scenarioFiniteOutage : IO (Option String) := do
  let peer ← Peer.start false (greetings := [infoLine "nonce-0", closeGreeting])
  try
    let fake ← FakeClock.new
    match ← startWithClock
        { host := "127.0.0.1", port := peer.port
          connectTimeoutMs := 5000
          maxReconnect := 1
          reconnectWaitMs := 1000
          reconnectJitterMs := 0
          pingIntervalMs := 0 } fake with
    | .error error => return some s!"setup: the client could not start: {error}"
    | .ok client => do
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && command.kind == .connect) 4000) then
        return some "setup: the peer never parsed the initial CONNECT"
      let closedTask ← IO.asTask client.waitClosedDetailed
      let cursor := (← fake.arms.get).length
      peer.closeConnection 0
      match ← fake.raceWithArm cursor closedTask with
      | .taskResult (.ok (some cause)) =>
        return some s!"the retained waitClosedDetailed task settled with {repr cause} before any retry arm"
      | .taskResult (.ok none) =>
        return some "the retained waitClosedDetailed task settled as none before any retry arm"
      | .taskResult (.error failure) =>
        return some s!"the retained waitClosedDetailed task failed before any retry arm: {failure}"
      | .arm target => do
        fake.advanceTo target
        if !(← peer.waitAccepted 2 4000) then
          return some "no replacement connection was accepted after the first retry arm"
        match ← awaitWithin closedTask 4000 with
        | none =>
          return some "the retained waitClosedDetailed task did not settle after the single replacement failed"
        | some (.ok (some .noServers)) => pure ()
        | some (.ok (some cause)) =>
          return some s!"the retained waitClosedDetailed task settled with {repr cause}, not .noServers"
        | some (.ok none) =>
          return some "the retained waitClosedDetailed task settled as none, not .noServers"
        | some (.error failure) =>
          return some s!"the retained waitClosedDetailed task failed: {failure}"
        match ← client.nextReconnectEvent? with
        | none => return some "the terminal lifecycle event was absent"
        | some event =>
          match event.status with
          | .closed (some .noServers) 1 => pure ()
          | .closed (some .noServers) attempts =>
            return some s!"the terminal lifecycle event reported attempt {attempts}, not 1"
          | .closed cause attempts =>
            return some s!"the terminal lifecycle event reported .closed {repr cause} {attempts}, not .closed (some .noServers) 1"
          | other =>
            return some s!"the terminal lifecycle event reported {repr other}, not .closed (some .noServers) 1"
        match ← client.nextReconnectEvent? with
        | none => return none
        | some event =>
          return some s!"a second lifecycle poll returned {repr event.status}, not none"
  finally
    peer.shutdown

private def scenarioC : String :=
  "TCP12c: three failed replacements end the retained terminal wait with noServers and coalesce the unread lifecycle"

/-- Close the TCP12c client exactly once, keeping a failure as a teardown
diagnostic. -/
private def closeWithCleanup (client : Client) : IO (Option String) := do
  try
    match ← client.close with
    | .ok () => return none
    | .error error => return some s!"teardown: Client.close returned {repr error}"
  catch error =>
    return some s!"teardown: Client.close raised {error}"

/-- Append a teardown diagnostic beside the scenario's own result rather than
in place of it. -/
private def withCleanup (primary cleanup : Option String) : Option String :=
  match primary, cleanup with
  | some detail, some note => some s!"{detail}\n{note}"
  | none, some note => some note
  | _, none => primary

/-- TCP12c after a successful start: one retained terminal wait spans three
replacements that each fail at a no-`INFO` EOF; the task settles with
`.noServers` at attempt three while the one-slot mailbox folds the unread
lifecycle events into the terminal event. -/
private def scenarioThreeFailedReplacementsAfterStart (peer : Peer) (fake : FakeClock)
    (client : Client) : IO (Option String) := do
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 4000) then
    return some "setup: the peer never parsed the initial CONNECT"
  let closedTask ← IO.asTask client.waitClosedDetailed
  let cursor := (← fake.arms.get).length
  peer.closeConnection 0
  -- The first mailbox poll is the scenario's assertion and the task's cause
  -- is read only after it.  On the reconstructed baseline the original EOF
  -- settles the public task before any retry arm; on code that reconnects
  -- the arm wins and the three no-INFO replacements are driven first.
  let checkTerminal (result : Except IO.Error (Option ClientError)) :
      IO (Option String) := do
    match ← client.nextReconnectEvent? with
    | none =>
      return some "the first mailbox poll was empty, not the terminal .closed (some .noServers) 3 event"
    | some event =>
      match event.status with
      | .closed (some eventCause) attempts =>
        if attempts != 3 then
          return some s!"the first mailbox poll returned .closed (some {repr eventCause}) {attempts}, not .closed (some .noServers) 3"
        if eventCause != .noServers then
          return some s!"the first mailbox poll returned .closed (some {repr eventCause}) 3, not .closed (some .noServers) 3"
        if event.coalescedEvents != 3 then
          return some s!"the terminal lifecycle event folded {event.coalescedEvents} unread events, not 3"
        if event.coalescedOverflow then
          return some "the terminal lifecycle event reported coalesced overflow, not false"
        match result with
        | .ok none =>
          return some "the retained waitClosedDetailed task settled as none, not .some .noServers"
        | .ok (some cause) =>
          if cause != .noServers then
            return some s!"the retained waitClosedDetailed task settled with {repr cause}, not .some .noServers"
          if eventCause != cause then
            return some s!"the terminal lifecycle event named {repr eventCause}, not the task's own {repr cause}"
          match ← client.nextReconnectEvent? with
          | none => return none
          | some second =>
            return some s!"the immediate second lifecycle poll returned {repr second.status}, not none"
        | .error failure =>
          return some s!"the retained waitClosedDetailed task failed: {failure}"
      | .closed none attempts =>
        return some s!"the first mailbox poll returned .closed none {attempts}, not .closed (some .noServers) 3"
      | other =>
        return some s!"the first mailbox poll returned {repr other}, not .closed (some .noServers) 3"
  match ← fake.raceWithArm cursor closedTask with
  | .taskResult result =>
    checkTerminal result
  | .arm target => do
    if ← IO.hasFinished closedTask then do
      let result ← IO.wait closedTask
      checkTerminal result
    else
      fake.advanceTo target
      if !(← peer.waitAccepted 2 4000) then
        return some "no first replacement connection was accepted after the first retry arm"
      -- Each retry is armed one fixed wait after the previous released target.
      let target2 := target + 1000
      if !(← fake.waitTarget target2 4000) then
        return some "no second retry arm was armed after the first replacement's no-INFO EOF"
      fake.advanceTo target2
      if !(← peer.waitAccepted 3 4000) then
        return some "no second replacement connection was accepted after the second retry arm"
      let target3 := target2 + 1000
      if !(← fake.waitTarget target3 4000) then
        return some "no third retry arm was armed after the second replacement's no-INFO EOF"
      fake.advanceTo target3
      if !(← peer.waitAccepted 4 4000) then
        return some "no third replacement connection was accepted after the third retry arm"
      match ← awaitWithin closedTask 4000 with
      | none =>
        return some "terminal-result watchdog expired waiting for the retained waitClosedDetailed task after the third replacement's no-INFO EOF; no task result was observed"
      | some result =>
        checkTerminal result

/-- TCP12c: one retained terminal wait spans three replacements that each fail
at a no-`INFO` EOF; the task settles with `.noServers` at attempt three while
the one-slot mailbox folds the unread lifecycle events into the terminal
event. -/
private def scenarioThreeFailedReplacements : IO (Option String) := do
  let peer ← Peer.start false
    (greetings := [infoLine "nonce-0", closeGreeting, closeGreeting, closeGreeting])
  try
    let fake ← FakeClock.new
    match ← startWithClock
        { host := "127.0.0.1", port := peer.port
          connectTimeoutMs := 5000
          maxReconnect := 3
          reconnectWaitMs := 1000
          reconnectJitterMs := 0
          pingIntervalMs := 0 } fake with
    | .error error => return some s!"setup: the client could not start: {error}"
    | .ok client => do
      let primary ←
        try
          scenarioThreeFailedReplacementsAfterStart peer fake client
        catch error =>
          pure (some s!"the post-start action raised {error}")
      let cleanup ← closeWithCleanup client
      return withCleanup primary cleanup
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
  | ["TCP12a"] =>
    let ok ← run scenarioA scenarioIndependentStreams
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | ["TCP12b"] =>
    let ok ← run scenarioB scenarioFiniteOutage
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | ["TCP12c"] =>
    let ok ← run scenarioC scenarioThreeFailedReplacements
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln "usage: nats-transport-tcp-contract-reconnect-lifecycle TCP12a|TCP12b|TCP12c"
    IO.Process.exit 2
