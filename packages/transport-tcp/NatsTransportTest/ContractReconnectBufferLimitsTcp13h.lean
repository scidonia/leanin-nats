/-
  TCP13h — a zero-byte reconnect buffer refuses the first publication made
  after an established loss.

  The actor is an application caller holding a public client.  The boundary is
  the public `publish`, `flush`, `close` and `waitClosedDetailed` results and
  the peer's parsed, connection-tagged `PUB` trace.  The fake clock and the
  peer's parser are test controls; the only offline action is the one public
  publish.  The loss is established by the retained public terminal waiter
  racing the retry arm, never by a peer-observed client FIN.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP13h: a zero-byte reconnect buffer refuses the first offline publication"

/-- The distinctive publication the one detector binds to. -/
private def pubSubject : String := "tcp13h.control"

private def pubPayload : ByteArray := "tcp13h-payload".toUTF8

/-- The one detector used before and after the loss. -/
private def matchesControl (command : Command) : Bool :=
  command.kind == .pub && command.subject == some pubSubject &&
    command.reply == none && command.payload == some pubPayload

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

/-- TCP13h: a threshold of zero.  A distinctive control PUB is positively
parsed on connection 0 before the peer closes it.  The public terminal waiter
and the fake clock's arm cursor are retained, and the loss is established by
selecting the retained terminal waiter against the next retry arm.  The one
offline publish must then return the typed buffer-limit error with its exact
public message.  After the retry arm is released and a flush succeeds, the same
detector still sees exactly the pre-loss control on connection 0 and no
matching PUB on any later connection. -/
private def scenarioZeroThreshold : IO (Option String) := do
  let peer ← Peer.start false
  let created ← IO.mkRef (none : Option Client)
  try
    let fake ← FakeClock.new
    match ← startWithClock
        { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
          reconnectWaitMs := 1000, reconnectJitterMs := 0
          reconnectBufferBytes := 0 } fake with
    | .error error => return some s!"start failed: {error}"
    | .ok client => do
      created.set (some client)
      match ← client.publish pubSubject pubPayload with
      | .error error =>
        return some s!"setup: the pre-loss control publish was refused: {error} ({repr error})"
      | .ok () => pure ()
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && matchesControl command) 4000) then
        return some "setup: the peer never parsed the pre-loss control PUB on connection 0 bound to the caller's subject and payload"
      let closedTask ← IO.asTask client.waitClosedDetailed
      let cursor := (← fake.arms.get).length
      peer.closeConnection 0
      let (retryArm, terminal) ← match ← fake.raceWithArm cursor closedTask with
        | .arm target =>
          if ← IO.hasFinished closedTask then
            match ← IO.wait closedTask with
            | .ok none =>
              return some "the retry arm won although the retained waitClosedDetailed task had already settled as none"
            | .ok (some cause) =>
              return some s!"the retry arm won although the retained waitClosedDetailed task had already settled with {repr cause}"
            | .error failure =>
              return some s!"the retry arm won although the retained waitClosedDetailed task had already failed: {failure}"
          pure (some target, none)
        | .taskResult result => pure (none, some result)
      match ← client.publish pubSubject pubPayload with
      | .error .reconnectBufferExceeded =>
        if ClientError.message .reconnectBufferExceeded !=
            "nats: outbound buffer limit exceeded" then
          return some "reconnectBufferExceeded did not render the exact public message"
        let armTarget ← match retryArm with
          | some target => pure target
          | none =>
            match terminal with
            | some (.ok (some cause)) =>
              return some s!"the typed refusal arrived although the retained waitClosedDetailed task had already settled with {repr cause} before any retry arm, so the fixed-path controls were unavailable"
            | some (.ok none) =>
              return some "the typed refusal arrived although the retained waitClosedDetailed task had already settled as none before any retry arm, so the fixed-path controls were unavailable"
            | some (.error failure) =>
              return some s!"the typed refusal arrived although the retained waitClosedDetailed task had already failed before any retry arm: {failure}"
            | none =>
              return some "the typed refusal arrived without a retained retry arm or terminal wait result"
        fake.advanceTo armTarget
        if !(← peer.waitAccepted 2 5000) then
          return some "no replacement connection was accepted after the retry release"
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .connect) 5000) then
          return some "the replacement connection did not complete its CONNECT before the flush"
        match ← client.flush 5000 with
        | .error error =>
          return some s!"the flush after the retry release returned {error} ({repr error}), not .ok ()"
        | .ok () => pure ()
        let matchingPubs := (← peer.commands).filter matchesControl
        if matchingPubs.length != 1 then
          return some s!"the control detector saw {matchingPubs.length} matching PUBs, not exactly the one pre-loss control"
        match matchingPubs with
        | [control] =>
          if control.connection != 0 then
            return some s!"the only matching PUB was on connection {control.connection}, not the pre-loss connection 0"
          match ← client.close with
          | .error error =>
            return some s!"the explicit public close returned {error} ({repr error}), not .ok ()"
          | .ok () =>
            match ← IO.wait closedTask with
            | .ok none => return none
            | .ok (some cause) =>
              return some s!"the same retained waitClosedDetailed task resolved with {repr cause} after the explicit close, not .ok none"
            | .error failure =>
              return some s!"the same retained waitClosedDetailed task failed after the explicit close: {failure}"
        | _ => return some "the control detector did not isolate a single pre-loss PUB"
      | .error error =>
        return some s!"TCP13h: the offline publish with a zero-byte threshold returned {error} ({repr error}), not .reconnectBufferExceeded"
      | .ok () =>
        return some "TCP13h: the offline publish with a zero-byte threshold returned .ok (), not .reconnectBufferExceeded"
  finally
    match ← created.get with
    | some client => let _ ← client.close
    | none => pure ()
    peer.shutdown

def main (args : List String) : IO UInt32 := do
  match args with
  | ["TCP13h"] => do
    let ok ← run scenarioName scenarioZeroThreshold
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | selector :: _ => do
    IO.eprintln s!"unknown selector: {selector}"
    IO.eprintln "usage: nats-transport-tcp-contract-reconnect-buffer-limits-tcp13h TCP13h"
    IO.Process.exit 2
  | [] => do
    IO.eprintln "usage: nats-transport-tcp-contract-reconnect-buffer-limits-tcp13h TCP13h"
    IO.Process.exit 2
