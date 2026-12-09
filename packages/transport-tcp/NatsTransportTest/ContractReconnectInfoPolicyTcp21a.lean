/-
  TCP21a — a reconnect whose fresh `INFO` advertises header support.

  The scenario drives only the public `Nats.Transport.TCP` client and the
  `Subscription` handle it returned, against the scripted loopback peer.  The
  same route runs over plaintext `nats://` and verified `tls://`.

  Connection 0 greets with `headers:false`; the caller subscribes to `foo`, and
  the peer positively parses that `SUB` and binds its SID to the returned
  handle.  A partial `MSG foo <sid> 4` frame is written and the connection is
  closed while the original `Subscription.next` task is pending.  Connection 1
  greets with `headers:true`; the peer parses the replacement `CONNECT` and the
  replayed `SUB` with the same SID.  Only after those controls does the caller
  publish once with a header block, and the peer then sends one complete
  `MSG foo <sid>` whose payload is `fresh`.

  The relations state that the replacement `CONNECT` adopts the fresh INFO's
  `headers:true`, the header-bearing publish is accepted and parsed as exactly
  one `HPUB` with the caller's subject, absent reply, canonical header bytes and
  payload, and the original `Subscription.next` task returns `foo`/`fresh`
  addressed to the parsed replay SID.

  The driver runs both routes, reports each under its own label even when the
  first fails, accepts no argument or exactly `TCP21a`, and rejects any other
  argument with status `2` before any route.
-/
import Lean.Data.Json
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def plainName : String :=
  "TCP21a nats://: a replacement CONNECT adopts the fresh INFO's header support and the recovered header publish reaches HPUB"

private def tlsName : String :=
  "TCP21a tls://: a replacement CONNECT adopts the fresh INFO's header support and the recovered header publish reaches HPUB"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

private def tlsConfig (peer : Peer) (caFile : System.FilePath) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
    tls := some { caFile := some caFile } }

/-- The subject the caller publishes on after recovery. -/
private def publishSubject : String := "transport.contracts.reconnect.info.tcp21a"

/-- The header-bearing publish's payload. -/
private def publishPayload : ByteArray := "fresh header publish".toUTF8

/-- The typed block the caller supplies to that publish. -/
private def suppliedHeaders : Nats.Headers.HeaderBlock :=
  { fields := [(Nats.Wire.viewOfString "X-Tcp21a", Nats.Wire.viewOfString "1")] }

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD
    s!"<{bytes.size} non-text bytes>"

/-- A boolean as the JSON text a `CONNECT` or `INFO` member uses. -/
private def showBool (value : Bool) : String := if value then "true" else "false"

/-- The first line of a greeting or command, as the text that carries its
JSON. -/
private def firstLine (line : String) : String :=
  (line.splitOn "\r\n").head?.getD line

/-- Parse the JSON object a `CONNECT ` or `INFO ` line carries. -/
private def jsonObjectOf (lead : String) (line : String) : Except String Lean.Json := do
  let text := firstLine line
  if !text.startsWith lead then
    throw s!"the line does not start with {repr lead}: {repr text}"
  Lean.Json.parse (text.drop lead.length).toString

/-- The typed `headers` member of a `CONNECT ` or `INFO ` JSON object.  A
missing member takes `absent` when one is supplied — the protocol's own default
for `CONNECT` — and is refused when it is not. -/
private def jsonHeaders (lead : String) (line : String) (absent : Option Bool) :
    Except String Bool := do
  let json ← jsonObjectOf lead line
  match json.getObj? with
  | .error error =>
    throw s!"the payload of {repr lead} is not a JSON object: {error}"
  | .ok _ => pure ()
  match json.getObjVal? "headers" with
  | .error _ =>
    match absent with
    | some value => pure value
    | none => throw "the object carries no headers member"
  | .ok value =>
    match value.getBool? with
    | .ok headers => pure headers
    | .error _ => throw s!"the headers member is not a boolean: {value.compress}"

/-- The typed `headers` member of the replacement `CONNECT`.  An omitted member
is the protocol's `false`: the wire's absence means no header support, and an
explicit boolean is used as written. -/
private def connectHeaders (line : String) : Except String Bool :=
  jsonHeaders "CONNECT " line (some false)

/-- The typed `headers` member of a scripted `INFO`, which must be explicit. -/
private def greetingHeaders (line : String) : Except String Bool :=
  jsonHeaders "INFO " line none

/-- The `headers` value a line carries, in words, for a failure's explanation. -/
private def showHeaders (value : Bool) : String := s!"\"headers\":{showBool value}"

/-- The parsed `CONNECT` a connection recorded, when it recorded one. -/
private def findConnect (commands : List Command) (connection : Nat) : Option Command :=
  commands.find? (fun command =>
    command.connection == connection && command.kind == .connect)

/-- The parsed `SUB` a connection recorded for one SID. -/
private def findSub (commands : List Command) (connection : Nat)
    (sid : String) : Option Command :=
  commands.find? (fun command =>
    command.connection == connection && command.kind == .sub && command.sid == some sid)

private structure CloseAttempt where
  attempted : IO.Ref Bool
  detail : IO.Ref (Option String)

private def CloseAttempt.new : IO CloseAttempt := do
  let attempted ← IO.mkRef false
  let detail ← IO.mkRef (none : Option String)
  return { attempted := attempted, detail := detail }

private def CloseAttempt.record (attempt : CloseAttempt) (detail : Option String) : IO Unit := do
  match detail with
  | none => pure ()
  | some detail =>
    attempt.detail.modify fun existing =>
      some (match existing with
        | none => detail
        | some prior => s!"{prior}\n{detail}")

/-- Close the client at most once.  The explicit close and the cleanup attempt
share the guard; a raised IO error or a returned `Except.error` is recorded so
cleanup can append it to the primary observation. -/
private def CloseAttempt.close (attempt : CloseAttempt) (client : Client) : IO Unit := do
  if ← attempt.attempted.get then return
  attempt.attempted.set true
  match ← tryIO client.close with
  | .error failure => attempt.record (some s!"the client close raised: {failure}")
  | .ok (.ok ()) => pure ()
  | .ok (.error error) =>
    attempt.record (some s!"the client close failed: {error} ({repr error})")

/-- Run the scenario body against a started client, closing it on every
post-start exit path.  The primary observation is never masked: a raised IO
failure becomes the primary detail, and a close failure is appended to it. -/
private def withClient (config : Config) (fake : FakeClock)
    (action : IO Unit → Client → Peer → IO (Option String)) (peer : Peer) :
    IO (Option String) := do
  match ← startWithClock config fake with
  | .error error => return some s!"the client could not start: {error} ({repr error})"
  | .ok client => do
    let attempt ← CloseAttempt.new
    let primary ←
      match ← tryIO (action (attempt.close client) client peer) with
      | .ok detail => pure detail
      | .error failure => pure (some s!"the scenario raised: {failure}")
    attempt.close client
    let closeDetail ← attempt.detail.get
    match primary, closeDetail with
    | none, none => return none
    | some detail, none => return some detail
    | none, some closeDetail => return some closeDetail
    | some detail, some closeDetail => return some s!"{detail}\n{closeDetail}"

/-- The relations that hold after the replacement handshake and its replay.

`originalGreeting` and `replacementGreeting` are the exact lines the peer sends
by accept order; the expected `headers` values are read back from those lines
rather than restated, so the `CONNECT` relation is bound to the INFO that
supplied it. -/
private def exercise (name : String) (originalGreeting replacementGreeting : String)
    (fake : FakeClock) (client : Client) (peer : Peer) :
    IO (Option String) := do
  let subject := "foo"
  let payload := "fresh".toUTF8
  let encoded ←
    match Nats.Headers.HeaderBlock.encode suppliedHeaders with
    | .ok bytes => pure bytes
    | .error error =>
      throw (IO.userError s!"the supplied header block did not encode: {repr error}")
  let expectedOriginal ←
    match greetingHeaders originalGreeting with
    | .ok headers => pure headers
    | .error error =>
      return some s!"setup: the scripted original INFO did not parse as JSON: {error}"
  let expectedReplacement ←
    match greetingHeaders replacementGreeting with
    | .ok headers => pure headers
    | .error error =>
      return some s!"setup: the scripted replacement INFO did not parse as JSON: {error}"
  if expectedOriginal != false then
    return some
      s!"setup: the scripted original INFO carried {showHeaders expectedOriginal}, not headers:false"
  if expectedReplacement != true then
    return some
      s!"setup: the scripted replacement INFO carried {showHeaders expectedReplacement}, not headers:true"
  -- The original connection's CONNECT is bound to the INFO that greeted it.
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 4000) then
    return some "setup: the peer never parsed the original CONNECT"
  match findConnect (← peer.commands) 0 with
  | none => return some "setup: the peer recorded no original CONNECT"
  | some original =>
    match connectHeaders original.line with
    | .error error =>
      return some s!"setup: the original CONNECT did not parse as JSON: {error}"
    | .ok observed =>
      if observed != expectedOriginal then
        return some
          s!"setup: the original connection's CONNECT carried {showHeaders observed}, not its scripted INFO's {showHeaders expectedOriginal}"
  match ← client.subscribe subject with
  | .error error => return some s!"setup: the subscribe failed: {error} ({repr error})"
  | .ok subscription => do
    if !(← peer.waitCommand (fun command =>
        command.connection == 0 && command.kind == .sub &&
          command.sid == some subscription.sid) 4000) then
      return some
        s!"setup: the peer never parsed a SUB for the returned SID {subscription.sid}"
    match findSub (← peer.commands) 0 subscription.sid with
    | none =>
      return some
        s!"setup: the peer recorded no SUB for the returned SID {subscription.sid}"
    | some originalSub =>
      if originalSub.subject != some subject then
        return some
          s!"setup: the original SUB's subject was {originalSub.subject}, not {subject}"
      let cursor := (← fake.arms.get).length
      let nextTask ← IO.asTask subscription.next
      if !(← peer.sendRaw 0
          (("MSG " ++ subject ++ " " ++ subscription.sid ++ " 4\r\nfr").toUTF8)) then
        return some "setup: the peer could not write the incomplete MSG prefix"
      peer.closeConnection 0
      match ← fake.raceWithArm cursor nextTask with
      | .taskResult (.ok none) =>
        return some
          s!"{name}: the original Subscription.next task returned none before the retry arm, not {subject}/fresh"
      | .taskResult (.ok (some message)) =>
        return some
          s!"{name}: the original Subscription.next task returned {subjectText message}/{payloadText message} before the retry arm"
      | .taskResult (.error failure) =>
        return some s!"setup: the original Subscription.next task failed: {failure}"
      | .arm target => do
        fake.advanceTo target
        if !(← peer.waitAccepted 2 4000) then
          return some "setup: no replacement connection was accepted after the retry arm"
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .connect) 4000) then
          return some "setup: the replacement connection carried no parsed CONNECT"
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .sub &&
              command.sid == some subscription.sid) 4000) then
          return some
            s!"setup: the replacement connection carried no replayed SUB for the handle's SID {subscription.sid}"
        match findConnect (← peer.commands) 1,
            findSub (← peer.commands) 1 subscription.sid with
        | some replacementConnect, some replayedSub =>
          if replayedSub.subject != some subject then
            return some
              s!"setup: the replayed SUB's subject was {replayedSub.subject}, not {subject}"
          let replacementHeaders ←
            match connectHeaders replacementConnect.line with
            | .ok headers => pure headers
            | .error error =>
              return some s!"setup: the replacement CONNECT did not parse as JSON: {error}"
          -- The caller's one boundary action after the controls.
          let publishResult ← client.publish publishSubject publishPayload (some suppliedHeaders)
          let publishProblems : List String :=
            match publishResult with
            | .ok () => []
            | .error error =>
              [s!"{name}: the public header-bearing publish returned {error} ({repr error}), not .ok ()"]
          -- The replacement CONNECT's typed member is recorded beside the
          -- publish outcome, whatever value it carried.
          let connectProblems : List String :=
            if replacementHeaders == expectedReplacement then []
            else
              [s!"the replacement connection's parsed CONNECT carried {showHeaders replacementHeaders}, while its scripted INFO carried {showHeaders expectedReplacement}"]
          let hpubProblems ←
            match publishResult with
            | .error _ => pure []
            | .ok () => do
              let _ ← peer.waitCommand (fun command =>
                command.connection == 1 && command.kind == .hpub) 4000
              let hpubs :=
                (← peer.commandsOn 1).filter (fun command => command.kind == .hpub)
              match hpubs with
              | [] =>
                pure [s!"{name}: the peer parsed no connection-1 HPUB after the accepted publish"]
              | [hpub] => do
                let mut problems : List String := []
                if hpub.subject != some publishSubject then
                  problems := problems ++
                    [s!"the parsed HPUB's subject was {hpub.subject}, not {publishSubject}"]
                if hpub.reply.isSome then
                  problems := problems ++
                    [s!"the parsed HPUB carried reply {hpub.reply}, but the public call has no reply argument"]
                match hpub.header with
                | none =>
                  problems := problems ++ ["the parsed HPUB carried no header bytes"]
                | some header =>
                  if header != encoded then
                    problems := problems ++
                      [s!"the parsed HPUB's header bytes are {repr (showBytes header)}, not the supplied block's canonical encoding {repr (showBytes encoded)}"]
                  else
                    match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes header) with
                    | .error error =>
                      problems := problems ++
                        [s!"the parsed HPUB's header bytes do not parse: {repr error}"]
                    | .ok parsed =>
                      if parsed != suppliedHeaders then
                        problems := problems ++
                          [s!"the parsed HPUB's header bytes parse to {repr parsed}, not the supplied block {repr suppliedHeaders}"]
                match hpub.payload with
                | none =>
                  problems := problems ++ ["the parsed HPUB carried no payload"]
                | some hpubPayload =>
                  if hpubPayload != publishPayload then
                    problems := problems ++
                      [s!"the parsed HPUB's payload is {repr (showBytes hpubPayload)}, not the caller's {repr (showBytes publishPayload)}"]
                pure problems
              | _ =>
                pure [s!"{name}: the peer parsed {hpubs.length} connection-1 HPUBs, not exactly one"]
          -- The peer's message is independent of the publish's fate, so the
          -- original read is observed on both outcomes.
          let messageSent ← peer.sendMsg 1 subject subscription.sid payload
          let nextProblems ←
            if !messageSent then
              pure ["setup: the peer could not send the recovery MSG"]
            else
              match ← awaitWithin nextTask 4000 with
              | none =>
                pure ["setup: the original Subscription.next task did not return after the exact MSG (watchdog)"]
              | some (.error failure) =>
                pure [s!"setup: the original Subscription.next task failed: {failure}"]
              | some (.ok none) =>
                pure [s!"{name}: the original Subscription.next task returned none after the retry arm and MSG, not {subject}/fresh"]
              | some (.ok (some message)) =>
                if subjectText message != subject || payloadText message != "fresh" then
                  pure [s!"{name}: the original handle yielded {subjectText message}/{payloadText message}, not {subject}/fresh"]
                else pure []
          let problems := publishProblems ++ connectProblems ++ hpubProblems ++ nextProblems
          if problems.isEmpty then
            return none
          else
            return some (String.intercalate "\n" problems)
        | _, _ =>
          return some
            "setup: the peer recorded no replacement CONNECT or no replayed SUB for the handle's SID"

/-- One route: a fresh peer with the scripted greetings, the carrier's config,
and the shared body. -/
private def scenarioRoute (name : String) (tls : Bool) : IO (Option String) := do
  let originalGreeting := infoLine "tcp21a-nonce-1" (headers := false)
  let replacementGreeting := infoLine "tcp21a-nonce-2" (headers := true)
  let peer ← Peer.start tls (greetings := [originalGreeting, replacementGreeting])
  try
    let config ←
      if tls then do
        match ← peer.caFile with
        | none => return some "setup: the TLS peer produced no trust anchor"
        | some ca => pure (tlsConfig peer ca)
      else
        pure (plainConfig peer)
    let fake ← FakeClock.new
    withClient config fake
      (fun _ client peer =>
        exercise name originalGreeting replacementGreeting fake client peer)
      peer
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

/-- Run the plaintext route and then the verified-TLS route.  Both are reported
even when the first does not hold. -/
def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP21a"] => do
    let plainOk ← run plainName (scenarioRoute plainName false)
    let tlsOk ← run tlsName (scenarioRoute tlsName true)
    (← IO.getStdout).flush
    IO.Process.exit (if plainOk && tlsOk then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected no argument or exactly TCP21a"
    IO.Process.exit 2
