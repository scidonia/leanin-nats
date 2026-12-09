/-
  Checks for the pure client session in `Nats.Client.Session`.

  Each check drives the public session with literal bytes the server would send,
  literal commands and literal timer events, and asserts the exact ordered effect
  list, the exact counters it leaves and the phase it ends in.  A session is
  built by feeding the greeting a server sends first; a refused greeting is a
  typed `ConnectError` and is checked on the direct call.
-/
import Nats.Client
import NatsTest.Harness

namespace NatsTest.Client.Session

open NatsTest
open Nats
open Nats.Wire
open Nats.Client.Session

/-- The greeting: protocol 1, no authentication, no TLS, no payload limit. -/
private def greeting : Bytes := "INFO {\"proto\":1}\r\n".toUTF8

/-- A session waiting for the greeting. -/
private def fresh : State := { connection := Connection.start none Connection.noSigner }

/-- A session after the greeting, when it connects. -/
private def live : State :=
  match feed fresh greeting with
  | .ok outcome => outcome.state
  | .error _ => fresh

/-- The greeting of a server that advertises header support. -/
private def headerGreeting : Bytes := "INFO {\"proto\":1,\"headers\":true}\r\n".toUTF8

/-- A session after a greeting that advertised header support. -/
private def liveHeaders : State :=
  match feed fresh headerGreeting with
  | .ok outcome => outcome.state
  | .error _ => fresh

/-- The subject, optional reply, declared header size and declared total of an
`HPUB` control line, when `frame` begins with one. -/
private def parseHpubControl (frame : Bytes) :
    Option (String × Option String × Nat × Nat) := do
  let text ← String.fromUTF8? frame
  let control := (text.splitOn "\r\n").headD ""
  match control.splitOn " " with
  | ["HPUB", subject, reply, headerSize, total] =>
    let headerSize ← headerSize.toNat?
    let total ← total.toNat?
    some (subject, some reply, headerSize, total)
  | ["HPUB", subject, headerSize, total] =>
    let headerSize ← headerSize.toNat?
    let total ← total.toNat?
    some (subject, none, headerSize, total)
  | _ => none

/-- A plain message frame on a subject and sid. -/
private def msgFrame (subject sid payload : String) : Bytes :=
  s!"MSG {subject} {sid} {payload.toUTF8.size}\r\n{payload}\r\n".toUTF8

/-- The state an accepted read leaves. -/
private def stateOf : Except ConnectError Outcome → Option State
  | .error _ => none
  | .ok outcome => some outcome.state

/-- The typed refusal a read returned. -/
private def errorOf : Except ConnectError Outcome → Option ConnectError
  | .error error => some error
  | .ok _ => none

/-- Whether a command result is the exact refusal named by `predicate`. -/
private def refusedWith (result : Except CommandError α) (predicate : CommandError → Bool) :
    Bool :=
  match result with
  | .error error => predicate error
  | .ok _ => false

/-- The public `Nats.Event` alias names the session's event type. -/
example : Nats.Event := .report "x"

/-- The counters of the subscription with the given sid: received, delivered,
dropped, queued. -/
private def counters (state : State) (sid : String) : Option (Nat × Nat × Nat × Nat) :=
  match state.findInterest sid with
  | none => none
  | some interest =>
    some (interest.subscription.received, interest.subscription.delivered,
      interest.subscription.dropped, interest.subscription.queue.length)

/-- The subscription's blocked message, when it holds one. -/
private def blocked (state : State) (sid : String) : Option Nats.Msg :=
  match state.findInterest sid with
  | none => none
  | some interest => interest.subscription.blocked

/-- The messages queued for the subscription a sid names. -/
private def queuedOf (state : State) (sid : String) : Option (List Nats.Msg) :=
  match state.findInterest sid with
  | none => none
  | some interest => some interest.subscription.queue

/-- Whether two sessions agree on every field a caller can observe.  The
connection's signer is a function and has no equality, so it stays outside the
comparison; no session transition writes it. -/
private def sameState (a b : State) : Bool :=
  a.connection.phase == b.connection.phase
    && a.connection.credential == b.connection.credential
    && a.connection.policy == b.connection.policy
    && a.connection.subscriptions == b.connection.subscriptions
    && a.connection.pendingFlushes == b.connection.pendingFlushes
    && a.connection.nextFlush == b.connection.nextFlush
    && a.connection.buffer == b.connection.buffer
    && a.interests == b.interests
    && a.requests == b.requests
    && a.phase == b.phase
    && a.nextSid == b.nextSid

private instance : BEq State := ⟨sameState⟩

/-- Whether two sessions agree on the connection below them. -/
private def sameConnection (a b : State) : Bool :=
  a.connection.phase == b.connection.phase
    && a.connection.credential == b.connection.credential
    && a.connection.policy == b.connection.policy
    && a.connection.subscriptions == b.connection.subscriptions
    && a.connection.pendingFlushes == b.connection.pendingFlushes
    && a.connection.nextFlush == b.connection.nextFlush
    && a.connection.buffer == b.connection.buffer

/-- An invalid command is refused with the exact error and no effects: the
refusal is not an outcome, so nothing can be carried out.  A valid publish is the
affirmative control that the session accepts commands at all. -/
def invalidCommandsHaveNoEffects : IO Result :=
  let name := "invalid commands are refused with their exact error and no effects"
  let publishWildcard := publish live "orders.*" none "work".toUTF8
  let subscribeWildcard := subscribe live "orders.>.late" none {}
  let subscribeQueue := subscribe live "orders.created" (some "team one") {}
  let subscribeCapacity := subscribe live "orders.created" none { queueCapacity := 0 }
  let requestWildcard := request live "session42" "orders.*" "work".toUTF8
  let requestBadInbox := request live "" "orders.created" "work".toUTF8
  let unsubscribeMissing := unsubscribe live "nope"
  let control := publish live "orders.created" none "work".toUTF8
  check name
    (refusedWith publishWildcard (fun error => error == .publishSubject "orders.*")
      && refusedWith subscribeWildcard (fun error => error == .subscribeSubject "orders.>.late")
      && refusedWith subscribeQueue (fun error => error == .queueGroup "team one")
      && refusedWith subscribeCapacity (fun error => error == .capacity 0)
      && refusedWith requestWildcard (fun error => error == .publishSubject "orders.*")
      && refusedWith requestBadInbox (fun error => error == .inboxId "")
      && refusedWith unsubscribeMissing (fun error => error == .subscription "nope")
      && (match control with
          | .ok outcome =>
            sendsOf outcome.effects == ["PUB orders.created 4\r\nwork\r\n".toUTF8]
          | .error _ => false))
    "one of the refusals was not the exact error it should be"

/-- A server that requires authentication and one that requires TLS are refused
with distinct exact `ConnectError` values on the direct `feed` call.

The session here is carried by the plaintext default, which is what makes the
TLS demand refusable; a carrier that established verified TLS answers the same
greeting instead, and the connection checks cover that case. -/
def handshakeRefusalsAreTyped : IO Result :=
  let name := "a required credential and a required TLS differ as typed refusals"
  let auth := errorOf (feed fresh "INFO {\"auth_required\":true}\r\n".toUTF8)
  let tls := errorOf (feed fresh "INFO {\"tls_required\":true}\r\n".toUTF8)
  check name
    (auth == some .authRequired && tls == some .tlsRequired && auth != tls)
    "the refusals were not the two distinct typed values"

/-- A frame the decoder cannot make sense of is a recoverable connection loss:
the earlier `PING` is answered, the malformed remainder starts recovery while
the session stays open, and the bytes after it are not decoded from that read.
The same read without the malformed frame answers both pings. -/
def malformedFramePreservesPrefixAndReconnects : IO Result :=
  let name := "a malformed frame preserves the earlier ping and starts recovery"
  let cause := "malformed server frame: unknown or malformed frame: \"BOGUS\""
  let bad := feed live "PING\r\nBOGUS\r\nPING\r\n".toUTF8
  let good := feed live "PING\r\nPING\r\n".toUTF8
  check name
    ((match stateOf bad with
        | some state =>
          state.phase == .open && state.connection.phase == .awaitingInfo
        | none => false)
      && (match bad with
          | .ok outcome =>
            outcome.effects == [.send "PONG\r\n".toUTF8, .reconnect cause]
          | .error _ => false)
      && (match good with
          | .ok outcome =>
            outcome.effects == [.send "PONG\r\n".toUTF8, .send "PONG\r\n".toUTF8]
          | .error _ => false))
    "the malformed read did not preserve its prefix and start recovery, or the control did not answer twice"

/-- The identical authorization violation starts one recovery and terminates on
its repetition, which is Go's retry-once policy. -/
def authorizationViolationRetriesOnceThenCloses : IO Result :=
  let name := "an authorization violation is retried once and the repeat closes"
  let text := "Authorization Violation"
  let first := feed live s!"-ERR '{text}'\r\n".toUTF8
  match stateOf first with
  | none => check name false "the first authorization read was refused"
  | some afterFirst =>
    let second := feed afterFirst s!"-ERR '{text}'\r\n".toUTF8
    check name
      ((match first with
          | .ok outcome => outcome.effects == [.reconnect text]
          | .error _ => false)
        && afterFirst.phase == .open
        && (match second with
            | .ok outcome => outcome.effects == [.closed (some text)]
            | .error _ => false)
        && (match stateOf second with
            | some ended => ended.phase == .closed (some text)
            | none => false))
      "the first authorization violation did not request one recovery or its repeat did not close"

/-- One read that carries the identical authorization violation twice ends the
session: the first violation's retry is superseded by the repeat's terminal
close, so the read offers no `reconnect` before it.  A read carrying the
violation once is the control that the effect list does report the retry. -/
def sameReadAuthorizationViolationClosesWithoutReconnect : IO Result :=
  let name := "the repeat of an authorization violation in one read closes without a retry"
  let text := "Authorization Violation"
  let once := feed live s!"-ERR '{text}'\r\n".toUTF8
  let twice := feed live s!"-ERR '{text}'\r\n-ERR '{text}'\r\n".toUTF8
  check name
    ((match once with
        | .ok outcome => outcome.effects == [.reconnect text]
        | .error _ => false)
      && (match twice with
          | .ok outcome => outcome.effects == [.closed (some text)]
          | .error _ => false)
      && (match stateOf twice with
          | some ended => ended.phase == .closed (some text)
          | none => false))
    "one read with the identical authorization violation twice did not close without a retry, or the single-violation control did not request one"

/-- A `PING` before the greeting is a protocol violation: the session closes with
the violation's cause and no `PONG` is sent.  After a valid greeting the same
`PING` is answered. -/
def protocolViolationClosesBeforeLaterEffects : IO Result :=
  let name := "a PING before the greeting closes the session and is not answered"
  let cause := "the server sent PING before the handshake, when only INFO may arrive"
  let early := feed fresh "PING\r\nPING\r\n".toUTF8
  let late := feed live "PING\r\n".toUTF8
  check name
    ((match early with
        | .ok outcome => outcome.effects == [.closed (some cause)]
        | .error _ => false)
      && (match stateOf early with
          | some state => state.phase == .closed (some cause)
          | none => false)
      && (match late with
          | .ok outcome => (sendsOf outcome.effects).length == 1
          | .error _ => false))
    "the early ping was not refused or the later one was not answered"

/-- A fatal server error closes with the server's exact text after the effects of
the frames before it, and the frames after it carry out nothing.  The fatal close
counts the queued message as dropped without delivering it, settles a pending
request as `closed (some cause)`, and the drop control in the same run shows the
event detector is sensitive. -/
def fatalErrorPreservesTextAndStopsEffects : IO Result :=
  let name := "a fatal -ERR closes with the server's text and stops every later effect"
  match subscribe live "orders.created" none { queueCapacity := 1 } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    let seeded : State := { subscribed.state with requests := { nextHandle := 7 } }
    match request seeded "session42" "jobs.run" "work".toUTF8 with
    | .error _ => check name false "the request was refused"
    | .ok (handle, requested) =>
      match stateOf (feed requested.state (msgFrame "orders.created" sid "a")) with
      | none => check name false "the first message read was refused"
      | some firstState =>
        let dropControl := feed firstState (msgFrame "orders.created" sid "b")
        match stateOf dropControl with
        | none => check name false "the drop control read was refused"
        | some droppedState =>
          let pong := feed droppedState "PING\r\n".toUTF8
          let fatal := feed droppedState
            "PING\r\n-ERR 'Unknown Protocol Operation'\r\nPING\r\n".toUTF8
          match stateOf fatal with
          | none => check name false "the fatal read was refused"
          | some endedState =>
            let after := feed endedState "PING\r\n".toUTF8
            check name
              ((match dropControl with
                  | .ok outcome => outcome.effects == [.event (.slowConsumer sid)]
                  | .error _ => false)
                && (match pong with
                    | .ok outcome => outcome.effects == [.send "PONG\r\n".toUTF8]
                    | .error _ => false)
                && (match fatal with
                    | .ok outcome =>
                      outcome.effects ==
                        [ .send "PONG\r\n".toUTF8
                        , .settle { handle := handle, sid := "1", result := .error (.closed (some "Unknown Protocol Operation")) }
                        , .closed (some "Unknown Protocol Operation") ]
                    | .error _ => false)
                && endedState.phase == .closed (some "Unknown Protocol Operation")
                && counters endedState sid == some (2, 0, 2, 0)
                && (match after with
                    | .ok later => later.effects == [] && later.state.phase == endedState.phase
                    | .error _ => false))
              "the fatal close did not carry its text, settle the request, count the queued message or stop the trailing frame"

/-- A recoverable server error is reported with the server's exact text and the
session stays connected: a following `PING` is answered. -/
def recoverableErrorReportsWithoutClosing : IO Result :=
  let name := "a recoverable -ERR reports its exact text and the session keeps going"
  let reported := feed live "-ERR 'Invalid Subject'\r\n".toUTF8
  match stateOf reported with
  | none => check name false "the read was refused"
  | some reportedState =>
    let after := feed reportedState "PING\r\n".toUTF8
    check name
      ((match reported with
          | .ok outcome => outcome.effects == [.event (.report "Invalid Subject")]
          | .error _ => false)
        && reportedState.phase == .open
        && reportedState.connection.phase == .connected
        && (match after with
            | .ok outcome => outcome.effects == [.send "PONG\r\n".toUTF8]
            | .error _ => false))
      "the report was not exact, the phase moved, or the following ping was not answered"

/-- A drop at a full subscription's bound is counted once and reported once, and
the session stays connected. -/
def slowDropPreservesSessionAndCounts : IO Result :=
  let name := "a drop at the bound is counted and reported without changing the phase"
  match subscribe live "orders.created" none { queueCapacity := 1 } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    match stateOf (feed subscribed.state (msgFrame "orders.created" sid "a")) with
    | none => check name false "the first read was refused"
    | some firstState =>
      let second := feed firstState (msgFrame "orders.created" sid "b")
      match stateOf second with
      | none => check name false "the second read was refused"
      | some secondState =>
        check name
          ((match second with
              | .ok outcome => outcome.effects == [.event (.slowConsumer sid)]
              | .error _ => false)
            && counters secondState sid == some (2, 0, 1, 1)
            && secondState.phase == .open
            && secondState.connection.phase == .connected)
          "the drop was not counted and reported once, or the phase moved"

/-- A request deadline settles only the handle it names and leaves the session
live with the other instance pending. -/
def requestFailureIsLocal : IO Result :=
  let name := "a request deadline settles only its handle and leaves the session live"
  let seeded : State := { live with requests := { nextHandle := 7 } }
  match request seeded "session42" "jobs.run" "work".toUTF8 with
  | .error _ => check name false "the first request was refused"
  | .ok (first, firstOutcome) =>
    match request firstOutcome.state "session42" "jobs.run" "work".toUTF8 with
    | .error _ => check name false "the second request was refused"
    | .ok (second, secondOutcome) =>
      let timed := onTimeout secondOutcome.state first
      let settlementHandles :=
        (settlementsOf timed.effects).map Nats.Client.Request.Settlement.handle
      check name
        (first == 7 && second == 8
          && settlementHandles == [7]
          && timed.state.phase == .open
          && (timed.state.requests.pending.map Nats.Client.Request.Pending.handle) == [8]
          && timed.state.requests.findByInbox "INBOX.session42.0" == none)
        "the deadline settled a handle it did not name, or the session left the live phase"

/-- A draining session refuses new interest and leaves a message the `block`
policy is holding exactly where it was. -/
def drainRejectsInterestAndSuspendsBlock : IO Result :=
  let name := "a draining session refuses new interest and keeps a blocked message"
  match subscribe live "orders.created" none
      { queueCapacity := 1, queuePolicy := .block } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    match stateOf (feed subscribed.state (msgFrame "orders.created" sid "a")) with
    | none => check name false "the first read was refused"
    | some firstState =>
      match stateOf (feed firstState (msgFrame "orders.created" sid "b")) with
      | none => check name false "the second read was refused"
      | some secondState =>
        match drain secondState with
        | .error _ => check name false "the drain was refused"
        | .ok drained =>
          let refusedInterest := subscribe drained.state "orders.other" none {}
          let refusedRequest := request drained.state "session42" "jobs.run" "work".toUTF8
          check name
            (drained.state.phase == .draining
              && (match refusedInterest with | .error _ => true | .ok _ => false)
              && (match refusedRequest with | .error _ => true | .ok _ => false)
              && blocked drained.state sid
                  == some { subject := viewOfString "orders.created", payload := viewOfString "b" })
            "the draining session accepted interest or promoted the blocked message"

/-- The drain deadline hands over the queued prefix in order, counts the blocked
message once as dropped, settles a pending request as a clean close, and ends
with one `closed none` and nothing retained. -/
def drainDeadlineDeliversThenClosesOnce : IO Result :=
  let name := "the drain deadline delivers the queued prefix and closes once"
  match subscribe live "orders.created" none
      { queueCapacity := 2, queuePolicy := .block } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    let seeded : State := { subscribed.state with requests := { nextHandle := 7 } }
    match request seeded "session42" "jobs.run" "work".toUTF8 with
    | .error _ => check name false "the request was refused"
    | .ok (handle, requested) =>
      match stateOf (feed requested.state (msgFrame "orders.created" sid "a")) with
      | none => check name false "the first read was refused"
      | some aState =>
        match stateOf (feed aState (msgFrame "orders.created" sid "b")) with
        | none => check name false "the second read was refused"
        | some bState =>
          match stateOf (feed bState (msgFrame "orders.created" sid "c")) with
          | none => check name false "the third read was refused"
          | some cState =>
            match drain cState with
            | .error _ => check name false "the drain was refused"
            | .ok drained =>
              let outcome := onDrainDeadline drained.state
              let expected : List (String × Nats.Msg) :=
                [(sid, { subject := viewOfString "orders.created", payload := viewOfString "a" }),
                 (sid, { subject := viewOfString "orders.created", payload := viewOfString "b" })]
              check name
                (outcome.effects ==
                    [ .settle { handle := handle, sid := "1", result := .error (.closed none) }
                    , .send "UNSUB 1\r\n".toUTF8
                    , .deliver sid { subject := viewOfString "orders.created", payload := viewOfString "a" }
                    , .deliver sid { subject := viewOfString "orders.created", payload := viewOfString "b" }
                    , .closed none ]
                  && deliveriesOf outcome.effects == expected
                  && outcome.state.phase == .closed none
                  && counters outcome.state sid == some (3, 2, 1, 0))
                "the deadline did not deliver the prefix, drop the blocked message, settle and close once"

/-- A caller's close delivers the queued message, counts the blocked one once as
dropped, settles a pending request as a clean close, emits one clean close and no
event, and leaves nothing that a later command or read can act on.  The full-drop
control in the same run confirms the event detector. -/
def callerCloseIsCleanAndTerminal : IO Result :=
  let name := "caller close is clean, settles, delivers and is terminal"
  match subscribe live "orders.created" none
      { queueCapacity := 1, queuePolicy := .block } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    let seeded : State := { subscribed.state with requests := { nextHandle := 7 } }
    match request seeded "session42" "jobs.run" "work".toUTF8 with
    | .error _ => check name false "the request was refused"
    | .ok (handle, requested) =>
      let control :=
        match subscribe live "orders.control" none { queueCapacity := 1 } with
        | .ok ("s1", subscribedControl) =>
          feed subscribedControl.state
            (msgFrame "orders.control" "s1" "x" ++ msgFrame "orders.control" "s1" "y")
        | _ => feed live ByteArray.empty
      let controlSid := "s1"
      match stateOf (feed requested.state (msgFrame "orders.created" sid "a")) with
      | none => check name false "the first read was refused"
      | some aState =>
        match stateOf (feed aState (msgFrame "orders.created" sid "b")) with
        | none => check name false "the second read was refused"
        | some bState =>
          match close bState with
          | .error _ => check name false "the close was refused"
          | .ok outcome =>
            let later := publish outcome.state "orders.created" none "z".toUTF8
            let laterRead := feed outcome.state "PING\r\n".toUTF8
            check name
              ((match control with
                  | .ok controlOutcome =>
                    controlOutcome.effects == [Effect.event (Event.slowConsumer controlSid)]
                  | .error _ => false)
                && outcome.effects ==
                    [ .settle { handle := handle, sid := "1", result := .error (.closed none) }
                    , .send "UNSUB 1\r\n".toUTF8
                    , .deliver sid { subject := viewOfString "orders.created", payload := viewOfString "a" }
                    , .closed none ]
                && outcome.state.phase == .closed none
                && counters outcome.state sid == some (2, 1, 1, 0)
                && (match later with | .error _ => true | .ok _ => false)
                && (match laterRead with
                    | .ok later => later.effects == [] && later.state.phase == outcome.state.phase
                    | .error _ => false))
              "the close did not deliver, drop, settle, close once and stay terminal"

/-- A dequeue hands over the queued head exactly and promotes the blocked
message into the freed queue slot. -/
def sessionDequeueDeliversHeadAndPromotesBlocked : IO Result :=
  let name := "a dequeue hands over the head and promotes the blocked message"
  match subscribe live "orders.created" none { queueCapacity := 1, queuePolicy := .block } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    match feed subscribed.state (msgFrame "orders.created" sid "a") with
    | .error _ => check name false "the first read was refused"
    | .ok first =>
      match feed first.state (msgFrame "orders.created" sid "b") with
      | .error _ => check name false "the second read was refused"
      | .ok second =>
        let dequeued := run second.state [.dequeue sid]
        check name
          (first.effects == []
            && second.effects == [.event (.suspended sid)]
            && dequeued.2 ==
                [.deliver sid { subject := viewOfString "orders.created", payload := viewOfString "a" }]
            && counters second.state sid == some (2, 0, 0, 1)
            && queuedOf second.state sid ==
                some [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
            && blocked second.state sid ==
                some { subject := viewOfString "orders.created", payload := viewOfString "b" }
            && counters dequeued.1 sid == some (2, 1, 0, 1)
            && queuedOf dequeued.1 sid ==
                some [{ subject := viewOfString "orders.created", payload := viewOfString "b" }]
            && blocked dequeued.1 sid == none
            && dequeued.1.phase == .open)
          "the dequeue did not deliver the head and promote the blocked message"

/-- A dequeue is inert wherever it is not available: on a closed and on a
draining session, for an unknown sid and for an empty queue, each started from
the same queued session, the run is exactly the state it was with no effect.  A
live queued session is the control that shows the same detector finds the
delivery it is looking for. -/
def sessionDequeueIsInertWhenUnavailable : IO Result :=
  let name := "a dequeue is inert when it cannot deliver"
  let inert (state : State) (sid : String) : Bool :=
    run state [.dequeue sid] == (state, [])
  match subscribe live "orders.created" none { queueCapacity := 1 } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    match stateOf (feed subscribed.state (msgFrame "orders.created" sid "a")) with
    | none => check name false "the read was refused"
    | some queued =>
      let closedSession : State :=
        match close queued with
        | .ok outcome => outcome.state
        | .error _ => queued
      let drainingSession : State :=
        match drain queued with
        | .ok outcome => outcome.state
        | .error _ => queued
      let emptyQueue : State :=
        match run queued [.dequeue sid] with
        | (emptied, _) => emptied
      let control : Bool :=
        (run queued [.dequeue sid]).2 ==
            [.deliver sid { subject := viewOfString "orders.created", payload := viewOfString "a" }]
          && counters (run queued [.dequeue sid]).1 sid == some (1, 1, 0, 0)
      check name
        (inert closedSession sid
          && inert drainingSession sid
          && queuedOf drainingSession sid ==
              some [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
          && inert queued "missing"
          && inert emptyQueue sid
          && control)
        "a dequeue changed the session or produced an effect where it cannot deliver"

/-- A dequeue then the caller's close hands over the queued head and the rest
of the queue in order, keeps the request and the connection untouched, and
settles the seeded request at the close. -/
def sessionDequeuePreservesDropRequestAndClose : IO Result :=
  let name := "a dequeue preserves the seeded request, drop and close"
  let seeded : State := { live with requests := { nextHandle := 7 } }
  match request seeded "session42" "jobs.run" "work".toUTF8 with
  | .error _ => check name false "the request was refused"
  | .ok (handle, requested) =>
    match subscribe requested.state "orders.created" none
        { queueCapacity := 2, queuePolicy := .dropNewest } with
    | .error _ => check name false "the subscription was refused"
    | .ok (sid, subscribed) =>
      match feed subscribed.state (msgFrame "orders.created" sid "a") with
      | .error _ => check name false "the first read was refused"
      | .ok first =>
        match feed first.state (msgFrame "orders.created" sid "b") with
        | .error _ => check name false "the second read was refused"
        | .ok second =>
          match feed second.state (msgFrame "orders.created" sid "c") with
          | .error _ => check name false "the third read was refused"
          | .ok third =>
            let dequeued := run third.state [.dequeue sid]
            let stepped := run third.state [.dequeue sid, .close]
            check name
              (first.effects == []
                && second.effects == []
                && third.effects == [.event (.slowConsumer sid)]
                && dequeued.2 ==
                    [.deliver sid { subject := viewOfString "orders.created", payload := viewOfString "a" }]
                && counters third.state sid == some (3, 0, 1, 2)
                && counters dequeued.1 sid == some (3, 1, 1, 1)
                && dequeued.1.requests == third.state.requests
                && sameConnection dequeued.1 third.state
                && stepped.2 ==
                    [ .deliver sid { subject := viewOfString "orders.created", payload := viewOfString "a" }
                    , .settle { handle := handle, sid := "1", result := .error (.closed none) }
                    , .send "UNSUB 1\r\n".toUTF8
                    , .deliver sid { subject := viewOfString "orders.created", payload := viewOfString "b" }
                    , .closed none ]
                && counters stepped.1 sid == some (3, 2, 1, 0)
                && stepped.1.phase == .closed none)
              "the counters, the drop, the deliveries, the request settlement or the close are wrong"

/-- Four frames for one `block` subscription in a single read: the first enters
the queue, the second is held outside it and reported, and the two after it are
counted as dropped and reported once, all without leaving the open phase. -/
def sessionBlockedFramesAreDroppedAndReported : IO Result :=
  let name :=
    "frames after a blocked one are dropped and reported without leaving the open phase"
  match subscribe live "orders.created" none { queueCapacity := 1, queuePolicy := .block } with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    let read := feed subscribed.state
      (msgFrame "orders.created" sid "a"
        ++ msgFrame "orders.created" sid "b"
        ++ msgFrame "orders.created" sid "c"
        ++ msgFrame "orders.created" sid "d")
    let observed :=
      match read with
      | .error error => s!"the read was refused with {repr error}"
      | .ok outcome =>
        match stateOf read with
        | none => s!"effects {repr outcome.effects}, with no state"
        | some state =>
          s!"effects {repr outcome.effects}, phase {repr state.phase}, \
             connection phase {repr state.connection.phase}, \
             queue {repr (queuedOf state sid)}, blocked {repr (blocked state sid)}, \
             counters {repr (counters state sid)}"
    check name
      ((match read with
          | .ok outcome =>
            outcome.effects == [.event (.suspended sid), .event (.slowConsumer sid)]
          | .error _ => false)
        && (match stateOf read with
            | some state =>
              state.phase == .open
                && state.connection.phase == .connected
                && queuedOf state sid ==
                    some [{ subject := viewOfString "orders.created", payload := viewOfString "a" }]
                && blocked state sid ==
                    some { subject := viewOfString "orders.created", payload := viewOfString "b" }
                && counters state sid == some (4, 0, 2, 1)
            | none => false))
      ("the frames after the blocked one were not dropped and reported once; observed " ++ observed)

/-- Whether `view` is a range of `owner` at `start` and `stop`. -/
private def isRangeOf (owner : Bytes) (view : View) (start stop : Nat) : Bool :=
  view.byteArray == owner && view.start == start && view.stop == stop

/-- A publish carrying a header block on a server that advertised headers emits
exactly the `HPUB` frame: the control line names the reply and both declared
sizes, the block is the caller's canonical encoding, and the payload follows. -/
def publishWithHeadersIsExactHpub : IO Result :=
  let name := "a session publish with headers emits the exact HPUB frame"
  let block : Nats.Headers.HeaderBlock :=
    { fields := [(viewOfString "X-Test", viewOfString "yes")] }
  let expected : Bytes :=
    "HPUB events reply.inbox 25 27\r\nNATS/1.0\r\nX-Test: yes\r\n\r\nhi\r\n".toUTF8
  match publish liveHeaders "events" (some "reply.inbox") "hi".toUTF8 (some block) with
  | .error error => check name false s!"the header publish was refused: {repr error}"
  | .ok outcome =>
    let sends := sendsOf outcome.effects
    let encoded :=
      match Nats.Headers.HeaderBlock.encode block with
      | .ok headerBytes =>
        Nats.Wire.encode (.hpub "events" (some "reply.inbox") headerBytes "hi".toUTF8)
      | .error _ => "".toUTF8
    let parsed :=
      match sends with
      | [frame] => parseHpubControl frame
      | _ => none
    let fields :=
      match parsed with
      | some (subject, some reply, headerSize, total) =>
        subject == "events" && reply == "reply.inbox" && headerSize == 25 && total == 27
      | _ => false
    check name
      (sends == [expected] && encoded == expected && fields
        && outcome.state.phase == .open)
      s!"sends {repr sends}, parsed {repr parsed}"

/-- A request carrying a block opens with its `SUB` and then one `HPUB` whose
reply is that instance's generated inbox; a request without a block still
publishes with `PUB`. -/
def requestWithHeadersPublishesHpub : IO Result :=
  let name := "a request with headers publishes HPUB on its generated inbox"
  let block : Nats.Headers.HeaderBlock :=
    { fields := [(viewOfString "X-Test", viewOfString "yes")] }
  match request liveHeaders "session42" "jobs.run" "work".toUTF8 (some block) with
  | .error error => check name false s!"the request was refused: {repr error}"
  | .ok (handle, outcome) =>
    match outcome.state.requests.pending with
    | [pending] =>
      let expectedSub : Bytes :=
        ("SUB " ++ pending.inbox ++ " " ++ pending.sid ++ "\r\n").toUTF8
      let expectedHpub : Bytes :=
        ("HPUB jobs.run " ++ pending.inbox
          ++ " 25 29\r\nNATS/1.0\r\nX-Test: yes\r\n\r\nwork\r\n").toUTF8
      let sends := sendsOf outcome.effects
      let parsed :=
        match sends with
        | [_, frame] => parseHpubControl frame
        | _ => none
      let fields :=
        match parsed with
        | some (subject, some reply, headerSize, total) =>
          subject == "jobs.run" && reply == pending.inbox
            && headerSize == 25 && total == 29
        | _ => false
      check name
        (handle == 0 && pending.inbox == "INBOX.session42.0"
          && sends == [expectedSub, expectedHpub] && fields)
        s!"handle {handle}, sends {repr sends}, parsed {repr parsed}"
    | _ => check name false
        s!"expected one pending instance, saw {repr outcome.state.requests.pending}"

/-- The no-header control for the request path: the same opening `SUB`, then a
plain `PUB` rather than an `HPUB`. -/
def requestWithoutHeadersPublishesPub : IO Result :=
  let name := "a request without headers publishes PUB on its generated inbox"
  match request liveHeaders "session42" "jobs.run" "work".toUTF8 with
  | .error error => check name false s!"the request was refused: {repr error}"
  | .ok (_, outcome) =>
    let sends := sendsOf outcome.effects
    check name
      (sends == ["SUB INBOX.session42.0 1\r\n".toUTF8,
                 "PUB jobs.run INBOX.session42.0 4\r\nwork\r\n".toUTF8])
      s!"sends {repr sends}"

/-- A literal `HMSG` answer on one request's generated inbox settles that
instance with the parsed status, field and payload, withdraws only its inbox,
and leaves the other instance pending. -/
def headerResponseOnRequestInboxSettles : IO Result :=
  let name := "a header response settles only the request whose inbox it names"
  let block : Nats.Headers.HeaderBlock :=
    { fields := [(viewOfString "X-Test", viewOfString "yes")] }
  match request liveHeaders "session42" "jobs.run" "work".toUTF8 (some block) with
  | .error _ => check name false "the first request was refused"
  | .ok (firstHandle, firstOutcome) =>
    match request firstOutcome.state "session42" "jobs.run" "work".toUTF8 (some block) with
    | .error _ => check name false "the second request was refused"
    | .ok (secondHandle, secondOutcome) =>
      let response : Bytes :=
        "HMSG INBOX.session42.0 1 33 38\r\nNATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\nAAAAA\r\n".toUTF8
      match feed secondOutcome.state response with
      | .error _ => check name false "the literal response did not decode"
      | .ok outcome =>
        match settlementsOf outcome.effects with
        | [settlement] =>
          let parsed :=
            match settlement.result with
            | .ok msg =>
              (match msg.headers with
               | some answer =>
                 (match answer.status with
                  | some status =>
                    status.code == 200 && status.description == viewOfString "OK"
                  | none => false)
                   && answer.fields == [(viewOfString "X-Trace", viewOfString "abc")]
               | none => false)
                && msg.payload == viewOfString "AAAAA"
                && msg.subject == viewOfString "INBOX.session42.0"
            | .error _ => false
          check name
            (firstHandle == 0 && secondHandle == 1
              && settlement.handle == firstHandle && settlement.sid == "1"
              && parsed
              && outcome.state.requests.pending.map
                    (fun pending => (pending.handle, pending.inbox))
                  == [(secondHandle, "INBOX.session42.1")]
              && sendsOf outcome.effects == ["UNSUB 1\r\n".toUTF8])
            s!"settlement {repr settlement}, parsed {parsed}, \
pending {repr outcome.state.requests.pending}, sends {repr (sendsOf outcome.effects)}"
        | _ => check name false
            s!"expected one settlement, saw {repr (settlementsOf outcome.effects)}"

/-- A response whose subject is a stored subject rather than the request's inbox
settles that request by its subscription id, keeps the delivered subject and
payload, and leaves the other pending request untouched. -/
def aliasedResponseSettlesItsOwnRequest : IO Result :=
  let name :=
    "an aliased-subject response settles only the request whose sid it names"
  match request liveHeaders "session42" "jobs.run" "work".toUTF8 with
  | .error _ => check name false "the first request was refused"
  | .ok (firstHandle, firstOutcome) =>
    match request firstOutcome.state "session42" "jobs.run" "work".toUTF8 with
    | .error _ => check name false "the second request was refused"
    | .ok (secondHandle, secondOutcome) =>
      let response : Bytes := "MSG stored.orders 2 4\r\ndone\r\n".toUTF8
      match feed secondOutcome.state response with
      | .error _ => check name false "the aliased response did not decode"
      | .ok outcome =>
        match settlementsOf outcome.effects with
        | [settlement] =>
          let delivered : Bool :=
            match settlement.result with
            | .ok msg =>
              msg.subject == viewOfString "stored.orders"
                && msg.reply == none
                && msg.headers == none
                && msg.payload == viewOfString "done"
            | .error _ => false
          check name
            (firstHandle == 0 && secondHandle == 1
              && settlement.handle == secondHandle && settlement.sid == "2"
              && delivered
              && outcome.state.requests.pending.map
                    (fun pending => (pending.handle, pending.inbox, pending.sid))
                  == [(firstHandle, "INBOX.session42.0", "1")]
              && sendsOf outcome.effects == ["UNSUB 2\r\n".toUTF8])
            s!"settlement {repr settlement}, pending {repr outcome.state.requests.pending}, \
sends {repr (sendsOf outcome.effects)}"
        | _ => check name false
            s!"expected one settlement, saw {repr (settlementsOf outcome.effects)}"

/-- A message that reached the subscription queue or settled a request keeps the
frame bytes the decoder copied: its fields and a parsed header block's status and
fields are ranges of that frame, and the incomplete suffix stays in the receive
buffer. -/
def queuedAndSettledMessagesKeepTheirFrames : IO Result :=
  let name :=
    "queued and settled messages keep their frame bytes and the parsed header's ranges"
  let firstFrame : Bytes := "MSG orders.created s1 5\r\nhello\r\n".toUTF8
  let secondFrame : Bytes :=
    "HMSG orders.created s1 33 38\r\nNATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\nAAAAA\r\n".toUTF8
  let thirdFrame : Bytes := "MSG INBOX.req.0 1 2\r\nok\r\n".toUTF8
  let read := firstFrame ++ secondFrame ++ thirdFrame
    ++ "MSG orders.created s1 4\r\nab".toUTF8
  match subscribe live "orders.created" none {} with
  | .error _ => check name false "the subscription was refused"
  | .ok (_, subscribedOutcome) =>
    match request subscribedOutcome.state "req" "orders.created" "work".toUTF8 with
    | .error _ => check name false "the request was refused"
    | .ok (_, requestedOutcome) =>
      match feed requestedOutcome.state read with
      | .error _ => check name false "the read was refused"
      | .ok outcome =>
        match decodeSlice (viewOfBytes read) with
        | .ok (some (.msg wire1, rest1)) =>
          match decodeSlice rest1.1 with
          | .ok (some (.hmsg wire2, rest2)) =>
            match decodeSlice rest2.1 with
            | .ok (some (.msg wire3, _)) =>
              match queuedOf outcome.state "s1", settlementsOf outcome.effects with
              | some [queued1, queued2], [settlement] =>
                let noFirstHeaders : Bool :=
                  match queued1.headers with
                  | none => true
                  | some _ => false
                let headerRanges : Bool :=
                  match queued2.headers with
                  | some block =>
                    (match block.status with
                     | some status => isRangeOf secondFrame status.description 43 45
                     | none => false)
                      && (match block.fields with
                          | [(key, value)] =>
                            isRangeOf secondFrame key 47 54
                              && isRangeOf secondFrame value 56 59
                          | _ => false)
                  | none => false
                let settledFrame : Bool :=
                  match settlement.result with
                  | .ok msg =>
                    isRangeOf thirdFrame msg.subject 4 15
                      && isRangeOf thirdFrame msg.payload 21 23
                      && msg.subject.byteArray == wire3.subject.byteArray
                      && msg.payload.byteArray == wire3.payload.byteArray
                  | .error _ => false
                let buffer := outcome.state.connection.buffer
                check name
                  (noFirstHeaders
                    && isRangeOf firstFrame queued1.subject 4 18
                    && isRangeOf firstFrame queued1.payload 25 30
                    && queued1.subject.byteArray == wire1.subject.byteArray
                    && queued1.payload.byteArray == wire1.payload.byteArray
                    && isRangeOf secondFrame queued2.subject 5 19
                    && isRangeOf secondFrame queued2.payload 63 68
                    && queued2.subject.byteArray == wire2.subject.byteArray
                    && queued2.payload.byteArray == wire2.payload.byteArray
                    && headerRanges
                    && settledFrame
                    && buffer.view.byteArray == read
                    && buffer.view.size == 27)
                  "a queued or settled message's backing is not its own frame"
              | _, _ => check name false "expected two queued messages and one settlement"
            | _ => check name false "the third frame did not decode as a MSG"
          | _ => check name false "the second frame did not decode as an HMSG"
        | _ => check name false "the first frame did not decode as a MSG"

/-- A retired interest is retained while its accepted queue is nonempty,
reclaimed after that queue drains, and a later auto-unsubscribe on the missing
sid is refused as that subscription. -/
def retiredInterestReclaimedAfterDrain : IO Result :=
  let name :=
    "a retired interest is reclaimed only after its accepted queue drains"
  match subscribe live "orders.created" none {} with
  | .error _ => check name false "the subscription was refused"
  | .ok (sid, subscribed) =>
    match stateOf (feed subscribed.state (msgFrame "orders.created" sid "a")) with
    | none => check name false "the message read was refused"
    | some queued =>
      match autoUnsubscribe queued sid 0 with
      | .error _ => check name false "retiring a live subscription was refused"
      | .ok retired =>
        let kept := reclaimRetiredInterest retired.state sid
        let emptied := (dequeueInto kept sid).1
        let cleaned := reclaimRetiredInterest emptied sid
        let later := autoUnsubscribe cleaned sid 5
        check name
          ((retired.state.findInterest sid).isSome
            && (kept.findInterest sid).isSome
            && (cleaned.findInterest sid).isNone
            && (match later with
                | .error (.subscription refused) => refused == sid
                | _ => false))
          "the retired row left before its queue drained, stayed after, or was accepted again"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ invalidCommandsHaveNoEffects
  , handshakeRefusalsAreTyped
  , malformedFramePreservesPrefixAndReconnects
  , authorizationViolationRetriesOnceThenCloses
  , sameReadAuthorizationViolationClosesWithoutReconnect
  , protocolViolationClosesBeforeLaterEffects
  , fatalErrorPreservesTextAndStopsEffects
  , recoverableErrorReportsWithoutClosing
  , slowDropPreservesSessionAndCounts
  , requestFailureIsLocal
  , drainRejectsInterestAndSuspendsBlock
  , drainDeadlineDeliversThenClosesOnce
  , callerCloseIsCleanAndTerminal
  , sessionDequeueDeliversHeadAndPromotesBlocked
  , sessionDequeueIsInertWhenUnavailable
  , sessionDequeuePreservesDropRequestAndClose
  , sessionBlockedFramesAreDroppedAndReported
  , publishWithHeadersIsExactHpub
  , requestWithHeadersPublishesHpub
  , requestWithoutHeadersPublishesPub
  , headerResponseOnRequestInboxSettles
  , aliasedResponseSettlesItsOwnRequest
  , queuedAndSettledMessagesKeepTheirFrames
  , retiredInterestReclaimedAfterDrain
  ].mapM id

end NatsTest.Client.Session
