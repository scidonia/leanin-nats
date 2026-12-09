/-  The transport's checks, against a real broker.

  Each check names the property it establishes at the boundary a caller sees:
  the client's public commands on one side, the NATS server on the other.  The
  broker is a child `nats-server` on a port the server chose, so the checks
  neither depend on a port being free nor on anything else listening on the
  machine.
-/
import NatsTransportTest.Broker
import NatsTransportTest.Checks
import NatsTransportTest.PlaintextPeer
import NatsTransport.Service

namespace Nats.Transport.TCP.Test

open Std
open Std.Async
open Nats.Transport.TCP

/-- The greeting and its `CONNECT` complete, and the connection is usable: the
server answers a flush.

`start` returns after the core has written `CONNECT`; the flush is the server's
own confirmation that the connection is live and in order, since it answers only
after processing everything sent before the `PING`. -/
def checkHandshake (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "start: the greeting's CONNECT completes and the server answers a flush" do
    let client ← startClient checks port
    let result ← client.flush 2000
    let _ ← client.close
    match result with
    | .ok () => pure (.ok ())
    | .error error => pure (.error s!"the flush after the handshake failed: {error}")

/-- A subscription receives what another connection published to its subject, in
publish order.

The subscriber and the publisher are separate clients because the handshake
asks for `echo:false`: a server does not echo a connection's own publishes back
to it.  Three messages are published and both flushes complete before any is
taken, so the check covers the round trip, the delivery, and the order the
transport hands messages over in. -/
def checkPubSub (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "publish/subscribe: three messages round-trip in publish order" do
    let subscriber ← startClient checks port
    let publisher ← startClient checks port
    let subject := "transport.checks.pubsub"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      let payloads := ["first", "second", "third"]
      for text in payloads do
        match ← publisher.publish subject text.toUTF8 with
        | .ok () => pure ()
        | .error error => return .error s!"publishing {repr text} failed: {error}"
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's second flush failed: {error}"
      | .ok () => pure ()
      let mut received : List String := []
      for index in [0:3] do
        match ← nextWithin subscription 2000 with
        | none => return .error s!"message {index + 1} of 3 did not arrive"
        | some msg => received := received ++ [payloadText msg]
      pure (equalText "the delivered payloads, in order" (String.intercalate "," payloads)
        (String.intercalate "," received))

/-- A request's answer comes back through the core's request tracker: the
responder's reply reaches the waiting request, and the answer names the request's
inbox.

The responder is a second client that takes the request from its subscription
and publishes on the reply subject the request carried, which is what a NATS
responder does. -/
def checkRequestReply (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "request/reply: a responder's answer settles the core session's request" do
    let responder ← startClient checks port
    let requester ← startClient checks port
    let subject := "transport.checks.rpc"
    match ← responder.subscribe subject with
    | .error error => pure (.error s!"the responder could not subscribe: {error}")
    | .ok subscription => do
      match ← responder.flush 2000 with
      | .error error => return .error s!"the responder's flush failed: {error}"
      | .ok () => pure ()
      -- The request is driven in the background, so the responder can take it
      -- and answer while the requester waits.
      let call ← IO.asTask (requester.request subject "ping".toUTF8 5000)
      let seen ← nextWithin subscription 3000
      let mut answering : Option String := none
      match seen with
      | none => answering := some "the responder saw no request within 3000 ms"
      | some request =>
        match request.reply with
        | none => answering := some "the delivered request carried no reply subject"
        | some reply =>
          match Nats.Wire.viewText? reply with
          | none => answering := some "the request's reply subject was not text"
          | some replySubject =>
            match ← responder.publish replySubject "pong".toUTF8 with
            | .ok () => pure ()
            | .error error => answering := some s!"the responder could not answer: {error}"
      let settled ← IO.wait call
      let _ ← responder.close
      let _ ← requester.close
      match answering with
      | some failure => pure (.error failure)
      | none =>
        match settled with
        | .error failure => pure (.error s!"the request task failed: {failure}")
        | .ok (.error refusal) => pure (.error s!"the request was refused: {refusal}")
        | .ok (.ok (.error error)) => pure (.error s!"the request settled as {repr error}")
        | .ok (.ok (.ok msg)) => do
          let answered := payloadText msg
          let onInbox := Nats.Wire.viewPrefixString msg.subject "INBOX."
          let noReply := msg.reply.isNone
          let payloadOk := answered == "pong" && msg.payload.size == "pong".toUTF8.size
          if payloadOk && onInbox && noReply then
            pure (.ok ())
          else
            pure (.error
              s!"the answer was {repr answered} ({msg.payload.size} bytes) on {repr (subjectText msg)}, \
                 reply={repr msg.reply}; expected {repr "pong"} on an INBOX. subject with no reply")

/-- A request to a subject nobody subscribes to settles as the server's
`noResponders`, not as the caller's deadline.

The client's `CONNECT` advertises `no_responders`, so the server answers a
request whose subject has no interest with a status-503 header on the request's
inbox. The core's request layer reads that header as `RequestError.noResponders`.
The deadline is long enough that a settlement by timeout cannot pass. -/
def checkRequestNoResponders (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "request: a request to an unsubscribed subject settles as noResponders" do
    let client ← startClient checks port
    let call ← IO.asTask (client.request "transport.checks.no-responders" "x".toUTF8 5000)
    let result ← IO.wait call
    let _ ← client.close
    match result with
    | .error failure => pure (.error s!"the request task failed: {failure}")
    | .ok (.ok (.error .noResponders)) => pure (.ok ())
    | .ok other => pure (.error s!"expected a noResponders settlement, got: {describeRequest other}")

/-- A request to a live subscriber that never answers settles as the caller's
deadline, through the core's timeout input rather than a hang.

The subscriber is a second connection, so the request is not the requester's own
echo: it takes the request from its subscription and withholds a reply. The
check binds the observed delivery to the subscription, so the timeout can only be
reported for a request a live subscriber saw. -/
def checkRequestTimeout (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "request: a subscriber that does not answer leaves the request to its timeout" do
    let subscriber ← startClient checks port
    let requester ← startClient checks port
    let subject := "transport.checks.unanswered"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"the subscriber could not subscribe: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      let call ← IO.asTask (requester.request subject "x".toUTF8 400)
      let seen ← nextWithin subscription 2000
      let settled ← IO.wait call
      let _ ← subscriber.close
      let _ ← requester.close
      match seen with
      | none => pure (.error "the live subscriber received no request within 2000 ms")
      | some _ =>
        match settled with
        | .error failure => pure (.error s!"the request task failed: {failure}")
        | .ok result =>
          match result with
          | .ok (.error .timeout) => pure (.ok ())
          | other => pure (.error s!"expected a timeout settlement, got: {describeRequest other}")

/-- A clean close hands over the messages already delivered, then ends the
subscription, and refuses a command afterwards with the closed phase.

A message that was in the caller's mailbox when the client closed is not
discarded: the close closes the mailbox after the values already in it, so the
caller reads them and then `none`.  A second connection publishes, because the
subscriber's own publish would not be echoed back to it. -/
def checkClose (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "close: handed-over messages survive the close and later commands are refused" do
    let subscriber ← startClient checks port
    let publisher ← startClient checks port
    let subject := "transport.checks.close"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      match ← publisher.publish subject "held".toUTF8 with
      | .error error => return .error s!"publishing failed: {error}"
      | .ok () => pure ()
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      -- The subscriber's own flush completes after the message it was sent is
      -- in its socket, so the message is in the mailbox before the close.
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's second flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.close with
      | .error error => return .error s!"closing failed: {error}"
      | .ok () => pure ()
      match ← nextWithin subscription 1000 with
      | none => return .error "the message handed over before the close was lost"
      | some msg =>
        match ← nextWithin subscription 1000 with
        | some _ => return .error "the mailbox still holds a message after the close"
        | none => pure ()
        let refused ← subscriber.publish subject "late".toUTF8
        let afterClose := refusedByPhase refused
        match afterClose with
        | .ok () => pure (equalText "the held payload" "held" (payloadText msg))
        | .error detail => pure (.error detail)

/-- A drained client ends cleanly once its own flush is acknowledged, and the
messages already handed over survive on the subscription.

Draining is the close that the server confirms: the session issues a flush, and
the client ends when the `PONG` arrives, with no cause. -/
def checkDrain (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "drain: the client ends cleanly after the drain flush is acknowledged" do
    let subscriber ← startClient checks port
    let publisher ← startClient checks port
    let subject := "transport.checks.drain"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      match ← publisher.publish subject "drained".toUTF8 with
      | .error error => return .error s!"publishing failed: {error}"
      | .ok () => pure ()
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's second flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.drain 2000 with
      | .error error => return .error s!"draining failed: {error}"
      | .ok () => pure ()
      let cause ← subscriber.waitClosed
      match cause with
      | some cause => pure (.error s!"the drain ended with a cause: {cause}")
      | none =>
        match ← nextWithin subscription 1000 with
        | none => pure (.error "the message handed over before the drain was lost")
        | some msg =>
          match ← nextWithin subscription 1000 with
          | some _ => pure (.error "the subscription still holds a message after the drain")
          | none => pure (equalText "the drained payload" "drained" (payloadText msg))

/-- Withdrawing a subscription stops its deliveries.

The unsubscribe is flushed before the next publish, so the server has removed
the interest when the message is routed; the withdrawn subscription is handed
nothing, and the message is not a protocol violation because no delivery for
it reaches the client. -/
def checkUnsubscribe (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "unsubscribe: a withdrawn subscription receives nothing more" do
    let subscriber ← startClient checks port
    let publisher ← startClient checks port
    let subject := "transport.checks.unsubscribe"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.unsubscribe subscription with
      | .error error => return .error s!"unsubscribing failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the unsubscribe flush failed: {error}"
      | .ok () => pure ()
      match ← publisher.publish subject "after".toUTF8 with
      | .error error => return .error s!"publishing failed: {error}"
      | .ok () => pure ()
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← nextWithin subscription 300 with
      | some msg => pure (.error s!"the withdrawn subscription received {repr (payloadText msg)}")
      | none => pure (.ok ())

/-- The service runtime answers a request through the broker with the model's
own response, refuses what the model refuses, and reports a response the
transport refused.

The service has three subjects: `echo` answers with exactly the request's
bytes, `rejects` carries a contract that accepts nothing, and `huge` answers
with a payload over the server's limit so the transport refuses the response.
The first `echo` request follows `start` immediately, which exercises the
readiness flush.  A publication without a reply and a request on `rejects` are
the model's own refusals, and both settle the caller as its timeout; the huge
request also times out, and the responder reports that refused publish on its
fault channel; the same responder answers `echo` again afterwards. -/
def checkService (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "service: the echo model answers immediately, refuses what the model refuses, and reports a refused response" do
    let echoSubject := "transport.checks.echo"
    let rejectSubject := "transport.checks.reject"
    let hugeSubject := "transport.checks.huge"
    let echoHandler : Nats.Service.Handler := { Nats.Service.echoHandler with subject := echoSubject }
    let rejectHandler : Nats.Service.Handler :=
      { subject := rejectSubject
        contract := { accepts := fun _ => false, relates := fun _ _ _ => False }
        respond := fun _ _ accepted => by cases accepted }
    let hugeHandler : Nats.Service.Handler :=
      { subject := hugeSubject
        contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
        respond := fun _ _ _ =>
          pure ⟨{ headers := none, bytes := ByteArray.mk (Array.replicate 1048577 0) },
            trivial⟩ }
    let service : Nats.Service.Service :=
      { handlerFor := fun key =>
          if key = echoSubject then some echoHandler
          else if key = rejectSubject then some rejectHandler
          else if key = hugeSubject then some hugeHandler
          else none
        handlerFor_is_keyed := by
          intro key handler h
          by_cases he : key = echoSubject
          · simp [he] at h
            cases h
            rw [he]
          · by_cases hr : key = rejectSubject
            · simp [he, hr] at h
              cases h
              rw [hr]
            · by_cases hg : key = hugeSubject
              · simp [he, hr, hg] at h
                cases h
                rw [hg]
              · simp [he, hr, hg] at h }
    -- The requester connects before `start`, so its handshake cannot hide a
    -- subscription the broker has not processed yet: the first traffic after
    -- `start` returns is the request below.
    let client ← startClient checks port
    let responder ← startClient checks port
    match ← Nats.Transport.TCP.Service.start responder service
        [echoSubject, rejectSubject, hugeSubject] with
    | .error error => pure (.error s!"the responder could not serve: {error}")
    | .ok serving => do
      let request := "hello, service".toUTF8
      -- The first request follows start immediately: the readiness flush must have
      -- put the subscriptions in effect, and the answer must be the request's bytes.
      match ← client.request echoSubject request 5000 with
      | .ok (.ok answer) =>
        if answer.payload.toByteArray = request then
          pure ()
        else
          return .error s!"the echoed payload: expected {request.size} bytes, got {answer.payload.size}"
      | other => return .error s!"the first request was not answered: {describeRequest other}"
      -- A publication without a reply is the model's `noReply` refusal: no response.
      match ← client.publish echoSubject "no answer requested".toUTF8 with
      | .ok () => pure ()
      | .error error => return .error s!"the plain publication failed: {error}"
      match ← client.flush 2000 with
      | .ok () => pure ()
      | .error error => return .error s!"the flush after the plain publication failed: {error}"
      -- A payload the contract rejects is the model's `rejected` refusal: the caller times out.
      match ← client.request rejectSubject "nope".toUTF8 1000 with
      | .ok (.error .timeout) => pure ()
      | other =>
        return .error s!"the rejected request should have settled as its timeout: {describeRequest other}"
      -- A response over the server's limit is refused by the transport: the caller
      -- times out and the responder reports the refusal.
      match ← client.request hugeSubject "x".toUTF8 1000 with
      | .ok (.error .timeout) => pure ()
      | other =>
        return .error s!"the refused response should have settled the request as its timeout: {describeRequest other}"
      match ← serving.nextFault with
      | some fault =>
        if (fault.splitOn "accepts at most").length > 1 then
          pure ()
        else
          return .error s!"the fault does not name the payload-limit refusal: {fault}"
      | none => return .error "the responder ended without reporting the refused response"
      -- The service still answers, again with exactly the request's bytes.
      match ← client.request echoSubject request 5000 with
      | .ok (.ok answer) =>
        if answer.payload.toByteArray = request then
          pure (.ok ())
        else
          pure (.error s!"the echoed payload after the refusals: expected {request.size} bytes, got {answer.payload.size}")
      | other => pure (.error s!"the request after the refusals was not answered: {describeRequest other}")

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
private partial def awaitPromise (promise : IO.Promise Unit) (milliseconds : Nat) : IO Bool := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec poll : IO Bool := do
    if ← promise.isResolved then
      return true
    else if (← IO.monoMsNow) ≥ deadline then
      return false
    else do
      sleepMillis 5
      poll
  poll

/-- A slow handler does not hold up an unrelated request.

The service has a slow subject whose handler records that it was entered and
then waits on the check's own release, and a fast subject that answers
immediately.  The slow request is submitted in the background, the check waits
until its handler is running, and the fast request is then sent while the slow
handler is still blocked: a runtime that runs handler work under the model lock
cannot admit the fast request until the slow answer is released, so the fast
request's own answer is the observable that separates the two.  The release is
resolved before any verdict is returned, so a failing run still releases the
slow request instead of leaving it parked. -/
def checkServiceConcurrency (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "service: a slow handler does not block an unrelated request" do
    let slowSubject := "transport.checks.service.slow"
    let fastSubject := "transport.checks.service.fast"
    let slowPayload := "the slow request".toUTF8
    let fastPayload := "the fast request".toUTF8
    let started ← IO.Promise.new (α := Unit)
    let release ← IO.Promise.new (α := Unit)
    let slowHandler : Nats.Service.Handler :=
      { Nats.Service.echoHandler with
        subject := slowSubject
        respond := fun payload _ _ => do
          started.resolve ()
          let _ ← awaitPromise release 5000
          pure ⟨{ headers := none, bytes := payload }, rfl⟩ }
    let fastHandler : Nats.Service.Handler :=
      { Nats.Service.echoHandler with subject := fastSubject }
    let service : Nats.Service.Service :=
      { handlerFor := fun key =>
          if key = slowSubject then some slowHandler
          else if key = fastSubject then some fastHandler
          else none
        handlerFor_is_keyed := by
          intro key handler found
          by_cases hs : key = slowSubject
          · simp [hs] at found
            cases found
            rw [hs]
          · by_cases hf : key = fastSubject
            · simp [hf] at found
              cases found
              rw [hf]
            · simp [hs, hf] at found }
    let responder ← startClient checks port
    match ← Nats.Transport.TCP.Service.start responder service
        [slowSubject, fastSubject] with
    | .error error => pure (.error s!"the responder could not serve: {error}")
    | .ok _serving => do
      -- One caller for both requests: the client numbers each request's inbox
      -- under its engine, so two clients started with the same inbox token
      -- would use the same reply subject and each answer would settle both
      -- requests.  A single client also shows that the responder's lock is what
      -- the check observes, not the caller's.
      let caller ← startClient checks port
      let slowCall ← IO.asTask (caller.request slowSubject slowPayload 8000)
      if !(← awaitPromise started 3000) then
        let _ ← release.resolve ()
        return .error "the slow handler was not entered within 3000 ms"
      -- The slow handler is running and has not answered.  The fast request
      -- must be admitted and answered while the slow latch is still closed.
      let fastCall ← IO.asTask (caller.request fastSubject fastPayload 2000)
      let fastResult ← IO.wait fastCall
      let _ ← release.resolve ()
      let slow ← IO.wait slowCall
      let fastVerdict : Except String Unit :=
        match fastResult with
        | .error failure =>
          .error s!"the fast request task failed: {failure}"
        | .ok (.error refusal) =>
          .error s!"the fast request was refused: {refusal}"
        | .ok (.ok (.error .timeout)) =>
          .error
            "the fast request settled as its timeout while the slow handler was blocked; handler work still holds the model lock"
        | .ok (.ok (.error error)) =>
          .error s!"the fast request settled as {repr error} while the slow handler was blocked, not answered"
        | .ok (.ok (.ok message)) =>
          if message.payload.toByteArray == fastPayload then .ok ()
          else
            .error
              s!"the fast request was answered with {message.payload.size} bytes, not its own payload"
      let slowVerdict : Except String Unit :=
        match slow with
        | .error failure => .error s!"the slow request task failed: {failure}"
        | .ok (.error refusal) => .error s!"the slow request was refused: {refusal}"
        | .ok (.ok (.error error)) =>
          .error s!"the slow request settled as {repr error} after its release, not an answer"
        | .ok (.ok (.ok message)) =>
          if message.payload.toByteArray == slowPayload then .ok ()
          else
            .error
              s!"the slow request was answered with {message.payload.size} bytes, not its own payload"
      match fastVerdict with
      | .ok () => return slowVerdict
      | .error detail => return .error detail

/-- The check's echo service at one subject. -/
def echoServiceAt (subject : String) : Nats.Service.Service :=
  { handlerFor := fun key =>
      if key = subject then some { Nats.Service.echoHandler with subject } else none
    handlerFor_is_keyed := by
      intro key handler h
      by_cases hs : key = subject
      · simp [hs] at h
        cases h
        rw [hs]
      · simp [hs] at h }

/-- A repeated subject key must create one responder, not two.

The observer subscribes to the inbox wildcard, so it sees every answer that
crosses the wire; a duplicate subscription would have the broker deliver the
request to both and the runtime publish two answers, which the observer counts.
The single answered request is checked for its exact bytes as well. -/
def checkServiceDuplicates (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "service: a repeated subject key creates one responder, so one request is answered once" do
    let subject := "transport.checks.duplicate"
    let responder ← startClient checks port
    match ← Nats.Transport.TCP.Service.start responder (echoServiceAt subject) [subject, subject] with
    | .error error => pure (.error s!"the responder could not serve: {error}")
    | .ok _serving => do
      let observer ← startClient checks port
      match ← observer.subscribe s!"{Nats.defaultInboxPrefix}.>" with
      | .error error => pure (.error s!"the observer could not subscribe: {error}")
      | .ok inboxes => do
        match ← observer.flush 2000 with
        | .ok () => pure ()
        | .error error => return .error s!"the observer's flush failed: {error}"
        let caller ← startClient checks port
        let request := "once".toUTF8
        match ← caller.request subject request 5000 with
        | .ok (.ok answer) =>
          if answer.payload.toByteArray = request then
            pure ()
          else
            return .error s!"the answered payload: expected {request.size} bytes, got {answer.payload.size}"
        | other => return .error s!"the request was not answered: {describeRequest other}"
        sleepMillis 200
        let mut answers := 0
        let mut next ← nextWithin inboxes 300
        while next.isSome do
          answers := answers + 1
          next ← nextWithin inboxes 300
        if answers == 1 then
          pure (.ok ())
        else
          pure (.error s!"the request was answered {answers} times on the wire; a repeated key must not create a second responder")

/-- Read and record the fake broker's client bytes until the client closes. -/
partial def fakeReadLoop (client : Std.Async.TCP.Socket.Client) (received : IO.Ref String) :
    Async Unit := do
  match ← client.recv? 65536 with
  | some bytes =>
    received.modify (· ++ (String.fromUTF8? bytes).getD "")
    fakeReadLoop client received
  | none => pure ()

/-- A broker that greets and records the client's bytes but never answers a
`PING`, so a flush that depends on it cannot be acknowledged.

The greeting is a complete `INFO` with the default payload limit; the fake then
reads and keeps what the client wrote, and lets the socket close when the client
does. -/
def fakeBroker : IO (UInt16 × IO.Ref String) := do
  let server ← Std.Async.TCP.Socket.Server.mk
  let addr : Std.Net.SocketAddress :=
    .v4 { addr := (Std.Net.IPv4Addr.ofString "127.0.0.1").get!, port := 0 }
  server.bind addr
  server.listen 8
  let bound ← server.getSockName
  let port : UInt16 :=
    match bound with
    | .v4 address => address.port
    | .v6 address => address.port
  let received ← IO.mkRef ""
  let _ ← IO.asTask do
    Async.block do
      let client ← server.accept
      client.send "INFO {\"max_payload\":1048576}\r\n".toUTF8
      fakeReadLoop client received
  return (port, received)

/-- Whether the recorded commands show the `SUB` for a subject followed by an
`UNSUB` of that same subscription, in that order.

Commands are CRLF-separated lines, matched whole: `SUB <subject> <sid>` and
`UNSUB <sid>`, so an `UNSUB` never counts as a `SUB`. The order matters: an
`UNSUB` before the `SUB` withdraws nothing. -/
def withdrew (commands : String) (subject : String) : Bool :=
  let lines := commands.splitOn "\r\n"
  match lines.zipIdx.findSome? (fun (line, index) =>
      match line.splitOn " " with
      | ["SUB", actual, sid] => if actual = subject then some (sid, index) else none
      | _ => none) with
  | none => false
  | some (subSid, subIndex) =>
    lines.zipIdx.any (fun (line, index) =>
      match line.splitOn " " with
      | ["UNSUB", sid] => sid == subSid && index > subIndex
      | _ => false)

/-- A setup that fails on a later subscription withdraws the subscription it made:
the fake broker records the `SUB` for the valid subject and an `UNSUB` naming the
same subscription id. -/
def checkServiceRollback (checks : Checks) : IO Unit :=
  checks.check "service: a setup that fails on a later subscription withdraws it, by subscription id" do
    let (port, received) ← fakeBroker
    let responder ← startClient checks port
    let subject := "transport.checks.rollback"
    match ← Nats.Transport.TCP.Service.start responder (echoServiceAt subject) [subject, "bad..subject"] with
    | .error _ =>
      sleepMillis 300
      let text ← received.get
      let _ ← responder.close
      if withdrew text subject then
        pure (.ok ())
      else
        pure (.error s!"the failed setup should have subscribed {subject} and then withdrawn that subscription; recorded: {text}")
    | .ok _ => pure (.error "a setup with an invalid subject should have failed")

/-- A start handed a wildcard has no exact key to subscribe, and says so: the
setup fails naming the subject, and the fake broker records no `SUB` for it.

The rollback check above is the positive control for that observation: the same
reader sees the `SUB` of a valid exact key in this suite's run, so an empty
record here is the absence of a subscription rather than a reader that never
matched. -/
def checkServiceRejectsWildcardSubject (checks : Checks) : IO Unit :=
  checks.check "service: a wildcard subject is refused at start, before it is subscribed" do
    let (port, received) ← fakeBroker
    let responder ← startClient checks port
    let subject := "orders.>"
    match ← Nats.Transport.TCP.Service.start responder (echoServiceAt "orders") [subject] with
    | .error error =>
      sleepMillis 300
      let text ← received.get
      let _ ← responder.close
      let message := Nats.Transport.TCP.ClientError.message error
      if (message.splitOn subject).length < 2 then
        pure (.error s!"the refusal does not name the subject {repr subject}: {message}")
      else if (message.splitOn "exact keys").length < 2 then
        pure (.error s!"the refusal does not say only exact keys are accepted: {message}")
      else if (text.splitOn s!"SUB {subject}").length > 1 then
        pure (.error s!"the wildcard was subscribed; recorded: {text}")
      else
        pure (.ok ())
    | .ok _ => pure (.error s!"the wildcard {repr subject} was accepted at start")

/-- A setup whose flush is never acknowledged fails, and the subscription it
made is withdrawn by id: the fake broker records the `SUB` and the matching
`UNSUB`. -/
def checkServiceFlushRollback (checks : Checks) : IO Unit :=
  checks.check "service: a withheld flush acknowledgement withdraws the subscriptions and fails the setup" do
    let (port, received) ← fakeBroker
    let responder ← startClient checks port
    let subject := "transport.checks.flush"
    match ← Nats.Transport.TCP.Service.start responder (echoServiceAt subject) [subject] with
    | .error _ =>
      sleepMillis 300
      let text ← received.get
      let _ ← responder.close
      if withdrew text subject then
        pure (.ok ())
      else
        pure (.error s!"the failed setup should have subscribed {subject} and then withdrawn that subscription; recorded: {text}")
    | .ok _ => pure (.error "a withheld flush acknowledgement should have failed the setup")

/-- Omitting the TLS configuration keeps the plaintext carrier, and the
caller's configured host and port are the ones used.

A local peer on a non-default port records the core's `CONNECT`, parsed with
`Nats.Info.parse`, and the check reads `tls_required` from that field: `false`
means no TLS handshake was attempted and the greeting was answered on the
plaintext socket.  The default configuration is asserted too — `tls` is `none`
and the port is still the protocol's 4222 — so selecting TLS is the only way to
leave the plaintext carrier and no default port moved. -/
def checkPlaintextDefault (checks : Checks) : IO Unit :=
  checks.check "start: the default configuration is plaintext on the caller's port and declares tls_required:false" do
    let default : Config := {}
    if default.tls.isSome then
      return .error "the default configuration selected TLS"
    if default.port != 4222 then
      return .error s!"the default port is {default.port}, not 4222"
    let peer ← PlaintextPeer.start
    try
      if peer.port == 4222 then
        return .error "the peer bound the default port 4222, so the configured port would not be distinguished"
      let _client ← startClient checks peer.port
      match ← peer.connectWithin 3000 with
      | none => return .error "the peer read no CONNECT within 3000 ms"
      | some (.error message) => return .error message
      | some (.ok info) =>
        if info.tlsRequired then
          return .error "the CONNECT declared tls_required:true with TLS not configured"
        else
          return .ok ()
    finally
      peer.stop

/-- Run every check against one broker. -/
def runChecks (checks : Checks) (port : UInt16) : IO Unit := do
  checkHandshake checks port
  checkPubSub checks port
  checkRequestReply checks port
  checkRequestNoResponders checks port
  checkRequestTimeout checks port
  checkClose checks port
  checkDrain checks port
  checkUnsubscribe checks port
  checkService checks port
  checkServiceConcurrency checks port
  checkServiceDuplicates checks port
  checkServiceRollback checks
  checkServiceRejectsWildcardSubject checks
  checkServiceFlushRollback checks
  checkPlaintextDefault checks

end Nats.Transport.TCP.Test
