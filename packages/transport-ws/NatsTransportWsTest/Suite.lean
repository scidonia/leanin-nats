/-
  The WebSocket transport's checks, against a real broker and a deterministic
  local peer.

  Each check names the property it establishes at the boundary a caller sees:
  the client's public commands on one side, the NATS server's WebSocket listener
  or a loopback peer on the other.  The listener is a child `nats-server` on a
  port the server chose, so the broker checks neither depend on a port being
  free nor on anything else listening on the machine.  The recoverable-error
  text is observed against the local peer, because the text a broker reports
  depends on server configuration this suite does not install.
-/
import NatsTransport.WS.Service
import NatsTransportWsTest.Broker
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractServicePeer

namespace Nats.Transport.WS.Test

open Std
open Std.Async
open Nats.Transport.WS.Test.Contract (ServicePeer ServiceConfig)

/-- The upgrade and the greeting's `CONNECT` complete.

`start` returns only after the RFC 6455 upgrade is done and the core has written
its `CONNECT` in answer to the server's `INFO`, so a successful start is the
handshake's observable outcome.  The client is closed afterwards so the broker
does not hold a session open for the rest of the run. -/
def checkHandshake (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check "start: the WebSocket upgrade and the greeting's CONNECT complete" do
    let client ← startClient checks broker
    match ← client.close with
    | .ok () => pure (.ok ())
    | .error error => pure (.error s!"closing the handshaken client failed: {error}")

/-- The server answers a flush with its `PONG`.

The flush is the server's own confirmation that the connection is live and in
order, since it answers only after processing everything sent before the `PING`.
Because the `CONNECT` was the first thing sent, this also establishes that the
handshake's bytes reached the server in a form it parsed. -/
def checkFlush (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check "flush: the server answers the handshake's flush with PONG" do
    let client ← startClient checks broker
    let result ← client.flush 2000
    let _ ← client.close
    match result with
    | .ok () => pure (.ok ())
    | .error error => pure (.error s!"the flush after the handshake failed: {error}")

/-- A non-UTF-8 payload: the transport carries bytes, and a payload that is not
valid UTF-8 must round-trip unchanged rather than be text-encoded. -/
private def binaryPayload : ByteArray :=
  ByteArray.mk #[0x00, 0xFF, 0xFE, 0x80, 0x0A]

/-- Payloads in words, for a failure's explanation. -/
private def showPayloads (payloads : List ByteArray) : String :=
  let render (bytes : ByteArray) : String :=
    (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD s!"<{bytes.size} non-text bytes>"
  "[" ++ String.intercalate ", " (payloads.map render) ++ "]"

/-- A subscription receives the exact payloads another connection published, in
publication order.

The subscription is flushed before anything is published, so its `SUB` is on the
server before the first `PUB`.  The payloads include one that is not UTF-8, so a
transport that text-encodes a message cannot pass.  Both endpoints flush before
the messages are taken, so the comparison covers the round trip and the order
the transport hands messages over in. -/
def checkPubSub (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check
    "publish/subscribe: subscribe+flush, then exact payloads (one non-UTF-8) in publish order" do
    let subscriber ← startClient checks broker
    let publisher ← startClient checks broker
    let subject := "transport.checks.pubsub"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      let payloads : List ByteArray := ["first".toUTF8, binaryPayload, "third".toUTF8]
      for payload in payloads do
        match ← publisher.publish subject payload with
        | .ok () => pure ()
        | .error error => return .error s!"publishing a payload failed: {error}"
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's second flush failed: {error}"
      | .ok () => pure ()
      let mut received : List ByteArray := []
      let mut shown : List String := []
      for index in [0:3] do
        match ← nextWithin subscription 2000 with
        | none => return .error s!"message {index + 1} of 3 did not arrive within 2000 ms"
        | some msg => do
          received := received ++ [msg.payload.toByteArray]
          shown := shown ++ [payloadText msg]
      if received == payloads then
        pure (.ok ())
      else
        pure (.error
          s!"the delivered payloads, in order: expected {showPayloads payloads}, got {repr shown}")

/-- `Subscription.next` hands the messages over in publication order.

The accessor is the caller's own path to a message; it is driven here rather
than the mailbox directly, so the check covers the public read a caller uses. -/
def checkSubscriptionOrder (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check "subscription.next: messages are handed over in publish order" do
    let subscriber ← startClient checks broker
    let publisher ← startClient checks broker
    let subject := "transport.checks.order"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      let payloads : List ByteArray := ["alpha".toUTF8, "beta".toUTF8]
      for payload in payloads do
        match ← publisher.publish subject payload with
        | .ok () => pure ()
        | .error error => return .error s!"publishing a payload failed: {error}"
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's second flush failed: {error}"
      | .ok () => pure ()
      let mut received : List ByteArray := []
      for index in [0:2] do
        match ← nextSubscriptionWithin subscription 2000 with
        | none =>
          return .error s!"Subscription.next produced no message {index + 1} within 2000 ms"
        | some none =>
          return .error s!"Subscription.next reported the client ended before message {index + 1}"
        | some (some msg) => received := received ++ [msg.payload.toByteArray]
      if received == payloads then
        pure (.ok ())
      else
        pure (.error
          s!"the subscription handed over {showPayloads received}, expected {showPayloads payloads}")

/-- Unsubscribing stops delivery: a positive first delivery proves the
subscription was live, and after `unsubscribe` is flushed a second publication
on the same subject is not delivered within a bounded deadline.

The absence is checked with a positive control before it and a liveness control
after it: the first payload must arrive, and a flush afterwards must still
succeed, so an absence caused by a dead client cannot pass as a successful
unsubscribe. -/
def checkUnsubscribe (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check
    "unsubscribe: a first payload arrives, then unsubscribe+flush suppresses the second within a bounded deadline" do
    let subscriber ← startClient checks broker
    let publisher ← startClient checks broker
    let subject := "transport.checks.unsub"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      match ← publisher.publish subject "first".toUTF8 with
      | .ok () => pure ()
      | .error error => return .error s!"publishing the control payload failed: {error}"
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's second flush failed: {error}"
      | .ok () => pure ()
      -- Positive control: the subscription is live before the unsubscribe.
      match ← nextWithin subscription 2000 with
      | none => return .error "the control payload was not delivered to the live subscription"
      | some msg =>
        if msg.payload.toByteArray != "first".toUTF8 then
          return .error s!"the control delivery carried {repr (payloadText msg)}, expected \"first\""
      match ← subscriber.unsubscribe subscription with
      | .error error => return .error s!"unsubscribe failed: {error}"
      | .ok () => pure ()
      -- The `UNSUB` is processed by the server before the second `PUB` is.
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the flush after unsubscribe failed: {error}"
      | .ok () => pure ()
      match ← publisher.publish subject "second".toUTF8 with
      | .ok () => pure ()
      | .error error => return .error s!"publishing the second payload failed: {error}"
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's second flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's third flush failed: {error}"
      | .ok () => pure ()
      match ← nextWithin subscription 400 with
      | some msg =>
        let detail := s!"the unsubscribed subscription received {repr (payloadText msg)} after the second publish"
        return .error detail
      | none =>
        -- Liveness control: the absence is not the client having ended.
        match ← subscriber.flush 2000 with
        | .error error =>
          pure (.error s!"the subscriber was not live after the unsubscribe window: {error}")
        | .ok () => pure (.ok ())

/-- A request's answer arrives on the exact reply inbox the request carried.

The responder is a second client that takes the request from its subscription
and publishes on the request's own `reply` subject.  The check binds the observed
request's `reply` field to the settled answer's exact `subject` field, so a reply
delivered on any other inbox cannot pass. -/
def checkRequestReply (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check "request/reply: the response's subject is the observed request's exact reply" do
    let responder ← startClient checks broker
    let requester ← startClient checks broker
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
      let mut replySubject : Option String := none
      match seen with
      | none => answering := some "the responder saw no request within 3000 ms"
      | some request =>
        match request.reply with
        | none => answering := some "the delivered request carried no reply subject"
        | some reply =>
          match Nats.Wire.viewText? reply with
          | none => answering := some "the request's reply subject was not text"
          | some replyText => do
            replySubject := some replyText
            match ← responder.publish replyText "pong".toUTF8 with
            | .ok () => pure ()
            | .error error => answering := some s!"the responder could not answer: {error}"
      let settled ← IO.wait call
      match answering with
      | some failure => pure (.error failure)
      | none =>
        match settled with
        | .error failure => pure (.error s!"the request task failed: {failure}")
        | .ok (.error refusal) => pure (.error s!"the request was refused: {refusal}")
        | .ok (.ok (.error error)) => pure (.error s!"the request settled as {repr error}")
        | .ok (.ok (.ok msg)) =>
          match replySubject with
          | none => pure (.error "the request was answered without an observed reply subject")
          | some replyText =>
            if (Nats.Wire.viewText? msg.subject) == some replyText then
              if payloadText msg == "pong" then
                pure (.ok ())
              else
                pure (.error s!"the answer carried {repr (payloadText msg)}, expected \"pong\"")
            else
              pure (.error
                s!"the answer arrived on {repr (subjectText msg)}, not the request's reply subject {repr replyText}")

/-- A request to a subject nobody subscribes to settles as the broker's
`noResponders`, not as the caller's deadline.

The client's `CONNECT` advertises `no_responders`, so the broker answers a
request whose subject has no interest with a status-503 header on the request's
inbox. The deadline is long enough that a timeout settlement cannot pass. -/
def checkRequestNoResponders (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check "request: an unsubscribed request settles as noResponders" do
    let client ← startClient checks broker
    let result ← client.request "transport.checks.no-responders" "unanswered".toUTF8 5000
    let _ ← client.close
    match result with
    | .ok (.error .noResponders) => pure (.ok ())
    | other => pure (.error s!"expected a noResponders settlement, got: {describeRequest other}")

/-- A request to a live subscriber that never answers settles as the caller's
timeout within a finite bound.

The subscriber is a second connection, so the request is not the requester's own
echo: it takes the request from its subscription and withholds a reply. The
check binds the observed delivery to the subscription, and fails if the request
settles some other way or takes longer than a bounded multiple of the deadline,
so a request that hangs cannot pass. -/
def checkRequestTimeout (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check "request timeout: a subscriber that does not answer leaves the request to its deadline" do
    let subscriber ← startClient checks broker
    let client ← startClient checks broker
    let subject := "transport.checks.unanswered"
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"the subscriber could not subscribe: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      let started ← IO.monoMsNow
      let call ← IO.asTask (client.request subject "unanswered".toUTF8 300)
      let seen ← nextWithin subscription 2000
      let settled ← IO.wait call
      let elapsed := (← IO.monoMsNow) - started
      let _ ← subscriber.close
      let _ ← client.close
      match seen with
      | none => pure (.error "the live subscriber received no request within 2000 ms")
      | some _ =>
        match settled with
        | .error failure => pure (.error s!"the request task failed: {failure}")
        | .ok (.error refusal) => pure (.error s!"the request was refused: {refusal}")
        | .ok (.ok (.ok msg)) => pure (.error
          s!"the request was answered on {repr (subjectText msg)}")
        | .ok (.ok (.error .timeout)) =>
          if elapsed < 250 then
            pure (.error
              s!"the request settled as timeout after {elapsed} ms, before its 300 ms deadline")
          else if elapsed > 3000 then
            pure (.error
              s!"the request settled after {elapsed} ms, past the 3000 ms bound")
          else
            pure (.ok ())
        | .ok (.ok (.error error)) => pure (.error s!"the request settled as {repr error}, not timeout")

/-- A recoverable server report's exact text reaches the caller through
`nextEvent`.

The peer sends one binary `-ERR 'Invalid Subject'` after reading the client's
`CONNECT`.  The check binds the text the peer was configured with to the text
the event carries, so a transport that drops the report, ends the client, or
rewrites the text cannot pass. -/
def checkEventText (checks : Checks) (_broker : Broker) : IO Unit :=
  checks.check "events: a recoverable -ERR's exact text is returned by nextEvent" do
    let peer ← EventPeer.start "Invalid Subject"
    try
      match ← start { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
      | .error error => pure (.error s!"the client did not start against the event peer: {error}")
      | .ok client => do
        checks.register client
        let observed ← nextEventWithin client 2000
        let _ ← client.close
        match observed with
        | none => pure (.error "nextEvent did not return within 2000 ms")
        | some none => pure (.error
          "the client ended before nextEvent produced the peer's report")
        | some (some event) =>
          if event == .report peer.text then
            pure (.ok ())
          else
            pure (.error
              s!"nextEvent returned {repr event}, expected the peer's report {repr peer.text}")
    finally
      EventPeer.shutdown peer

/-- Draining waits for both a pending request and the broker's acknowledgement.

A live subscriber takes the outstanding request and withholds the reply, so the
request stays pending until its deadline; the establishing flush confirms its
`SUB`/`PUB` reached the broker.  The drain is then started with a longer finite
deadline: while the request is still pending it must not have ended, the request
settles as `.timeout`, and only then does the drain complete cleanly;
`waitClosed` reports that clean end.  Every wait is finite. -/
def checkDrain (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check
    "drain: completes cleanly only after the outstanding request times out, and waitClosed reports the end" do
    let subscriber ← startClient checks broker
    let client ← startClient checks broker
    let subject := "transport.checks.drain"
    match ← subscriber.subscribe subject with
    | .error error => return .error s!"the subscriber could not subscribe: {error}"
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      let call ← IO.asTask (client.request subject "unanswered".toUTF8 700)
      -- The live subscriber takes the request and withholds the reply, so the
      -- request cannot settle as noResponders.
      match ← nextWithin subscription 2000 with
      | none => return .error "the live subscriber received no request within 2000 ms"
      | some _ => pure ()
      match ← client.flush 2000 with
      | .error error => return .error s!"the establishing flush failed: {error}"
      | .ok () => pure ()
      let draining ← IO.asTask (client.drain 3000)
      -- The request is still pending, so the drain must still be waiting.
      sleepMillis 150
      if ← IO.hasFinished draining then
        match ← IO.wait draining with
        | .ok (.ok ()) =>
          return .error "the drain ended before the outstanding request settled"
        | .ok (.error error) =>
          return .error s!"the drain failed before the request settled: {error}"
        | .error failure =>
          return .error s!"the drain could not run: {failure}"
      let settled ← awaitWithin call 3000
      match settled with
      | none => return .error "the request did not settle within 3000 ms"
      | some (.error failure) => return .error s!"the request task failed: {failure}"
      | some (.ok (.error refusal)) => return .error s!"the request was refused: {refusal}"
      | some (.ok (.ok (.ok msg))) =>
        return .error s!"the unanswered request was answered on {repr (subjectText msg)}"
      | some (.ok (.ok (.error .timeout))) => pure ()
      | some (.ok (.ok (.error error))) =>
        return .error s!"the request settled as {repr error}, not timeout"
      let drained ← awaitWithin draining 3000
      match drained with
      | none => return .error "the drain did not return within 3000 ms"
      | some (.error failure) => return .error s!"the drain task failed: {failure}"
      | some (.ok (.ok ())) => pure ()
      | some (.ok (.error error)) => return .error s!"the drain failed: {error}"
      let closing ← IO.asTask client.waitClosed
      match ← awaitWithin closing 2000 with
      | none => return .error "waitClosed did not report the end within 2000 ms"
      | some (.error failure) => return .error s!"waitClosed failed: {failure}"
      | some (.ok none) => pure (.ok ())
      | some (.ok (some text)) => return .error s!"waitClosed reported a cause: {text}"

/-- A drain stays unresolved while its acknowledgement is held.

The peer answers the establishing flush's `PING` immediately and holds the
drain's own `PONG`.  The outstanding request settles on its own finite deadline
while that `PONG` is held, so with the request gate cleared the drain still being
unresolved isolates the acknowledgement gate; releasing the `PONG` then lets the
drain complete cleanly.  Every wait is finite. -/
def checkDrainAwaitsPong (checks : Checks) (_broker : Broker) : IO Unit :=
  checks.check
    "drain: stays unresolved while the peer holds its PONG, then ends cleanly" do
    let peer ← DrainPeer.start
    try
      match ← start { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
      | .error error =>
        pure (.error s!"the client did not start against the drain peer: {error}")
      | .ok client => do
        checks.register client
        let call ← IO.asTask
          (client.request "transport.checks.drain-peer" "unanswered".toUTF8 500)
        match ← client.flush 2000 with
        | .error error => return .error s!"the establishing flush failed: {error}"
        | .ok () => pure ()
        let draining ← IO.asTask (client.drain 4000)
        if !(← awaitPromise peer.secondPingSeen 2000) then
          return .error "the peer never read the drain's flush PING within 2000 ms"
        let settled ← awaitWithin call 3000
        match settled with
        | none => return .error "the request did not settle within 3000 ms"
        | some (.error failure) => return .error s!"the request task failed: {failure}"
        | some (.ok (.error refusal)) => return .error s!"the request was refused: {refusal}"
        | some (.ok (.ok (.ok msg))) =>
          return .error s!"the unanswered request was answered on {repr (subjectText msg)}"
        | some (.ok (.ok (.error .timeout))) => pure ()
        | some (.ok (.ok (.error error))) =>
          return .error s!"the request settled as {repr error}, not timeout"
        -- The request gate has cleared; the held PONG is the remaining gate.
        if ← IO.hasFinished draining then
          return .error "the drain ended while the peer still held its PONG"
        IO.Promise.resolve () peer.releasePong
        if !(← awaitPromise peer.pongSent 2000) then
          return .error "the peer did not confirm its PONG write within 2000 ms"
        match ← awaitWithin draining 2000 with
        | none => return .error "the drain did not return within 2000 ms after the PONG"
        | some (.error failure) => return .error s!"the drain task failed: {failure}"
        | some (.ok (.error error)) => return .error s!"the drain failed: {error}"
        | some (.ok (.ok ())) => pure ()
        let closing ← IO.asTask client.waitClosed
        match ← awaitWithin closing 2000 with
        | none => return .error "waitClosed did not report the end within 2000 ms"
        | some (.error failure) => return .error s!"waitClosed failed: {failure}"
        | some (.ok none) => pure (.ok ())
        | some (.ok (some text)) => return .error s!"waitClosed reported a cause: {text}"
    finally
      DrainPeer.shutdown peer

/-- A clean close hands over the queued prefix.

The message is published, flushed, and confirmed at the subscriber before the
close, so it is in the mailbox when the close ends the client.  `Subscription.next`
still returns that exact message afterwards, then `none`. -/
def checkCloseKeepsQueued (checks : Checks) (broker : Broker) : IO Unit :=
  checks.check
    "close: a message already handed to a subscription is still returned by Subscription.next, then none" do
    let subscriber ← startClient checks broker
    let publisher ← startClient checks broker
    let subject := "transport.checks.close-queued"
    let payload := "queued".toUTF8
    match ← subscriber.subscribe subject with
    | .error error => pure (.error s!"subscribing failed: {error}")
    | .ok subscription => do
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's flush failed: {error}"
      | .ok () => pure ()
      match ← publisher.publish subject payload with
      | .error error => return .error s!"publishing failed: {error}"
      | .ok () => pure ()
      match ← publisher.flush 2000 with
      | .error error => return .error s!"the publisher's flush failed: {error}"
      | .ok () => pure ()
      match ← subscriber.flush 2000 with
      | .error error => return .error s!"the subscriber's confirming flush failed: {error}"
      | .ok () => pure ()
      -- The close happens before the message is read.
      match ← subscriber.close with
      | .error error => return .error s!"close failed: {error}"
      | .ok () => pure ()
      match ← nextSubscriptionWithin subscription 2000 with
      | none => return .error "Subscription.next did not return within 2000 ms after close"
      | some none =>
        return .error "Subscription.next reported the client ended before the queued message"
      | some (some msg) =>
        if msg.payload.toByteArray != payload then
          return .error
            s!"the queued message carried {repr (payloadText msg)}, expected \"queued\""
        match ← nextSubscriptionWithin subscription 500 with
        | some none => pure (.ok ())
        | some (some extra) =>
          return .error
            s!"a second message followed the queued one: {repr (payloadText extra)}"
        | none =>
          return .error "Subscription.next did not report the end within 500 ms"

/-- A command after close is refused with the closed phase and sends nothing.

The peer records the commands it receives.  A pre-close publish and its flush
are the positive control that the recording path works; after the close, the
publish must come back as the core's closed-phase refusal, and the peer's
command stream must not grow — no `PUB` for the refused subject and no other
command after the close. -/
def checkCloseRefusesCommands (checks : Checks) (_broker : Broker) : IO Unit :=
  checks.check
    "close: a publish after close is refused with the closed phase and adds no wire command" do
    let peer ← RecordingPeer.start
    try
      match ← start { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
      | .error error =>
        pure (.error s!"the client did not start against the recording peer: {error}")
      | .ok client => do
        checks.register client
        match ← client.publish "transport.checks.control" "control".toUTF8 with
        | .error error => return .error s!"the control publish failed: {error}"
        | .ok () => pure ()
        match ← client.flush 2000 with
        | .error error => do
          let recorded ← peer.lines.get
          return .error
            s!"the control flush failed: {error}; the peer recorded {repr recorded}"
        | .ok () => pure ()
        match ← client.close with
        | .error error => return .error s!"close failed: {error}"
        | .ok () => pure ()
        -- Let the peer finish recording what was already in flight.
        sleepMillis 300
        let atClose ← peer.lines.get
        let bytesAtClose ← peer.bytesReceived.get
        let controlSeen := atClose.any
          (fun line => line.startsWith "PUB transport.checks.control ")
        let pingSeen := atClose.any (fun line => line == "PING")
        if !controlSeen then
          return .error
            s!"the peer never recorded the control publish; it recorded {repr atClose}"
        if !pingSeen then
          return .error
            s!"the peer never recorded the control flush's PING; it recorded {repr atClose}"
        if bytesAtClose == 0 then
          return .error "the peer recorded no command bytes before close"
        match ← client.publish "transport.checks.after" "after".toUTF8 with
        | .ok () => return .error "a publish after close was accepted"
        | .error (.command (.phase phase)) =>
          match phase with
          | .closed _ => pure ()
          | _ =>
            return .error
              s!"the command was refused with {repr phase}, not the closed phase"
        | .error error =>
          return .error s!"the command after close returned {error}, not a phase refusal"
        sleepMillis 300
        let after ← peer.lines.get
        let bytesAfter ← peer.bytesReceived.get
        let afterSeen := after.any
          (fun line => line.startsWith "PUB transport.checks.after ")
        if afterSeen then
          return .error
            s!"the peer recorded a publish after close; it recorded {repr after}"
        if after.length != atClose.length then
          return .error
            s!"the peer received {after.length - atClose.length} command line(s) after close: {repr after}"
        if bytesAfter != bytesAtClose then
          return .error
            s!"the peer received {bytesAfter - bytesAtClose} command byte(s) after close"
        pure (.ok ())
    finally
      RecordingPeer.shutdown peer

/-- A service that answers one exact subject with a fixed payload. -/
private def fixedService (subject : String) (answer : ByteArray) : Nats.Service.Service :=
  { handlerFor := fun key =>
      if key = subject then
        some
          { subject
            contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
            respond := fun _ _ _ =>
              pure ⟨{ headers := none, bytes := answer }, trivial⟩ }
      else none
    handlerFor_is_keyed := by
      intro key handler h
      by_cases hs : key = subject
      · simp [hs] at h
        cases h
        rw [hs]
      · simp [hs] at h }

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD s!"<{bytes.size} non-text bytes>"

/-- The responder answers a request the peer sent on the request's exact reply
subject with exactly the handler's output.

The peer sends one request once it reads the responder's subscription, carrying
a distinctive reply subject, and parses the response `PUB` it receives.  The
relation binds the request frame's `reply` field to the response frame's
`subject` field. -/
def checkService (checks : Checks) : IO Unit :=
  checks.check
    "service: the responder answers on the reply subject the peer sent, with the handler's payload" do
    let subject := "transport.checks.service"
    let answer : ByteArray := "the service's answer".toUTF8
    let peer ← ServicePeer.start
      { subject
        requestReply := "_INBOX.checks.service.1"
        requestPayload := "question".toUTF8 }
    try
      let client ← startClientAt checks peer.host peer.port
      match ← Nats.Transport.WS.Service.start client (fixedService subject answer) [subject] with
      | .error error => pure (.error s!"the responder could not serve: {error}")
      | .ok _serving => do
        if !(← awaitPromise peer.responded 3000) then do
          let subscriptions ← peer.subscriptions.get
          return .error
            s!"the peer parsed no response within 3000 ms; it read subscriptions {repr subscriptions}"
        let carried ← match ← peer.requestReply.get with
          | some reply => pure reply
          | none =>
            return .error "the peer never read the responder's subscription, so it sent no request"
        let responses ← peer.responses.get
        match responses with
        | [] => return .error "the peer recorded no response publication"
        | (publishedOn, publishedPayload) :: _ =>
          if publishedOn != carried then
            return .error
              s!"the responder published on {repr publishedOn}, not the request's reply subject {repr carried}"
          if publishedPayload != answer then
            return .error
              s!"the response payload was {repr (showBytes publishedPayload)}, not the handler's answer"
          pure (.ok ())
    finally
      ServicePeer.shutdown peer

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
def checkServiceConcurrency (checks : Checks) (broker : Broker) : IO Unit :=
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
    let responder ← startClient checks broker
    match ← Nats.Transport.WS.Service.start responder service
        [slowSubject, fastSubject] with
    | .error error => pure (.error s!"the responder could not serve: {error}")
    | .ok _serving => do
      -- One caller for both requests: the client numbers each request's inbox
      -- under its engine, so two clients started with the same inbox token
      -- would use the same reply subject and each answer would settle both
      -- requests.  A single client also shows that the responder's lock is what
      -- the check observes, not the caller's.
      let caller ← startClient checks broker
      let slowCall ← IO.asTask (caller.request slowSubject slowPayload 8000)
      if !(← awaitPromise started 3000) then
        let _ ← release.resolve ()
        return .error "the slow handler was not entered within 3000 ms"
      -- The slow handler is running and has not answered.  The fast request
      -- must be admitted and answered while the slow latch is still closed.
      let fast ← caller.request fastSubject fastPayload 2000
      let _ ← release.resolve ()
      let slow ← IO.wait slowCall
      let fastVerdict : Except String Unit :=
        match fast with
        | .error error => .error s!"the fast request was refused: {error}"
        | .ok (.error .timeout) =>
          .error
            "the fast request settled as its timeout while the slow handler was blocked; handler work still holds the model lock"
        | .ok (.error error) =>
          .error s!"the fast request settled as {repr error} while the slow handler was blocked, not answered"
        | .ok (.ok message) =>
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

/-- A repeated subject key creates one responder, so one request is answered once.

The peer sends one request for every subscription it reads, so a responder that
made two subscriptions would receive the request twice and answer twice.  The
recorded subscription count and the recorded answer count are both the wire's
own observation. -/
def checkServiceDuplicates (checks : Checks) : IO Unit :=
  checks.check
    "service: a repeated subject key creates one responder, so one request is answered once" do
    let subject := "transport.checks.service.duplicate"
    let answer : ByteArray := "once".toUTF8
    let peer ← ServicePeer.start
      { subject
        requestReply := "_INBOX.checks.service.2"
        requestPayload := "once".toUTF8 }
    try
      let client ← startClientAt checks peer.host peer.port
      match ← Nats.Transport.WS.Service.start client (fixedService subject answer)
          [subject, subject] with
      | .error error => pure (.error s!"the responder could not serve: {error}")
      | .ok _serving => do
        if !(← awaitPromise peer.responded 3000) then
          return .error "the peer parsed no response within 3000 ms"
        -- Give a second answer, if one were coming, the same window.
        sleepMillis 300
        let subscriptions ← peer.subCount.get
        let responses ← peer.responses.get
        if responses.isEmpty then
          return .error "the peer recorded no response, so the request was not answered at all"
        if subscriptions != 1 then
          return .error
            s!"the peer read {subscriptions} subscriptions for the repeated key; one responder must subscribe once"
        if responses.length != 1 then
          return .error
            s!"the request was answered {responses.length} times on the wire; a repeated key must not create a second responder"
        match responses.head? with
        | none => pure (.ok ())
        | some (_, payload) =>
          if payload != answer then
            return .error
              s!"the answered payload was {repr (showBytes payload)}, not the handler's answer"
          pure (.ok ())
    finally
      ServicePeer.shutdown peer

/-- A setup that fails on a later subscription withdraws the subscription it made.

The peer records the `SUB` for the valid subject and the `UNSUB` naming that
same subscription id, so the rollback is observed on the wire rather than
inferred from the returned error. -/
def checkServiceRollback (checks : Checks) : IO Unit :=
  checks.check
    "service: a setup that fails on a later subscription withdraws it, by subscription id" do
    let subject := "transport.checks.service.rollback"
    let peer ← ServicePeer.start
      { subject
        requestReply := "_INBOX.checks.service.3"
        requestPayload := "ask".toUTF8
        sendRequest := false }
    try
      let client ← startClientAt checks peer.host peer.port
      match ← Nats.Transport.WS.Service.start client (fixedService subject "answer".toUTF8)
          [subject, "bad..subject"] with
      | .ok _ => pure (.error "a setup with an invalid subject should have failed")
      | .error _ =>
        -- The withdrawals are written after the failure; let the peer read them.
        sleepMillis 300
        let lines ← peer.lines.get
        if withdrew lines subject then
          pure (.ok ())
        else
          pure (.error
            s!"the failed setup should have subscribed {subject} and then withdrawn that subscription; recorded: {repr lines}")
    finally
      ServicePeer.shutdown peer

/-- A setup whose flush is never acknowledged fails, and the subscription it made
is withdrawn by id.

The peer withholds every `PONG`, so the setup's bounded flush runs out; the
recorded `SUB` and matching `UNSUB` are the wire's own observation of the
rollback. -/
def checkServiceFlushRollback (checks : Checks) : IO Unit :=
  checks.check
    "service: a withheld flush acknowledgement withdraws the subscriptions and fails the setup" do
    let subject := "transport.checks.service.flush"
    let peer ← ServicePeer.start
      { subject
        requestReply := "_INBOX.checks.service.4"
        requestPayload := "ask".toUTF8
        sendRequest := false
        acknowledgeFlushes := false }
    try
      let client ← startClientAt checks peer.host peer.port
      match ← Nats.Transport.WS.Service.start client (fixedService subject "answer".toUTF8)
          [subject] with
      | .ok _ => pure (.error "a withheld flush acknowledgement should have failed the setup")
      | .error _ =>
        sleepMillis 300
        let lines ← peer.lines.get
        if withdrew lines subject then
          pure (.ok ())
        else
          pure (.error
            s!"the failed setup should have subscribed {subject} and then withdrawn that subscription; recorded: {repr lines}")
    finally
      ServicePeer.shutdown peer

/-- A setup whose withdrawal is refused reports the withdrawal's error.

Two failures start a rollback: a later subscription being refused, and the
flush being refused.  The fake operations refuse every withdrawal in both.
`start` must return the withdrawal's error, because the runtime cannot report a
rollback it did not complete, and must not return the setup error it began the
rollback with.  A runtime that ignores the withdrawal's error answers with the
other one, so the comparison fails. -/
def checkServiceWithdrawalFailure (checks : Checks) : IO Unit :=
  checks.check
    "service runtime: a refused withdrawal is reported, not the setup error" do
    let subscriptionError : String := "the second subscription was refused"
    let flushError : String := "the flush was refused"
    let withdrawalError : String := "the withdrawal was refused"
    let service := fixedService "first" "answer".toUTF8
    let afterRefusedSubscription : Nats.Service.Runtime.Ops Unit String String :=
      { subscribe := fun _ subject =>
          if subject == "first" then pure (.ok subject)
          else pure (.error subscriptionError)
        invalidSubject := fun subject => s!"{subject} is not an exact subject key"
        unsubscribe := fun _ _ => pure (.error withdrawalError)
        publish := fun _ _ _ => pure (.ok ())
        flush := fun _ _ => pure (.ok ())
        next := fun _ => pure none
        waitClosed := fun _ => pure none
        errorMessage := fun error => error }
    match ← Nats.Service.Runtime.start afterRefusedSubscription () service ["first", "second"] with
    | .ok _ => return .error "a setup with a refused subscription should have failed"
    | .error error =>
      if error != withdrawalError then
        return .error
          s!"after a refused subscription, start returned {repr error}, not the refused withdrawal's {repr withdrawalError} (the subscription error was {repr subscriptionError})"
    let afterRefusedFlush : Nats.Service.Runtime.Ops Unit String String :=
      { subscribe := fun _ subject => pure (.ok subject)
        invalidSubject := fun subject => s!"{subject} is not an exact subject key"
        unsubscribe := fun _ _ => pure (.error withdrawalError)
        publish := fun _ _ _ => pure (.ok ())
        flush := fun _ _ => pure (.error flushError)
        next := fun _ => pure none
        waitClosed := fun _ => pure none
        errorMessage := fun error => error }
    match ← Nats.Service.Runtime.start afterRefusedFlush () service ["first"] with
    | .ok _ => return .error "a setup with a refused flush should have failed"
    | .error error =>
      if error != withdrawalError then
        return .error
          s!"after a refused flush, start returned {repr error}, not the refused withdrawal's {repr withdrawalError} (the flush error was {repr flushError})"
    pure (.ok ())

/-- Run every check: the handshake and flush, the client commands, the
lifecycle, then the service responder. -/
def runChecks (checks : Checks) (broker : Broker) : IO Unit := do
  checkHandshake checks broker
  checkFlush checks broker
  checkPubSub checks broker
  checkSubscriptionOrder checks broker
  checkUnsubscribe checks broker
  checkRequestReply checks broker
  checkRequestNoResponders checks broker
  checkRequestTimeout checks broker
  checkEventText checks broker
  checkDrain checks broker
  checkDrainAwaitsPong checks broker
  checkCloseKeepsQueued checks broker
  checkCloseRefusesCommands checks broker
  checkService checks
  checkServiceConcurrency checks broker
  checkServiceDuplicates checks
  checkServiceRollback checks
  checkServiceFlushRollback checks
  checkServiceWithdrawalFailure checks

end Nats.Transport.WS.Test
