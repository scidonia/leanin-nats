/-  The transport's checks, against a real broker.

  Each check names the property it establishes at the boundary a caller sees:
  the client's public commands on one side, the NATS server on the other.  The
  broker is a child `nats-server` on a port the server chose, so the checks
  neither depend on a port being free nor on anything else listening on the
  machine.
-/
import NatsTransportTest.Broker
import NatsTransportTest.Checks

namespace Nats.Transport.TCP.Test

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

/-- A request nobody answers settles as the caller's deadline, through the
core's timeout input rather than a hang.

The handshake this client sends does not advertise `no_responders`, so the
server sends nothing for an unsubscribed inbox; the deadline is what ends the
request, and its settlement is the core's `timeout`. -/
def checkRequestTimeout (checks : Checks) (port : UInt16) : IO Unit :=
  checks.check "request: an unanswered request settles as the caller's timeout" do
    let client ← startClient checks port
    let result ← client.request "transport.checks.unanswered" "x".toUTF8 400
    let _ ← client.close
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

/-- Run every check against one broker. -/
def runChecks (checks : Checks) (port : UInt16) : IO Unit := do
  checkHandshake checks port
  checkPubSub checks port
  checkRequestReply checks port
  checkRequestTimeout checks port
  checkClose checks port
  checkDrain checks port
  checkUnsubscribe checks port

end Nats.Transport.TCP.Test
