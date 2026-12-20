# The public LeanIn JetStream acknowledged publish and submit

Nine contracts drive the public `Nats.Transport.LeanIn.JetStream` operations
through a real loopback `nats-server` 2.15.3 with JetStream and through
controlled loopback peers. `publishWithAck` pins a reply inbox and a
`Nats-Msg-Id` header in one publish, and classifies the stream's answer as an
acknowledgement, the deadline, no responders or the client's close. `submit`
keeps the application's result and the stream's acknowledgement in their own
`SubmitResult` fields under one absolute deadline, so a late application
delivery cannot settle the outcome and a late acknowledgement cannot replace
the deadline.

Every action is a public operation: `Connection.startOn e config`, `Client.subscribe`,
`Client.publish`, `Client.request`, `Connection.flush`, `Connection.close`,
`Subscription.next`, `JetStream.publishWithAck` and `JetStream.submit`. The
broker-backed contracts (`c1`, `c2`, `c4`, `c6`, `c8`) use one
`nats-server` 2.15.3 process per run with `-js -DV`, an OS-chosen loopback port
and a temporary JetStream store, and read the server's own parsed trace. The
peer-backed contracts (`c3`, `c5`, `c7a`, `c7b`, `c9`) use the controlled
listener in `NatsTransportLeanInTest.JetStreamPeers`, which completes the
handshake, parses `SUB`, `UNSUB`, `PUB` and `HPUB`, and sends only the answers
the run asks for. No scenario reaches a network outside loopback, and no peer or
broker outlives the invocation that created it.

The driver is `NatsTransportLeanInTest.ContractJetStream`, built as the
non-default `nats-transport-leanin-contract-jetstream` target. A selector prints
one `JETSTREAM|<relation>|PASS|…` or `JETSTREAM|<relation>|FAIL|…` line per
relation and ends with `JETSTREAM|result|PASS|<selector>` or
`JETSTREAM|result|FAIL|<selector>`. It exits `0` when every relation holds, `1`
when a relation fails, and `2` when the run could not reach its observations —
a missing or unpinned broker, a refused stream creation, a missing peer, or a
peer event that never arrived.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env "$PWD/.lake/build/bin/nats-transport-leanin-contract-jetstream" c1'
```

Replace the final selector with `c2`, `c3`, `c4`, `c5`, `c6`, `c7a`, `c7b`,
`c8` or `c9`. The absolute executable path is required: Lake's environment
wrapper does not resolve the relative `./.lake/build/bin/…` form in this
checkout and hands it to the Lean frontend instead.

## C1 — the message ID and generated reply inbox share one broker-observed publish

- **Actor:** an application caller that starts one public LeanIn client and
  invokes `JetStream.publishWithAck` once with a unique message ID.
- **Boundary:** the public adapter call and the loopback JetStream broker's
  parsed inbound publication trace.
- **Given:** a fresh broker and store, one stream capturing `l6a.c1.work`, and
  no caller-supplied reply subject.
- **When:** the caller publishes the distinctive body
  `c1-distinctive-payload` with message ID `l6a-c1-message-id` through
  `publishWithAck`.
- **Then:** exactly one traced inbound publication on the work subject carries
  that body in its payload, and it is an `HPUB` paired with its payload row on
  the same connection (`c1-same-frame-binding`). The header block parsed from
  the row's declared header bytes carries the exact `Nats-Msg-Id` value, and
  that frame's reply subject equals the subject of the generated reply-inbox
  `SUB` on the same connection. The parsed fields and their same-frame binding
  are asserted, not token presence in the trace text.

**Why:** the operation is one publish that both asks for an answer and names
the message the stream deduplicates on. A publish that carries only the reply
would still be acknowledged, so only the same frame's parsed reply and parsed
header distinguish the contracted behavior from a reply-bearing publish with no
identity.

## C2 — a successful broker acknowledgement is classified as the stored receipt

- **Actor:** an application caller using public `Connection.startOn e config`,
  `JetStream.publishWithAck` and `Connection.close`.
- **Boundary:** the adapter's public result and the real loopback JetStream
  broker that stores the publish.
- **Given:** a fresh stream `L6A_C2` capturing `l6a.c2.work`, with no prior
  stored messages.
- **When:** the caller publishes one unique message with `publishWithAck`.
- **Then:** the broker trace carries the stream's acknowledgement
  (`c2-broker-acknowledgement`), and the inner result is exactly
  `.ok (.acknowledged (.stored "L6A_C2" 1))` (`c2-stored-receipt`). The stream
  name and sequence are parsed fields of the returned receipt.

**Why:** a stream answer that reaches the caller but is classified as the
deadline loses the storage position the caller needs, while the trace proves
the broker did answer; binding the public receipt to the parsed fields
distinguishes a mapping defect from a missing answer.

## C3 — an unanswered acknowledgement request returns the typed deadline

- **Actor:** an application caller that starts a LeanIn client, makes an
  answered control `publishWithAck`, then makes a short-bound target
  `publishWithAck`.
- **Boundary:** both public adapter results and one HPUB-aware controlled
  loopback NATS peer.
- **Given:** the peer completes `INFO`/`CONNECT`/`PING`/`PONG`, parses both
  requests and their distinct generated reply inboxes and SIDs, sends one valid
  PubAck on the control request's reply inbox, then keeps the connection open
  with the target request unanswered.
- **When:** the caller makes the control call with `timeoutMs := 5000` and
  awaits its result, then makes the target call with `timeoutMs := 150`.
- **Then:** the control result is exactly
  `.ok (.acknowledged (.stored "L6A_C3_CONTROL" 1))`
  (`c3-control-receipt`), and the peer's acknowledgement detector finds that
  acknowledgement on the control request's exact reply inbox
  (`c3-control-ack`). The peer confirms both requests and their distinct reply
  inboxes (`c3-request-parsed`). The target outer typed task completes normally
  and its inner result is exactly `.ok .deadline` within a one-second
  observation bound (`c3-deadline`), and the same inbox-specific detector finds
  no acknowledgement on the target request's reply inbox (`c3-target-no-ack`).
  The one second is only the observation bound, not the asserted deadline.

**Why:** an unanswered request has a locally expired deadline, and a caller
that maps it to a server status or to a failure loses the distinction between
"I waited and gave up" and "the server refused". The answered control proves
the peer's acknowledgement detector accepts a real answer on its own reply
inbox, so the target's absence is the peer withholding an answer rather than a
detector that matches nothing; the distinct parsed inboxes keep the control's
acknowledgement from being read as the target's.

## C4 — the broker's no-responders status remains distinct from deadline

- **Actor:** an application caller using public `JetStream.publishWithAck`
  against a real loopback broker.
- **Boundary:** the public results and the JetStream-enabled `nats-server` that
  routes the requests.
- **Given:** a fresh stream `L6A_C4` capturing an answered control subject, and
  a distinct subject with no stream and no subscriber.
- **When:** the caller first makes one acknowledged control publish, then makes
  one `publishWithAck` call to the unserved subject.
- **Then:** the control is exactly `.ok (.acknowledged (.stored "L6A_C4" 1))`
  (`c4-answered-control`), and the target is exactly `.ok .noResponders`
  (`c4-no-responders-distinct`) — not `.deadline`, not `.closed`, and not an
  outer client failure.

**Why:** the server's status-503 answer and a locally expired deadline have
different repairs. The same-run answered control proves the detector accepts a
real acknowledgement, so a scenario that refused everything could not pass it.

## C5 — closing the client while the acknowledgement is pending returns the typed close

- **Actor:** an application caller that starts a client, begins
  `publishWithAck`, and closes that client after the peer confirms the request
  is pending.
- **Boundary:** public `JetStream.publishWithAck` and `Connection.close`, observed
  through a controlled loopback NATS peer.
- **Given:** the peer completes the handshake, parses the request's generated
  reply inbox and publish, and withholds its response.
- **When:** after the peer's parsed-request event, the caller invokes public
  `Connection.close` while the publish task is still waiting.
- **Then:** the outer task is not a typed `ConnectionError`; the inner result is
  exactly `.ok (.closed _)` (`c5-close-outcome`), and the peer records that the
  client ended without an acknowledgement (`c5-connection-ended`), observed
  under a bounded peer-log wait after `Connection.close` returns. The caller's
  public close is the only close trigger.

**Why:** a close that reports a deadline or an outer failure tells the caller
its operation timed out when the session actually ended. The withheld
acknowledgement and the peer's observed end bind the settlement to the close
rather than to a missing answer.

## C6 — submit preserves the application result and stream acknowledgement in their intended fields

- **Actor:** an application submitter and its public LeanIn service responder,
  both using the public `Connection` and `Client` APIs against one loopback JetStream broker.
- **Boundary:** public `JetStream.submit`, the responder's public
  subscription and publish, and the broker's stored acknowledgement.
- **Given:** fresh stream `L6A_C6` captures `l6a.c6.work`; the submitter
  supplies the application inbox `_INBOX.l6a.c6.application` inside a
  distinctive work body, and the responder's subscription is confirmed with a
  public flush before the submit.
- **When:** the submitter invokes `JetStream.submit`; the responder reads that
  work, publishes the distinct result `c6-application-result` on the inbox the
  payload names, and the broker returns the stream acknowledgement.
- **Then:** `SubmitResult.outcome` is `.replied` with subject exactly the
  application inbox and payload exactly the result
  (`c6-application-result`); `SubmitResult.acknowledgement` is
  `.acknowledged (.stored "L6A_C6" 1)` (`c6-acknowledgement-field`); and the
  joined structure equals the expected `SubmitResult` (`c6-joined-structure`).
  Both sources are bound to their specified fields.

**Why:** the two answers arrive on two inboxes and answer different questions.
A join that crosses them, discards one, or replaces the acknowledgement still
produces a plausible result, so the structure is compared field by field with
the application result as the control.

## C7 — submit applies one absolute deadline to both answers

### C7a — a pre-cutoff acknowledgement survives the application's shared deadline

- **Actor:** an application caller that invokes public `JetStream.submit` with
  an application inbox and one absolute timeout.
- **Boundary:** the public `SubmitResult`, an HPUB-aware controlled loopback
  peer, and the caller's application wait.
- **Given:** the peer withholds all application-inbox messages; no application
  responder exists.
- **When:** the caller samples its monotonic-millisecond clock immediately
  before invoking `submit` once with an 800 ms bound; the peer sends the PubAck
  immediately after parsing the request and leaves the application inbox
  unanswered through cutoff.
- **Then:** `SubmitResult.outcome` is `.deadline` (`c7a-outcome-deadline`) and
  `SubmitResult.acknowledgement` is
  `.acknowledged (.stored "L6A_C7A" 1)` (`c7a-acknowledgement-survives`); the
  peer's `REQ` row yields the request's generated reply inbox and SID, and its
  success-only `ack completed` row binds stream `L6A_C7A` and sequence 1 to
  those same parsed fields with a completion instant strictly before the
  sampled start plus 800 ms (`c7a-ack-before-cutoff`). Because the sample
  precedes the invocation, that bound is at or before the operation's actual
  cutoff.

**Why:** the application deadline must not erase an acknowledgement the client
had already supplied. A join that forces the acknowledgement to the deadline
after the application wait consumes the budget passes every trace-level check
and fails only the returned field. Binding the completion instant to the
request's parsed reply inbox and SID, and comparing it with the bound sampled
before the submit, is what establishes that the acknowledgement was really
pre-cutoff rather than merely present somewhere in the peer log.

### C7b — an acknowledgement first supplied after the shared cutoff stays deadline

- **Actor:** an application caller that runs an early-ack control submit and
  then a submit whose acknowledgement the controlled peer withholds until after
  cutoff.
- **Boundary:** both public `SubmitResult` values and the peer's parsed
  request/reply events.
- **Given:** the same run's early-ack control returns an acknowledged receipt
  with application outcome `.deadline`, proving the public result detector
  observes an acknowledgement; the peer holds the second request's PubAck until
  300 ms after its `timeoutMs := 120` cutoff.
- **When:** the caller makes the late-ack submit and the peer releases the
  PubAck only after the caller's cutoff; the driver waits for the peer's
  send-completed event.
- **Then:** the control acknowledgement is `.acknowledged`
  (`c7b-control-acknowledges`); the late submit has outcome `.deadline`
  (`c7b-late-outcome-deadline`) and acknowledgement `.deadline`
  (`c7b-late-ack-stays-deadline`), never the late stored receipt; and the peer
  records that the late frame was sent (`c7b-late-frame-sent-after-cutoff`).

**Why:** an acknowledgement that arrives after the shared cutoff is late by
contract even though the peer did send one. The early control proves the
detector can see an acknowledgement, so a detector that simply never
acknowledges could not pass it, and a later settlement that accepts the late
receipt fails the exact field.

## C8 — an application delivery after cutoff cannot settle submit

- **Actor:** an application caller and a test-controlled service responder
  using public LeanIn client APIs against a real JetStream broker.
- **Boundary:** public `JetStream.submit`, the responder's subscription and
  publish, and the returned application outcome.
- **Given:** a fresh stream `L6A_C8` captures `l6a.c8.work`; the same run's
  control submit receives a distinct application result before its cutoff,
  proving the `SubmitResult.outcome` detector accepts an on-time delivery.
- **When:** the caller submits a second work item with `timeoutMs := 120`;
  after reading its payload and inbox, the responder waits 300 ms from that
  read — at least 300 ms after the submit began — and publishes the distinctive
  late result to that exact inbox.
- **Then:** the control outcome is `.replied` with its own inbox and payload
  (`c8-control-on-time-result`); the second submit's outcome is exactly
  `.deadline` after the responder's publish completed
  (`c8-late-delivery-is-deadline`), with the completion recorded post-cutoff
  (`c8-late-delivery-post-cutoff`); and the stream acknowledgement remains
  separately classified (`c8-acknowledgement-separate`).

**Why:** a delivery that arrives after the caller's bound must not become the
answer. The positive control and the late delivery use the same result
detector, so accepting the late payload is distinguishable from a detector
that never accepts anything.

## C9 — the public adapter result matches the unchanged core route for the same submit events

- **Actor:** an application caller that invokes public `JetStream.submit` once.
- **Boundary:** the public result and an HPUB-aware controlled loopback NATS
  peer that records each frame it completes to the caller's parsed SIDs, and
  records a row only after the write returned.
- **Given:** the peer completes the handshake, parses the caller's `SUB` for
  `_INBOX.l6a.c9.application` and records its SID, and parses the submit's
  publish request, recording the generated reply inbox and its SID.
- **When:** the caller submits one work item; the peer sends a message with
  subject `l6a.c9.other` and payload `c9-wrong-subject-payload` on the
  application SID parsed from the caller's `SUB`, sends a valid PubAck for
  stream `L6A_C9` at sequence 1 on the reply inbox parsed from the request,
  then sends a message on the exact application inbox, and records one work
  publication.
- **Then:** the peer records a completed `MSG sent` row that binds subject
  `l6a.c9.other` and payload `c9-wrong-subject-payload` to that parsed
  application inbox and SID (`c9-wrong-subject-delivered`), and a completed
  `ack sent` row that binds stream `L6A_C9` and sequence 1 to that parsed reply
  inbox and SID (`c9-valid-ack-delivered`), so a send that failed and wrote no
  row cannot satisfy either. The expected result is built by folding the peer's
  ordered successful `MSG sent` and `ack sent` rows, parsed field by field,
  through the unchanged `Nats.JetStream.Submit.Route.step` from a route
  initialized with the parsed application inbox, and calling `Route.result?`;
  the public returned `SubmitResult` equals that core result
  (`c9-public-matches-core-route`), the peer recorded exactly one work publish
  (`c9-exactly-one-work-publish`), and the wrong-subject message did not fill
  the outcome, which names the exact application inbox
  (`c9-wrong-subject-ignored`).

**Why:** the adapter must reuse the core correlation rather than invent a
second rule. A rule that accepts the first message on the application SID
produces a plausible `SubmitResult` with the wrong subject, while the core
route over the same events ignores it; comparing the two decisions is what
distinguishes reuse from a parallel model.
