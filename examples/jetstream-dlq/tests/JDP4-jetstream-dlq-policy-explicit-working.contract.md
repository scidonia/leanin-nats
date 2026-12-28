# The delivery policy requires explicit acknowledgement and passes working without a dedupe record

### JDP4

- **Actor:** the example's scenario driver process, acting as a library caller
  that invokes `Nats.JetStream.Service.Policy.run` in-process against the
  harness's real `nats-server` on the `DLQ` stream.
- **Boundary (external):** `Policy.run`'s public entry point and its
  `IO (Except (Service.Failure ClientError) Service.End)` result; the real
  service client connections as the broker's `-DV` protocol trace records them;
  the observer client's subscriptions on `_INBOX.jdp4.result`,
  `_INBOX.jdp4.duplicate` and `policy.dlq`; and the driver's handler invocation
  counts. `Store` state and private policy fields are not inspected; dedupe
  behavior is observed through handler counts and result publications.
- **Given:** a fresh broker with a temporary store; the `DLQ` stream ensured
  through `JetStreamDlq.ensureStream` and one durable push consumer
  `jdp4-working-worker` created through the public
  `Api.Consumer.CreateRequest` exchange route with
  `ack_policy := .explicit`, `deliver_policy := .all`,
  `ack_wait := 1s` (`1_000_000_000` ns), `max_deliver := none`,
  `max_ack_pending := none`, `deliver_subject := "dlq.deliver.jdp4.working"`,
  `deliver_group := none` and filter `dlq.work.jdp4.working`; one observer
  client subscribed to `_INBOX.jdp4.result`, `_INBOX.jdp4.duplicate` and
  `policy.dlq` and flushed before any service starts; the example's
  `policyConfig` unchanged (`capacity := 4`, `maxAttempts := 3`, `delayMs := 50`,
  `key := dedupeKey?`, `deadLetter := policy.dlq`). The first keyed work item
  carries payload inbox `_INBOX.jdp4.work`, a distinct body and header
  `Idempotency-Key: jdp4-key`; the second distinct work item carries
  `_INBOX.jdp4.duplicate`, a distinct body and the same key; the dead-letter
  control work carries `_INBOX.jdp4.control`, a distinct body, `fail := true`
  and no `Idempotency-Key` header. Each service binding derives its delivery
  configuration from the ensured consumer and uses the example's real
  `JetStreamDlq.pushOps`; refusal bindings carry unique ungrouped delivery
  subjects `dlq.deliver.jdp4.refuse.all`, `dlq.deliver.jdp4.refuse.none` and
  `dlq.deliver.jdp4.refuse.flowControl` with the case's acknowledgement policy,
  `maxAckPending := none`, `deliverGroup := none`, and a handler that counts
  invocations and returns `.settle .ack`.
- **When:** the driver runs three phases sequentially, each on a fresh service
  client (bounded setup controls; no assertion compares elapsed time):
  1. **Explicit working/dedupe phase** — start `Policy.run` over the explicit
     binding in a task; wait bounded for the traced ungrouped
     `SUB dlq.deliver.jdp4.working`; publish the first keyed work item. Handler
     invocation 1 for that body returns `.settle .working`; wait bounded for
     the first delivery, its exact `+WPI`, the first handler invocation, and
     the broker redelivery of the same stream sequence reaching handler
     invocation 2. Handler invocation 2 returns
     `.answer "_INBOX.jdp4.result" (JetStreamDlq.resultText body) .ack`; wait
     bounded for the result publication on `_INBOX.jdp4.result` and the
     redelivery's exact `+ACK`, then publish the second distinct same-key work
     item on the same work subject. Wait bounded for its delivery and exact
     `+ACK`, then flush the observer, await the observer result receipt and
     drain the duplicate and dead-letter subscriptions; close the service
     client and await `.ok .closed`.
  2. **Same-run dead-letter accounting control** — on a fresh service client
     and fresh `Policy` over the same ensured consumer, publish the unkeyed
     failing control work item. The handler records its body and raises on
     every delivery; wait bounded for `maxAttempts` handler invocations, one
     dead-letter publication on `policy.dlq`, the exhausted delivery's exact
     raw-reply `+TERM`, and the observer dead-letter receipt; close the client
     and await `.ok .closed`.
  3. **Non-explicit refusals** — for each placement producing `.all`, `.none`
     and `.flowControl`, invoke `Policy.run` as a bounded task on its fresh
     client; wait bounded for either the typed result or a traced ungrouped
     `SUB` on that case's exact refused delivery subject; when the base
     subscribes (`.all`, `.none`), close the client so the run returns and
     record the observed result; read the case connection from the trace and
     assert the refusal.
- **Then:**
  1. **Refusals (`.all`, `.none`, `.flowControl`):** each call returns exactly
     `.error (.Service.Failure.invalidConfiguration "the delivery policy requires explicit acknowledgement")`
     by constructor and exact message; the parsed trace has zero inbound `SUB`
     frames on that case's exact refused delivery subject; the case handler
     invocation count is zero; the case connection carries zero inbound
     publications (including zero result or dead-letter publication) and no
     publication on `policy.dlq` appears during the case; the observer receives
     nothing on its result, duplicate or dead-letter subscriptions during the
     refusal phase.
  2. **Explicit working first delivery:** the delivered payload binds to the
     first published work; its raw reply decodes through the acknowledgement
     grammar to `DLQ`, `jdp4-working-worker` and a nonzero stream sequence `S`;
     the parsed trace has exactly one complete `+WPI` on that exact raw reply
     and zero complete `+ACK` on it; the handler invocation count for the first
     work was exactly 1 after its first delivery, and the redelivery reached
     the handler again so no dedupe skip suppressed it.
  3. **Explicit redelivery and terminal record:** the redelivery's raw reply
     decodes to the same stream sequence `S` with a later delivery count and
     carries exactly one complete `+ACK`; the result publication on
     `_INBOX.jdp4.result` has the composed `JetStreamDlq.resultText` body of
     the first work, arrives on the observer, and its trace position is after
     the first delivery's `+WPI` and before the redelivery's `+ACK`; the first
     work's handler invocation count is exactly two; no publication occurs on
     `policy.dlq` during the working/dedupe phase.
  4. **Same-key later delivery uses the store:** the second distinct work is
     delivered with its own raw reply decoding to `DLQ`, `jdp4-working-worker`
     and a distinct nonzero stream sequence, and carries exactly one complete
     `+ACK`; the total handler invocation count remains exactly two (zero
     invocations for the second work); no publication arrives on
     `_INBOX.jdp4.duplicate`, either in the trace or on the observer; no
     publication appears on `policy.dlq`; the run ends `.ok .closed` after the
     caller's close.
  5. **Dead-letter/retry accounting control:** the failing control work is
     handled exactly `JetStreamDlq.policyConfig.maxAttempts` (3) times; exactly
     one publication on `policy.dlq` carries a decoded `DeadLetter` with
     `attempts = 3`, `failure = JetStreamDlq.failureText` of the delivered
     body, and the failing work subject `dlq.work.jdp4.working`; that
     publication precedes exactly one complete `+TERM` on the exhausted
     delivery's exact raw reply on the service connection; the observer
     receives that one dead letter; the run ends `.ok .closed`.

**Why:** the policy records a delivery's terminal settlement under its dedupe
key but must not record a nonterminal `.working` outcome; a redelivery carrying
the same key must therefore reach the handler again, while a later terminal
`.ack` records the key so a distinct same-key delivery settles from the store
without a second invocation or result. The policy also accepts only
explicit-acknowledgement bindings, because its per-delivery settlement and
attempt accounting assume one settlement per delivery on the delivery's own
acknowledgement reply. The dead-letter control in the same run is the
affirmative evidence that retry and dead-letter accounting still fires after
the working pass-through.

## Fixture

`JetStreamDlqPolicyBoundaryContract.lean` is the scenario driver, built as the
non-default `jetstream-dlq-policy-boundary-contract` executable. It connects a
setup client, ensures the `DLQ` stream through `JetStreamDlq.ensureStream`,
creates the durable push consumer `jdp4-working-worker` through the public
`Api.Consumer.CreateRequest` exchange, and closes the setup client. It then
starts one observer client subscribed to `_INBOX.jdp4.result`,
`_INBOX.jdp4.duplicate` and `policy.dlq`, flushes once, and runs the three
phases on fresh service clients.

Each phase builds its `Service.Spec` from the same consumer configuration that
was sent to the broker, so the delivery subject, filter and acknowledgement
wait cannot drift between the administered consumer and the binding. The
working phase wraps the handler with a per-body invocation counter: the first
work's first invocation returns `.settle .working` and its redelivery
invocation answers `_INBOX.jdp4.result` with `JetStreamDlq.resultText` and
settles `.ack`; an unexpected invocation of the second same-key work falls
through to the example's `handleDelivery`, which would answer its duplicate
inbox and fail both the count and inbox assertions. The dead-letter control
uses `JetStreamDlq.handleDelivery` over the unkeyed `fail := true` work, so the
example's own failure message and `JetStreamDlq.failureText` compose the dead
letter. The refusal bindings use a counting handler returning `.settle .ack`
and never publish work, so a base that subscribes and waits is closed by the
driver and its observed `.ok .closed` recorded.

The observer is a second real client of the same process, not a fake. The
transport requests `echo:false` once the server announces protocol 1, so a
connection's own publications are not delivered back to it; the observer
subscriptions therefore cannot share the service client's connection.

The trace is read from the broker's log at `NATS_JETSTREAM_DLQ_BROKER_LOG` and
parsed by `JetStreamDlqTrace.lean`, the mechanism module the example's live
contract drivers share. A publication frame is paired only with the payload
line that follows it on the same connection in the same direction, and accepted
only when the declared byte size agrees with the traced bytes, so a truncated
or interleaved line cannot satisfy a relation. Deliveries are identified by
their raw `$JS.ACK` replies decoding through the acknowledgement grammar to
`DLQ` and `jdp4-working-worker` with a nonzero stream sequence, and are bound
to published work items by parsed payload. The working phase's first delivery
and redelivery bind to the same decoded stream sequence with a later delivery
count; the result body is composed with `JetStreamDlq.resultText` from the
traced delivered body; the dead-letter payload is decoded through
`DeadLetter.ofJson?` and its subject, failure and attempt count are bound to the
consumer's work subject, `JetStreamDlq.failureText` of the control body, and
`policyConfig.maxAttempts`. Settlement bodies (`+ACK`, `+WPI`, `+TERM`) are
derived from the protocol values the transport publishes, never retyped.
Ordering comparisons use parsed trace ordinals of publications bound to those
exact raw replies and result subject. The same parsed-trace and observer-inbox
detectors establish the absence assertions on the duplicate and dead-letter
inboxes and on the refused cases.

The waits are bounded setup controls. A bounded expiry with a missing
subscription, delivery, redelivery, settlement, result publication, dead letter
or observer receipt is reported as setup rather than as an assertion; a
missing refusal result or refused-subject `SUB` is exercised through the
bounded wait's result-or-`SUB` choice and reported as the scenario's own
assertion. The only test doubles are the handler invocation counters and the
setup controls; nothing external is faked: the broker, the LeanIn transport,
`pushOps`, `policyConfig`, the observer subscriptions and the clocks are real.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-dlq-policy-boundary-contract` executable target, and runs
`.lake/build/bin/jetstream-dlq-policy-boundary-contract` with the broker's port
as its first argument and in `NATS_JETSTREAM_DLQ_PORT`, and the trace's path in
`NATS_JETSTREAM_DLQ_BROKER_LOG`. `-DV` adds the trace and changes no broker
behaviour. The store directory and the broker are removed by the script's exit
trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-dlq/scripts/test.sh policy-boundary

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-subject, trace, delivery, refusal and
dead-letter claims are scoped to that observed server version. A passing run
prints one `PASS` line and exits `0`. A wrong refusal constructor or message, a
subscription on a refused delivery subject, a non-zero handler invocation or
inbound publication on a refused case, a missing or duplicated `+WPI`/`+ACK`,
a wrong stream sequence, delivery count, result body or trace order, a handler
count other than one after the first delivery or two in total, a publication on
`_INBOX.jdp4.duplicate` or `policy.dlq` during the working phase, a wrong
dead-letter count, payload, ordering or observer receipt, or a run that does not
end `.ok .closed` prints one `FAIL` line with the observed and expected values
and exits `1`. A missing broker, stream or consumer, or a bounded setup expiry
with neither a required event nor a refusal result prints one `SETUP` line with
the cause and exits `2`.
