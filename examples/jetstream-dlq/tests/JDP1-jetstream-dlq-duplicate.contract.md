# A duplicate delivery carrying the same Idempotency-Key settles from the policy store

### JDP1

- **Actor:** the example's scenario driver process, acting as a library caller
  that invokes `Nats.JetStream.Service.Policy.run` in-process against the
  harness's real `nats-server` on the `DLQ` stream.
- **Boundary (external):** `Policy.run`'s public entry point and its
  `IO (Except (Service.Failure ClientError) Service.End)` result; the driver's
  own handler-invocation counter and its observer client's inbox subscriptions
  (a second real connection, because the core's CONNECT sets `echo:false`); the
  broker's `-DV` trace. `Store.size` is not consulted in this scenario, and no
  private policy or runtime state is inspected.
- **Given:** a fresh broker with a temporary store; the `DLQ` stream and the
  durable push consumer `dlq-worker` ensured on a setup client through the
  example's `ensureStream` and `ensurePushConsumer`; one observer client and
  one service client; **two** work items published on the example's work
  subject, each an encoded `Work` with a distinct body and its own inbox, each
  carrying the header block
  `{fields := [(viewOfString idempotencyKeyField, viewOfString key)]}` built
  with `Nats.Wire.viewOfString` and published with `Client.publish`'s header
  argument, no `Nats-Msg-Id` header, and no `fail` member set (the payload's
  `false` default); the policy is `JetStreamDlq.policyConfig` verbatim
  (`capacity := 4`, `maxAttempts := 3`, `delayMs := 50`,
  `key := dedupeKey?`, `deadLetter := policy.dlq`).
- **When:** the driver subscribes both inboxes on the observer and flushes
  once; builds `Policy.new JetStreamDlq.policyConfig` and starts `Policy.run`
  over `JetStreamDlq.binding (JetStreamDlq.clientResult serviceClient)` in a
  task, with the binding's handler replaced by a counted wrapper around
  `JetStreamDlq.handleDelivery`; waits within a bound for the trace's inbound
  `SUB dlq.deliver.push` (no group token) on the service connection; publishes
  item 1; waits until the count of distinct acknowledged stream sequences rises
  to 1; publishes item 2; waits until it rises to 2; closes the service
  client; awaits the run.
- **Then:** the wrapper's counter is exactly 1; exactly two complete `+ACK`
  bodies are traced, one on each delivery's own raw `$JS.ACK` reply, both
  decoding to `DLQ`/`dlq-worker` on the service connection with two distinct
  stream sequences; item 1's inbox received exactly one publication and its
  text equals `JetStreamDlq.resultText body1`; item 2's inbox received nothing
  (its delivery settled from the store with no handler invocation and no
  result); `Policy.run`'s returned end is `.ok .closed` after the driver's
  close. **Positive controls in the same run:** item 1's receipt and both
  acknowledgements show the deliveries really flowed, and the `SUB` wait names
  only the delivery subject, never the outcome.

**Why:** the policy's dedupe promise is that a delivery whose key the store
already recorded is settled without a second handler invocation. A scenario
that only counted acknowledgements could not tell the two implementations
apart: a second invocation also acknowledges the delivery. The counter and the
duplicate item's inbox are what separate "settled from the store" from "handled
again", while the two acknowledgements and item 1's receipt are the control
that the deliveries really reached the policy.

## Fixture

`JetStreamDlqDuplicateContract.lean` is the scenario driver, built as the
non-default `jetstream-dlq-duplicate-contract` executable. It connects a
separate setup client, ensures the `DLQ` stream and the `dlq-worker` consumer
through the example's public helpers, and closes it. It then starts an observer
client, subscribes the two item inboxes on it and flushes once, starts a
service client, and runs `Policy.run` over the example's own `binding` whose
publisher is the service client's `publish` and whose handler is a counted
wrapper around `JetStreamDlq.handleDelivery`.

Both items carry the same `Idempotency-Key` value and no `Nats-Msg-Id` header:
the key is the example's own dedupe header, so the server stores both messages
and delivers both, and the duplicate the policy is meant to detect reaches it.
The bodies are distinct and the inboxes are distinct, so the second delivery is
a genuine duplicate by key rather than by content.

The observer is a second real client of the same process, not a fake. The
transport requests `echo:false` once the server announces protocol 1, so a
connection's own publications are not delivered back to it; the inbox
subscriptions therefore cannot share the service client's connection. The
first item's receipt and the duplicate item's silence are read from the
observer's mailboxes, and the publications themselves are also read from the
service client's connection in the broker's `-DV` trace.

The trace is read from the broker's log at `NATS_JETSTREAM_DLQ_BROKER_LOG` and
parsed by `JetStreamDlqTrace.lean`, the mechanism module the example's live
contract drivers share. A publication frame is paired only with the payload
line that follows it on the same connection, and accepted only when the size
the frame declares agrees with the traced bytes, so a truncated or interleaved
line cannot satisfy a relation. A delivery is identified by its raw
`$JS.ACK` reply decoding through the acknowledgement-subject grammar to `DLQ`
and `dlq-worker`, and it is bound to a published item by the body its traced
payload carries. The expected result is composed with `JetStreamDlq.resultText`
from that same traced body, and the expected inboxes are the driver's own
subscription subjects, so no fixture value is retyped into the parser.

The waits are setup controls, never the assertion: the `SUB` wait names only
the delivery subject, and the acknowledgement waits count settled deliveries.
A duplicate item that publishes a result fails the inbox relation directly,
whether or not the observer's mailbox has drained it, because the trace names
the publication and its body.

The policy configuration is the example's own, unmodified, and the only
caller-supplied values are the counted wrapper around the example's handler,
the two work items and the observer's subscriptions. Nothing external is
faked: the broker, the LeanIn transport, `pushOps`, the policy, the runtimes and
the clocks are real.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-dlq-duplicate-contract` executable target, and runs
`.lake/build/bin/jetstream-dlq-duplicate-contract` with the broker's port as
its first argument and in `NATS_JETSTREAM_DLQ_PORT`, and the trace's path in
`NATS_JETSTREAM_DLQ_BROKER_LOG`. `-DV` adds the trace and changes no broker
behaviour. The store directory and the broker are removed by the script's exit
trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-dlq/scripts/test.sh duplicate

`duplicate` is also the script's default. The scenario is verified against
`nats-server: v2.15.3` as provided by the flake's shell; the acknowledgement-
subject, trace and delivery claims are scoped to that observed server version.
A passing run prints one `PASS` line and exits `0`. A handler counter other
than 1, a delivery whose raw reply does not decode to `DLQ`/`dlq-worker`, a
missing or duplicated `+ACK` on a delivery's raw reply, a first-item inbox
publication other than the one result for its traced body, any publication on
the duplicate item's inbox, or a run that does not end `.ok .closed` after the
close prints `FAIL` with the observed values and exits `1`.
