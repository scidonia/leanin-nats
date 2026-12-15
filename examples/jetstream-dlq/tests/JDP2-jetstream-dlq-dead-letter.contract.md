# An exhausted delivery is retried with the configured delay, dead-lettered once, and then terminated

### JDP2

- **Actor:** the example's driver process as a library caller running
  `Policy.run` over the example's binding with a handler that raises.
- **Boundary (external):** `Policy.run`'s result; the driver's own invocation
  counter and `IO.monoMsNow` readings; its observer client's subscriptions on
  the dead-letter subject and on the failing item's named inbox; the service
  connection as the `-DV` trace records it.
- **Given:** a fresh broker; the `DLQ` stream and the `dlq-worker` consumer
  ensured through the example's own helpers; one observer client and one
  service client; one work item on `JetStreamDlq.workSubject` whose payload is
  the example's `Work` with a distinct body, `fail := true` and its own inbox,
  and **no** `Idempotency-Key` header, so the dedupe store plays no part and
  the scenario proves that retry and dead letter are keyed on the delivery, not
  on the dedupe key; the policy is `JetStreamDlq.policyConfig` verbatim
  (`maxAttempts := 3`, `delayMs := 50`, `deadLetter := policy.dlq`).
- **When:** the driver subscribes the dead-letter subject and the item's inbox
  on the observer and flushes; starts `Policy.run` over the example's binding
  with the binding's handler replaced by a wrapper that increments a counter,
  records `IO.monoMsNow`, and then calls `JetStreamDlq.handleDelivery`; waits
  within a bound for the trace's subscription on the delivery subject;
  publishes the item; waits within a bound until the exhausted delivery's
  `+TERM` is traced; closes the service client; awaits the run.
- **Then:** the counter is exactly `JetStreamDlq.policyConfig.maxAttempts`
  (3); every consecutive pair of readings satisfies
  `t[i+1] - t[i] + 5 ≥ JetStreamDlq.policyConfig.delayMs` (a 5 ms allowance for
  millisecond truncation, one-sided so a faster machine cannot violate it);
  exactly one publication is traced on `policy.dlq`, and `DeadLetter.ofJson?`
  of its payload yields `attempts = 3`, `failure =
  JetStreamDlq.failureText body` (composed from the example's own helper and
  the body the trace shows the item carried, never retyped), and `subject =
  JetStreamDlq.workSubject`; exactly one `+TERM` is traced on the failing
  delivery's own raw `$JS.ACK` reply, and the dead-letter publication is
  earlier than that `+TERM` in the service connection's trace order; the item's
  inbox received nothing and no `+ACK` was traced for it; the run ends
  `.ok .closed`. **Positive controls:** the three handler invocations are the
  affirmative control that the retries happened, and the `+TERM` with its
  preceding dead letter is the affirmative control that the loop terminated
  rather than hung.

**Why:** a raised handler is retried with the configured delay up to the
attempt bound and is then reported once on the dead-letter subject before the
delivery is terminated. A scenario that only saw the `+TERM` could not tell
that apart from an immediate termination: the invocation counter, the spacing
of its readings, and the dead letter's payload and position are what establish
that the retries happened, that the delay was spent, and that the report
precedes the settlement.

## Fixture

`JetStreamDlqDeadLetterContract.lean` is the scenario driver, built as the
non-default `jetstream-dlq-dead-letter-contract` executable. It connects a
separate setup client, ensures the `DLQ` stream and the `dlq-worker` consumer
through the example's public helpers, and closes it. It then starts an observer
client, subscribes `policy.dlq` and the item's inbox on it and flushes once,
starts a service client, and runs `Policy.run` over the example's own `binding`
whose publisher is the service client's `publish` and whose handler is a
wrapper that counts, reads the clock, and then calls
`JetStreamDlq.handleDelivery`.

The item carries `fail := true` and no `Idempotency-Key` header. Its handler
therefore raises the example's own failure message on every delivery, and the
policy's retry and dead-letter decisions are exercised on a delivery the dedupe
store does not record; the store's absence is what shows those decisions are
keyed on the delivery rather than on a key.

The observer is a second real client of the same process, not a fake. The
transport requests `echo:false` once the server announces protocol 1, so a
connection's own publications are not delivered back to it; the subscriptions
therefore cannot share the service client's connection. The failing item's
silence is read from the observer's mailbox.

The trace is read from the broker's log at `NATS_JETSTREAM_DLQ_BROKER_LOG` and
parsed by `JetStreamDlqTrace.lean`, the mechanism module the example's live
contract drivers share. A publication frame is paired only with the payload
line that follows it on the same connection, and accepted only when the size
the frame declares agrees with the traced bytes. A delivery is identified by
its raw `$JS.ACK` reply decoding through the acknowledgement-subject grammar to
`DLQ` and `dlq-worker`; the failing delivery is the one whose acknowledgement
address names the configured attempt bound, and its raw reply is the only
subject on which a `+TERM` may appear. The expected failure text is composed
with `JetStreamDlq.failureText` from the body the traced work publication
carries, and the expected attempt count and delay are read from
`JetStreamDlq.policyConfig`, so no fixture value is retyped into the driver.

The wait for the settlement is a setup control: it ends when the exhausted
delivery's `+TERM` is traced. The dead letter is published before that
settlement on the same connection, so by the instant the `+TERM` is traced the
dead letter is either already traced or never published; the wait therefore
never decides whether the dead letter exists, and its absence is reported by
the scenario's own assertion rather than as a watchdog expiry. A missing
subscription, a missing `SUB` control or a run that never settles is a setup
failure, not this scenario's red.

Nothing external is faked: the broker, the LeanIn transport, `pushOps`, the
policy, the runtimes and the clocks are real. The only caller-supplied values
are the example's `policyConfig`, the example's binding over the service
client's publisher, the counted and timed wrapper around the example's
handler, and the observer's two subscriptions.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-dlq-dead-letter-contract` executable target, and runs
`.lake/build/bin/jetstream-dlq-dead-letter-contract` with the broker's port as
its first argument and in `NATS_JETSTREAM_DLQ_PORT`, and the trace's path in
`NATS_JETSTREAM_DLQ_BROKER_LOG`. `-DV` adds the trace and changes no broker
behaviour. The store directory and the broker are removed by the script's exit
trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-dlq/scripts/test.sh dead-letter

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-subject, trace and delivery claims are
scoped to that observed server version. A passing run prints one `PASS` line
and exits `0`. A handler counter other than the configured attempt bound, two
consecutive invocations closer than the delay less the truncation allowance, no
dead letter or more than one, a dead letter whose attempts, failure text or
subject disagree with the example's values, a missing or duplicated `+TERM`, a
`+TERM` that does not follow the dead letter or does not land on the failing
delivery's raw reply, any publication on the failing item's inbox, a `+ACK` on
one of its deliveries, or a run that does not end `.ok .closed` after the close
prints `FAIL` with the observed values and exits `1`.
