# The dedupe store keeps its bound and evicts without disturbing a settlement

### JDP3

- **Actor:** the example's driver process as a library caller running one
  `Policy` over a burst with `capacity := 2`.
- **Boundary (external):** `Policy.run`'s result; the driver's handler counter;
  `Store.size` on the policy value the driver itself constructed (a read-only
  accessor, read after the run, changing no decision); the service connection
  as the `-DV` trace records it.
- **Given:** a fresh broker; the `DLQ` stream and the `dlq-worker` consumer
  ensured through the example's helpers; one observer client and one service
  client; one policy `{ JetStreamDlq.policyConfig with capacity := 2 }` (every
  other field the example's own); five work items on `JetStreamDlq.workSubject`,
  each an encoded `Work` with a distinct body and its own inbox, each carrying
  an `Idempotency-Key` header: `A(k1)`, `B(k2)`, `C(k3)`, `D(k1)`, `E(k3)`.
- **When:** the driver subscribes the five inboxes on the observer and flushes;
  starts `Policy.run` over the example's binding with a counted wrapper around
  `JetStreamDlq.handleDelivery`; waits for the trace's subscription on the
  delivery subject; publishes in the order above, waiting after each
  publication until the count of distinct acknowledged stream sequences rises
  to that item's position (five waits), and records its counter reading after
  `C`, after `D` and after `E`; closes; awaits `.ok .closed`; then reads
  `Store.size policy.store`.
- **Then:** the counter after `C` is 3; after `D(k1)` it is 4 — the oldest
  recorded key was evicted, so the recurring key is handled afresh; after
  `E(k3)` it is still 4 — a resident key settles from the store with no handler
  invocation; `Store.size` is exactly the configured capacity, 2 (never above
  the bound); each of the five deliveries has exactly one complete `+ACK` on
  its own raw `$JS.ACK` reply (including `A`'s), so eviction neither re-settled
  nor changed any earlier delivery's settlement; each of `A`-`D`'s inboxes
  received exactly one `resultText` for its own body and `E`'s inbox received
  nothing (its delivery settled from the store with no publication); the run
  ends `.ok .closed`. **Positive controls:** the counter reaching 4 is the
  affirmative control that eviction happened (a store that never forgot would
  leave it at 3), and the four receipts show the handled deliveries really
  answered.

**Why:** the store promises a bound, not just an optimisation: a decision that
falls off the end is forgotten, so a recurring key is handled afresh, while a
decision still resident settles the delivery without a second invocation. Five
items over three keys with a capacity of two make both behaviours observable in
one burst, and the per-delivery acknowledgements show that forgetting a
decision never disturbs a settlement that already happened.

## Fixture

`JetStreamDlqEvictionContract.lean` is the scenario driver, built as the
non-default `jetstream-dlq-eviction-contract` executable. It connects a
separate setup client, ensures the `DLQ` stream and the `dlq-worker` consumer
through the example's public helpers, and closes it. It then starts an observer
client, subscribes the five item inboxes on it and flushes once, starts a
service client, builds one policy from `{ JetStreamDlq.policyConfig with
capacity := 2 }`, and runs `Policy.run` over the example's own `binding` with a
counted wrapper around `JetStreamDlq.handleDelivery`.

The burst is `A(k1)`, `B(k2)`, `C(k3)`, `D(k1)`, `E(k3)`, published one at a
time on the example's work subject, each with a distinct body, its own inbox
and its own `Idempotency-Key`. With a capacity of two, `C` evicts `k1`, so
`D(k1)` must be handled afresh and recording it evicts `k2`; `E(k3)` is still
resident and must settle from the store without invoking the handler. The
expected counter readings therefore come from the item order and the bound —
three after `C`; four after `D`; still four after `E` — and the expected store
size is the driver's own configured capacity, not a retyped number.

The driver waits after each publication until the count of distinct
acknowledged stream sequences on the service connection reaches that item's
position. Each settlement is published after its handler returned, so the
counter reading taken after the wait is the product's ordered state; the next
item is never published before the previous one settled.

The observer is a second real client of the same process, not a fake. The
transport requests `echo:false` once the server announces protocol 1, so a
connection's own publications are not delivered back to it; the inbox
subscriptions therefore cannot share the service client's connection.

The trace is read from the broker's log at `NATS_JETSTREAM_DLQ_BROKER_LOG` and
parsed by `JetStreamDlqTrace.lean`, the mechanism module the example's live
contract drivers share. A publication frame is paired only with the payload
line that follows it on the same connection, and accepted only when the size
the frame declares agrees with the traced bytes. A delivery is identified by
its raw `$JS.ACK` reply decoding through the acknowledgement-subject grammar to
`DLQ` and `dlq-worker`; each item's delivery is bound by the body its payload
carries, and each of the five stream sequences must be distinct. A delivery's
`+ACK` is read on its own exact raw reply. Each item's expected result is
composed with `JetStreamDlq.resultText` from the body the traced work
publication carries, and each inbox is the driver's own subscription subject,
so no fixture value is retyped into the parser.

The inbox receipt poll waits within a bound for the first four items' receipts,
which both the bounded and the unbounded store produce, and returns the last
reading either way, so a missing receipt — `D`'s on a store that never
forgets — is reported by the scenario's own assertion rather than by the wait.
The duplicate item's silence is read from the trace and from the observer's
mailbox after the run ends.

`Store.size` is the policy's public read-only accessor, called on the value the
driver constructed after `Policy.run` returned; it changes no decision and
inspects no private state.

Nothing external is faked: the broker, the LeanIn transport, `pushOps`, the
policy, the runtimes and the clocks are real. The only caller-supplied values
are the policy configuration (one field overridden from the example's own) and
the counted wrapper around the example's handler.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-dlq-eviction-contract` executable target, and runs
`.lake/build/bin/jetstream-dlq-eviction-contract` with the broker's port as its
first argument and in `NATS_JETSTREAM_DLQ_PORT`, and the trace's path in
`NATS_JETSTREAM_DLQ_BROKER_LOG`. `-DV` adds the trace and changes no broker
behaviour. The store directory and the broker are removed by the script's exit
trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-dlq/scripts/test.sh eviction

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-subject, trace and delivery claims are
scoped to that observed server version. A passing run prints one `PASS` line
and exits `0`. A counter reading other than the item order and bound require, a
store size above the configured capacity, a missing or duplicated `+ACK` on a
delivery's raw reply, an answered item's inbox without exactly one result for
its traced body, any publication on the duplicate item's inbox, or a run that
does not end `.ok .closed` after the close prints `FAIL` with the observed
values and exits `1`.
