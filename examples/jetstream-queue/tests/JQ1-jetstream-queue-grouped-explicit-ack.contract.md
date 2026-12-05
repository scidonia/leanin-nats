# The queue consumer's group reaches the SUB, and each payload is routed to exactly one of two workers and settled once

## JQ1

- **Actor:** a caller driving `Nats.JetStream.Runtime.Push.run` directly for
  the queue example's explicit-ack push consumer: two independent TCP workers
  with `ConsumerConfig.deliver_group = some "s2-workers"`, then a finite batch
  of distinctly tagged payloads; and the same caller running a no-group
  control on a second fresh broker.
- **Boundary:** the caller's public `Push.run` use with real TCP `Push.Ops`,
  observed at the brokers' verbose `SUB`, delivery and `PUB` traces and at the
  caller-supplied handler effects.
- **Given:** a fresh `nats-server` JetStream process with its own temporary
  store; stream `QUEUE` on `queue.work`; durable push consumer `queue-worker`
  on delivery subject `queue.deliver` with explicit acknowledgements and a
  30-second acknowledgement wait; in the grouped phase the consumer names
  `deliver_group = some "s2-workers"` and two clients run the same
  configuration; in the control phase the same consumer configuration names
  `deliver_group = none`.
- **When:** after both worker subscriptions (one in the control phase) are
  established and their post-subscribe flush has succeeded, the caller
  publishes the batch of distinct payloads on `queue.work`.
- **Then:** the trace's parsed `SUB` records on the worker connections name
  `queue.deliver`; the grouped phase's two records carry the exact queue field
  `s2-workers`, and the control phase's single record carries none. In each
  phase, for every published payload, the trace shows exactly one broker
  delivery on exactly one worker connection, with the payload as its complete
  body and a raw `$JS.ACK` reply that decodes to stream `QUEUE` and consumer
  `queue-worker`; exactly one handler invocation records that payload from that
  same worker, with the delivery's raw reply; and exactly one inbound `PUB`
  with the complete body `+ACK` appears on that delivery's exact raw reply
  subject from that same connection. The control phase is evaluated first, so
  its affirmative result stands whatever the grouped phase reports.

### Why

A push consumer configured with a named `deliver_group` routes deliveries only
to members of that group. A subject-only `SUB` matches no member of the named
group and receives no grouped delivery; the queue field binds the consumer
setting to the worker's delivery path. The contract detects the
mismatch through the parsed queue field and through the relation between each
payload's delivery, handler invocation and settlement rather than through
aggregate totals, so a missing delivery, a duplicate delivery, a reply
reconstructed from the parsed address, or an acknowledgement on a different
connection is reported as the relation that failed.

### Fixture

`JetStreamQueueJQ1Contract.lean` is the driver. It runs the queue example's
consumer settings — stream `QUEUE`, work subject `queue.work`, delivery
subject `queue.deliver`, durable consumer `queue-worker`, explicit
acknowledgements — but constructs `Push.Config` from a `ConsumerConfig` so the
configured `deliver_group` is the value the runtime is asked to use. Its
`Push.Ops` is a fresh literal that sets both the subject-only and the
queue-aware subscription routes, the second through the TCP client's
`subscribeWithQueue`; the only fixed input is `nowMs := pure 0`, so no
acknowledgement wait expires during a run. The handler records the payload and
the delivery's raw reply from the worker whose client subscribed, and returns
`.ack`.

Each phase ensures the stream and the durable consumer through the
administration API on a fresh store: `STREAM.INFO` and `CONSUMER.INFO` decide,
and only the server's 404 creates, so a store's existing consumer definition —
including its group — is reused rather than replaced. That is why the control
phase needs its own broker. A worker's readiness is the trace's actual `SUB`
on the delivery subject on its connection plus a successful `Ops.flush` after
that subscription; neither the worker's own output nor the queue field is
readiness. Workers connect one at a time and each subscription is observed
before the next connects, so the worker index binds to one broker connection
without guessing from concurrent trace order.

The batch is published only after the subscriptions and flushes are
established. The wait for its deliveries, handlers and settlements is bounded
well inside the consumer's 30-second acknowledgement wait, and it ends only
when every payload has its delivery, handler and settlement and the observed
counts have been unchanged for four readings, so a late duplicate is still
reported. The trace is parsed per connection: a message header is paired only
with the payload row that follows it on that same connection, a declared size
must agree with the traced body, and the SUB is parsed into subject, optional
queue field and sid rather than searched for a token.

The two brokers are real and isolated: no fake broker or transport is used.
`scripts/test.sh` starts both with `nats-server -a 127.0.0.1 -p -1 -js -DV -sd
<its own temporary store>`, waits for each "Server is ready" line, passes their
ports and trace paths to the driver, and stops and reaps both on every exit
path. `-DV` adds the protocol trace and changes no broker behavior. Each run
uses fresh stores; there is no state carried between runs.

### Running

From the repository root:

    nix develop -c bash examples/jetstream-queue/scripts/test.sh JQ1

The harness prints the observed `nats-server` version and builds only the
existing `JetStreamServicePush` target in `examples/jetstream-service`, which
carries the core and the TCP transport; the driver is compiled and run from
that environment. The observations are scoped to `nats-server: v2.15.3`.

A run prints one line per phase. The control phase prints `PASS` when its
subject-only `SUB`, one delivery, one handler invocation and one raw-reply
`+ACK` per payload hold; the grouped phase prints `PASS` when its two
`s2-workers` SUBs and the same per-payload relation hold. A run prints the
overall `PASS` line and exits `0` only when both phases hold; otherwise it
prints `FAIL`, the observed counts and each failed relation, and exits `1`.
A setup failure — the broker, the administration exchanges, the traced `SUB`,
the post-subscribe flush, or the batch publication — is reported as that
phase's failure rather than as a failed `Then` relation.
