# JetStream dead-letter service

A caller and a worker over a real JetStream broker: the caller publishes one
work item carrying an `Idempotency-Key`, the worker reads it through a durable
push consumer, and a delivery policy decides what happens to it. A duplicate
key settles without a second handler invocation, a raised handler is retried a
bounded number of times, and an exhausted delivery is published on a
dead-letter subject before it is terminated.

The policy is `Nats.JetStream.Service.Policy`, a value beside a
`Nats.JetStream.Service.Binding` rather than a field of it: the binding keeps
its consumer spec, mode, handler, publication surface and refusal reporting,
and the policy wraps the handler and composes `Service.run`. The caller builds
the policy over the binding and runs it where the client exists. Like
`Nats.JetStream.Service`, the policy is outside `Nats.lean`'s import graph.

Both executables reach the broker over the LeanIn transport at `127.0.0.1` on
the port argument, so the broker this example addresses is a local one.

## The executables

| executable | what it does |
| --- | --- |
| `jetstream-dlq-caller [ok\|fail] [payload] [port]` | submits one work item with an `Idempotency-Key`, prints the answer body (`ok`) or the decoded dead letter (`fail`) on stdout, diagnostics on stderr |
| `jetstream-dlq-server [port]` | ensures the `DLQ` stream and the durable `dlq-worker` consumer, then serves push deliveries under the policy until stopped |

The defaults are the mode `ok`, the payload `hello, jetstream` and the port
`4222`; the caller's first argument selects the mode, the second the payload
and the third the port, and an unknown mode exits `2`. The caller's wait is
bounded at five seconds (`answerTimeoutMs`): it exits `0` only when an answer
(`ok`) or a dead letter (`fail`) arrives and decodes before that, and `1` when
a connection, subscription or publication is refused, when the connection ends
first, or when the deadline passes. A server takes only a port, treats an
unparseable argument as the default, prints one ready line naming the stream,
the consumer and its delivery subject, and the dead-letter subject, and exits
`1` on a connect, administration, configuration or handler failure. `Ctrl-C`
stops it.

## One stream and one durable push consumer

The stream is `DLQ`, with subjects `dlq.work.>`, limits retention, no count,
size, age or consumer limit, one replica, file storage, and a zero
`duplicate_window` — which is the server's two-minute default. Acknowledging a
delivery settles the consumer's pending and redelivery state; it does not
delete the stored work, so the broker's store directory keeps the work and the
durable consumer's position.

The consumer is `dlq-worker`: explicit acknowledgement, the `all` delivery
policy, a 30-second acknowledgement wait, unlimited `max_deliver`, filter
`dlq.work.push`, and delivery subject `dlq.deliver.push`. The delivery subject
is deliberately outside the stream's `dlq.work.>` subjects: a delivery
published on a subject the stream captured would be stored as new work.
`max_deliver` is unlimited on purpose — the policy owns the attempt bound by
reading the delivery count from the acknowledgement address, so a server-side
limit would remove the delivery before the policy's bound is reached.

Both are ensured on connect: `STREAM.INFO` and `CONSUMER.INFO` decide, and only
the server's 404 creates. A restart therefore reuses the stream and the durable
consumer and resumes the consumer's position instead of deleting state. It also
means a broker store that already holds them keeps its existing definitions;
use a fresh store to start over after changing a configuration.

## The policy beside the binding

`Nats.JetStream.Service.Policy` adds three decisions to one binding:

- dedupe: a delivery carrying a key the store recorded settles from the store;
- retry: a raised handler is settled `-NAK` after a configured delay, up to a
  configured attempt bound;
- dead letter: at the bound, the delivery is published on the configured
  subject as a `DeadLetter` and then terminated.

A policy is built from a `Config` and run over a binding and a client:
`Policy.new config` creates the policy with an empty store, and
`Policy.run policy binding client` returns the binding's own
`IO (Except (Failure Error) End)`.

| `Config` field | meaning |
| --- | --- |
| `capacity` | the most recorded decisions the dedupe store may hold; must be positive |
| `maxAttempts` | the total deliveries an attempt is bounded by, the first included; must be positive |
| `delayMs` | the delay before a retry's negative acknowledgement, in monotonic milliseconds |
| `key` | a delivery's dedupe key, or `none` when the delivery is not deduped |
| `deadLetter` | the subject an exhausted delivery's dead letter is published on |

A zero `capacity` or `maxAttempts`, or a binding whose `spec.delivery.ackPolicy`
is not `.explicit`, is `.error (.invalidConfiguration …)` before any transport
call; the non-explicit refusal carries the message `the delivery policy requires
explicit acknowledgement`. `run` then calls `Service.run`, whose own mode
validation also precedes transport.

### Dedupe

`Config.key` reads a delivery's key. A delivery whose key has no recorded
decision is handled, and the settlement the handler decided (`.ack` or
`.term`) is recorded before that settlement is handed to the runtime. `.nak`
and `.working` are not terminal and are not recorded — the delivery is
expected again — and a delivery with no parsed acknowledgement address is
never recorded, because the runtime cannot settle it. Under explicit
acknowledgement a handler's `.working` outcome passes through as a nonterminal
`+WPI`, so the redelivery carrying the same key reaches the handler again and a
later terminal `.ack` or `.term` records the decision; retry and dead-letter
attempt accounting remains the acknowledgement address's delivery count, with
the dead letter published before `+TERM`. A delivery with no key records
nothing.

A later delivery carrying a recorded key settles with the recorded outcome and
reaches neither the handler nor the dead-letter path.

The promise is exact and bounded. Two deliveries carrying the same key that
are in flight at the same time may both reach the handler: the store lookup
and the handler run are separate critical sections, and the handler never runs
inside the store's mutex.

The store holds at most `capacity` decisions, newest first. Recording a key
drops an earlier entry for that key, puts the new decision first, and keeps at
most `capacity` entries, so eviction forgets the oldest recorded decision
first. A duplicate settles without touching the log, so recording does not
refresh recency: the order is first-in, first-out by record time, not
least-recently-used. Eviction forgets a decision; it never rewrites a surviving
one and never re-settles a delivery that was already settled. The bound and the
preservation are the theorems `Log.record_lookup_self`,
`Log.record_lookup_other` and `Log.record_bounded` in
`Nats/JetStream/Service/Policy/Invariants.lean`, which the runtime module
deliberately does not import.

The example's key is the first UTF-8 value of the `Idempotency-Key` header; a
value that is not text is not a key. The key is deliberately not the server's
`Nats-Msg-Id`: with a zero `duplicate_window` the server would collapse two
publications carrying the same message id inside its two-minute window, and
the duplicate the service is supposed to settle from its store would never be
delivered. A caller-named header is not the server's dedupe id, so both
publications are stored and both are delivered.

### Retry and dead letter

A handler that raises is the failure report; the policy renders it with
`toString`, exactly as the push runtime renders a raised handler. The
delivery's attempt count is its acknowledgement address's `delivery` field,
which the server starts at 1 and increments on each redelivery, so no second
counter can disagree with it and the bound survives a restart of the service
process.

While the count is below `Config.maxAttempts` the policy sleeps
`Config.delayMs` and settles `.nak`, so the server's redelivery — and its
settlement — is delayed by that amount. At the bound it publishes a
`DeadLetter` on `Config.deadLetter` through the binding's own `publish`
surface and then settles `.term`: the work was not done, so the delivery is
neither acknowledged nor redelivered. The publication is awaited before the
settlement is returned, so the dead letter precedes the `+TERM` on the same
connection.

`maxAttempts` counts the total deliveries, the first included: `3` allows
three handler invocations and two retries, which is what the example configures
alongside a 50 ms delay. The delay is spent while the delivery is pending, so
`delayMs` must stay well below the consumer's acknowledgement wait; the
example's 50 ms sits under a 30-second wait. The consumer's `max_deliver` is
unlimited for the same reason the bound lives in the policy: a server-side
limit would remove the delivery before the policy's bound is reached.

A refused dead-letter publication reports through `Binding.onRefused` and then
raises: under the explicit acknowledgement the push runtime settles that
delivery `-NAK` and ends the run with a handler failure, so the delivery is
left for redelivery rather than terminated unrecorded, and no key is recorded
for it.

A raised handler with no parsed acknowledgement address has nothing to settle
against: the policy re-raises it unchanged and attempts no retry or dead
letter.

The retry and dead-letter decisions are keyed on the delivery, not on the
dedupe key: a delivery without a key is still retried and dead-lettered. A
keyed delivery that is dead-lettered records `.term`, so a later delivery with
that key settles from the store instead of being handled again.

The dead letter is the policy's `DeadLetter` payload, a JSON object:

```json
{"subject": "dlq.work.push", "failure": "the example failed the delivery for 7 x 3 = 21", "attempts": 3}
```

`subject` is the delivered subject, rendered as its UTF-8 text; a subject
whose bytes are not UTF-8 is rendered as the fixed placeholder
`<a subject that is not UTF-8 text>` rather than panicking or dropping the
field. `failure` is the raised handler's text, and `attempts` is the failing
delivery's count. `DeadLetter.ofJson?` refuses a member of the wrong type
rather than defaulting it.

## The work payload

A delivery carries two addresses, and neither is a route back to the caller:
its own `subject` is where the stream stored the work, and its `reply` subject
is the acknowledgement address the runtime settles on. The caller's inbox
travels in the payload:

```json
{"reply": "_INBOX.jetstream.dlq.<tick>", "body": "<text>", "fail": false}
```

`fail` is optional and defaults to `false`. A member of the wrong type is a
decode error rather than a default, so a payload that cannot be answered is
not guessed at. A delivery that is not this payload is terminated (`+TERM`)
rather than acknowledged: there is nothing to answer, and leaving it unsettled
would redeliver it forever.

For an accepted work item the handler returns `Reply.answer` carrying `dlq:`
followed by the body, on the inbox the payload names, with `.ack`. The policy
publishes that answer and only then settles the delivery; a refused answer
publication reports through `onRefused`, settles `.nak` and records no key, so
the work is redelivered rather than deduped as answered.

## The route through the example

The server builds a `Service.Binding` from `dlqSpec` and runs it under the
policy with `Policy.run`. The binding's delivery configuration — explicit
acknowledgement, a 30-second `ackWait`, and `none` for `maxDeliver` and
`maxAckPending`, which the delivery engine reads as unlimited and as no finite
bound — is the worker's own copy, written in monotonic milliseconds. The
administered consumer is written separately: its `ack_wait` is nanoseconds,
and it omits `max_deliver` and `max_ack_pending`, leaving the server's
defaults (unlimited deliveries; the stream limit or 1000 outstanding
acknowledgements) in place. The two route fields, `deliverSubject` and
`deliverGroup`, are read from the administered consumer instead, so those two
cannot drift; a change to any of the other delivery settings has to be made in
both places. The mode is `.push pushOps none`: the
in-flight window is unset, so every accepted delivery is dispatched as soon as
it is read and answers and settlements follow handler completion, not delivery
order. The handler is `handleDelivery`, and the publication surface is the
client's own `publish`, which accepts any subject — so the policy's dead letter
travels through it too. `onRefused` prints the subject and the transport's
error on stderr.

The server connects, ensures the stream and the consumer, prints its ready
line, and serves until the run ends. A clean end exits `0`; a failed connect, a
failed `STREAM.INFO`, `CONSUMER.INFO` or `CREATE`, an invalid policy
configuration, or a push-runtime failure prints a diagnostic on stderr and
exits `1`. `Policy.run` reads this binding's push mode, so the pull-failure
branch cannot be reached from the example; it is still handled and reported.

## Running it by hand

The commands run from the repository root unless a step says otherwise, and
they expect the flake's shell, which supplies `nats-server`.

1. Start a JetStream broker with a store directory of its own. The directory is
   created first and is where the stream and the durable consumer live, so
   removing it starts over:

   ```bash
   store="$(mktemp -d)/jetstream-dlq-store"
   mkdir -p "$store"
   nix develop -c nats-server -a 127.0.0.1 -js -sd "$store"
   ```

   The `-a` flag keeps the listener on loopback, which is where the executables
   connect; the broker listens on `4222` and prints `Server is ready`; leave it
   running.

2. Build the package from its own directory. It fetches the core and the LeanIn
   transport by path, so nothing needs installing:

   ```bash
   cd examples/jetstream-dlq
   nix develop -c lake build
   ```

   The default targets are the caller and the server.

3. In another terminal, start the service. It prints one line naming the
   stream, the consumer, its delivery subject and the dead-letter subject,
   then waits:

   ```bash
   cd examples/jetstream-dlq
   nix develop -c ./.lake/build/bin/jetstream-dlq-server
   ```

   The only argument is the port; the default is `4222`.

4. In a third terminal, submit work. With `ok` the caller prints the answer
   body on stdout:

   ```bash
   cd examples/jetstream-dlq
   nix develop -c ./.lake/build/bin/jetstream-dlq-caller ok "7 x 3 = 21"
   # dlq:7 x 3 = 21
   ```

   With `fail` it submits work the handler raises for and prints the dead
   letter once the policy has exhausted the retries:

   ```bash
   cd examples/jetstream-dlq
   nix develop -c ./.lake/build/bin/jetstream-dlq-caller fail "7 x 3 = 21"
   # dead letter: 3 attempt(s); the example failed the delivery for 7 x 3 = 21
   ```

   Each run names its own inbox and key from the monotonic clock
   (`_INBOX.jetstream.dlq.<tick>` and `dlq-<tick>`), so two runs do not share
   either.

5. Stop the service and the broker. Restarting the server against the same
   store directory reuses the `DLQ` stream and the `dlq-worker` consumer and
   resumes the consumer's position: the stream is not deleted. The dedupe
   memory does not survive a restart — a new process constructs a new `Policy`,
   whose store starts empty. A dead letter is published, not retained by this
   example: the dead-letter subject is outside the stream's subjects, so
   nothing stores it.

## The isolated scenarios

`scripts/test.sh` runs one scenario without a broker of your own: it builds the
package, starts `nats-server` on a kernel-chosen loopback port with JetStream
enabled and a temporary store directory, builds the selected driver's
executable by name, and removes the broker and the store on exit. The broker
always runs with `-DV`, which adds the protocol trace the drivers read and
changes no broker behaviour; the trace path is passed in
`NATS_JETSTREAM_DLQ_BROKER_LOG` and the port in `NATS_JETSTREAM_DLQ_PORT`.

The four drivers are library callers, not the command-line server: each
connects its own setup client to ensure the stream and consumer through the
example's helpers, opens an observer connection for the subjects it checks (a
connection's own publications are not delivered back to it because the
transport asks for `echo:false`), and runs `Policy.run` in-process over the
example's own binding with the handler replaced by a counted — and, for the
dead-letter scenario, timed — wrapper around `handleDelivery`. Each parses the
broker's trace: a publication is paired only with the payload line that follows
it on the same connection and accepted only when the size the frame declares
agrees with the traced bytes, and a delivery is identified by its raw `$JS.ACK`
reply decoding to `DLQ` and the scenario's consumer name (`dlq-worker` in
JDP1–JDP3, `jdp4-working-worker` in JDP4).

The drivers are non-default `lean_exe` targets: they import
`JetStreamDlqTrace`, the trace helper no default target builds, so the harness
builds the selected one by name.

From the repository root:

```bash
nix develop -c bash examples/jetstream-dlq/scripts/test.sh duplicate
nix develop -c bash examples/jetstream-dlq/scripts/test.sh dead-letter
nix develop -c bash examples/jetstream-dlq/scripts/test.sh eviction
nix develop -c bash examples/jetstream-dlq/scripts/test.sh policy-boundary
```

No argument is `duplicate`; the selector is one of `duplicate`, `dead-letter`,
`eviction` or `policy-boundary`, and anything else exits `2`. A passing run
prints the broker's
version line and one `PASS` line naming the scenario, and exits `0`; a failed
check prints `FAIL` with the observed values and exits `1`. A failure before
the checks — a failed build, a broker that never reports its port, or a missing
driver — exits nonzero without a `PASS` line.

The four selectors are registered in the workspace gate: `scripts/check.sh`
builds this package and runs JDP1–JDP4 as live steps (the sandboxed check
skips them). A focused run is still available:

| scenario | what a passing run shows |
| --- | --- |
| JDP1, duplicate | with two deliveries carrying the same `Idempotency-Key`, the handler runs once, both deliveries receive a complete `+ACK` on their own raw reply, the first item's inbox receives exactly one `dlq:` result for its traced body, the duplicate's inbox receives nothing, and the run ends `.ok .closed` |
| JDP2, dead letter | a failing item is handled exactly `maxAttempts` (3) times, consecutive invocations are at least `delayMs` apart less a 5 ms truncation allowance, exactly one `policy.dlq` publication carries `attempts` 3, the composed failure text and `dlq.work.push`, it precedes the only `+TERM` on the failing delivery's raw reply, no `+ACK` or inbox result appears for the item, and the run ends `.ok .closed` |
| JDP3, eviction | with capacity two and the burst `A(k1)`, `B(k2)`, `C(k3)`, `D(k1)`, `E(k3)`, the handler count is 3 after `C` and 4 after `D` (the oldest decision was evicted) and still 4 after `E` (a resident key settles from the store), `Store.size` is exactly 2, all five deliveries get their own `+ACK`, `A`–`D` receive one result each and `E` none, and the run ends `.ok .closed` |
| JDP4, policy boundary | the explicit working/dedupe phase delivers a keyed item whose first handler invocation returns `.settle .working`: exactly one `+WPI` and no `+ACK` land on its raw reply, the broker redelivery reaches handler invocation 2, which answers `.answer` with `.ack` after the result publication and records the key, so a later same-key item settles from the store without a handler invocation; the dead-letter control handles a failing item three times, publishes one `DeadLetter` with `attempts` 3 then `+TERM`; and non-explicit bindings are refused before any `SUB` with the exact policy message |

## Scope of the broker evidence

The scenarios' broker evidence is limited to a local `nats-server` v2.15.3
started with JetStream enabled, one replica, a loopback listener and a
temporary store directory. They say what that build and that store did in
those runs, not what another broker version, a cluster, a different retention
or replication configuration, or a proxy will do, and they are not delivery
guarantees. These are scenario observations, not rate measurements: no
redelivery, breach or hang rates are measured.

Two boundaries follow from what the drivers do. Each publishes one item at a
time and waits for its settlement before publishing the next, so the duplicate
scenario observes the sequential dedupe promise; two same-key deliveries in
flight at once are the documented boundary in `Policy.lean`, not observed
here. And the drivers run the policy over the example's binding in-process;
they do not exercise the two command-line executables or their argument
handling.

## See also

- `JetStreamDlqSupport.lean` for the work payload, the stream and consumer
  configurations, the `Idempotency-Key` reader, the failure text, and the
  administration exchanges that ensure the stream and consumer.
- `JetStreamDlqWorker.lean` for the binding, the delivery spec, the policy
  configuration, the handler, and the serving entry point with its exit codes.
- `JetStreamDlqCaller.lean` for the two submits, the inbox and key each run
  names, the bounded wait, and the answer and dead-letter reporting.
- `JetStreamDlqTransport.lean` for the LeanIn operations the push runtime is
  parameterized over and the settlement bodies they publish on a delivery's raw
  reply subject.
- `Nats/JetStream/Service/Policy.lean` for the policy itself: the configuration,
  the store, the dedupe, retry and dead-letter decisions, and their documented
  boundaries.
- `Nats/JetStream/Service/Policy/Model.lean` for the bounded dedupe log and the
  `DeadLetter` wire payload, and
  `Nats/JetStream/Service/Policy/Invariants.lean` for the bound and
  preservation theorems the runtime does not import.
- `Nats/JetStream/Service.lean` for the binding, its settlement mapping, and
  the promise boundary the policy composes.
- `examples/jetstream-dlq/tests/` for the four scenarios described above.
- `examples/jetstream-service/README.md` for the plain binding without a
  policy — the push and pull routes, the delivery configuration each binding
  carries, and the answer-before-settlement order.
