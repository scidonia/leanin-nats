# JetStream service

A caller and two workers over a real JetStream broker: the push worker receives
work through a durable push consumer, the pull worker asks for work through a
durable pull consumer, and both store the work in one stream and answer on the
inbox each work payload names.

The caller publishes once per work item and receives the application result on
its own inbox. It never reads from the stream: the worker that filters its work
subject does. It does not create the stream either — a server ensures `SERVICE`
and its consumer before it serves — so start a service before the first submit:
a submit with no stream to store it is refused rather than retained, and the
caller reports that nothing was subscribed to store the publication and exits
`1`.

All three executables reach the broker over the LeanIn transport at `127.0.0.1`
on the port argument, so the broker this example addresses is a local one.

## The executables

| executable | what it does |
| --- | --- |
| `jetstream-service-caller <push\|pull> [payload] [port]` | submits one work item on the mode's work subject, prints the service's result body on stdout, diagnostics on stderr |
| `jetstream-service-push-server [port]` | ensures the stream and the durable push consumer, then serves push deliveries until stopped |
| `jetstream-service-pull-server [port]` | ensures the stream and the durable pull consumer, then fetches and serves work until stopped |

The port defaults to `4222`. The caller's first argument selects the mode and
with it the work subject; the second is the payload (default `hello,
jetstream`) and the third the port. An unknown mode or a missing mode exits `2`;
the caller exits `0` only when both the storage acknowledgement and the result
arrived, and `1` otherwise. A server reports a connection, administration or
runtime failure on stderr and exits `1`. A pull server whose broker connection
ends abruptly reports that cause on stderr and exits nonzero, which the
failure-only JS4 scenario observes. These command-line executables use the
default `$JS.API` API root and default fetch route; the library-caller JS5
scenario configures `apiPrefix` on its bridge and setup/fetch helpers.

## One stream, two durable consumers

The stream is `SERVICE`, with subjects `service.work.>`, limits retention, no
count, size or age limit, and file storage, so the broker keeps the work and
the durable consumers' positions for as long as its store directory exists.

A consumer's delivery mode is part of the consumer, not of the stream, so the
one stream carries two durable consumers:

- `push-worker` filters `service.work.push` and names the delivery subject
  `service.deliver.push`. The server pushes each delivery there, and the worker
  holds a subscription on it. The delivery subject is deliberately outside the
  stream's `service.work.>` subjects: a delivery published on a subject the
  stream captured would be stored as new work, and the consumer would read its
  own output.
- `pull-worker` filters `service.work.pull` and has no delivery subject, so
  nothing arrives until the worker asks for a batch. Its `max_waiting` is `4`,
  described below.

Both consumers use explicit acknowledgement, the `all` delivery policy and a
30-second acknowledgement wait. Each mode's work subject is its consumer's
filter, so a submission reaches exactly one of the two workers, and only while
that mode's server is serving. Each worker's binding carries its own copy of
that delivery configuration — `ackPolicy`, `ackWait`, `maxDeliver` and
`maxAckPending` — and nothing derives it from the administered consumer, so a
change to one of those four values has to be made in both places.

A server ensures the stream and its consumer before serving: `STREAM.INFO` and
`CONSUMER.INFO` decide, and only the server's 404 creates. A restart therefore
reuses the stream and the durable consumer and resumes the consumer's position
instead of deleting state. It also means a broker store that already holds them
keeps its existing definitions; use a fresh store to start over after changing
a configuration.

## The work payload

A delivery carries two addresses, and neither is a route back to the caller:
the delivery's `subject` is where the stream stored the work, and its `reply`
subject is the acknowledgement address the worker settles on. The answer
therefore travels in the payload:

```json
{"reply": "_INBOX.jetstream.service.<tick>", "body": "<text>"}
```

The caller subscribes the inbox it names, with a tick so two runs do not share
one, and every result is published on exactly that inbox. A payload member of
the wrong type is a decode error rather than a default, and a delivery that is
not this payload is terminated (`+TERM`) rather than acknowledged: there is
nothing to answer, and leaving it unsettled would redeliver it forever.

## The push service

The consumer's `deliver_subject` means the server sends deliveries; the worker
does not fetch. The worker builds a `Service.Binding` from `pushSpec` — the
delivery configuration, plus the delivery subject and queue group read from
`pushConsumer` — and runs it with `Service.run` in push mode with the in-flight
window unset. This consumer names no queue group and configures no window, so
the binding subscribes to the delivery subject with no queue group and no cap
on concurrent handlers. A consumer that named a queue group would be
subscribed as that group, and a mode that set a window would hold at most that
many handler invocations and publish every settlement in consumer-delivery
order; the example's own consumer and mode set neither.

The binding adds no delivery engine of its own: it forwards the delivery
configuration to the push runtime, which owns reading the subscription,
dispatching each delivery to its own task, and publishing the handler's outcome
as that delivery's settlement. This consumer configures neither flow control
nor heartbeats, so deliveries are the whole of what the worker's subscription
carries.

For each delivery the handler decodes the work payload and returns
`Reply.answer` carrying `push:` followed by the body on the payload's inbox.
The binding awaits that publication inside the handler and only then hands the
handler's `.ack` to the runtime, which publishes `+ACK` on the delivery's own
acknowledgement address. The answer therefore precedes its own delivery's
settlement. The order is per delivery: with the window unset, every accepted
delivery is dispatched as soon as it is read, so a slow handler delays only its
own delivery, and answers and settlements follow handler completion rather than
delivery order.

A refused result publication is reported through `onRefused` — the example
prints the inbox and the transport's error on stderr — and settles that
delivery `-NAK`. The consumer then delivers the same stored message again: the
same stream sequence, a new delivery. The retry runs the same receive and
settlement path, publishes the result on the same payload inbox, and only then
is that delivery acknowledged. The retry is the consumer's redelivery of an
unsettled message: the work payload has no retry field, and the push server
takes only a port and exposes no failure or retry switch.

The binding promises a settlement under explicit acknowledgement, which both
example consumers use, and under an ungrouped push `.all` binding with
`maxAckPending := none`: `.ack` publishes `+ACK`, a handler that raises or a
refused result settles `-NAK`, `.term` publishes `+TERM` (a delivery that is
not work is settled this way), and `.working` publishes `+WPI` on the delivery's
exact raw reply after the handler and after any answered result as a
nonterminal settlement whose redelivery reaches the handler again. Under push
`.all`, `.working` and `.nak` keep a sequence nonterminal in the completion
frontier and withhold later cumulative acknowledgements until a redelivery
decides terminally, while `.term` drains them; a finite push window publishes
every settlement in consumer-delivery order. An ungrouped push `.none` binding
with `maxAckPending := none` is dispatch-only, and a handler asking for
`.working` there returns `.error (.unsupportedOutcome .working)` before any
result or settlement publication. The binding refuses grouped non-explicit
policies, `.flowControl` push, a `.none` or `.all` push binding with a finite
`maxAckPending`, and a non-explicit pull binding before any transport call; a
grouped explicit binding remains supported. A raw `Msg.reply` publication or
`AckKind.inProgress` remains the escape hatch where the binding refuses and is
not library-managed there.

## The pull service

The pull consumer has no delivery subject, so work arrives only in answer to a
fetch. The worker builds a `Service.Binding` from `pullSpec` — the delivery
configuration alone, because the pull mode reads neither a delivery subject nor
a queue group — and runs it with `Service.run` in pull mode with a window of one
(`pullWindow`) and a deadline of the current time plus 60 seconds
(`pullHorizonMs`). The pull runtime keeps that one item in flight, issues one
fetch at a time for the window's free capacity, and the handler returns
`Reply.answer` carrying `pull:` followed by the body on the payload's inbox. A
window slot is held until the handler has returned and its settlement
publication has completed, so the next fetch starts only after the previous
item is settled; the answer publication likewise precedes that delivery's
`+ACK`. A refused result publication is reported through `onRefused` and
settles `-NAK`. What the consumer then does — the redelivery of the same stored
message and the retry's result — is documented for the push route, which is the
one the refused-result scenario observes; this route is not covered by a
scenario.

The fetch's `batch` is that free capacity, so a window of one asks the server
for exactly one delivery and the request completes as soon as that delivery
arrives. That is deliberate: the fetch returns when it holds the requested
count or the request ends, so a larger batch would hand an item to a handler
only once the batch completed. With a larger window a lone item could sit in a
partly filled batch until the batch filled or the request expired at the loop's
deadline, trading single-item latency for more work admitted per request. The
window, not the consumer's `max_waiting`, is what bounds this worker: with one
worker, one item is handled at a time.

`max_waiting` is `4`, and it bounds something else: the number of pull requests
the server may hold waiting for this consumer. The pull runtime issues one fetch
at a time, so the value does not pace it and does not increase handler
concurrency; it caps a burst of waiting requests, such as one from another
process sharing the durable consumer, at the server.

A pull loop runs against an absolute deadline of 60 seconds (`pullHorizonMs`)
and then ends by draining the work it already accepted. The service starts a
fresh loop with a new horizon, and because the durable consumer's position is
on the server, the handover loses no work. In the observed JS4 path, the local
broker is killed while the pull server is connected; the server prints
`the peer closed the connection` on stderr and exits `1`. The runtime's
causeless end is produced by a caller-owned connection close (`Connection.close`,
which closes the core `Session`), which the serving path does not call, so the pull
command-line service has no clean stop to report.

## Running it by hand

The commands run from the repository root unless a step says otherwise, and
they expect the flake's shell, which supplies `nats-server`.

1. Start a JetStream broker with a store directory of its own. The directory is
   created first and is where the stream and the durable consumers live, so
   removing it starts over:

   ```bash
   store="$(mktemp -d)/jetstream-service-store"
   mkdir -p "$store"
   nix develop -c nats-server -a 127.0.0.1 -js -sd "$store"
   ```

   The `-a` flag keeps the listener on loopback, which is where the executables
   connect; the broker listens on `4222` and prints `Server is ready`; leave it
   running.

2. Build the package from its own directory. It fetches the core and the LeanIn
   transport by path, so nothing needs installing:

   ```bash
   cd examples/jetstream-service
   nix develop -c lake build
   ```

   The default targets are the caller and the two servers.

3. In another terminal, run the service for the mode you will submit to. It
   prints one line naming the stream, the consumer and, for the pull worker, its
   window and `max_waiting`, then waits:

   ```bash
   cd examples/jetstream-service
   nix develop -c ./.lake/build/bin/jetstream-service-push-server
   ```

   Replace the executable with `jetstream-service-pull-server` for the pull
   mode. The only argument is the port; the default is `4222`.

4. In a third terminal, submit one payload. The caller prints the result body
   on stdout:

   ```bash
   cd examples/jetstream-service
   nix develop -c ./.lake/build/bin/jetstream-service-caller push "7 x 3 = 21"
   # push:7 x 3 = 21
   ```

   The pull service answers `pull:7 x 3 = 21`. The submit holds for five
   seconds and prints the result only when the stream acknowledged storing the
   work *and* the service answered on the payload's inbox; a result on its own
   does not excuse a missing storage acknowledgement, and a storage
   acknowledgement on its own is not a result.

5. Stop the service and the broker. A broker that ends the connection abruptly
   is not a graceful service stop: the pull server reports the transport cause
   on stderr and exits nonzero, as JS4 observes after it sends the broker
   `SIGKILL`. Restarting them against the same store directory reuses the stream
   and the durable consumer, and the consumer resumes from where it left off.

A caller that reaches its five-second deadline reports the timeout and exits
`1`. The caller closes its connection when the submit ends, so the inbox it
named is no longer subscribed.

## The isolated scenarios

`scripts/test.sh` runs one scenario without a broker of your own: it builds the
package, starts `nats-server` on a kernel-chosen loopback port with JetStream
enabled and a temporary store directory, runs the selected driver, and removes
the broker, its log and the store on exit. JS1, JS2, JS3, JS5 and JSB1–JSB6 run
the broker with its verbose protocol trace enabled and their drivers read
publications, deliveries and settlements from it, so an acknowledgement is
checked as a complete body. JS5 additionally runs its broker with
`jetstream { domain: JS5DOM }` and passes `NATS_JETSTREAM_SERVICE_BROKER_LOG`
to the driver, which parses the trace to bind the configured API and fetch
subjects and a default-prefix control. The example's `TransportBridge.Config`
carries `apiPrefix : Nats.JetStream.ApiPrefix := .default` and passes it to the
LeanIn `Client.Config`; JS5 sets it to `$JS.JS5DOM.API` while the default
selectors leave it unset. JS4 parses no trace: the harness passes
its broker's process id to the driver, which waits for the pull server's ready
line, sends the broker `SIGKILL`, and then checks only the child's exit status
and stderr.

From the repository root:

```bash
nix develop -c bash examples/jetstream-service/scripts/test.sh JS1
nix develop -c bash examples/jetstream-service/scripts/test.sh JS2
nix develop -c bash examples/jetstream-service/scripts/test.sh JS3
nix develop -c bash examples/jetstream-service/scripts/test.sh JS4
nix develop -c bash examples/jetstream-service/scripts/test.sh JS5
```

No argument is `JS1`; the selector is one of `JS1`–`JS5` or `JSB1`–`JSB6`, and
anything else exits `2`. A passing run prints the broker's version line and one
`PASS` line naming the scenario, and exits `0`; a completed scenario whose
contract assertion fails prints `FAIL` with the observed values and exits `1`. A
failure before the checks — a failed build, a broker that never reports its
port, or a missing driver — exits nonzero without that summary.

| scenario | what a passing run shows |
| --- | --- |
| JS1, push completion | the result publication on the inbox the work payload named carries `push:` followed by that payload's body, it precedes the `+ACK` on that delivery's exact acknowledgement reply, and the push consumer's acknowledgement floor reaches the delivered stream sequence |
| JS2, pull bounded window | every pull request on `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker` asks for a batch of 1; two concurrent submissions each receive `pull:` followed by their own body on their own inbox; the worker never holds more than one delivery unsettled; and the broker describes `pull-worker` with `max_waiting` 4 and no delivery subject, while the same run's `push-worker` reports `service.deliver.push` |
| JS3, failed-handler redelivery | the first delivery's acknowledgement reply receives the complete body `-NAK`, the same stream sequence is delivered again, exactly one result publication follows the retry on the payload's inbox, and it precedes the `+ACK` on the retried delivery |
| JS4, pull failure exit | the pull server prints its ready line for the broker's port; after the driver sends the broker `SIGKILL`, the child exits nonzero and its stderr carries the transport-end diagnostic whose cause is exactly `the peer closed the connection` |
| JS5, domain API prefix | a bridge and setup helpers configured with `$JS.JS5DOM.API` ensure `SERVICE` and both durable consumers under configured `STREAM.INFO`/`STREAM.CREATE`/`CONSUMER.INFO`/`CONSUMER.CREATE` subjects; the push binding subscribes the unchanged `service.deliver.push`, answers on the payload inbox and settles on the delivery's exact raw reply; the pull binding's `CONSUMER.MSG.NEXT.SERVICE.pull-worker` request is traced under `$JS.JS5DOM.API.` and mapped to `$JS.API...`, and both bindings settle `+ACK` after the result; a same-run default-prefix control fetches `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker` with an equal request body; data and delivery subjects stay unprefixed and acknowledgement parsing binds only stream, consumer and positive sequence with no domain-token form claim |
| JSB1, binding order | for each answered delivery, push and pull alike, exactly one result arrives on the inbox its payload named, before exactly one `+ACK` on that delivery's raw reply on the service connection; the `.settle .term` item receives exactly one `+TERM` and no result; and both runs end `.ok .closed` |
| JSB2, grouped and bounded push | the grouped consumer's traced `SUB` carries its queue group and six deliveries settle once each; the ungrouped consumer's `SUB` carries no group and its slow-handler burst peaks at exactly the configured two concurrent handlers |
| JSB3, grouped non-explicit refusal | for `.all`, `.none` and `.flowControl`, `Service.run` and direct `Push.run` return the exact typed refusal before any transport call, the refused subject has no traced `SUB`, and the handler is never invoked; a grouped explicit control's `SUB` carries its group and its delivery settles `+ACK` on its exact raw reply |
| JSB4, ungrouped push `none` | a Service push `.none` run and a direct `Push.run` `.none` run invoke the handler once with no settlement publication and end cleanly, while an explicit push control's delivery receives `+ACK` on its raw reply; push `.none` with a finite `maxAckPending` is refused by both routes with no `SUB`, and Service pull `.none` is refused before any `$JS.API.CONSUMER.MSG.NEXT` fetch while an explicit pull control fetches batch 1 and settles `+ACK` |
| JSB5, ungrouped push `all` | a finite-window push `.all` phase holds the first handler while the second returns `.ack`; the trace shows the first delivery's `+ACK` before the second and the consumer's acknowledgement floor at the higher sequence; Service `.flowControl`, Service and Push `.all` with finite `maxAckPending`, Push `.flowControl` with finite `maxAckPending`, and Service pull `.all`/`.flowControl` all return the exact refusal with no `SUB` or fetch, beside explicit push and pull controls |
| JSB6, working settlements | explicit push, push `.all` and explicit pull `.working` publishes exactly one `+WPI` and no `+ACK` on the first raw reply, the redelivery of the same stream sequence reaches the handler and settles `+ACK`, a bounded window places the first work's `+WPI` before the later `+ACK`, and push `.all` withholds the later cumulative `+ACK` until the working sequence settles; push `.none` refuses `.working` through both `.settle` and `.answer` as `.unsupportedOutcome .working` with one handler invocation, no result publication and no settlement |

### The binding scenarios

JSB1–JSB6 are library-caller scenarios rather than command-line server
scenarios: each driver binds a `Nats.JetStream.Service` value itself (JSB3–JSB5
also invoke `Runtime.Push` directly) and runs it against the harness broker. All
six drivers import the binding module, which no default target builds, so each
is a non-default `lean_exe` target in `lakefile.toml`; the harness builds the
selected executable by name and runs that built executable instead of the driver
source. All six parse the broker's trace, so their broker runs with `-DV`, which
adds the trace and changes no broker behaviour:

```bash
nix develop -c bash examples/jetstream-service/scripts/test.sh JSB1
nix develop -c bash examples/jetstream-service/scripts/test.sh JSB2
nix develop -c bash examples/jetstream-service/scripts/test.sh JSB3
nix develop -c bash examples/jetstream-service/scripts/test.sh JSB4
nix develop -c bash examples/jetstream-service/scripts/test.sh JSB5
nix develop -c bash examples/jetstream-service/scripts/test.sh JSB6
```

JSB1 checks the binding's result-before-`+ACK` order for a push delivery and a
pull delivery, the push `.settle .term` item's `+TERM` with no result on its
named inbox, and each run's `.ok .closed` end. JSB2 checks two push phases
through the example's own `pushOps`: a grouped consumer's traced `SUB` carries
its queue group with six deliveries settled once each, and an ungrouped
consumer bound with a window of two peaks at exactly two concurrent handler
invocations. JSB3 pins the grouped non-explicit refusals and the grouped
explicit control; JSB4 pins ungrouped push `.none` dispatch-only behavior, the
finite-`maxAckPending` push refusals and the pull `.none` refusal; JSB5 pins the
ungrouped push `.all` cumulative order and the unsafe-policy refusals; and JSB6
pins `.working` exposure, redelivery, order and the push `.none` refusal. JSB1
and JSB2 are focused selectors outside the workspace gate; JSB3–JSB6 are
registered gate steps in `scripts/check.sh` alongside JS1–JS5.

## Scope of the broker evidence

The runtime loops' own evidence is separate: `NatsTest/JetStream/RuntimePush.lean`,
`RuntimeFlow.lean` and `RuntimePull.lean` drive scripted fake operations and a
check-supplied clock. They exercise selected loop paths but do not prove generic
runtime IO completion or settlement, a broker acknowledgement or a delivery
guarantee. JS1–JS5 and JSB1–JSB6 remain separate `nats-server` v2.15.3 broker
observations. JS5's domain-configured server also accepts `$JS.API` on its
default account, so the contract binds the configured connections' traced
`$JS.JS5DOM.API...` setup and fetch subjects and pairs them with a same-run
default-prefix fetch control on `$JS.API...`; the observed domain push and pull
acknowledgement replies parsed as the 9-token v1 `$JS.ACK...` form, so no
domain-token acknowledgement shape is claimed. `Nats.JetStream.Submit` is model-checked in
`NatsTest/JetStream/Submit.lean`. The LeanIn submit adapter is not an advertised
route; JS1–JS3 exercise its `submit` path through `JetStreamServiceCaller` under
this service's local `nats-server` v2.15.3 scenarios — service-composition
coverage, not a dedicated adapter-package broker contract.

The eleven scenarios' broker evidence is limited to a local `nats-server` v2.15.3
started with JetStream enabled, one replica, a loopback listener and a temporary
store directory; JS5 runs with `jetstream { domain: JS5DOM }` and `-DV`, and JS4
additionally ends that broker with `SIGKILL` while the pull
server is connected. They say what that build and that store did in those runs,
not what another broker version, a cluster, a different retention or
replication configuration, or a proxy will do, and they are not delivery
guarantees. These are scenario observations, not rate measurements: no
redelivery, breach, or hang rates are measured.

## See also

- `JetStreamServiceSupport.lean` for the work payload, the stream and consumer
  configurations, and the administration exchanges that ensure them (the
  ensure helpers accept an optional trailing `ApiPrefix`, defaulting to
  `$JS.API`).
- `JetStreamServicePush.lean` and `JetStreamServicePull.lean` for the two
  bindings — the consumer spec, the mode and its settings, the handler and the
  result publication — and the order in which the answer and the
  acknowledgement are published.
- `Nats/JetStream/Service.lean` for the binding itself: the delivery
  configuration it forwards, each mode's settings, the settlement every handler
  outcome publishes, the promise boundary, and the result-before-settlement
  rule.
- `JetStreamServiceTransport.lean` for the LeanIn operations the bindings are
  parameterized over, the queue-group subscription a consumer's `deliver_group`
  selects, and the settlement bodies they publish.
- `JetStreamServiceCaller.lean` for the submit, the two answers it requires and
  the inbox it holds.
- `examples/jetstream-service/tests/` for the eleven scenarios described above.
- `Nats/JetStream/Runtime/Push.lean` and `Nats/JetStream/Runtime/Pull.lean` for
  the unbounded and bounded push dispatch and the completion-paced pull loop,
  and `Nats/JetStream/Submit.lean` with
  `packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean` for the submit
  that waits for both answers.
- `examples/jetstream-echo/README.md` for the smaller worker-and-client pair
  built on the same base layer, and `examples/jetstream-kv/README.md` and
  `examples/jetstream-object/README.md` for the store-shaped clients.
