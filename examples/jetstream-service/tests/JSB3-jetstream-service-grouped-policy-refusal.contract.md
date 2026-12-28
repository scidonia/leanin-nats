# JSB3: Grouped non-explicit acknowledgement policies are refused typed before transport while a grouped explicit control subscribes, receives and settles

- **Actor:** the example's scenario driver process, acting as a library caller
  that invokes `Nats.JetStream.Service.run` and
  `Nats.JetStream.Runtime.Push.run` against one local real `nats-server`
  v2.15.3 process with JetStream enabled, its `-DV` protocol trace, and a fresh
  temporary store directory.
- **Boundary:** the public
  `Service.run : Binding Client Subscription ClientError → Client → IO (Except (Service.Failure ClientError) Service.End)`
  entry point, the public
  `Push.run : Push.Ops Client Subscription ClientError → Client → Push.Config → Handler → IO (Except (Push.Failure ClientError) Unit)`
  entry point, and the real LeanIn service client connections as the broker's
  verbose protocol trace records them. No private field, runtime coordinator
  state, fake `Ops`, fake broker, or scripted clock is inspected. The refused
  policies are refused before any transport call; the trace is the external
  evidence that no subscription was made, and the positive control is the
  external evidence that the same trace detector sees a grouped subscription
  when it is made.
- **Given:** a fresh isolated broker started with `-a 127.0.0.1 -p -1 -js -DV
  -sd <temporary store>`; a setup client that ensures the `SERVICE` stream and
  creates one durable grouped explicit push consumer through the public
  consumer-create exchange: `ack_policy := .explicit`, `deliver_policy := .all`,
  `ack_wait := 30s`, `max_deliver := none`, `max_ack_pending := none`,
  `deliver_subject := "service.deliver.jsb3.control"`,
  `deliver_group := some "jsb3-control"`, filtered on
  `service.work.jsb3.control`. Each refusal case uses its own fresh service
  client and a `Service.Spec` or `Push.Config` naming a unique delivery subject
  `service.deliver.jsb3.refuse.<route>.<policy>` and queue group
  `jsb3-<route>-<policy>`, where the route is `service` or `push` and the
  policy is `all`, `none` or `flowControl`, with `ackWait := 30_000` monotonic
  milliseconds and `maxDeliver := none`, `maxAckPending := none`.
- **When:** the driver first runs the same-run positive control: it starts
  `Service.run` on a fresh control client for a binding whose `spec` names the
  ensured consumer's delivery subject and queue group, whose `spec.delivery` is
  the explicit configuration, whose mode is
  `.push JetStreamService.pushOps none`, and whose handler returns
  `.settle .ack`; it waits, within a bounded setup control, for the trace's
  `SUB` on `service.deliver.jsb3.control` carrying the exact ensured group
  token, publishes one control work item on the control work subject through
  the setup client, waits for the traced delivery and its settlement, closes
  the control client and awaits the run. It then runs each refusal case in turn
  on its own fresh client: for `Service.run` it invokes the grouped push
  binding with a recording handler; for `Push.run` it invokes the grouped push
  config directly with a recording handler. Because a run that accepts the
  grouped policy instead subscribes and waits, the driver runs each refusal
  invocation as a task and waits bounded for either the run returning a typed
  error or the trace showing a `SUB` on that case's exact refused delivery
  subject; if the `SUB` appears first, it closes that case's client so the run
  returns and records the observed result.
- **Then:** for each `Service.run` push grouped case with policy `p` in
  `{.all, .none, .flowControl}`, the returned value equals, by constructor and
  exact message rather than substring,
  `.error (.invalidConfiguration "a grouped service requires explicit acknowledgement")`;
  the exact `deliverSubject` string placed in that case's `Spec` equals the
  subject on which the parsed trace has zero inbound `SUB` frames on that
  case's service connection, and the case's handler invocation count is zero.
  For each direct `Push.run` grouped case with policy `p` in
  `{.all, .none, .flowControl}`, the returned value equals
  `.error (.handler "invalid Push config: a grouped push consumer requires explicit acknowledgement")`;
  the exact `subject` string placed in that case's `Push.Config` equals the
  subject on which the parsed trace has zero inbound `SUB` frames on that
  case's service connection, and the recording handler invocation count is
  zero. The positive control's parsed trace contains exactly one inbound
  `SUB service.deliver.jsb3.control jsb3-control <sid>` on the control
  connection, with the group token derived from the ensured consumer config's
  `deliver_group` rather than retyped; the traced broker delivery of the
  published control item has a raw reply whose `$JS.ACK` fields decode through
  the acknowledgement grammar to `SERVICE`, the control consumer and a nonzero
  stream sequence; exactly one inbound `PUB` with complete body `+ACK` lands on
  that delivery's exact raw reply subject on the same control connection; and
  the positive-control run returns `.ok .closed` after the driver's close.

**Why:** a grouped consumer is a shared delivery route whose queue group matters
only if the subscriber joins that group, while a grouped non-explicit
acknowledgement policy has no promised settlement semantics. The refusal must
therefore occur before any subscription is made, and the trace is what proves
no subscription happened; the same-run grouped explicit control proves the same
trace parser and subscription detector find a grouped subscription when one
exists. The relational bindings are the exact expected result messages, the
exact refused subject taken from that case's own `Spec` or `Config`, the
ensured consumer's own `deliver_group` token, the delivery reply parsed through
the acknowledgement grammar and matched to the published work item, and the
`+ACK` target bound to that delivery's exact raw reply subject rather than a
reconstruction from the decoded address.

## Fixture

`JetStreamServiceGroupedPolicyContract.lean` is the scenario driver. It
connects a setup client, ensures the `SERVICE` stream, creates the grouped
control consumer through the public consumer-create exchange route, and keeps
the setup client open to publish the one control work item. It then runs the
positive control on one fresh service client and each refusal case on its own
fresh service client.

The control consumer's delivery subject, queue group, filter and
acknowledgement wait are derived from the same consumer configuration value the
driver creates, so the positive-control binding, its awaited subscription, and
its trace assertions cannot disagree with the consumer the broker was told to
create. Each refusal case's delivery subject and group are constructed from its
route and policy, and its `Spec` or `Config` carries that same constructed
subject. The refusal delivery configuration reuses the control consumer's
acknowledgement wait with the case's own policy. The driver's only handler state
is its invocation counters; no fake `Push.Ops`, fake broker, fake client, or
scripted clock is used. The positive control passes `JetStreamService.pushOps`,
the example's real queue-aware LeanIn operations, and direct `Push.run` cases
use the same operations.

The positive control's waits are bounded setup controls: it waits for the
trace's grouped subscription on the control subject, then for the control
delivery of the published work item and its settlement. Each refusal case waits
bounded for either the run result or a traced subscription on its exact refused
subject; if the subscription appears, the driver closes that case's client so
the accepted run drains and returns, and records that observed result for the
assertion. A bounded expiry with neither result nor subscription is reported as
a setup failure, not as an assertion failure.

The broker's `-DV` trace is parsed into frames per connection: a header line is
paired only with the payload line that follows it in the same direction on that
same connection, so an interleaved line from another client cannot stand in for
a payload. A traced body is accepted only when its declared byte size agrees
with the traced payload. The delivery's raw reply is parsed through the
acknowledgement-subject grammar and must decode to `SERVICE`, the control
consumer, and a nonzero stream sequence; its payload is parsed as the example's
work payload and bound to the one published control item. The `+ACK` expectation
is the protocol body the transport publishes for `.ack`, not a retyped string,
and the complete body is checked against the declared header and total sizes.
The trace parser is shared by the positive-control assertions and the refusal
subject-absence assertions.

No external system is faked: the broker, the LeanIn transport, the example's
`pushOps`, the runtimes and the clocks are real; the only caller-supplied values
are the driver's consumer and delivery configuration, the positive-control
handler outcome, the refusal recording handlers, and the application inbox
carried in the control work payload. Every broker-state claim is scoped to the
version reported under **Running**. Each run uses a fresh broker and store; the
control and refusal clients and the setup client are closed however the run
ends, and the harness's exit trap removes the store and the broker.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-service-grouped-policy-contract` executable target, and runs
`.lake/build/bin/jetstream-service-grouped-policy-contract` with the broker's
port as its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and the
trace's path in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and
changes no broker behaviour. The store directory and the broker are removed by
the script's exit trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JSB3

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the grouped subscription, delivery and settlement claims are
scoped to that observed server version. A passing run prints one `PASS` line
and exits `0`. A wrong result constructor or message, an observed `SUB` on a
refused case's exact subject, a nonzero refusal handler count, or any failed
positive-control subscription, delivery, acknowledgement or end relation prints
one `FAIL` line with the observed and expected values and exits `1`. A missing
broker, failed stream or consumer creation, missing control subscription, or a
bounded setup expiry prints one `SETUP` line with the cause and exits `2`.
