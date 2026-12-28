# JSB5: Ungrouped push `ack_policy=all` settles cumulatively in delivery order and refuses unsafe configurations before transport, with explicit push and pull controls

- **Actor:** the compiled `jetstream-service-ack-policy-all-contract`
  executable, acting as a library caller that invokes public
  `Nats.JetStream.Service.run` and public `Nats.JetStream.Runtime.Push.run`
  against one local real `nats-server` v2.15.3 process with JetStream enabled,
  its `-DV` protocol trace, and a fresh temporary store directory.
- **Boundary:** the public
  `Service.run : Binding Client Subscription ClientError → Client → IO (Except (Service.Failure ClientError) Service.End)`
  and
  `Push.run : Push.Ops Client Subscription ClientError → Client → Push.Config → Handler → IO (Except (Push.Failure ClientError) Unit)`
  entry points, the real LeanIn service client connections as the broker's
  verbose protocol trace records them, the broker's
  `$JS.API.CONSUMER.MSG.NEXT` fetch requests for the pull cases, and the
  broker's `$JS.API.CONSUMER.INFO` acknowledgement-floor response for the valid
  `.all` phase. No private field, internal coordinator state, fake `Ops`, fake
  broker, or scripted clock is inspected. For the refusal cases the trace is the
  external evidence that no subscription or fetch request was made on that
  case's exact subject; the same-run explicit push and pull controls prove the
  same trace detectors see a real subscription, delivery, settlement and fetch
  request when they are made.
- **Given:** one fresh isolated broker started with
  `-a 127.0.0.1 -p -1 -js -DV -sd <temporary store>`; a setup client using the
  public administration exchanges to ensure the `SERVICE` stream and three
  durable consumers through `Api.Consumer.CreateRequest`:
  - `jsb5-all-worker` — an ungrouped push consumer with `ack_policy := .all`,
    `deliver_policy := .all`, `ack_wait := 30s`, `deliver_subject := "service.deliver.jsb5.all"`,
    `deliver_group := none`, filter `service.work.jsb5.all`,
    `max_ack_pending := none` (no finite pending bound);
  - `jsb5-explicit-control` — an ungrouped explicit push control consumer
    (`ack_policy := .explicit`, delivery subject
    `"service.deliver.jsb5.explicit"`, filter
    `"service.work.jsb5.explicit"`, wait `30s`, no queue group, no finite
    pending bound);
  - `jsb5-pull-control` — an explicit pull control consumer (no delivery
    subject, filter `"service.work.jsb5.pull.control"`,
    `ack_policy := .explicit`, `max_ack_pending := none`).

  Each refusal case uses its own fresh service client with unique ungrouped
  delivery or consumer values: Service push `.flowControl` uses
  `service.deliver.jsb5.refuse.service.flowControl` with
  `ackPolicy := .flowControl`, `maxAckPending := none`, `deliverGroup := none`;
  Service push `.all` finite bound uses
  `service.deliver.jsb5.refuse.service.all` with `ackPolicy := .all`,
  `maxAckPending := some 1`, `deliverGroup := none`; direct Push `.all` and
  `.flowControl` finite bound use `service.deliver.jsb5.refuse.push.all` and
  `service.deliver.jsb5.refuse.push.flowControl` with that policy,
  `maxAckPending := some 1`, `deliverGroup := none`, `maxInFlight := none`;
  Service pull `.all` and `.flowControl` use fresh clients with
  `JetStreamService.pullOps SERVICE jsb5-pull-refuse-all` and
  `JetStreamService.pullOps SERVICE jsb5-pull-refuse-flow`, window `1`, a
  bounded monotonic deadline ahead, and delivery `ackPolicy` of each policy with
  `maxAckPending := none` (the refusal cases need no ensured consumer; the fetch
  request on the unique consumer-next subject is what the trace records). Service
  push valid and refusal modes use `.push JetStreamService.pushOps none`; direct
  push cases use `JetStreamService.pushOps`; recording handlers count
  invocations.
- **When:** the driver runs its phases sequentially, each on fresh clients.
  First, the valid push `.all` cumulative ordered phase: `Service.run` binds
  `jsb5-all-worker` with `spec.delivery.ackPolicy := .all`,
  `maxAckPending := none`, `deliverSubject := service.deliver.jsb5.all`,
  `deliverGroup := none` and mode `.push JetStreamService.pushOps (some 2)`;
  the handler decodes the `Work` payload and identifies the two published items
  by body — the first work records `firstStarted` and waits on a release latch,
  the second records `secondReturned` and returns `.settle .ack` immediately.
  After a bounded wait for the traced ungrouped `SUB service.deliver.jsb5.all`,
  the driver publishes the first then second work items on
  `service.work.jsb5.all`; waits bounded for `firstStarted` and
  `secondReturned`, then releases the first handler; waits bounded for both
  deliveries and their settlements in the trace; closes the client and awaits
  `.ok .closed`. It queries `CONSUMER.INFO` for `jsb5-all-worker` after both
  settlements. Second, the same-run explicit push control binds
  `jsb5-explicit-control` with a `.settle .ack` handler, waits for the traced
  ungrouped `SUB`, publishes one control work item on
  `service.work.jsb5.explicit`, waits for the traced delivery and settlement,
  closes the client and awaits `.ok .closed`. Third, the same-run explicit pull
  control binds `jsb5-pull-control` with window `1`, a deadline ahead and a
  `.settle .ack` handler as a task; it waits for the traced inbound fetch `PUB`
  on `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb5-pull-control`, publishes one
  control work item on `service.work.jsb5.pull.control`, waits for the traced
  delivery and settlement, closes the client and awaits the run within a
  bounded drain. Fourth, each refusal case is invoked as a bounded task while
  the driver waits for either the typed result or the external transport event
  — a traced `SUB` on that case's exact refused push subject for the push
  cases, or an inbound `PUB` on the case's exact consumer-next subject for the
  pull cases; if the event appears first, the driver closes that case's client
  so the run drains and returns and records the observed result. A bounded
  expiry with neither result nor event is a setup failure, never an assertion.
- **Then:**
  1. **Service push `.flowControl`:** the returned value equals exactly, by
     constructor and message, `.error (.Service.Failure.invalidConfiguration "flow_control acknowledgement is not supported by the service binding")`;
     the exact rejection subject
     `service.deliver.jsb5.refuse.service.flowControl` has zero inbound `SUB`
     frames in the parsed trace; the case's handler invocation count is zero.
  2. **Service push `.all` + finite `maxAckPending`:** the returned value equals
     exactly
     `.error (.Service.Failure.invalidConfiguration "a cumulative acknowledgement policy requires maxAckPending none")`;
     the exact rejection subject `service.deliver.jsb5.refuse.service.all` has
     zero inbound `SUB` frames in the parsed trace; the case's handler
     invocation count is zero.
  3. **`Push.run` `.all` + finite `maxAckPending`:** the returned value equals
     exactly
     `.error (.Push.Failure.handler "invalid Push config: a cumulative acknowledgement policy requires maxAckPending none")`;
     the exact rejection subject `service.deliver.jsb5.refuse.push.all` has zero
     inbound `SUB` frames in the parsed trace; the case's handler invocation
     count is zero.
  4. **`Push.run` `.flowControl` + finite `maxAckPending`:** the returned value
     equals exactly
     `.error (.Push.Failure.handler "invalid Push config: a cumulative acknowledgement policy requires maxAckPending none")`;
     the exact rejection subject
     `service.deliver.jsb5.refuse.push.flowControl` has zero inbound `SUB`
     frames in the parsed trace; the case's handler invocation count is zero.
  5. **Service pull `.all`:** the returned value equals exactly
     `.error (.Service.Failure.invalidConfiguration "pull mode requires explicit acknowledgement")`;
     the exact consumer-next subject
     `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb5-pull-refuse-all` constructed for
     that case's `Pull.Ops` has zero inbound `PUB` fetch requests in the parsed
     trace; the case's handler invocation count is zero.
  6. **Service pull `.flowControl`:** the returned value equals exactly
     `.error (.Service.Failure.invalidConfiguration "pull mode requires explicit acknowledgement")`;
     the exact consumer-next subject
     `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb5-pull-refuse-flow` has zero inbound
     `PUB` fetch requests in the parsed trace; the case's handler invocation
     count is zero.
  7. **Valid push `.all` cumulative ordered phase:** both published work items
     are delivered — parsed broker deliveries bound to each published work by
     payload, whose raw replies decode through the acknowledgement grammar to
     `SERVICE`, `jsb5-all-worker`, distinct nonzero stream sequences — each
     handler runs exactly once, and the parsed trace on the service connection
     has exactly one inbound complete `+ACK` on each delivery's exact raw reply
     subject. The trace ordinal of the first work item's `+ACK` precedes the
     trace ordinal of the second work item's `+ACK` (the second handler returned
     while the first was still held, so completion-order publishing would invert
     them; the observed order establishes cumulative withholding and
     consumer-delivery ordering). `CONSUMER.INFO` for `jsb5-all-worker` reports
     `ack_floor.stream_seq` at least the higher of the two decoded delivery
     stream sequences; the run returns `.ok .closed` after the caller closes.
  8. **Same-run explicit push control:** the parsed trace has exactly one
     inbound ungrouped `SUB` on `service.deliver.jsb5.explicit`, one delivery
     bound to the control work with a raw `$JS.ACK` reply decoding to
     `SERVICE`/`jsb5-explicit-control`, exactly one complete `+ACK` on that
     exact raw reply, and the run returns `.ok .closed`.
  9. **Same-run explicit pull control:** the parsed trace has an inbound fetch
     `PUB` on `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb5-pull-control` on the
     control pull connection with decoded `batch` equal to `1`, a delivery bound
     to the control work with a raw reply decoding to
     `SERVICE`/`jsb5-pull-control`, handler count one, and exactly one complete
     `+ACK` on that exact raw reply. The valid `.all` and explicit push phases
     are the SUB/settlement detector controls; the explicit pull phase is the
     fetch detector control.

**Why:** a push `.all` consumer acknowledges cumulatively, so a later
delivery's explicit acknowledgement must be withheld until every earlier
accepted delivery is terminal; the observed delivery order and the broker's
acknowledgement floor show that the service binding settles through this
cumulative frontier rather than publishing in handler-completion order. A
cumulative or flow-control consumer with a finite `maxAckPending` bound, a
flow-control push consumer refused by the service binding, and a pull binding
whose policy is not explicit are unsafe or unsupported configurations, so they
must be refused with their typed failures before any transport call. The
relational operands are bound directly: result constructors and exact message
literals are compared by equality; the refused subjects are the exact strings
placed in each case's `Spec`, `Config` or `Pull.Ops`; positive-control
subscription, delivery subject, filter and consumer values are derived from the
ensured consumer configuration; delivery replies bind to the traced published
work items and decode through the acknowledgement grammar; `+ACK` targets are
the deliveries' exact raw reply subjects; the ordering compares the parsed trace
ordinals of those two bound replies; the acknowledgement floor binds to the
same decoded stream sequences; and the absence detectors are the same
parsed-trace detectors the positive controls show firing.

## Fixture

`JetStreamServiceAckPolicyAllContract.lean` is the scenario driver. It connects
a setup client, ensures the `SERVICE` stream, creates the three consumers
through the public consumer-create exchange route, and keeps the setup client
open to publish the work items and to query the consumer description. It runs
the valid push `.all` phase, the explicit push control, the explicit pull
control, and the six refusal cases sequentially, each on its own fresh client.

Every consumer configuration's delivery subject, filter, acknowledgement wait
and consumer name are derived from the same values the driver creates the
consumer with, so the bindings, fetch requests and trace assertions cannot
disagree with the consumer the broker was told to create. Each refusal case's
delivery subject or consumer-next subject is constructed once and used for both
the invocation and the trace absence check; its delivery configuration reuses
the ensured worker's acknowledgement wait with that case's policy and pending
bound. The valid `.all` phase's first- and second-work handlers share a
one-way release latch and invocation counters: the second handler returns
`.settle .ack` while the first is still held, the driver releases the first
only after both gates are observed, and the trace settlement order is then
checked against the two bound deliveries. The driver's only handler state is
its invocation counters and release latch; no fake `Push.Ops`, fake broker,
fake client, or scripted clock is used. The valid and control bindings use the
example's real `JetStreamService.pushOps` and `JetStreamService.pullOps`.

The waits are bounded setup controls. A positive control waits for the traced
subscription or fetch request, then for the control delivery and settlement; a
bounded expiry with a missing control subscription, fetch, delivery,
settlement or handler gate is reported as a setup failure. Each refusal case
waits bounded for either the run result or a traced subscription or inbound
fetch request on that case's exact subject; if the event appears, the driver
closes that case's client so the accepted run drains and returns, and records
that observed result for the assertion; a bounded expiry with neither result nor
event is a setup failure. The valid `.all` phase's acknowledgement-floor query
polls the broker description within a bounded setup wait and compares the
observed floor with the higher decoded delivery stream sequence.

The broker's `-DV` trace is parsed into frames per connection: a header line is
paired only with the payload line that follows it in the same direction on that
same connection, so an interleaved line from another client cannot stand in for
a payload. A traced body is accepted only when its declared byte size agrees
with the traced payload. Delivery replies decode through the acknowledgement
grammar to `SERVICE`, the named consumer and a nonzero stream sequence, and
their payload parses as the example's work payload bound to the published work
item. The fetch request body decodes through the example's own fetch-request
grammar and its `batch` is compared with the configured window. The `+ACK`
expectation is the protocol body the transport publishes for `.ack`, not a
retyped string, and the complete body is checked against the declared header
and total sizes. The same parsed-trace parser and body detector serve both the
positive-control assertions and the absence assertions.

No external system is faked: the broker, the LeanIn transport, the example's
`pushOps` and `pullOps`, the runtimes and the clocks are real; the only
caller-supplied values are the driver's consumer and delivery configuration,
the control handlers, the recording handlers, the release latch, and the
application inboxes carried in the work payloads. Every broker-state claim is
scoped to the version reported under **Running**. Each run uses a fresh broker
and store; every client is closed however the run ends, and the harness's exit
trap removes the store and the broker.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-service-ack-policy-all-contract` executable target, and runs
`.lake/build/bin/jetstream-service-ack-policy-all-contract` with the broker's
port as its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and the
trace's path in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and
changes no broker behaviour. The store directory and the broker are removed by
the script's exit trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JSB5

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the subscription, delivery, fetch, settlement, acknowledgement
floor and refusal claims are scoped to that observed server version. A passing
run prints one `PASS` line and exits `0`. A wrong result constructor or
message, an observed `SUB` or fetch request on a refused case's exact subject,
a wrong handler count, a missing or extra delivery or settlement, a wrong
`+ACK` order or target, an acknowledgement floor below the higher decoded
stream sequence, or any failed positive-control subscription, fetch, delivery,
acknowledgement or end relation prints one `FAIL` line with the observed and
expected values and exits `1`. A missing broker, failed stream or consumer
creation, missing control subscription, fetch, delivery or settlement, handler
gate expiry, or a bounded setup expiry without either a result or an event
prints one `SETUP` line with the cause and exits `2`.
