# JSB4: Ungrouped push `ack_policy=none` dispatches without settlement and refuses finite `maxAckPending`, pull `none` refuses before fetch, with explicit push and pull settlement controls

- **Actor:** the compiled `jetstream-service-ack-policy-none-contract`
  executable, acting as a library caller that invokes public
  `Nats.JetStream.Service.run` and public `Nats.JetStream.Runtime.Push.run`
  against one local real `nats-server` v2.15.3 process with JetStream enabled,
  its `-DV` protocol trace, and a fresh temporary store directory.
- **Boundary:** the public
  `Service.run : Binding Client Subscription ClientError → Client → IO (Except (Service.Failure ClientError) Service.End)`
  and
  `Push.run : Push.Ops Client Subscription ClientError → Client → Push.Config → Handler → IO (Except (Push.Failure ClientError) Unit)`
  entry points, the real LeanIn service client connections as the broker's
  verbose protocol trace records them, and the broker's
  `$JS.API.CONSUMER.MSG.NEXT` fetch requests for the pull cases. No private
  field, internal coordinator state, fake `Ops`, fake broker, or scripted clock
  is inspected. For the pull `.none` refusal the trace is the external evidence
  that no fetch request was made on that case's exact consumer-next subject; the
  same-run explicit pull control proves the same detector sees a real fetch
  request with the configured batch.
- **Given:** one fresh isolated broker started with
  `-a 127.0.0.1 -p -1 -js -DV -sd <temporary store>`; a setup client using the
  public administration exchanges to ensure the `SERVICE` stream and four
  durable consumers: an explicit push positive-control consumer
  `jsb4-explicit-worker` (`ack_policy := .explicit`, `deliver_policy := .all`,
  `ack_wait := 30s`, `deliver_subject := "service.deliver.jsb4.explicit"`,
  `deliver_group := none`, filter `service.work.jsb4.explicit`,
  `max_ack_pending := none`); an ungrouped push `.none` consumer
  `jsb4-none-worker` (`ack_policy := .none`, `deliver_policy := .all`,
  `ack_wait := 30s`, `deliver_subject := "service.deliver.jsb4.none"`,
  `deliver_group := none`, filter `service.work.jsb4.none`, with
  `max_ack_pending` omitted because the server rejects a push `ack_policy=none`
  consumer with a positive `max_ack_pending`); an explicit pull positive-control
  consumer `jsb4-pull-control` (no delivery subject, filter
  `service.work.jsb4.pull.control`, `ack_policy := .explicit`,
  `max_ack_pending := none`); and a pull `.none` consumer `jsb4-pull-none` (no
  delivery subject, filter `service.work.jsb4.pull.none`,
  `ack_policy := .none`, `max_ack_pending := none`) for the pull refusal case's
  trace subject. Each refusal case uses its own fresh service client and unique
  configuration values: the push refusal cases use ungrouped delivery subjects
  `service.deliver.jsb4.refuse.push` and `service.deliver.jsb4.refuse.service`
  with `deliverGroup := none` and `delivery.maxAckPending := some 1` (ungrouped
  so the grouped non-explicit refusal does not pre-empt the message), and the
  pull refusal uses a fresh client with `Pull.Ops` for stream `SERVICE` and
  consumer `jsb4-pull-none`. Service push valid and refusal modes use
  `.push JetStreamService.pushOps none`; direct push cases use
  `JetStreamService.pushOps`; Service pull uses
  `JetStreamService.pullOps SERVICE <consumer>` with window `1` and a bounded
  monotonic deadline far enough ahead for the control and refusal observation.
  Recording handlers count invocations.
- **When:** the driver runs four phases sequentially, each on fresh clients.
  First, valid push `.none` dispatch: `Service.run` binds the `jsb4-none-worker`
  delivery subject with `delivery.ackPolicy := .none`, `maxAckPending := none`,
  `deliverGroup := none` and a handler that records and returns `.settle .ack`;
  the driver waits bounded for the traced subscription on that exact subject,
  publishes one `.none` work item on `service.work.jsb4.none`, waits bounded
  for the handler invocation, closes the client and awaits `.ok .closed`; then
  direct `Push.run` runs `.none` with the same delivery configuration and
  subject and a recording handler, publishes a second `.none` work item, waits
  for the handler invocation, closes the client and awaits `.ok ()`. Second,
  the same-run explicit push positive control binds `jsb4-explicit-worker` with
  a `.settle .ack` handler, waits bounded for the traced subscription on
  `service.deliver.jsb4.explicit` without a queue group, publishes one control
  work item, waits for the traced delivery and its settlement, closes the
  client and awaits `.ok .closed`. Third, the same-run explicit pull positive
  control binds `jsb4-pull-control` with window `1` and a deadline ahead, runs
  as a task, waits bounded for the traced inbound fetch request on
  `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb4-pull-control`, publishes one control
  work item on `service.work.jsb4.pull.control`, waits for the traced delivery
  and its settlement, closes the client and awaits the run within a bounded
  drain. Fourth, each refusal case is invoked as a bounded task while the
  driver waits for either the typed result or the external transport event — a
  traced `SUB` on the exact refused push subject for the push cases, or an
  inbound `PUB` fetch request on
  `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb4-pull-none` for the pull case; if the
  event appears first, the driver closes that case's client so the run drains
  and returns and records the observed result. A bounded expiry with neither
  result nor event is a setup failure.
- **Then:**
  1. **Push `.none` + finite `maxAckPending` (`Push.run`):** the returned value
     equals, by constructor and exact message rather than substring,
     `.error (.Push.Failure.handler "invalid Push config: ack_policy none cannot declare maxAckPending")`;
     the exact delivery subject placed in that case's `Push.Config` has zero
     inbound `SUB` frames in the parsed trace, and the recording handler
     invocation count is zero.
  2. **Push `.none` + finite `maxAckPending` (`Service.run`):** the returned
     value equals exactly
     `.error (.Service.Failure.invalidConfiguration "an ack_policy none push service cannot declare maxAckPending")`;
     the exact `Spec.deliverSubject` placed in the case has zero inbound `SUB`
     frames in the parsed trace, and the case's handler invocation count is
     zero.
  3. **Service pull `.none`:** the returned value equals exactly
     `.error (.Service.Failure.invalidConfiguration "pull mode requires explicit acknowledgement")`;
     the exact consumer-next subject
     `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb4-pull-none` constructed for that
     case's `Pull.Ops` has zero inbound `PUB` fetch requests in the parsed
     trace, and the case's handler invocation count is zero.
  4. **Valid push `.none` dispatch-only:** for both the `Service.run` push
     `.none` and direct `Push.run` `.none` phases, each published work item
     reaches its recorded handler exactly once (handler invocation count one
     per phase); neither run returns `.missingAcknowledgementAddress` (Service
     `.ok .closed`, Push `.ok ()` after the caller closes); and the parsed
     trace for each `.none` connection shows zero inbound settlement
     publications (no complete body `+ACK`, `-NAK`, `+WPI` or `+TERM` on a
     delivery reply or raw acknowledgement subject) for its published item.
  5. **Explicit push positive control:** the parsed trace shows exactly one
     inbound `SUB service.deliver.jsb4.explicit` without a queue group on the
     control connection; the broker delivery of the published control work has
     a raw reply whose `$JS.ACK` fields decode through the acknowledgement
     grammar to `SERVICE`, `jsb4-explicit-worker` and a nonzero stream
     sequence; exactly one inbound complete `+ACK` lands on that delivery's
     exact raw reply subject on that connection; and the run returns
     `.ok .closed`.
  6. **Explicit pull positive control:** the parsed trace shows an inbound
     fetch request `PUB` on
     `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb4-pull-control` on the pull control
     connection, with `batch` decoded as the configured window `1`; the
     published control work is delivered with a raw reply decoding to
     `SERVICE` and `jsb4-pull-control`, reaches the handler, and settles with
     exactly one complete `+ACK` on that raw reply.

**Why:** a push consumer with `ack_policy=none` never publishes an
acknowledgement and keeps no acknowledgement bookkeeping, so its handler is
dispatch-only and a delivery without an acknowledgement reply is not a failure;
the server nevertheless rejects a push `ack_policy=none` consumer with a
positive `max_ack_pending`, so a finite pending bound is refused before any
transport call. Pull delivery always requires a parsed acknowledgement reply and
settles every delivery, so pull mode refuses `.none` before any fetch. The
relational operands are bound directly: result constructors and exact message
literals are compared by equality; the refused subjects are the exact strings
placed in each case's `Spec`, `Config` or `Pull.Ops`; positive-control
subscription, delivery subject and consumer values are derived from the ensured
consumer configuration; delivery replies bind to the traced published work item
and decode through the acknowledgement grammar; `+ACK` targets are the
deliveries' exact raw reply subjects; and the absence detectors are the same
parsed-trace detectors the positive controls show firing.

## Fixture

`JetStreamServiceAckPolicyNoneContract.lean` is the scenario driver. It
connects a setup client, ensures the `SERVICE` stream, creates the four
consumers through the public consumer-create exchange route, and keeps the
setup client open to publish the work items. It runs the valid push `.none`
phases, the explicit push control, the explicit pull control, and the three
refusal cases sequentially, each on its own fresh client.

Every consumer configuration's delivery subject, filter, acknowledgement wait
and consumer name are derived from the same values the driver creates the
consumer with, so the bindings, fetch requests and trace assertions cannot
disagree with the consumer the broker was told to create. The refusal delivery
configuration keeps the ensured `.none` consumer's acknowledgement policy and
wait and adds a finite `maxAckPending := some 1`; the refusal delivery subjects
and the pull consumer-next subject are constructed once and used for both the
invocation and the trace absence check. The driver's only handler state is its
invocation counters; no fake `Push.Ops`, fake broker, fake client, or scripted
clock is used. The valid and control bindings use the example's real
`JetStreamService.pushOps` and `JetStreamService.pullOps`.

The waits are bounded setup controls. A positive control waits for the traced
subscription or fetch request, then for the control delivery and settlement; a
bounded expiry with a missing control subscription, fetch, delivery or
settlement is reported as a setup failure. Each refusal case waits bounded for
either the run result or a traced subscription or inbound fetch request on that
case's exact subject; if the event appears, the driver closes that case's
client so the accepted run drains and returns, and records that observed result
for the assertion; a bounded expiry with neither result nor event is a setup
failure. The valid push `.none` phases wait bounded for the handler invocation
and then assert the invocation count and the absence of settlement publications
on that connection.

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
the control handlers, the recording handlers, and the application inboxes
carried in the work payloads. Every broker-state claim is scoped to the version
reported under **Running**. Each run uses a fresh broker and store; every
client is closed however the run ends, and the harness's exit trap removes the
store and the broker.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-service-ack-policy-none-contract` executable target, and runs
`.lake/build/bin/jetstream-service-ack-policy-none-contract` with the broker's
port as its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and the
trace's path in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and
changes no broker behaviour. The store directory and the broker are removed by
the script's exit trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JSB4

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the subscription, delivery, fetch, settlement and refusal claims
are scoped to that observed server version. A passing run prints one `PASS`
line and exits `0`. A wrong result constructor or message, an observed `SUB` or
fetch request on a refused case's exact subject, a wrong handler count, an
observed settlement publication on a `.none` connection, or any failed
positive-control subscription, fetch, delivery, acknowledgement or end relation
prints one `FAIL` line with the observed and expected values and exits `1`. A
missing broker, failed stream or consumer creation, missing control
subscription, fetch, delivery or settlement, or a bounded setup expiry without
either a result or an event prints one `SETUP` line with the cause and exits
`2`.
