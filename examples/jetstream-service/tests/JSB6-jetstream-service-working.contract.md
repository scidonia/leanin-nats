# JSB6: Working settlements publish nonterminal `+WPI` and redeliver to `+ACK` under explicit, push `.all` and pull explicit, while push `.none` refuses a working outcome typed with no result or settlement publication

- **Actor:** the compiled `jetstream-service-working-contract` executable,
  acting as a library caller that invokes public
  `Nats.JetStream.Service.run` against one local real `nats-server` v2.15.3
  process with JetStream enabled, its `-DV` protocol trace, and a fresh
  temporary store directory.
- **Boundary:** the public
  `Service.run : Binding Client Subscription ClientError → Client → IO (Except (Service.Failure ClientError) Service.End)`
  entry point, the real LeanIn service client connections as the broker's
  verbose protocol trace records them, and the broker's
  `$JS.API.CONSUMER.MSG.NEXT` fetch request for the pull phase. No private
  field, runtime coordinator state, fake `Ops`, fake broker, or scripted clock
  is inspected. The push `.none` refusal assertion uses the public derived
  `Repr` instance of the existing `Service.Failure` type rather than free-form
  prose, and its predicate matches the base failure constructors through a
  wildcard arm while comparing the derived string exactly with the unsupported
  working outcome.
- **Given:** one fresh isolated broker started with
  `-a 127.0.0.1 -p -1 -js -DV -sd <temporary store>`; a setup client using the
  public administration exchanges to ensure the `SERVICE` stream and six
  durable consumers through `Api.Consumer.CreateRequest`:
  - `jsb6-explicit-working` — ungrouped push `ack_policy := .explicit`,
    `deliver_policy := .all`, `ack_wait := 1s`, `max_deliver := none`,
    `max_ack_pending := none`, delivery subject
    `service.deliver.jsb6.explicit`, `deliver_group := none`, filter
    `service.work.jsb6.explicit`;
  - `jsb6-ordered` — ungrouped push explicit, `ack_wait := 30s`, delivery
    subject `service.deliver.jsb6.ordered`, filter
    `service.work.jsb6.ordered`, no group, no finite pending bound;
  - `jsb6-all-working` — ungrouped push `ack_policy := .all`,
    `ack_wait := 1s`, `max_ack_pending := none`, delivery subject
    `service.deliver.jsb6.all`, filter `service.work.jsb6.all`, no group;
  - `jsb6-pull-working` — explicit pull consumer (no delivery subject),
    `ack_policy := .explicit`, `ack_wait := 1s`, `max_ack_pending := none`,
    filter `service.work.jsb6.pull`;
  - `jsb6-none-worker` — ungrouped push `ack_policy := .none`,
    `ack_wait := 30s`, `max_ack_pending` omitted/`none`, delivery subject
    `service.deliver.jsb6.none`, filter `service.work.jsb6.none`, no group;
  - `jsb6-explicit-control` — ungrouped explicit push control,
    `ack_wait := 30s`, delivery subject `service.deliver.jsb6.control`, filter
    `service.work.jsb6.control`, no group, no finite pending bound.

  Every delivery configuration is derived from the ensured consumer's own
  `ack_policy` and `ack_wait` in monotonic milliseconds. Recording handlers
  count per-body or per-case invocations; a one-way release latch synchronizes
  the bounded-order phase; the pull phase uses window `1` and a deadline far
  ahead.
- **When:** the driver runs its phases sequentially, each on fresh clients
  (bounded setup controls; no elapsed-time assertion):
  1. **Push explicit `.working` redelivery** — `Service.run` binds
     `jsb6-explicit-working` in push explicit mode with no finite window; the
     handler returns `.settle .working` on the work's first invocation and
     `.settle .ack` on its redelivery invocation. After the traced ungrouped
     `SUB service.deliver.jsb6.explicit`, the driver publishes one work item on
     `service.work.jsb6.explicit`, waits bounded for the first traced delivery
     and first invocation, then for the broker's redelivery and second
     invocation, then for both traced settlements; closes the client and awaits
     `.ok .closed`.
  2. **Bounded-window ordering of `.working` before a later `.ack`** —
     `Service.run` binds `jsb6-ordered` in push explicit mode with
     `maxInFlight := some 2`; the first work's handler records its start, waits
     on the release latch, then returns `.settle .working`, while the second
     work's handler records its return and immediately returns `.settle .ack`.
     After the traced ungrouped `SUB service.deliver.jsb6.ordered`, the driver
     publishes first then second work, waits bounded for both handler gates,
     releases the first handler, waits for both traced settlements, closes the
     client and awaits `.ok .closed`.
  3. **Push `.all` working nonterminal/withholding** — `Service.run` binds
     `jsb6-all-working` in push `.all` mode with `maxAckPending := none` and no
     finite window; the first work's first invocation returns `.settle
     .working` and its redelivery invocation returns `.settle .ack`; the second
     work's invocation returns `.settle .ack`. The driver publishes both works,
     waits bounded for both deliveries and initial invocations, the first work's
     redelivery and second invocation, and all traced settlements; closes the
     client and awaits `.ok .closed`.
  4. **Pull explicit `.working` redelivery** — `Service.run` binds
     `jsb6-pull-working` in pull explicit mode with window `1` and a bounded
     monotonic deadline ahead; the handler returns `.settle .working` on the
     first invocation for the published work and `.settle .ack` on the
     redelivery invocation. The driver waits bounded for the inbound fetch
     request, publishes one work on `service.work.jsb6.pull`, waits for the
     first delivery and its `+WPI`, the redelivery and its `+ACK`, and handler
     count two; closes the client and awaits `.ok .closed`.
  5. **Same-run explicit answer control** — `Service.run` binds
     `jsb6-explicit-control` in push explicit mode with a handler that composes
     the result from the delivered work and returns `.answer "_INBOX.jsb6.control.result" (composed result) .ack`.
     The driver publishes one control work, waits bounded for the traced result
     publication on the inbox and the settlement on the delivery's exact raw
     reply, closes the client and awaits `.ok .closed`.
  6. **Push `.none` `.settle .working` refusal** — `Service.run` binds
     `jsb6-none-worker` in push `.none` mode with a handler returning `.settle
     .working` and records one invocation. The driver runs the call as a bounded
     task, waits bounded for either the typed result or the traced ungrouped
     `SUB` on `service.deliver.jsb6.none`, publishes one work item on
     `service.work.jsb6.none`, waits bounded for the handler invocation or the
     run result, and if the run continues it closes the case client so the
     accepted run returns and records the observed result.
  7. **Push `.none` `.answer … .working` refusal** — a fresh client and new
     `Service.run` push `.none` binding for `jsb6-none-worker` with a handler
     that returns `.answer "_INBOX.jsb6.none.result" (delivered body) .working`;
     after the previous phase's client closed, the driver publishes a second
     distinct work on `service.work.jsb6.none`, runs as a bounded task, waits
     bounded for the handler invocation or the run result, and then for either
     the run result or an inbound result publication on the answer inbox before
     closing a continuing run.
- **Then:**
  1. **Explicit working redelivery:** the first delivery's raw reply decodes
     through the acknowledgement grammar to `SERVICE`, `jsb6-explicit-working`
     and a nonzero stream sequence `S`; its exact raw reply carries exactly one
     complete `+WPI` and zero complete `+ACK`; the redelivery's raw reply
     decodes to the same stream sequence `S` with a later delivery count and
     carries exactly one complete `+ACK` and zero complete `+WPI`; the first
     delivery's `+WPI` trace position precedes the redelivery's `+ACK`; the
     handler invocation count for the work is exactly two; the run ends
     `.ok .closed` after the caller's close.
  2. **Bounded-window ordering:** both published works are delivered once each
     with raw replies decoding to `SERVICE`/`jsb6-ordered` distinct nonzero
     stream sequences; each handler runs once; the first work's exact raw reply
     carries exactly one complete `+WPI` and zero complete `+ACK`; the second
     work's exact raw reply carries exactly one complete `+ACK` and zero
     complete `+WPI`; the first work's `+WPI` trace position precedes the second
     work's `+ACK` (the second handler returned while the first was still held,
     so uninhibited completion-order publication would invert them); the run
     ends `.ok .closed`.
  3. **Push `.all` working nonterminal/withholding:** the first work's first
     delivery raw reply (stream sequence `S1`) carries exactly one complete
     `+WPI` and zero complete `+ACK`; the first work's redelivery raw reply
     decodes to the same stream sequence `S1` with a later delivery count and
     carries exactly one complete `+ACK` and zero complete `+WPI`; the second
     work's delivery raw reply carries exactly one complete `+ACK` and zero
     complete `+WPI`; the second work's `+ACK` trace position follows the first
     work's redelivery `+ACK` trace position (the second handler returned while
     `S1` was nonterminal, so a premature cumulative acknowledgement would
     appear before the redelivery settlement); handler invocation counts are
     first work body 2 and second work body 1; the run ends `.ok .closed`.
  4. **Pull explicit working:** the parsed trace has an inbound fetch `PUB` on
     `$JS.API.CONSUMER.MSG.NEXT.SERVICE.jsb6-pull-working` on the pull service
     connection with decoded `batch` equal to `1`; the first delivery's raw
     reply decodes to `SERVICE`/`jsb6-pull-working`/nonzero stream sequence and
     carries exactly one complete `+WPI` and zero complete `+ACK`; the
     redelivery's raw reply decodes to the same stream sequence with a later
     delivery count and carries exactly one complete `+ACK` and zero complete
     `+WPI`; the handler invocation count is exactly two; the run ends
     `.ok .closed` after the caller's close.
  5. **Explicit answer control:** the parsed trace has exactly one inbound
     publication on `_INBOX.jsb6.control.result` on the control service
     connection whose complete body equals the composed result bytes; exactly
     one delivery of the control work has a raw reply decoding to
     `SERVICE`/`jsb6-explicit-control` and carrying exactly one complete
     `+ACK` on that exact raw reply; the result publication's trace position
     precedes the settlement's; the handler invocation count is one; the run
     ends `.ok .closed`.
  6. **Push `.none` `.settle .working` refusal:** the run returns a failure that
     is not one of the base constructors `.invalidConfiguration _`, `.push _`
     or `.pull _` (the wildcard arm rejects those) and whose derived `Repr`
     string equals exactly
     `Nats.JetStream.Service.Failure.unsupportedOutcome (Nats.JetStream.Service.Outcome.working)`;
     the handler invocation count is exactly one; the parsed trace has zero
     inbound settlement publications (no complete `+ACK`, `-NAK`, `+WPI` or
     `+TERM` body on any subject) on that service connection.
  7. **Push `.none` `.answer … .working` refusal:** the same exact refusal
     predicate holds — not an invalid-configuration, push or pull failure, and
     derived `Repr` equal to
     `Nats.JetStream.Service.Failure.unsupportedOutcome (Nats.JetStream.Service.Outcome.working)`;
     the handler invocation count is exactly one; the parsed trace has zero
     inbound publications on `_INBOX.jsb6.none.result` on the case connection
     and zero inbound settlement publications on that connection; no result or
     working acknowledgement is published.

**Why:** a `.working` handler outcome keeps its delivery pending: the binding
must publish the working acknowledgement (`+WPI`) on the delivery's exact raw
reply, the delivery stays pending so the broker restarts the acknowledgement
wait and redelivers, and the redelivery can settle terminally with `+ACK`.
Under a push `.all` consumer the working sequence must remain nonterminal in the
cumulative frontier so later acknowledgements are withheld until a redelivery
decides terminally, and under a finite `maxInFlight` window the working
settlement must publish in consumer-delivery order with every other settlement.
A push `.none` consumer auto-acknowledges on delivery and has no acknowledgement
subscription or pending wait to extend, so a handler asking for `.working`
through either `.settle` or `.answer` must be refused typed before any result or
settlement publication, with the run stopped and the handler invoked once. The
relational operands are bound directly: delivery replies are the broker's exact
raw reply subjects and decode through the acknowledgement grammar to
`SERVICE`, the named consumer and a nonzero stream sequence; work items bind to
deliveries by parsed payload; settlement bodies are the protocol bodies the
transport publishes (`+ACK`, `+WPI`, `-NAK`, `+TERM`), not retyped strings;
counts and orderings compare parsed trace entries bound to those exact raw
replies; redelivery binds to the same decoded stream sequence and a later
delivery count; the explicit control's result body is composed from the same
delivered work by the same function the handler uses; and the refusal predicate
combines the base-constructor rejection with the exact derived `Repr` string,
never relying on prose token presence. The settlement and result absence
detectors are the same parsed-trace detectors the explicit working and answer
controls show firing.

## Fixture

`JetStreamServiceWorkingContract.lean` is the scenario driver. It connects a
setup client, ensures the `SERVICE` stream, creates the six consumers through
the public consumer-create exchange route, and keeps the setup client open to
publish the work items. It runs the explicit working redelivery, bounded-window
ordering, push `.all` working withholding, pull working redelivery, explicit
answer control, push `.none` settle refusal, and push `.none` answer refusal
phases sequentially, each on its own fresh client.

Every consumer's delivery subject, filter, acknowledgement wait and name are
derived from the same configuration value the driver creates, so the bindings,
fetch subject and trace assertions cannot disagree with the consumer the broker
was told to create. Each phase's handler state is limited to its invocation
counters, optional handler-side setup problem log, and the bounded-window
release latch; no fake `Push.Ops`, fake broker, fake client or scripted clock is
used. Every binding uses the example's real `JetStreamService.pushOps` or
`JetStreamService.pullOps`.

The waits are bounded setup controls. A working phase waits bounded for its
subscribed delivery, redelivery, settlements or handler gates; the bounded-window
phase releases the first handler only after both gates are observed; the pull
phase waits for the fetch request, first delivery and working settlement, then
the redelivery and acknowledgement; and the explicit control waits for the
result publication and settlement. A bounded expiry with a missing delivery,
redelivery, settlement, handler gate or result publication is reported as a
setup failure. Each push `.none` refusal case waits bounded for either the run
result or its traced ungrouped subscription on the case's exact delivery
subject, then publishes its one work item and waits bounded for the handler
invocation or run result; if the run continues under base, the driver closes
that case's client to record the observed result, and the answer case waits
bounded for either the run result or an inbound result publication before
closing. A bounded expiry with neither result nor event is a setup failure.

The broker's `-DV` trace is parsed into frames per connection: a header line is
paired only with the payload line that follows it in the same direction on that
same connection, so an interleaved line from another client cannot stand in for
a payload. A traced body is accepted only when its declared byte size agrees
with the traced payload. Delivery replies decode through the acknowledgement
grammar to `SERVICE`, the named consumer and a nonzero stream sequence, and
their payload parses as the example's work payload bound to the published work
item. In the push `.all` phase, the second work's cumulative acknowledgement is
withheld while the first work is nonterminal, so the broker may also send a
stale redelivery of that second work; the runtime declines it without invoking
the handler, and the assertion binds the initial delivery's exact raw reply
that carries the one cumulative acknowledgement. The fetch request body decodes
through the example's own fetch-request grammar and its `batch` is compared with
the configured window. Settlement and
result expectations are derived from the protocol and handler composition, and
the complete bodies are checked against the declared header and total sizes.
The same parsed-trace parser and body detectors serve both the positive
assertions and the refusal absence assertions.

No external system is faked: the broker, the LeanIn transport, the example's
`pushOps` and `pullOps`, the runtimes and the clocks are real; the only
caller-supplied values are the driver's consumer and delivery configuration,
the handlers, the release latch, and the application inboxes carried in the
work payloads. Every broker-state claim is scoped to the version reported under
**Running**. Each run uses a fresh broker and store; every client is closed
however the run ends, and the harness's exit trap removes the store and the
broker.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-service-working-contract` executable target, and runs
`.lake/build/bin/jetstream-service-working-contract` with the broker's port as
its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and the trace's path
in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and changes no
broker behaviour. The store directory and the broker are removed by the
script's exit trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JSB6

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the working settlement, redelivery, ordering, pull fetch, answer
control and refusal claims are scoped to that observed server version. A
passing run prints one `PASS` line and exits `0`. A wrong settlement body,
target, count or trace order, a wrong stream sequence or delivery count, a
missing or extra delivery, a wrong handler count, a wrong result body or order,
a wrong failure predicate or derived `Repr`, an observed settlement or result
publication on a refused case's connection, or any failed closed-end relation
prints one `FAIL` line with the observed and expected values and exits `1`. A
missing broker, failed stream or consumer creation, missing delivery,
redelivery, settlement, handler gate or result publication, or a bounded setup
expiry with neither a result nor an event prints one `SETUP` line with the
cause and exits `2`.
