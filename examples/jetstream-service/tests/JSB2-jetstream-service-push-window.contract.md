# A grouped push phase subscribes as its consumer's queue group and an ungrouped capped phase holds its configured in-flight window

- **Actor:** the example's scenario driver process, acting as a library caller
  that runs two push phases over `JetStreamService.pushOps` against one local
  real `nats-server` JetStream process, each phase on its own service
  connection.
- **Boundary:** the public `Service.run` entry point and its returned
  `Except (Failure ClientError) End` for each phase; the driver's own handler
  concurrency counter (the window phase only); the service connection as the
  verbose protocol trace records it. No private binding field, runtime
  internal, or fake loop is inspected.
- **Given:** a fresh broker with a temporary store directory; the `SERVICE`
  stream ensured through the example's helper on a separate setup client; two
  durable push consumers the driver creates on that stream through the public
  `Api.Consumer.CreateRequest` exchange route, both `ack_policy := explicit`,
  `deliver_policy := all`, `ack_wait := 30s`, `max_deliver := none`,
  `max_waiting := none` and `max_ack_pending := 32` — well above the window, so
  the server's own pending bound cannot explain a handler cap:
  `window-worker` with `deliver_subject := "service.deliver.window"`,
  `deliver_group := "service-window"` and filter `service.work.window`, and
  `cap-worker` with `deliver_subject := "service.deliver.cap"`,
  `deliver_group := none` and filter `service.work.cap`. Six distinct works are
  published on each filter, each naming an application inbox in its payload
  (`{"reply": "<inbox>", "body": "<text>"}`). Phase 1 binds
  `maxInFlight := none`; phase 2 binds `maxInFlight := some 2`.
- **When:** phase 1 opens a fresh service client and starts `Service.run` in a
  task for a `Binding` whose `spec` names `window-worker`'s delivery subject
  and queue group, whose `spec.delivery` is the explicit configuration
  (`ackPolicy := explicit`, `ackWait := 30_000` monotonic milliseconds,
  `maxDeliver := none`, `maxAckPending := none`), whose mode is
  `.push JetStreamService.pushOps none`, and whose handler returns
  `.settle .ack`. It waits, within a bounded setup control, for the trace's
  `SUB` on `service.deliver.window` and records the connection that made it,
  publishes the six works on that connection, waits within a bound until the
  six settlements are traced, closes the client, and awaits the run. Phase 2
  repeats on a fresh service client with `cap-worker`'s ungrouped spec,
  `.push JetStreamService.pushOps (some 2)`, and a handler that increments an
  in-flight counter, records the maximum, waits about 250 ms through the
  drivers' asynchronous sleep, decrements, and returns `.settle .ack`; it waits
  for the `SUB` on `service.deliver.cap`, publishes its six works, waits until
  the six settlements are traced and the counter is idle, closes, and awaits
  `.ok .closed`. No cross-phase ordering is asserted, and the phases share no
  consumer, delivery subject or filter.
- **Then:** phase 1's trace shows exactly one inbound
  `SUB service.deliver.window service-window <sid>` on the service connection,
  the consumer's exact group token; six works are delivered once and each
  receives exactly one complete `+ACK` on its own raw `$JS.ACK` reply
  (decoding to `SERVICE`, `window-worker` and a stream sequence) on that
  connection. Phase 2's trace shows the service connection's
  `SUB service.deliver.cap` carrying no queue group — the inverse control; the
  peak concurrent handler invocations is exactly 2 — never 3, and it reaches 2
  as the counter's affirmative control; six works are delivered once and each
  receives exactly one complete `+ACK` on its own raw `$JS.ACK` reply
  (decoding to `SERVICE`, `cap-worker` and a stream sequence) on that
  connection. Each phase returns `.ok .closed` after its client closes.

**Why:** a consumer that names a queue group is a shared delivery route, and a
service that ignores the group subscribes as an independent member on the
delivery subject; the group token in the `SUB` is the wire evidence that the
caller's subscription is the consumer's, and it is read from the consumer the
driver created rather than retyped. The window relation needs deliveries to be
observable, and a grouped push consumer's server delivers only to interest in
its queue group: on a subject-only route a grouped consumer receives nothing.
The two relations therefore use two consumers — the grouped one for the group
token, the ungrouped one for the window — so neither relation can mask the
other. On the authorized Snapshot B, phase 1 reports the missing group token
and the deliveries and acknowledgements its absence suppresses, which are the
group route's consequence rather than the window's red; phase 2's ungrouped
consumer does deliver on the subject-only route, and the binding's degraded
unbounded window lets its peak exceed 2, which is the window's red. Both are
the scenario's own assertions and are reported in one `FAIL` line. Six 250 ms
handlers against a cap of two make the overrun deterministic, and the peak of
exactly 2 is what separates a working window from a run that never fills it.
Each phase's settlements and clean end are affirmative controls: the
subscription really receives, and the caller's own close is the clean path.

## Fixture

`JetStreamServicePushWindowContract.lean` is the scenario driver. It connects a
separate setup client, ensures the `SERVICE` stream, creates the `window-worker`
and `cap-worker` consumers through the public create exchange, and closes it.
It then runs the grouped phase on one fresh service client and the window
phase on another, each with its own binding.

Each consumer's group, delivery subject and filter are the fixture's own
values, and each phase's binding `spec` is read back from the same consumer
configuration, as are the phase's work subject and the six payload bodies. The
window limit is the same `2` the window binding passes as `maxInFlight` and the
peak assertion compares against. The acknowledgement wait in the bindings'
delivery configuration is derived from the consumer's 30-second nanosecond
value, so the engine's pending bound cannot refuse a delivery the window would
admit.

Each phase waits for the run to reach the broker before publishing: a bounded
poll for the trace's `SUB` on its delivery subject, whose connection id is the
phase's service connection. Those waits name the subject only, never the group,
so a run whose subscription carries no group token still reaches the scenario's
own assertions. The settlement wait polls until the phase's six deliveries are
traced, each with exactly one `+ACK` on its own raw reply; the window phase's
wait also requires its counter to be idle. These waits are bounded setup
controls; a relation that does not hold is reported by the scenario's own
assertions, not by those waits.

The broker's `-DV` trace is parsed into frames per connection: a header line is
paired only with the payload line that follows it on that same connection, so
an interleaved line from another client cannot stand in for a payload. A traced
body is accepted only when its declared byte size agrees with the traced
payload. A delivery is identified by its reply decoding through the
acknowledgement-subject grammar to `SERVICE` and the phase's consumer, and its
payload must parse as the example's work payload; each of the phase's six
fixture bodies must appear in exactly one delivery. The `+ACK` expectation is
the protocol body the transport publishes for `.ack`, not a retyped string.

No external system is faked: the broker, the LeanIn transport, the example's
`pushOps`, the runtimes and the clock are real; the only caller-supplied values
are the two consumer specs the driver creates, phase 1's plain `.settle .ack`
handler, and phase 2's handler with its concurrency counter and 250 ms
asynchronous wait. There is no driver-local `Push.Ops` literal, no fake `Ops`
and no scripted clock: both phases pass `JetStreamService.pushOps`, so the
queue-aware subscription route is the code under test. Every broker-state claim
is scoped to the version reported under **Running**. Each run uses a fresh
broker and store; each phase's service client and the setup client are closed
however the run ends, and the harness's exit trap removes the store and the
broker.

Expected failure before the queue-aware route lands: on the authorized Snapshot
B, the binding's push arm passes `deliverGroup := none` and
`maxInFlight := none` to the push runtime while `pushOps` still lacks the
queue-aware subscription. Phase 1's traced `SUB` then carries no group token
on `service.deliver.window`, and its six deliveries and acknowledgements are
absent because a grouped push consumer's server delivers only to queue-group
interest; that absence is reported as the group route's consequence, not as the
window's red. Phase 2's ungrouped `cap-worker` delivers on the subject-only
route, and its peak concurrency exceeds 2 — that is the window's red. Both
appear in one `FAIL` line. A pass there is vacuous; a missing `SUB` setup
control, a build failure, a missing fixture, or a watchdog expiry is not a red;
and phase 2's deliveries failing to flow on Snapshot B is a fixture finding
rather than the red.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-service-push-window-contract` executable target, and runs
`.lake/build/bin/jetstream-service-push-window-contract` with the broker's port
as its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and the trace's
path in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and changes
no broker behaviour. The store directory and the broker are removed by the
script's exit trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JSB2

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the queue-group, subscription and delivery claims are scoped to
that observed server version. A passing run prints one `PASS` line and exits
`0`. A grouped phase's `SUB` that carries no group token or a token other than
its consumer's, an ungrouped phase's `SUB` that carries any group token, a peak
concurrency above or below the configured window of 2, a delivery whose reply
does not decode to the phase's consumer, a missing or duplicated work item, a
delivery with no `+ACK` or with more than one on its raw reply, an `+ACK` off
the phase's service connection, or a phase that does not end `.ok .closed`
after the close prints one `FAIL` line with every observed problem from both
phases and exits `1`.
