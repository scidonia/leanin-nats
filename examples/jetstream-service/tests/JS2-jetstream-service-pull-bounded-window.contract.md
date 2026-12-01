# The pull service fetches one delivery at a time, and each work payload's own inbox receives its result

- **Actor:** two caller processes running `jetstream-service-caller pull`
  against the running `jetstream-service-pull-server` and a local real
  `nats-server` JetStream process; the actual `jetstream-service-push-server`
  process started in the same run supplies the positive control for the
  consumer-description reading.
- **Boundary:** the built caller, pull-server and push-server executables, the
  broker's publications, deliveries and settlements as its verbose protocol
  trace records them, and the broker's own description of the durable
  consumers `pull-worker` and `push-worker`.
- **Given:** a fresh broker with a temporary store directory; the push server
  runs idly as a topology control beside the pull server, so between them they
  ensure stream `SERVICE` and durable consumers `push-worker` and
  `pull-worker`; the broker describes `push-worker` with
  `deliver_subject` `service.deliver.push` and `pull-worker` with `max_waiting`
  4 and no `deliver_subject`; the broker trace shows the worker's initial pull
  request on `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker`; and two callers
  each submit a distinctive body on `service.work.pull` concurrently, naming
  separate application inboxes it holds in the payload
  (`{"reply": "<inbox>", "body": "<text>"}`).
- **When:** the two callers submit their work items concurrently through the
  built executable.
- **Then:** every traced pull request on
  `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker` parses to a JSON `batch`
  member of exactly 1; each of the two traced work publications parses to a
  `reply` inbox and a `body`, and each binds to an inbound result publication
  on exactly that `reply` carrying `pull:` followed by exactly that `body`, and
  to that caller's printed stdout; from the traced outbound deliveries whose
  reply subjects the acknowledgement grammar decodes to stream `SERVICE` and
  consumer `pull-worker`, together with the inbound `PUB`s on each delivery's
  exact raw reply subject whose complete body is `+ACK`, the maximum
  delivered-but-unacknowledged count never exceeds 1; and the broker's
  description of `pull-worker`, read through its
  `ConsumerInfo.config.deliver_subject` field, names it on stream `SERVICE`
  with `max_waiting` 4 and no `deliver_subject`, while the same run's
  description of `push-worker`, read through the same field, reports
  `service.deliver.push`.

**Why:** a pull consumer with no `deliver_subject` delivers nothing until a
fetch asks for it, so `batch` decides how much unsettled work one request may
bring. A batch larger than the configured window delivers several messages
before any of them can be settled, which is the coupling between answered work
and in-flight work the service's completion-paced loop exists to avoid. The
consumer's `max_waiting` bounds the fetch requests the server may hold waiting
for the consumer; it is a different limit from the runtime's active window, so
observing `max_waiting` 4 does not stand in for observing a window of one. The
relation binds the wire operands — each work payload's parsed `reply` and
`body`, the result publication's subject and body, the caller's printed output,
the batch the request asked for, the delivery's exact raw acknowledgement reply
and the `+ACK` on it — rather than checking for expected tokens in collected
output. Both work publications, both result publications, both caller outputs,
and the delivery/acknowledgement observations are positive controls: a relation
bound to no observed frame fails rather than passing vacuously. The description
of `push-worker` is the positive control for the delivery-subject reading: its
present value exercises the same field detector whose absence on `pull-worker`
the outcome asserts, so a detector that never reports a present value fails in
the same run.

## Fixture

`JetStreamServiceJS2Contract.lean` is the scenario driver. It starts the built
`.lake/build/bin/jetstream-service-push-server` as an idle topology control
against the broker supplied by the harness and waits for the broker to describe
`push-worker`, recording that description's
`ConsumerInfo.config.deliver_subject` value. It then starts the built
`.lake/build/bin/jetstream-service-pull-server` and waits until the broker
describes the durable pull consumer and the trace records the worker's initial
pull request, so both callers submit into a fetch that is already outstanding
rather than racing its publication. It then starts
`.lake/build/bin/jetstream-service-caller` twice with the two distinctive
payloads and the broker's port, without waiting for the first, so the two
submissions overlap; it collects each caller's exit status and output under a
bounded wait, and reads the broker's `-DV` protocol trace from
`NATS_JETSTREAM_SERVICE_BROKER_LOG`.

The trace is parsed into frames per connection: a header line is paired only
with the payload line that follows it on that same connection, so an
interleaved line from another client cannot stand in for a payload. A
publication's header and body sizes must agree with the traced payload before
its JSON is read. Each pull request's `batch` is read from its own traced
payload; every request must ask for exactly the configured window bound. The
two work publications are read as the two submissions; each one's `reply`
operand is the application inbox its JSON names, and the expected result body
is `pull:` composed with that same publication's `body`. The caller that
submitted a body must print exactly that result, and the work publications must
carry the two submitted bodies exactly once each with distinct inboxes.

The outbound deliveries are selected by their reply decoding through the
acknowledgement-subject grammar to stream `SERVICE` and consumer
`pull-worker`. Each delivery must be followed by exactly one inbound `PUB` on
its exact raw reply subject with the complete body `+ACK`, on the delivery's
own connection. The maximum delivered-but-unacknowledged count is then
computed from those bound pairs only: scanning the worker connection's trace in
order, a traced delivery raises the count and its own matching `+ACK`
publication lowers it, so an acknowledgement that names a different subject
cannot lower the count and a marker matching nothing cannot make the scenario
pass.

The consumer's name, `max_waiting` and absent `deliver_subject` are read from
`$JS.API.CONSUMER.INFO.SERVICE.pull-worker`, and the push control's present
`deliver_subject` is read from
`$JS.API.CONSUMER.INFO.SERVICE.push-worker` through the same field, so the
absence reading is exercised in the same run by a detector observed to report a
present value. The bound is a consumer setting and the delivery subject
confirms the pull configuration, neither of which stands in for the runtime's
active window, which is observed only through the request's `batch` and the
outstanding count.

Every reading is retried under a bounded deadline shorter than the consumer's
30-second acknowledgement wait, so a relation that never settles is reported by
the scenario's own `Then` assertion rather than by an outer timeout. The push
control and pull server children are stopped and reaped and the observing
client closed however the run ends. Each run uses a fresh broker and store;
there is no fake broker.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -DV -sd <temporary store>` — passes its port to the driver
as the first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and passes the
trace's path in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and
changes no broker behaviour. The store directory and the broker are removed by
the script's exit trap.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JS2

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the trace, batch and consumer-description claims are scoped to
that observed server version. A passing run prints one `PASS` line and exits
`0`. A pull request whose `batch` is not 1, a missing or misdirected work or
result publication, a caller that prints a body other than its own result, a
missing `+ACK` on a delivery's own raw reply subject, more than one delivery
outstanding at once, a consumer description that is not `pull-worker` with
`max_waiting` 4 and no `deliver_subject`, or a `push-worker` description whose
`deliver_subject` is not `service.deliver.push` prints `FAIL` with the observed
values and exits `1`.
