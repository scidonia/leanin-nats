# The push service answers on the work payload's inbox and acknowledges the delivery after the result

- **Actor:** a caller running `jetstream-service-caller push` against
  `jetstream-service-push-server` and a local real `nats-server` JetStream
  process.
- **Boundary:** the built caller and push-server executables, the broker's
  publications and deliveries as its verbose protocol trace records them, and
  the broker's own description of the durable push consumer `push-worker`.
- **Given:** a fresh broker with a temporary store directory; the push server
  ensures stream `SERVICE` and durable push consumer `push-worker` on delivery
  subject `service.deliver.push`; and the caller submits one work payload with
  a distinctive body on `service.work.push`, naming an application inbox it
  holds in that payload (`{"reply": "<inbox>", "body": "<text>"}`).
- **When:** the caller invokes `jetstream-service-caller push` once for that
  work item through the built executable.
- **Then:** the broker trace's inbound publication on `service.work.push`
  parses to a `reply` inbox and a `body`; the trace's result publication on
  exactly that parsed `reply` carries `push:` followed by that parsed `body`,
  and the caller's printed stdout is that result body; the trace's outbound
  push delivery carries an exact raw acknowledgement reply subject whose
  `$JS.ACK` fields the acknowledgement grammar decodes to stream `SERVICE`,
  consumer `push-worker`, and a stream sequence; on the delivery's own
  connection the result publication precedes an inbound `PUB`
  on that exact raw acknowledgement reply whose complete body is `+ACK`; and
  `$JS.API.CONSUMER.INFO.SERVICE.push-worker` reports an
  `ack_floor.stream_seq` that has reached the same delivery's parsed stream
  sequence.

**Why:** a push delivery's own `reply` subject is its acknowledgement
address, not a route back to the caller, so the answer travels on the inbox the
payload names. The worker must publish that answer before it acknowledges the
delivery: acknowledging first would let a lost result look like completed
work. The response relation binds the wire operands — the publication's parsed
`reply` and `body`, the result publication's subject and body, the delivery's
raw acknowledgement reply and stream sequence, the acknowledgement publication,
and the consumer's acknowledgement floor — rather than checking for expected
tokens in the collected output.

## Fixture

`JetStreamServiceJS1Contract.lean` is the scenario driver. It starts the built
`.lake/build/bin/jetstream-service-push-server` against the broker supplied by
the harness and waits until the broker describes the durable push consumer and
the trace records the worker's subscription on `service.deliver.push`, so the
caller cannot publish before the delivery route is held. It then runs
`.lake/build/bin/jetstream-service-caller` once with the distinctive payload
and the broker's port under a bounded wait, and reads the broker's `-DV`
protocol trace from `NATS_JETSTREAM_SERVICE_BROKER_LOG`.

The trace is parsed into frames per connection: a header line is paired only
with the payload line that follows it on that same connection, so an
interleaved line from another client cannot stand in for a payload. The work
publication's header and body sizes must agree with the traced payload before
its JSON is read, and a header block prefix, when traced, is stripped before
decoding. The caller's inbox operand is the `reply` member of that publication
— not the invocation payload, which is only an affirmative control that the
body the broker stored is the submitted one. The expected result body is
`push:` composed with that same parsed `body`.

The outbound push delivery is selected by its reply decoding through the
acknowledgement-subject grammar to stream `SERVICE` and consumer `push-worker`.
The broker traces the delivered message under the stream's work subject and
names the delivery route only in the worker's subscription, so the scenario
does not require the delivery's traced subject to be the consumer's delivery
subject; a flow-control or heartbeat message carries no such acknowledgement
address and cannot satisfy it. The result publication's connection, the
delivery's connection, and the `+ACK` publication's connection must be the
same worker connection, and the result publication's trace position must
precede the `+ACK` publication's on it. The acknowledgement floor is read from
the consumer description repeatedly under a bounded deadline shorter than the
consumer's 30-second acknowledgement wait; the scenario fails at its own
`Then` assertion when that floor never reaches the delivery's parsed stream
sequence, not on an outer timeout.

Every broker-state claim is scoped to the version reported under
**Running**. Server children are stopped and reaped and the observing client
closed however the run ends. Each run uses a fresh broker and store; there is
no fake broker.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -DV -sd <temporary store>` — passes its port to the driver
as the first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and passes the
trace's path in `NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and
changes no broker behaviour. The store directory and the broker are removed by
the script's exit trap.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JS1

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-subject, trace and consumer-description
claims are scoped to that observed server version. A passing run prints one
`PASS` line and exits `0`. A result absent from the inbox the work payload
names, a result body other than the one the payload's body composes, a printed
body other than that result, a delivery whose reply does not decode to the
push consumer, no `+ACK` on that delivery's raw reply after the result on the
same connection, or an acknowledgement floor that does not reach the
delivery's stream sequence prints `FAIL` with the observed values and exits
`1`.
