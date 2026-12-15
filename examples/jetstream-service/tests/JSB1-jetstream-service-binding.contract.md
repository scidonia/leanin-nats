# The bound service publishes the handler's result on the payload's inbox before it settles the delivery

- **Actor:** the example's scenario driver process, acting as a library caller
  that invokes `Nats.JetStream.Service.run` in-process against a local real
  `nats-server` JetStream process on its own broker connection.
- **Boundary:** the public `Service.run` entry point and its returned
  `Except (Failure ClientError) End`; the observer client's inbox subscriptions
  — a second real connection of the driver process — and the service client's
  connection as the verbose protocol trace records it. No private binding
  field, runtime internal, or fake loop is inspected.
- **Given:** a fresh broker with a temporary store directory; the `SERVICE`
  stream and the durable consumers `push-worker` and `pull-worker` ensured
  through the example's administration helpers on a separate setup client; one
  observer client carrying the answered inbox (and, in push mode, the term
  inbox), flushed once and kept open for the mode; one service client per mode
  that carries the work publication, the `Service.run` invocation and the
  close; one push work item, one push term item and one pull work item, each
  naming a distinct application inbox in its payload (`{"reply": "<inbox>",
  "body": "<text>"}`). The observer is a real client, not a fake: the transport
  requests `echo:false` once the server announces protocol 1, so a connection
  does not receive its own publications and the inbox subscriptions must not
  share the service client's connection.
- **When:** the driver subscribes the answered inbox (and, in push mode, the
  term inbox) on the observer client and calls `client.flush`, starts
  `Service.run` for the push binding in a task on the service client, reads the
  service connection's id from the trace's subscription on
  `service.deliver.push`, publishes the two push items, observes the observer's
  mailboxes and the trace, closes the service client once the settlements are
  observed, and awaits the run; it closes the observer after. It then repeats
  with the pull binding: subscribe the pull inbox on a fresh observer and
  flush, start the run on a fresh service client with `window := 1` and a
  30-second deadline, read the service connection's id from its first fetch
  request on `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker`, publish the pull
  item, close the service client, await the run, and close the observer.
- **Then:** for the push answered delivery, the trace shows exactly one result
  publication on the inbox parsed from the work publication's `reply`, carrying
  `push:` followed by the parsed `body`, and exactly one `+ACK` on that
  delivery's exact raw `$JS.ACK` reply (decoding to `SERVICE`/`push-worker`/a
  stream sequence), on the service client's connection and after the result;
  the driver's inbox subscription received that result. For the pull answered
  delivery the same relation holds with `SERVICE`/`pull-worker` and `pull:`.
  For the push term item, exactly one `+TERM` is published on its raw reply and
  no result publication arrives on its named inbox. Each run returns
  `.ok .closed` after the driver's close.

**Why:** a delivery's own `reply` subject is its acknowledgement address, not
a route back to the caller, so the answer travels on the inbox the payload
names. The binding must publish that answer before the settlement of the same
delivery: settling first would let a lost result look like completed work. The
relations bind the wire operands — the work publication's parsed `reply` and
`body`, the result publication's subject and payload, the delivery's exact raw
acknowledgement reply and decoded stream sequence, the settlement publication,
the inbox receipt, and the run's typed end — rather than checking for expected
tokens in collected output.

## Fixture

`JetStreamServiceBindingContract.lean` is the scenario driver. It connects a
separate setup client, ensures the `SERVICE` stream and the two durable
consumers through the example's public helpers, and closes it. For each mode it
starts a fresh observer client, subscribes the answered inbox (and, in push
mode, the term inbox) on it, and flushes it once. It then starts a fresh
service client and runs a `Binding` whose handler returns `.answer inbox
"<mode>:" ++ body .ack` for the answered item and, in push mode, `.settle
.term` for the term item; the binding's publisher is the service client's
`publish`.

The observer is a second real client of the same process, not a fake. The
transport requests `echo:false` once the server announces protocol 1
(`Nats/Connection.lean:256,386`, pinned by `NatsTest/Connection.lean:238`), so a
connection's own publications are not delivered back to it; the inbox
subscriptions therefore cannot share the service client's connection. The
result publication and the settlement are both emitted by the service client,
while the receipts are observed on the observer.

The driver waits for the run to reach the broker before publishing: a bounded
wait for the trace's `SUB` on `service.deliver.push` (push), or for the trace's
first fetch request on the consumer's `$JS.API.CONSUMER.MSG.NEXT` subject
(pull), whose connection id is the service connection. These waits are setup
controls; a relation that does not hold is reported by the scenario's own
assertion, not by those waits.

The broker's `-DV` trace is parsed into frames per connection: a header line is
paired only with the payload line that follows it on that same connection, so
an interleaved line from another client cannot stand in for a payload. The
work payload is read from the traced publication and its declared byte size
must agree with the traced payload; the expected result is composed from that
same parsed `body`, and its inbox from the same parsed `reply`, rather than
from retyped fixture values. A delivery is selected by its reply decoding
through the acknowledgement-subject grammar to `SERVICE` and the mode's
consumer, and is matched to the work item by its traced payload's `body`. The
result publication, the delivery, and the settlement are on the service
connection, and the result's trace position must precede the settlement's on
it. The term item's raw reply is checked for exactly one `+TERM` and its named
inbox for no publication at all; after the push relations hold, the observer's
term mailbox must be empty, with the answered receipt as the affirmative
control that the observer's connection carries the result path.

The run states the binding's result-before-settlement rule directly: a
delivery settled `+ACK` while no result publication reaches its parsed inbox
fails the relation after the `+ACK` is observed. The term item's settlement and
each run's clean end are separate relations.

No external system is faked: the broker, the LeanIn transport, the runtimes and
the clocks are real; the only caller-supplied values are the handler's
composed body and outcome, the `publish` closure, and the observer's inbox
subscriptions. There is no fake `Ops` and no scripted clock. Every broker-state
claim is scoped to the version reported under **Running**. Each run uses a
fresh broker and store; the observer clients, the service clients and the setup
client are closed however the run ends, and the harness's exit trap removes the
store and the broker.

## Running

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -DV -sd <temporary store>` — builds the non-default
`jetstream-service-binding-contract` executable target, and runs
`.lake/build/bin/jetstream-service-binding-contract` with the broker's port as
its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and the trace's path in
`NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and changes no broker
behaviour. The store directory and the broker are removed by the script's exit
trap.

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JSB1

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-subject, trace and delivery claims are
scoped to that observed server version. A passing run prints one `PASS` line
and exits `0`. A missing result publication on a parsed inbox, a result body
other than the one the parsed body composes, an inbox receipt other than that
result, a delivery whose reply does not decode to the mode's consumer, no
`+ACK` on that delivery's raw reply after the result on the same connection, a
`+TERM` other than exactly once on the term item's raw reply, a result on the
term item's inbox, or a run that does not end `.ok .closed` after the close
prints `FAIL` with the observed values and exits `1`.
