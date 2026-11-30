# The JetStream echo worker terminally settles malformed work and keeps serving

## JE2

- **Actor:** a caller running `jetstream-echo-client` against
  `jetstream-echo-server` and a local real `nats-server` JetStream process.
- **Boundary:** the built client and server binaries, the broker's parsed
  verbose protocol trace, and the broker's own description of the durable pull
  consumer.
- **Given:** an isolated broker with a temporary store directory and the
  example server's durable pull consumer `echo-worker` on stream `ECHO`. Before
  the caller action, a control work item on that same consumer is taken
  unacknowledged, NAKed, and delivered again; the same `num_redelivered` field
  the post-settlement comparison reads is observed positive (`> 0`) while the
  control's retry is outstanding, then the retry is acknowledged and the
  post-acknowledgement settled baseline recorded. Then one short malformed payload
  (bytes that are not a work payload) is published as the next work item and
  its stream sequence recorded, the normal worker is started, and the worker is
  observed through the consumer description to settle that item with no pending
  acknowledgement. The expected `+TERM` trace line is not used as a setup gate.
- **When:** the caller invokes `jetstream-echo-client` once with a distinctive
  payload and the broker's port.
- **Then:** the broker's outgoing `MSG` for the malformed delivery is parsed and
  its reply-to field is bound as that delivery's acknowledgement address; an
  inbound `PUB` on exactly that subject carries the complete body `+TERM`; the
  malformed item's post-settlement `num_redelivered` reading is at most the
  control's settled baseline — the asserted proposition is the `≤` relation,
  and equality is what this server version reports in practice. The worker
  publishes the later valid item's parsed payload body on the inbox that
  payload names, the client prints that same body, and the consumer reports
  `num_ack_pending = 0` with its acknowledgement floor at the delivered
  position.

**Why:** the worker must not leave a payload it cannot decode unacknowledged,
because a broker would redeliver it forever; and it must keep serving after
that terminal settlement. The relation binds the malformed delivery's own
reply-to field to the acknowledgement actually published on the wire, checks
that body exactly, and compares the redelivery detector against a control that
made the same field report an outstanding redelivery, so a dropped or renamed
acknowledgement cannot pass as the advertised behaviour.

## Fixture

`JetStreamEchoTermContract.lean` is the scenario driver. It starts the built
`.lake/build/bin/jetstream-echo-server` against the broker supplied by the
harness, waits until the broker describes the durable consumer, stops that
worker, and waits until the consumer reports no waiting pull request. With the
worker paused it publishes one control delivery on `echo.control` (inside the
consumer's `echo.>` filter), fetches it through the public fetch API, observes
`num_ack_pending > 0`, publishes `-NAK` on the control's own reply subject,
fetches the redelivery, observes `num_redelivered > 0` while that retry is
outstanding, acknowledges it, and records the post-acknowledgement settled
`num_redelivered` value. It then publishes the short malformed bytes on
`echo.malformed`, reads the stream's `last_seq` as that item's stream sequence,
and restarts the worker. The driver waits for the malformed item's settlement
through `$JS.API.CONSUMER.INFO.ECHO.echo-worker` — its delivered and
acknowledged stream sequences have reached the recorded sequence with
`num_ack_pending = 0` — reads the consumer description again, requires that
post-settlement `num_redelivered` reading to be at most the control baseline,
and only then runs the client.

The broker runs with `-DV`, so its protocol trace is in the temporary
`broker.log` named by `NATS_JETSTREAM_ECHO_BROKER_LOG`; `scripts/test.sh JE2`
sets that path. The driver parses the trace's `->> [MSG ...]` and
`<<- [PUB ...]` headers, pairs each with the `MSG_PAYLOAD` line that follows it
on the same connection, and decodes the payload through the JSON array the
server logs. A traced body is accepted only when its declared byte size equals
the decoded body's length, so a truncated line cannot satisfy the `+TERM`
relation; the acknowledgement bodies are short so the line is complete. The
driver also settles two observations through its own client — the client's
submission on `echo.>` and the delivery on the payload's inbox space — and runs
`.lake/build/bin/jetstream-echo-client` with the payload and the broker's port
under a bounded wait. The inbox and expected echo body are the parsed `reply`
and `body` of the work payload the client actually published, and the client's
printed body is compared with the received echo. Server children are stopped
and reaped, and the observing client closed, however the run ends.

`scripts/test.sh JE2` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -DV -sd <temporary store>` — and passes its port to the
driver as the first argument and in `NATS_JETSTREAM_ECHO_PORT`. The store
directory, the broker and its log are removed by the script's exit trap. There
is no fake broker: the scenario exercises the real server process, and every
broker-state and trace claim above is scoped to the version reported under
**Running**.

On the observed server version, `num_redelivered` in a consumer description
counts redelivered deliveries that are still outstanding: it is positive while
the control's retry is unacknowledged and returns to its settled value once that
delivery is acknowledged. The control therefore affirms the detector with its
positive reading; the malformed item's post-settlement comparison uses the
settled baseline and asserts the `≤` relation.

## Running

From the repository root, which builds the example, starts the isolated broker
with its protocol trace and runs the driver:

    nix develop -c bash examples/jetstream-echo/scripts/test.sh JE2

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement and JetStream API claims, and the trace
shape the driver parses, are scoped to that observed server version. A passing
run prints one `PASS` line and exits `0`. No outgoing `MSG` for the malformed
item, no inbound `PUB` on its reply-to with the complete `+TERM` body, an
inbound acknowledgement payload the trace truncates, a malformed item whose
post-settlement `num_redelivered` reading exceeds the control baseline, a client
that does not print the echoed body, or a consumer still reporting a pending
acknowledgement prints `FAIL` with the observed values and exits `1`. A missing `NATS_JETSTREAM_ECHO_BROKER_LOG`, which
`scripts/test.sh` always sets, or an absent driver is a failed run rather than a
build-only success.
