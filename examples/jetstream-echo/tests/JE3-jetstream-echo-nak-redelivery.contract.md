# The JetStream echo worker recovers a failed echo publication by NAK and redelivery

## JE3

- **Actor:** a caller running `jetstream-echo-client` against the example's
  worker and a local real `nats-server` JetStream process.
- **Boundary:** the built client and the test-only fault-server binaries, which
  share the production receive and settlement path, the broker's parsed verbose
  protocol trace, and the broker's own description of the durable pull
  consumer.
- **Given:** an isolated broker with a temporary store directory and the
  durable pull consumer `echo-worker` on stream `ECHO`; the fault server's
  one-shot publisher returns a deterministic local `ClientError` before its
  first echo `PUB` and then delegates every later echo to the real
  `Client.publish`, so the failed-publish settlement runs the production path
  rather than a second implementation.
- **When:** the caller invokes `jetstream-echo-client` once with a distinctive
  payload and the broker's port.
- **Then:** the broker's initial outgoing `MSG` for the work is parsed and its
  reply-to field is bound as that delivery's acknowledgement address; an
  inbound `PUB` on exactly that subject carries the complete body `-NAK`; the
  one stored stream item is delivered twice — the trace shows the retry
  delivery of the identical work payload on a distinct acknowledgement subject,
  and the consumer reports `delivered.consumer_seq = 2` with
  `delivered.stream_seq = ack_floor.stream_seq = 1` and nothing pending. The
  retry echo reaches the inbox and body parsed from the work payload, and the
  client prints that same body.

**Why:** the worker acknowledges a delivery only after its echo publication
succeeds, so a failed echo must leave the work recoverable through a fresh
delivery rather than acknowledging and losing it. The relation binds the
initial delivery's own reply-to field to the `-NAK` actually published, and it
requires the retried echo to reach the inbox the work payload named with the
payload's own body, so an acknowledgement that settled the failed item cannot
pass as the advertised behaviour.

## Fixture

`JetStreamEchoNakContract.lean` is the scenario driver. It starts
`.lake/build/bin/jetstream-echo-fault-server` (built by name, not a default
target) against the broker supplied by the harness and waits until the broker
describes the durable consumer. It then settles two observations through its
own client — the client's submission on `echo.>` and the delivery on the
payload's inbox space — and runs `.lake/build/bin/jetstream-echo-client` with
the payload and the broker's port under a bounded wait. The inbox and expected
echo body are the parsed `reply` and `body` of the work payload the client
actually published, and the client's printed body is compared with the received
echo. Server children are stopped and reaped, and the observing client closed,
however the run ends.

The broker runs with `-DV`, so its protocol trace is in the temporary
`broker.log` named by `NATS_JETSTREAM_ECHO_BROKER_LOG`; `scripts/test.sh JE3`
sets that path. The driver parses the trace's `->> [MSG ...]` and
`<<- [PUB ...]` headers, pairs each with the `MSG_PAYLOAD` line that follows it
on the same connection, and decodes the payload through the JSON array the
server logs. A traced body is accepted only when its declared byte size equals
the decoded body's length, so a truncated line cannot satisfy the `-NAK`
relation; the acknowledgement bodies are short so the line is complete. The
initial and retry deliveries are identified by the whole work payload the
client published, so the observer's own copy of that publication (which has no
reply-to field) is not mistaken for a consumer delivery.

On the observed server version, `num_redelivered` in a consumer description
counts redelivered deliveries that are still outstanding: it reads `1` while
the retry is unacknowledged and returns to `0` once its `+ACK` is processed, so
a settled description cannot report the redelivery. The driver therefore makes
**no post-ACK `num_redelivered = 1` claim**. It asserts the redelivery relation
from the broker's delivery and acknowledgement positions — one stored stream
item delivered twice, `delivered.consumer_seq = 2`,
`delivered.stream_seq = ack_floor.stream_seq = 1`, `num_ack_pending = 0` —
together with the trace's exact initial `-NAK` and the retry delivery of the
identical work payload on a distinct acknowledgement subject.

`scripts/test.sh JE3` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -DV -sd <temporary store>` — and passes its port to the
driver as the first argument and in `NATS_JETSTREAM_ECHO_PORT`. The store
directory, the broker and its log are removed by the script's exit trap. There
is no fake broker: the publisher is the only substituted part, and every
broker-state and trace claim above is scoped to the version reported under
**Running**.

## Running

From the repository root, which builds the example and the fault server, starts
the isolated broker with its protocol trace and runs the driver:

    nix develop -c bash examples/jetstream-echo/scripts/test.sh JE3

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement and JetStream API claims, and the trace
shape the driver parses, are scoped to that observed server version. A passing
run prints one `PASS` line and exits `0`. No initial delivery of the submitted
work, no inbound `PUB` on its reply-to with the complete `-NAK` body, an
acknowledgement payload the trace truncates, no second delivery of the same
stored item, a client that does not print the echoed body, or a consumer still
reporting a pending acknowledgement prints `FAIL` with the observed values and
exits `1`. A missing `NATS_JETSTREAM_ECHO_BROKER_LOG`, which `scripts/test.sh`
always sets, or an absent driver is a failed run rather than a build-only
success.
