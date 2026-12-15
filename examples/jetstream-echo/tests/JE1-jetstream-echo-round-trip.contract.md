# The JetStream echo example answers on the caller's payload inbox and settles the delivery

- **Actor:** a caller running `jetstream-echo-client` against `jetstream-echo-server`
  and a local real `nats-server` JetStream process.
- **Boundary:** the built client and server binaries, the broker's publications,
  and the broker's own description of the durable pull consumer.
- **Given:** an isolated broker with a temporary store directory; the example
  server's durable pull consumer `echo-worker` on stream `ECHO`; and a caller
  inbox that travels in the submitted work payload (`{"reply": "<inbox>",
  "body": "<text>"}`).
- **When:** the caller invokes `jetstream-echo-client` once with a distinctive
  payload and the broker's port.
- **Then:** the work payload the client actually published parses to a `body`
  equal to the invocation payload (an affirmative control) and to a `reply`
  naming the inbox; the echo arrives on that `reply` inbox with a body equal to
  that parsed `body`; the client's printed body equals the observed echo body;
  and `$JS.API.CONSUMER.INFO.ECHO.echo-worker` reports `num_ack_pending = 0` with
  its acknowledgement floor at the delivered position. On the same durable
  consumer, before the invocation, a control delivery is taken unacknowledged
  and the same `num_ack_pending` field is observed positive, then observed zero
  after the control is acknowledged — so the final zero rests on a detector this
  run has seen move both ways.

**Why:** a JetStream delivery's own `reply` subject is its acknowledgement
address, not a route back to the caller. The answer route travels in the payload.
A worker that echoes to the delivery's reply subject leaves the caller waiting on
an inbox it told nobody about, and a worker that acknowledges before its echo
publication succeeds hides lost work. The response relation binds the wire
operands — the publication's parsed `body` and `reply` inbox, the echo's subject
and body, and the client's printed body — rather than checking for expected text
in the client's output, and an unchecked `num_ack_pending = 0` is replaced by a
detector control that shows the same consumer reporting both states.

## Fixture

`JetStreamEchoContract.lean` is the scenario driver. It starts the built
`.lake/build/bin/jetstream-echo-server` against the broker supplied by the
harness and waits until the broker describes the durable consumer. It then
pauses that worker and, once the consumer reports no waiting pull request,
publishes one control delivery on `echo.control` (inside the consumer's
`echo.>` filter) and takes it with the public fetch API on
`ECHO`/`echo-worker` without acknowledging it. The consumer description is read
at that point and must report `num_ack_pending > 0`; the control delivery is
acknowledged on its own reply subject, and the same field must return to zero.
That control is the positive observation of the detector the final zero depends
on, and it uses the same durable consumer the caller's work uses. The driver
then restarts the worker, settles two observations through the public LeanIn client
— the work submission on `echo.>` and the delivery on the caller's inbox space —
and runs `.lake/build/bin/jetstream-echo-client` with the payload and the
broker's port under a bounded wait. The inbox operand is the `reply` member of
the work payload the client actually published, and the expected echo body is
that same publication's parsed `body`; the client's printed body is compared
with the received echo. Neither comparison uses the invocation payload as an
expected value directly: the invocation payload is only an affirmative control
on the publication the broker saw. The inbox is not read from the client's
diagnostics. The driver finally asks the broker for the consumer description and
requires no pending acknowledgement. Server children are stopped and reaped, and
the observing client closed, however the run ends.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its port to the driver as the first
argument and in `NATS_JETSTREAM_ECHO_PORT`. The store directory and the broker
are removed by the script's exit trap. There is no fake broker: the scenario
exercises the real server process, and every broker-state claim above is scoped
to the version reported under **Running**.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-echo/scripts/test.sh

Or, with an already-started `nats-server -js` whose port is known, from the
example package after building the native driver:

    lake build jetstream-echo-contract
    ./.lake/build/bin/jetstream-echo-contract <port>

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-position and JetStream API claims are scoped
to that observed server version. A passing run prints one `PASS` line and exits
`0`. No delivery on the inbox the payload names, an echo carrying other text, a
nonzero client exit or other printed body, or a consumer still reporting a
pending acknowledgement prints `FAIL` with the observed values and exits `1`.
