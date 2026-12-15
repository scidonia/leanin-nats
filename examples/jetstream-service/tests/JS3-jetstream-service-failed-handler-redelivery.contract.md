# A refused push result is settled `-NAK`, the same stream sequence is redelivered, and the retry's result is published before its `+ACK`

- **Actor:** a caller running `jetstream-service-caller push` against the
  test-only `jetstream-service-push-fault-server` worker and a local real
  `nats-server` JetStream process.
- **Boundary:** the built caller executable, the broker's publications,
  deliveries and settlements as its verbose protocol trace records them, and
  the caller's printed result.
- **Given:** a fresh broker with a temporary store directory; the fault worker
  is the production push worker with a one-shot publisher that refuses its
  first result publication with a typed local error before writing any `PUB`,
  and delegates every later result to the client's own publisher; it ensures
  stream `SERVICE` and durable push consumer `push-worker` on delivery subject
  `service.deliver.push`; and the caller submits one work payload with a
  distinctive body on `service.work.push`, naming an application inbox it holds
  in that payload (`{"reply": "<inbox>", "body": "<text>"}`).
- **When:** the caller invokes `jetstream-service-caller push` once for that
  work item through the built executable.
- **Then:** the broker trace's inbound publication on `service.work.push`
  parses to a `reply` inbox and a `body`; that `reply` is the subject the
  caller's own connection subscribed before publishing, and the parsed `body`
  is the submitted body; the same `SERVICE`/`push-worker` stream sequence is
  delivered at `delivery=1`, its exact raw acknowledgement reply is settled with
  the complete body `-NAK`, and the same stream sequence is redelivered at
  `delivery=2`; exactly one result publication has subject equal to the parsed
  `reply` and body equal to `push:` followed by the parsed `body`, it follows
  the retried delivery, and it precedes the complete `+ACK` on the retried
  delivery's exact raw acknowledgement reply; and the caller's printed stdout
  is that same result.

**Why:** a push delivery's own `reply` subject is its acknowledgement address,
not a route back to the caller. A refused result publication must leave the
delivery unsettled rather than acknowledged: settling it would let lost work
look completed, and the consumer would never redeliver it. The retry then runs
the same receive and settlement path, so the answer and its `+ACK` land on the
retried delivery. The relations bind the wire operands — the work
publication's parsed `reply` and `body`, the caller's subscription on that same
connection, both deliveries' decoded acknowledgement addresses, the first
delivery's exact raw reply and `-NAK` body, the result publication's subject
and body, and the retried delivery's exact raw reply and `+ACK` body — rather
than checking for expected tokens in the collected output.

## Fixture

`JetStreamServiceJS3Contract.lean` is the scenario driver. It starts the built
`.lake/build/bin/jetstream-service-push-fault-server` against the broker
supplied by the harness and waits until the trace records the worker's
subscription on `service.deliver.push`, so the caller cannot publish before the
delivery route is held. It then runs
`.lake/build/bin/jetstream-service-caller` once with the distinctive payload
and the broker's port under a bounded wait, and reads the broker's `-DV`
protocol trace from `NATS_JETSTREAM_SERVICE_BROKER_LOG` while the caller is
still waiting.

The one-shot publisher is the fault worker's own substitution: its first result
attempt returns a typed local error before any `PUB`, and every later attempt
calls `clientResult` over the real connection. The caller, the LeanIn transport,
the broker, the stream and durable consumer, the push worker's `-NAK`
publication, the broker's redelivery, the retry's result publication and its
`+ACK` are all real. The caller has no fault switch, no payload for it, and no
public failure field.

The trace is parsed into frames per connection: a header line is paired only
with the payload line that follows it on that same connection, so an
interleaved line from another client cannot stand in for a payload. The work
publication's header and body sizes must agree with the traced payload before
its JSON is read, and a header block prefix is stripped before decoding. Its
`reply` is bound to the `SUB` line the same connection recorded before the
publication; its `body` is bound to the submitted payload. The expected result
body is `push:` composed with that same parsed `body`.

A push delivery is selected by its reply decoding through the
acknowledgement-subject grammar to stream `SERVICE` and consumer `push-worker`.
The first and second deliveries are ordered by their trace positions; their
decoded addresses must name `delivery=1` and `delivery=2` with the same
`streamSeq`. The first delivery's settlement must be exactly one complete
`-NAK` on its exact raw reply; the retried delivery's settlement must be
exactly one complete `+ACK` on its exact raw reply. The result-publication
detector first finds its positive control — the single result on the parsed
`reply` with the composed body after the retried delivery — and only then
asserts that no matching result publication preceded the redelivery. The
result must precede the retried delivery's `+ACK` by trace position.

The observation window is shorter than the caller's result deadline and the
run reports the trace relation's own missing or mismatched frames, so a run
whose first delivery is acknowledged instead of `-NAK`ed fails on that traced
settlement and the missing `delivery=2` redelivery rather than on the caller's
timeout.

`scripts/test.sh` builds the example package's default targets and, for JS3,
also the non-default `jetstream-service-push-fault-server`, then starts the
isolated broker itself — `nats-server -a 127.0.0.1 -p -1 -js -DV -sd
<temporary store>` — passes its port to the driver as the first argument and in
`NATS_JETSTREAM_SERVICE_PORT`, and passes the trace's path in
`NATS_JETSTREAM_SERVICE_BROKER_LOG`. `-DV` adds the trace and changes no broker
behaviour. The store directory and the broker are removed by the script's exit
trap. Every server child is stopped and reaped and the caller is stopped
however the run ends. Each run uses a fresh broker and store; there is no fake
broker.

## Running

From the repository root:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JS3

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the acknowledgement-subject, redelivery and trace claims are
scoped to that observed server version. A passing run prints one `PASS` line
and exits `0`. A first delivery settled with anything other than the complete
`-NAK`, no redelivery of the same stream sequence at `delivery=2`, a result
publication other than the one bound to the parsed inbox and body, a result
publication before the redelivery or after the retried delivery's `+ACK`, a
missing or duplicated `+ACK`, or a printed body other than that result prints
`FAIL` with the observed values and exits `1`.
