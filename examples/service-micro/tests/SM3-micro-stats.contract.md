# STATS reports completed runtime work and its start instant

### SM3 — STATS reports completed runtime work and its start instant

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request`, on its own LeanIn connection, distinct from
  the connection that serves the service.
- **Boundary:** the discovering client's request on the exact root discovery
  subject `$SRV.STATS` and the response the broker delivers to it.
- **Given:** a service built from one definition with one endpoint whose handler
  raises, with a fixed wall-clock instant and a monotonic clock that yields two
  known readings for the handler's work; the fixture has fed one endpoint
  invocation through the service runtime and observed its handoff, so the
  handler has raised and the runtime has completed that accepted work; the
  instance id the build reported.
- **When:** the discovering client makes this one STATS request on the root
  subject `$SRV.STATS`, after the failing handler has completed.
- **Then:** the response parses as JSON; its `type` is
  `io.nats.micro.v1.stats_response`; its `name`, `version` and `metadata` are the
  configured values and its `id` is the instance id the same service reported
  at build; its `endpoints` array has the one configured entry, whose subject is
  the configured subject, whose `num_requests` is 1, whose `num_errors` is 1,
  whose `last_error` is that handler's own message, whose `processing_time` and
  `average_processing_time` are the difference between the two clock readings,
  and whose `data.in_flight` is the number 0; and `started` parses as an
  ISO8601 instant equal to the fixed wall-clock instant — not merely text that
  contains its fields.

**Why:** counters are only evidence if they are fed by the runtime's own
accepted work, so the scenario drives one invocation through the responder and
waits for the runtime to report its completion before asking for the counters.
`$SRV.STATS` reaches every service and names no instance, so the response must
report the answering instance's `Micro.id` itself. The injected clocks make the
request count, the error count, the error's own message, the processing time
and the start instant exact values the fixture chose, so a response that
reports a different count, a different instant or a merely similar timestamp
fails. `in_flight` is read as the parsed number zero rather than as a string,
and it is read from the endpoint's `data` member, which is where the protocol
permits implementation-specific statistics.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with the raising handler, the accepting contract, the scripted wall
and monotonic clocks, the discovering client, and the parsed relations. The
handler's exception is the runtime's own error path; it publishes no answer, so
the invoking caller settles as its bounded timeout while the runtime's fault
report is what says the work completed. The request subject is `$SRV.STATS`
whether the fixture serves its definition or the harness names an external
responder in `MICRO_SERVICE_EXTERNAL_RESPONDER`; in the latter case the fixture
starts no service, so only the discovering client acts and the same assertion
observes that responder.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM3

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM3 …` line and exits 0; a
failing run prints one `FAIL SM3 …` line naming the observation and exits 1.
