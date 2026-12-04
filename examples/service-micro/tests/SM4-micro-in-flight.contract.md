# STATS observes accepted work while it is in flight

### SM4 — STATS observes accepted work while it is in flight

- **Actor:** a discovering NATS client using the public
  `Nats.Transport.TCP.Client.request`, on its own TCP connection, distinct from
  the connection that serves the service.
- **Boundary:** the discovering client's request on the exact root discovery
  subject `$SRV.STATS` and the response the broker delivers to it, while one
  endpoint handler is held.
- **Given:** a service built from one definition with one endpoint whose handler
  signals its entry and then waits for a fixture-controlled gate; the fixture has
  fed one endpoint request through the responder, the handler has signalled
  entry, and the gate is still closed; the instance id the build reported.
- **When:** the discovering client makes this one STATS request on the root
  subject `$SRV.STATS`, while the held handler is still waiting at the closed
  gate.
- **Then:** the response parses as JSON; its `type` is
  `io.nats.micro.v1.stats_response`; its `name`, `version` and `metadata` are the
  configured values and its `id` is the instance id the same service reported
  at build; its one endpoint entry binds the configured endpoint's subject, its
  `num_requests` is 1, its `num_errors` is 0, and its parsed `data.in_flight` is
  the number 1. The gate is opened only after this assertion, and the fixture
  then releases and joins the held handler during cleanup.

**Why:** a counter that only ever reports work after it finished cannot show
concurrency; the in-flight value has to be observed while the accepted work is
still running. `$SRV.STATS` reaches every service and names no instance, so the
response must report the answering instance's `Micro.id` itself. The handler
signals entry before it waits, and the instrumented wrapper raises the in-flight
count before it calls the handler, so the discoverer's observation is of
accepted work rather than of a timing race. The gate is opened only after the
assertion, so no completion can precede the observation. Reading
`data.in_flight` as a parsed number rather than as text makes the observation a
numeric one, and reading it from the endpoint's `data` member keeps the standard
response shape.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with the gated handler, the scripted clocks, the promise pair that is
the gate, the discovering client, and the parsed relations. The request subject
is `$SRV.STATS` whether the fixture serves its definition or the harness names
an external responder in `MICRO_SERVICE_EXTERNAL_RESPONDER`; in the latter case
the fixture starts no service, so only the discovering client acts and the same
assertion observes that responder.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM4

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM4 …` line and exits 0; a
failing run prints one `FAIL SM4 …` line naming the observation and exits 1.
