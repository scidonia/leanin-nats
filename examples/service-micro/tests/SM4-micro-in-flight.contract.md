# STATS observes accepted work while it is in flight

### SM4 — STATS observes accepted work while it is in flight

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request` on its own LeanIn connection, distinct from
  the connection that serves the service, and a caller on another connection
  that feeds the held endpoint.
- **Boundary:** the discoverer's two requests on the exact root discovery
  subject `$SRV.STATS` and the delivered responses — one while the handler is
  held and one after it returns — plus the held caller's request on
  `contract.held` and the response delivered to it.
- **Given:** a service built from one definition with one endpoint named `held`
  whose handler signals its entry, waits for a fixture-controlled gate and
  then echoes the request payload; a scripted monotonic clock with readings
  `1000` and `1500`, so the completed handler's processing time is `500`
  nanoseconds; a caller request on `contract.held` with payload
  `"held".toUTF8` and a bounded 5000 ms timeout; the fixture waits for the
  handler's entry signal while the gate is still closed; and the instance id
  the build reported.
- **When:** the discoverer first makes one STATS request on `$SRV.STATS` while
  the held handler is still waiting at the closed gate; the gate is opened
  only after that first observation completes; the handler returns and the
  caller's request is joined; then the discoverer makes its second STATS
  request on `$SRV.STATS`.
- **Then:** the first response parses as JSON with `type`
  `io.nats.micro.v1.stats_response`, `name`, `version` and `metadata` equal to
  the configured values, and `id` equal to the built instance id; its one
  endpoint entry, found by name `held`, binds subject `contract.held`,
  `num_requests` 0, `num_errors` 0, `last_error` `""`, `processing_time` 0,
  `average_processing_time` 0, and parsed `data.in_flight` 1. After the gate is
  opened, the caller's request delivers a response whose payload equals
  `"held".toUTF8` and which carries no header block. The second STATS response
  binds the same identity and one endpoint entry `held` with subject
  `contract.held`, `num_requests` 1, `num_errors` 0, `last_error` `""`,
  `processing_time` 500, `average_processing_time` 500, and
  `data.in_flight` 0.

**Why:** counters update at ADR-32's handler-return timing, so while the
handler runs only `data.in_flight` rises and `num_requests` stays 0; the
request count and processing time appear only after the handler returns. The
held `num_requests` 0 versus the post-return `num_requests` 1 distinguishes
return-time counting from invocation-time counting, and the in-flight value has
to be observed while the accepted work is still running. `$SRV.STATS` reaches
every service and names no instance, so the response must report the answering
instance's `Micro.id` itself. The handler signals entry before it waits and
the gate is opened only after the first assertion, so no completion can
precede that observation. Joining the caller and checking its echoed payload
and absent header block establishes that the held work actually completed
before the second observation, and the scripted clock binds the post-return
processing and average values exactly. Reading `data.in_flight` as a parsed
number from the endpoint's `data` member keeps the observation numeric and the
response shape standard.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with the gated handler, the scripted clocks with readings `1000` and
`1500`, the promise pair that is the gate, the caller and discovering client
connections, the two STATS observations, and the parsed relations. The request
subject is `$SRV.STATS` whether the fixture serves its definition or the
harness names an external responder in `MICRO_SERVICE_EXTERNAL_RESPONDER`; in
the latter case the fixture starts no service, so only the requesting clients
act and the same assertions observe that responder.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM4

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM4 …` line and exits 0; a
failing run prints one `FAIL SM4 …` line naming the observation and exits 1.
