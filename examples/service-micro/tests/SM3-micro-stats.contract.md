# STATS reports completed runtime work and its start instant

### SM3 — STATS reports completed runtime work and its start instant

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request` on its own LeanIn connection, distinct from
  the connection that serves the service, and a caller on another connection
  that feeds the failing endpoint.
- **Boundary:** the caller's `TransportBridge.Client.request` on
  `contract.fail` and the response delivered to it, then the discovering
  client's request on the exact root discovery subject `$SRV.STATS` and the
  response the broker delivers.
- **Given:** a service built from one definition with one endpoint named
  `failing` whose handler raises the fixed message `"contract handler refused
  the invocation"`, with a fixed wall-clock instant and a monotonic clock that
  yields two known readings `1000` and `2500` for the handler's work, so the
  processing time is `1500` nanoseconds; the instance id the build reported.
- **When:** the caller sends this one request on `contract.fail` with payload
  `"trigger".toUTF8` and a bounded 3000 ms timeout; the scenario records the
  caller's settled outcome, and then the discovering client makes this one
  STATS request on the root subject `$SRV.STATS`.
- **Then:** the caller's outcome is a delivered message, not a timeout or
  no-answer; the delivered message's header block binds exactly one
  `Nats-Service-Error` field to `"contract handler refused the invocation"` and
  exactly one `Nats-Service-Error-Code` field to `"500"`, read through the
  message's parsed header block and view accessors (the exact emitted block
  shape, no status line, two fields and empty payload are the separate error
  response scenario's relation); and the STATS response parses as JSON whose
  `type` is `io.nats.micro.v1.stats_response`, whose `name`, `version` and
  `metadata` are the configured values, whose `id` is the instance id the same
  service reported at build, and whose `started` parses as an ISO8601 instant
  equal to the fixed wall-clock instant — not merely text that contains its
  fields. Its `endpoints` array has the one configured entry, found by name
  `failing`, whose subject is `contract.fail`, whose `num_requests` is 1,
  whose `num_errors` is 1, whose `last_error` is the handler's own message,
  whose `processing_time` and `average_processing_time` are the `1500`
  nanoseconds between the two clock readings, and whose `data.in_flight` is the
  parsed number 0.

**Why:** a raising handler answers with the standardized ADR-32 error
response, and that delivered error response is the completion handoff for the
invocation whose counters are then read; the counters and timing update at the
handler's error return. Driving the invocation through the responder and the
caller's own connection ensures the counters are fed by the runtime's own
accepted work rather than by the fixture. `$SRV.STATS` reaches every service
and names no instance, so the response must report the answering instance's
`Micro.id` itself. The injected clocks make the request count, the error count,
the error's message, the processing and average times and the start instant
exact values the fixture chose, while the delivered header binding ties the
STATS observation to the handler's completed error response. `in_flight` is
read as the parsed number zero from the endpoint's `data` member.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with the raising handler, the accepting contract, the scripted wall
and monotonic clocks, the caller and discovering client connections, and the
parsed relations. There is no responder fault-channel wait: the caller's
delivered error response is the completion handoff, and its bounded request
timeout is the observation bound. The request subject is `$SRV.STATS` whether
the fixture serves its definition or the harness names an external responder in
`MICRO_SERVICE_EXTERNAL_RESPONDER`; in the latter case the fixture starts no
service, so only the requesting clients act and the same assertion observes
that responder.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM3

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM3 …` line and exits 0; a
failing run prints one `FAIL SM3 …` line naming the observation and exits 1.
