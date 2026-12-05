# A discoverer receives INFO for the configured endpoints

### SM2 — A discoverer receives INFO for the configured endpoints

- **Actor:** a discovering NATS client using the public
  `Nats.Transport.TCP.Client.request`, on its own TCP connection, distinct from
  the connection that serves the service.
- **Boundary:** the discovering client's request on the exact root discovery
  subject `$SRV.INFO` and the response the broker delivers to it.
- **Given:** a service built from one definition with a distinctive service name,
  version, description, metadata and two endpoints whose names, subjects and
  metadata are pairwise different; the instance id the build reported; the
  responder for that service is subscribed on its own connection.
- **When:** the discovering client makes this one INFO request on the root
  subject `$SRV.INFO`.
- **Then:** the response parses as JSON; its `type` is
  `io.nats.micro.v1.info_response`; its `name`, `version`, `metadata` and
  `description` are the configured values and its `id` is the instance id the
  same service reported at build; its `endpoints` array has one entry per
  configured endpoint; and each parsed entry is found by its configured name and
  binds that endpoint's exact subject, its empty queue group (the exact-key
  responder joins no group) and its metadata object.

**Why:** a discoverer needs the advertised route before it can call it.
`$SRV.INFO` reaches every service and names no instance, so the response must
report the answering instance's `Micro.id` itself. Binding every declared
endpoint to its own subject, queue group and metadata makes a response that
omits an endpoint, invents one, or describes a subject the responder does not
answer fail the scenario. The endpoints are pairwise different so one entry
cannot satisfy another's relation, and looking each up by name rather than by
array position keeps the relation about the endpoint set rather than about the
array's order.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with two distinctive endpoints, the injected clock, the discovering
client, and the parsed relations. The request subject is `$SRV.INFO` whether the
fixture serves its definition or the harness names an external responder in
`MICRO_SERVICE_EXTERNAL_RESPONDER`; in the latter case the fixture starts no
service, so only the discovering client acts and the same assertion observes
that responder.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM2

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM2 …` line and exits 0; a
failing run prints one `FAIL SM2 …` line naming the observation and exits 1.
