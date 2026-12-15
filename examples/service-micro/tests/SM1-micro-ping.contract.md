# A discoverer receives PING for the configured instance

### SM1 — A discoverer receives PING for the configured instance

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request`, on its own LeanIn connection, distinct from
  the connection that serves the service.
- **Boundary:** the discovering client's request on the exact root discovery
  subject `$SRV.PING` and the response the broker delivers to it.
- **Given:** a service built from one definition whose service name, version and
  metadata the fixture chooses, with the instance id the build reported; the
  responder for that service is subscribed on its own connection; the
  discoverer has not requested discovery before.
- **When:** the discovering client makes this one PING request on the root
  subject `$SRV.PING`.
- **Then:** the response parses as JSON; its `type` is
  `io.nats.micro.v1.ping_response`; its `name`, `version` and `metadata` are the
  configured service kind, version and metadata object; its `id` is the
  instance id the same service reported at build; and the object has no
  `endpoints` member, because endpoints belong to `INFO`.

**Why:** a second connection learns who answers a service kind, and which
instance is behind it, without being the responder's connection. `$SRV.PING`
is the route that reaches every service, and it names no instance, so the
response itself must report the answering instance's `Micro.id`; binding
`name`, `id`, `version` and `metadata` together means one response cannot pass
by echoing a single distinctive field. A PING that carried an endpoint array
would also blur the verb's boundary with `INFO`.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition, the injected clock, the discovering client, and the parsed
relations. The request subject is `$SRV.PING` whether the fixture serves its
definition or the harness names an external responder in
`MICRO_SERVICE_EXTERNAL_RESPONDER`; in the latter case the fixture starts no
service, so only the discovering client acts and the same assertion observes
that responder.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM1

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM1 …` line and exits 0; a
failing run prints one `FAIL SM1 …` line naming the observation and exits 1.
