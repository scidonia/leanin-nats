# A configured queue group is reported in INFO

### SM11 — A configured queue group is reported in INFO

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request`, on its own LeanIn connection, distinct from
  the connection that serves the service.
- **Boundary:** the discoverer's one request on `Custom.SRV.INFO` and the
  response message the broker delivers to it.
- **Given:** a service built from a definition with discovery prefix
  `"Custom.SRV"` and configured queue group `some "workers"`, with two
  endpoints whose names, subjects and metadata are pairwise distinct; the
  responder serves the discovery subjects on a plain route and the endpoint
  subjects on a route joined to `"workers"`, on its own connection; the fixture
  supplies a scripted clock whose wall time is a fixed start instant.
- **When:** the discoverer makes this one INFO request on `Custom.SRV.INFO`.
- **Then:** the response parses as JSON with `type` equal to
  `io.nats.micro.v1.info_response`; its `name`, `version`, `description` and
  `metadata` bind to the definition's configured values and its `id` binds to
  the built service's `Micro.id`; its `endpoints` array has one entry per
  configured endpoint; and each entry, found by its configured name, binds that
  endpoint's exact `handler.subject`, its `queue_group` equal to the configured
  operand `"workers"` rather than `""`, and its exact metadata object.

**Why:** configuring a queue group is observable in the service's advertised
endpoints, so a discoverer must see the group its endpoint subscriptions
actually join. Binding each endpoint entry by name to its own subject, the
configured group and its metadata makes a missing or invented endpoint, a wrong
or empty group, or a mismatched subject or metadata fail, while the two
distinctive endpoints keep one entry from satisfying another.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the grouped
definition with two distinctive endpoints, the injected clock, the discovering
client and the parsed relations. The harness starts an isolated loopback
`nats-server` 2.15.3 on a kernel-chosen port and removes the broker and its
temporary state on exit; the responder and discoverer are distinct LeanIn
connections.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM11

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM11 …` line and exits 0; a
failing run prints one `FAIL SM11 …` line naming the observation and exits 1.
