# A configured queue group is reported in STATS

### SM12 — A configured queue group is reported in STATS

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request`, on its own LeanIn connection, distinct from
  the connection that serves the service.
- **Boundary:** the discoverer's one request on `Custom.SRV.STATS` and the
  response message the broker delivers to it.
- **Given:** a service built from a definition with discovery prefix
  `"Custom.SRV"` and configured queue group `some "workers"`, with two
  endpoints whose names, subjects and metadata are pairwise distinct; the
  responder serves the discovery subjects on a plain route and the endpoint
  subjects on a route joined to `"workers"`, on its own connection; the fixture
  supplies a scripted clock whose wall time is a fixed start instant.
- **When:** the discoverer makes this one STATS request on `Custom.SRV.STATS`.
- **Then:** the response parses as JSON with `type` equal to
  `io.nats.micro.v1.stats_response`; its `name`, `version` and `metadata` bind
  to the definition's configured values and its `id` binds to the built
  service's `Micro.id`; its `started` text parses as an ISO8601 instant equal to
  the fixture's fixed wall instant; its `endpoints` array has one entry per
  configured endpoint; and each entry, found by its configured name, binds that
  endpoint's exact `handler.subject`, its `queue_group` equal to the configured
  operand `"workers"` rather than `""`, and its `data.in_flight` equal to `0` as
  a parsed natural.

**Why:** a configured queue group is reported in STATS as well as INFO, and an
operator reading counters must see the group each endpoint joined. Binding the
identity, the parsed start instant and each entry's own subject, configured
group and in-flight count makes a wrong or empty group, a wrong subject or
start instant, or a non-zero in-flight count on idle endpoints fail.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the grouped
definition with two distinctive endpoints, the injected clock with fixed wall
time, the discovering client and the parsed relations. The harness starts an
isolated loopback `nats-server` 2.15.3 on a kernel-chosen port and removes the
broker and its temporary state on exit; the responder and discoverer are
distinct LeanIn connections.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM12

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM12 …` line and exits 0; a
failing run prints one `FAIL SM12 …` line naming the observation and exits 1.
