# A configured discovery prefix serves the configured subjects

### SM10 — A configured discovery prefix serves the configured subjects

- **Actor:** a discovering NATS client using the public
  `TransportBridge.Client.request`, on its own LeanIn connection, distinct from
  the connection that serves the service.
- **Boundary:** the discoverer's discovery requests on the broker under a
  configured prefix versus the default and a case-mismatched spelling, and the
  responses delivered to it.
- **Given:** a service built from a definition whose `discoveryPrefix` is
  `"Custom.SRV"`, with distinctive service name, version, description, metadata
  and two endpoints whose names, subjects and metadata are pairwise different;
  the responder for that service is subscribed on its own connection, and the
  fixture supplies a scripted clock whose wall time is the fixed start instant.
- **When:** within the run, the discoverer requests each configured-prefix
  discovery verb (`Custom.SRV.PING`, `Custom.SRV.INFO`, `Custom.SRV.STATS`),
  then requests `$SRV.INFO` and `custom.srv.INFO` through the same request path.
- **Then:** the three configured-prefix responses parse as JSON with their
  protocol `type`; their `name`, `version`, `metadata` and `id` are the
  configured values and the instance id the built service reported; `INFO`
  carries the configured description and one entry per configured endpoint
  binding its name, exact subject, `queue_group: ""` and metadata; `STATS`
  binds `started` to the fixed wall instant as a parsed instant and each
  endpoint entry's `data.in_flight` to 0; `PING` carries no `endpoints` member;
  the `$SRV.INFO` and `custom.srv.INFO` requests settle with no delivered
  answer, either `RequestError.timeout` or `RequestError.noResponders` and never
  an `.ok` message.

**Why:** the discovery prefix is configuration, and a service configured with a
prefix must answer the configured subjects instead of the default ones. The
configured spelling includes case, so the default `$SRV` and a lowercase
`custom.srv` spelling must not reach the service. The prefixed requests in the
same run return valid messages through the same helper, establishing that the
no-answer observation reflects the subject mismatch rather than a broken
request path.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with two distinctive endpoints, the injected clock, the discovering
client, and the parsed relations. The harness starts an isolated loopback
`nats-server` 2.15.3 on a kernel-chosen port and removes the broker and its
temporary state on exit; the responder and discoverer are distinct LeanIn
connections.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM10

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM10 …` line and exits 0; a
failing run prints one `FAIL SM10 …` line naming the observation and exits 1.
