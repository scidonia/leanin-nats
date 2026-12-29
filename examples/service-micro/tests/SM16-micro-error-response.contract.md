# A raising endpoint answers with the ADR-32 error response

### SM16 — A raising endpoint answers with the ADR-32 error response

- **Actor:** a requesting NATS client using the public
  `TransportBridge.Client.request` on its own LeanIn connection, distinct from
  the connection that serves the service.
- **Boundary:** the caller's request on the raising endpoint subject
  `contract.fail` through `TransportBridge.Client.request` and the response
  message the broker delivers to the caller's inbox.
- **Given:** a service built from one definition with one endpoint named
  `failing` whose handler raises the fixed message
  `"contract handler refused the invocation"`, with a fixed wall-clock instant
  and a scripted monotonic clock; the responder for that service is subscribed
  on its own connection, and the caller has a connection of its own distinct
  from the responder's.
- **When:** the caller sends this one request on `contract.fail` with payload
  `"trigger".toUTF8` and a bounded 1000 ms timeout.
- **Then:** the request settles with a delivered message, not a timeout or
  no-answer; the message's optional header block is present and has no status
  line (`status = none`), exactly two fields, and exactly two keys: exactly one
  field binds `Nats-Service-Error` (decoded as UTF-8 text) to the handler's own
  message `"contract handler refused the invocation"`, and exactly one field
  binds `Nats-Service-Error-Code` to `"500"`; no other field key is present;
  and the delivered payload is empty (`payload.size = 0`). Each value is bound
  to its own header key and to the handler's message and code rather than
  checked as a token in the response, so a missing, duplicated or extra field,
  a wrong code or description, a status line, or a nonempty payload fails.

**Why:** a raising endpoint handler answers with the standardized ADR-32 error
response instead of leaving the caller to time out, so a caller can read the
failure from the delivered headers. Binding the header block's shape, no status
line, exactly two fields and an empty payload to the handler's own message and
the decimal code `500` makes a response with the right tokens in the wrong key
or with extra bytes fail.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition with the raising handler, the scripted clock, the caller connection,
and the header-block relations. The harness starts an isolated loopback
`nats-server` 2.15.3 on a kernel-chosen port and removes the broker and its
temporary state on exit; the responder and caller are distinct LeanIn
connections.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM16

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM16 …` line and exits 0; a
failing run prints one `FAIL SM16 …` line naming the observation and exits 1.
