# Endpoint group membership matches the configured name

### SM15 — Endpoint group membership matches the configured name

- **Actor:** a requesting NATS caller using the public
  `TransportBridge.Client.request` on its own LeanIn connection, a separate
  observing NATS client on another own connection, and an independent queue
  member NATS client on a third own connection, all distinct from the service
  responder connection.
- **Boundary:** one caller request on `contract.echo`, sent with caller
  `inboxId := "sm15"`, the service endpoint subscription joined to the
  configured group `"workers"`, the independent member's public
  `TransportBridge.Client.subscribeWithQueue` subscription to `contract.echo`
  in `"workers"` (flushed before the request) with its reply-subject publish on
  receipt, and the reply delivered to `INBOX.sm15.>`, observed plainly by the
  observer subscribed to `"INBOX.sm15.>"` and flushed before the request.
- **Given:** one service instance built from a grouped definition with
  discovery prefix `"Custom.SRV"`, queue group `some "workers"` and one endpoint
  named `echo` on `contract.echo` whose handler is gated on entry and release
  before echoing, served on its own connection through the configured
  discovery/endpoint split; an independent member connection under
  `inboxId := "contract-member"` subscribed to `contract.echo` in `"workers"`
  through `TransportBridge.Client.subscribeWithQueue` and flushed; a caller
  under `inboxId := "sm15"`.
- **When:** the caller sends this one request on `contract.echo` with payload
  `"group-choice".toUTF8` and a bounded 5000 ms timeout, and the fixture polls
  the service handler entry promise against the member's first received message
  through a 5000 ms total limit and a 500 ms control window. If the member
  receives the request, it requires the message's reply subject to decode as
  UTF-8 text and publishes `"workers-probe".toUTF8` to that subject through
  `TransportBridge.Client.publish` on the member connection.
- **Then:** exactly one of the service handler entry and the independent
  member's receipt activates and the other stays inactive through the full
  500 ms control window (both or neither fails); the fixture then releases the
  service gate; the caller's request settles with a delivered message whose
  payload is byte-equal to `"group-choice".toUTF8` when the service handler
  entered or to `"workers-probe".toUTF8` when the independent member activated,
  and whose header block is `none` in both cases; bounded collection over the
  observer returns exactly one message on `INBOX.sm15.>`, whose payload is
  byte-equal to that same activated reply payload and whose headers are `none`.
  Which member wins is not asserted.

**Why:** the configured queue group name is the membership predicate: a service
endpoint subscribed to a plain route or to a different group is a separate
member and would let both the service handler and the independent member
activate, producing competing replies. Observing exactly one activation and one
reply bound to the winner keeps the served endpoint's membership tied to the
configured name rather than to any group or plain subscription.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the grouped echo
definition with a gated handler, the service responder under
`"contract-responder"`, the caller under `"sm15"`, the observer under
`"contract-observer"` subscribed to `"INBOX.sm15.>"`, and the independent
member under `"contract-member"` subscribed with `subscribeWithQueue` to
`contract.echo` in `"workers"`, both subscriptions flushed before the request.
Cleanup always resolves the gate, joins the caller request task within its
bounded timeout, closes the member, observer and caller connections, then lets
the responder drain. The harness starts an isolated loopback `nats-server`
2.15.3 on a kernel-chosen port and removes the broker and its temporary state
on exit.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM15

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM15 …` line and exits 0; a
failing run prints one `FAIL SM15 …` line naming the observation and exits 1.
