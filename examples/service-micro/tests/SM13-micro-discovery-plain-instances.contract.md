# Grouped instances keep discovery plain

### SM13 — Grouped instances keep discovery plain

- **Actor:** a discovering NATS caller using the public
  `TransportBridge.Client.request` on its own LeanIn connection, and a separate
  observing NATS client on another own connection, both distinct from the two
  service responders.
- **Boundary:** one caller request on `Custom.SRV.INFO`, sent with caller
  `inboxId := "sm13"`, and the replies the broker delivers to the caller inboxes
  `INBOX.sm13.>`, observed plainly by the observer connection subscribed to
  `Nats.defaultInboxPrefix ++ ".sm13.>"` and flushed before the
  request.
- **Given:** two service instances built from the same observable grouped
  definition with discovery prefix `"Custom.SRV"`, queue group `some "workers"`
  and one echo endpoint named `echo` on `contract.echo`, each with its own
  scripted clock and its own generated `Micro.id` (`idA` and `idB`), each served
  on its own connection with a plain discovery route and a grouped endpoint
  route; the observer subscribed to the caller's reply wildcard and flushed;
  the caller connected under `inboxId := "sm13"`.
- **When:** the caller sends this one request on `Custom.SRV.INFO` with an empty
  payload and a bounded 3000 ms timeout.
- **Then:** the caller's request settles as a delivered message, not a refusal
  or a no-answer; bounded collection over the observer returns exactly two
  messages, with a 3000 ms total limit and a 500 ms quiet window after the
  second; each observed message parses as JSON with `type` equal to
  `io.nats.micro.v1.info_response`, and its `name`, `version` and `metadata`
  bind to the configured definition while its `id` binds to one of the two
  built instance ids; `idA` and `idB` are distinct and each occurs exactly once
  across the two replies, regardless of arrival order.

**Why:** a queue group belongs to the endpoint subscriptions, not to discovery;
two grouped instances must both answer a plain discovery request so a
discoverer sees every instance. Binding the two replies to both built ids makes
a grouped discovery route that delivers only one reply, a missing instance or a
reply whose identity does not match either built service fail; the caller's
delivered answer is the affirmative control for the request path, and the quiet
window catches an unexpected extra reply.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — two in-process
responders built from the same observable grouped echo definition, each on its
own connection with distinct inbox ids (`"contract-responder-a"`,
`"contract-responder-b"`); the caller under `"sm13"` and the observer under
`"contract-observer"` subscribed to `"INBOX.sm13.>"` and flushed before the
request; bounded reply collection and the parsed identity relations. The
harness starts an isolated loopback `nats-server` 2.15.3 on a kernel-chosen
port and removes the broker and its temporary state on exit.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM13

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM13 …` line and exits 0; a
failing run prints one `FAIL SM13 …` line naming the observation and exits 1.
