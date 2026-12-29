# Grouped instances share one endpoint handler

### SM14 — Grouped instances share one endpoint handler

- **Actor:** a requesting NATS caller using the public
  `TransportBridge.Client.request` on its own LeanIn connection, and a separate
  observing NATS client on another own connection, both distinct from the two
  service responders.
- **Boundary:** one caller request on `contract.echo`, sent with caller
  `inboxId := "sm14"`, the per-instance gated handler entry signals, and the
  reply delivered to `INBOX.sm14.>`, observed by the observer connection
  subscribed plainly to `"INBOX.sm14.>"` and flushed before the request.
- **Given:** two service instances built from two observably identical grouped
  definitions with discovery prefix `"Custom.SRV"`, queue group `some "workers"`
  and one echo endpoint named `echo` on `contract.echo` with identical
  metadata, whose handlers are distinct per-instance gates that signal entry
  and wait for release before echoing the request payload; each instance is
  built with its own scripted clock and served on its own connection with a
  plain discovery route and a grouped endpoint route; the caller is connected
  under `inboxId := "sm14"`.
- **When:** the caller sends this one request on `contract.echo` with payload
  `"group-payload".toUTF8` and a bounded 5000 ms timeout, and the fixture polls
  both gated handler entry promises through a 5000 ms total limit and a 500 ms
  control window.
- **Then:** exactly one of the two per-instance gates resolves and the other
  stays unresolved through the full 500 ms control window (both resolved or
  neither resolved fails); the fixture then releases both gates; the caller's
  request settles with a delivered message whose payload is byte-equal to
  `"group-payload".toUTF8` and whose header block is `none`; bounded collection
  over the observer returns exactly one message, whose payload is byte-equal to
  `"group-payload".toUTF8` and whose headers are `none`. Which instance's
  handler wins is not asserted.

**Why:** instances configured with the same queue group share one endpoint
handler rather than each answering every request. Observing exactly one gated
handler entry and one reply makes a plain endpoint route that invokes both
handlers and produces two replies, or a missing route that invokes neither,
fail; binding the reply payload and absent headers to the request operand keeps
the answer tied to this request.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — two in-process
responders built from observably identical grouped echo definitions whose
per-instance handlers hold distinct gate promises; two connections with
distinct inbox ids (`"contract-responder-a"`, `"contract-responder-b"`), the
caller under `"sm14"`, and the observer under `"contract-observer"` subscribed
to `"INBOX.sm14.>"` and flushed before the request. Cleanup always resolves
both gates, joins the caller request task within its bounded timeout, closes
the caller and observer connections, then drains both responders. The harness
starts an isolated loopback `nats-server` 2.15.3 on a kernel-chosen port and
removes the broker and its temporary state on exit.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM14

The harness builds the example, starts a local `nats-server`, and runs the
scenario driver. A passing run prints one `PASS SM14 …` line and exits 0; a
failing run prints one `FAIL SM14 …` line naming the observation and exits 1.
