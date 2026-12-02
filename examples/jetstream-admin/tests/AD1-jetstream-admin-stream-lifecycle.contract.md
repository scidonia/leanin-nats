# AD1: A stream is created, inspected, updated and deleted through the administration client

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` through the AD1 scenario driver.
- **Boundary:** the client's public `createStream`, `infoStream`,
  `updateStream` and `deleteStream` results over the loopback JetStream
  broker. The broker's own `STREAM.INFO` answer, read through the leaf
  `Api.Stream.InfoRequest` builder on the same loopback connection, is the
  state observer for the create's effect; the lifecycle actions stay the
  public administration client's.
- **Given:** a fresh broker and one `StreamConfig` whose `name` is
  `AD1_STREAM`, whose subjects are `#["ad1.>"]` (matching the name),
  `storage := .file`, `retention := .limits`, `max_msgs := 100`,
  `max_age := 0` and `duplicate_window := 0` for the server defaults,
  `num_replicas := 1`, `no_ack := false`, and the remaining signed limits at
  the server's `-1` unlimited sentinel. The update submits the same
  configuration with `max_msgs := 50`, changing one modeled field and keeping
  the name.
- **When:** one lifecycle invocation creates the stream, inspects it, updates
  it, inspects it again, and deletes it, in that order over the same public
  client.
- **Then:** the create's typed result is retained, not inspected, and the
  first assertion is the broker state: a leaf `STREAM.INFO` must report a
  stream whose `config.name` is `AD1_STREAM` and whose `config.max_msgs` is
  the submitted `100`. A recognized API not-found from that observer means the
  create left no stream at the broker and is the scenario's first failure; a
  transport failure, an undecodable reply or any other API error is a setup
  failure, not a proof of absence. After the broker state holds, the create
  response's `config.name` is `AD1_STREAM` and its `config.max_msgs` is the
  submitted `100`. The first info response binds `config.name` to `AD1_STREAM`
  and `config.max_msgs` to `100`. The update response binds `config.name` to
  `AD1_STREAM` and `config.max_msgs` to the submitted `50`. The second info
  response reports the same name and the updated `50`, so the update persisted
  rather than only being echoed. The delete response reports `success == true`.

**Why:** This covers the stream lifecycle over one transport-neutral client,
including that a create is observable at the broker, that an update changes a
modeled field while retaining the stream's name, and that the delete the
server accepted is reported as a deletion.

## Fixture

`JetStreamAdminAD1Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It builds one `StreamConfig` and one
updated copy that differs only in `max_msgs`, and obtains the public client
from `JetStreamAdmin.withClient`, which connects to `127.0.0.1:<port>` and
closes the connection however the invocation ends. The driver retains the
public create's typed result, then sends the leaf `Api.Stream.InfoRequest` for
`AD1_STREAM` over the same connection and reads a recognized API not-found as
absence, before comparing the parsed typed responses' structured fields — the
returned configuration's `name` and `max_msgs` after create, info, update and
info, and the delete response's `success` flag — rather than searching printed
text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_ADMIN_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process, and every
broker-behavior claim above is scoped to the version reported under
**Running**.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD1

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the stream and delete-response claims are scoped to that
observed server version. A passing invocation prints one `PASS` line and exits
`0`. A first failed relation prints `FAIL` with the expected and observed
values and exits `1`.
