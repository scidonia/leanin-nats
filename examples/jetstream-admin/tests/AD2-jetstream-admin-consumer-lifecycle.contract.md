# AD2: A consumer is created, inspected and deleted through the administration client

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` through the AD2 scenario driver.
- **Boundary:** the client's public `createConsumer`, `infoConsumer` and
  `deleteConsumer` results over the loopback JetStream broker. The broker's
  own `CONSUMER.INFO` answer, read through the leaf `Api.Consumer.InfoRequest`
  builder on the same loopback connection, is the state observer for the
  create's effect; the lifecycle actions stay the public administration
  client's.
- **Given:** a fresh broker, the `AD2_STREAM` stream seeded through the leaf
  `Api.Stream.CreateRequest` builder on the same loopback connection, and one
  `ConsumerConfig` whose `name` and `durable_name` are both `AD2_CONSUMER`,
  with `ack_policy := .explicit`, `deliver_policy := .all`, `replay_policy :=
  .instant`, `filter_subject := some "ad2.>"` and no `deliver_subject`, so the
  consumer is pull-based. Nothing is published, subscribed to or delivered: the
  scenario has no writer and no runtime loop.
- **When:** one lifecycle invocation seeds the stream, then creates the
  consumer, inspects it and deletes it, in that order over the same public
  client.
- **Then:** the create's typed result is retained, not inspected, and the
  first assertion is the broker state: a leaf `CONSUMER.INFO` must report a
  consumer description whose `stream_name` is `AD2_STREAM` and whose `name` is
  `AD2_CONSUMER`. A recognized API not-found from that observer means the
  create left no consumer at the broker and is the scenario's first failure; a
  transport failure, an undecodable reply or any other API error is a setup
  failure, not a proof of absence. After the broker state holds, the create
  response binds `stream_name` to `AD2_STREAM` and `name` to `AD2_CONSUMER`.
  The info response binds the same two names to those same operands. The
  delete response reports `success == true`.

**Why:** This covers the consumer lifecycle over the transport-neutral client,
including that a create is observable at the broker and that both names the
description carries bind to the operands the caller chose, without introducing
a delivery loop that the lifecycle does not need.

## Fixture

`JetStreamAdminAD2Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. Its fixture step sends the leaf
`Api.Stream.CreateRequest` for `AD2_STREAM` through
`Nats.Transport.TCP.Client.request` on the connection the public client also
uses, and treats a transport failure, a missing answer, an undecodable reply or
a refusal as setup failure rather than as an assertion. The driver retains the
public create's typed result, then sends the leaf `Api.Consumer.InfoRequest`
for `AD2_STREAM`/`AD2_CONSUMER` over the same connection and reads a recognized
API not-found as absence, before comparing the parsed `ConsumerInfo` fields
returned by `createConsumer` and `infoConsumer` — `stream_name` and `name` in
each — and the delete response's `success` flag, rather than searching printed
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

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD2

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the consumer and delete-response claims are scoped to that
observed server version. A passing invocation prints one `PASS` line and exits
`0`. A first failed relation prints `FAIL` with the expected and observed
values and exits `1`.
