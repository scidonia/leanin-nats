# AD3: Stream and consumer lists and names report the created objects, and a deleted object is gone

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` through the AD3 scenario driver.
- **Boundary:** the client's public `listStreams`, `streamNames`,
  `listConsumers` and `consumerNames` results over the loopback JetStream
  broker, plus the public `deleteConsumer` and `deleteStream` results that
  remove the fixtures. The broker's own `CONSUMER.INFO` answer, read through
  the leaf `Api.Consumer.InfoRequest` builder on the same loopback connection,
  is the state observer for the first consumer deletion; the lifecycle actions
  stay the public administration client's.
- **Given:** a fresh broker, one stream named `AD3_STREAM` with subjects
  `#["ad3.>"]`, and one pull consumer named `AD3_CONSUMER` on that stream with
  `filter_subject := some "ad3.>"` and no `deliver_subject`. Both are seeded
  through the existing leaf `Api.Stream.CreateRequest` and
  `Api.Consumer.CreateRequest` builders over the same loopback connection, and
  both are then confirmed through the existing leaf `Api.Stream.InfoRequest`
  and `Api.Consumer.InfoRequest` builders, so the fixture is known to exist
  before any administration effect.
- **When:** one listing invocation deletes the consumer, observes its absence
  at the broker, re-seeds and confirms the consumer, reads both stream views
  and both consumer views, deletes the consumer again, reads the consumer
  views again, deletes the stream, and reads the stream views again.
- **Then:** the first delete's typed result is retained, not inspected, and
  the first assertion is the broker state: a leaf `CONSUMER.INFO` for
  `AD3_STREAM`/`AD3_CONSUMER` must answer a recognized API not-found. If the
  broker still describes the consumer, the deletion left it present and that
  is the scenario's first failure; a transport failure, an undecodable reply or
  any other API error is a setup failure, not a proof of absence. After the
  consumer is re-seeded and confirmed, each membership predicate is true for
  the seeded object: the returned stream descriptions contain one whose
  `config.name` is `AD3_STREAM`; the returned stream names contain the exact
  string `AD3_STREAM`; the returned consumer descriptions contain one whose
  `stream_name` is `AD3_STREAM` and whose `name` is `AD3_CONSUMER`; and the
  returned consumer names contain the exact string `AD3_CONSUMER`. After the
  later consumer delete reports `success == true`, those same two consumer
  predicates, applied to freshly parsed results, are false. After the stream
  delete reports `success == true`, those same two stream predicates are
  false. The pre-delete observations are the affirmative controls for the
  predicates that the post-delete observations negate. Membership is read
  from parsed typed fields and exact strings, never inferred from printed
  text, and an empty `streams` or `consumers` array encoded as JSON `null` is
  the same absence.

**Why:** This covers both listing views for both object kinds over the
transport-neutral client, shows that a deletion is observable at the broker,
and shows that the same predicate that reported an object present reports it
absent after a successful deletion.

## Fixture

`JetStreamAdminAD3Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. Its setup sends the leaf stream-create and
consumer-create requests through `Nats.Transport.TCP.Client.request` on the
connection the public client also uses, then sends the matching leaf info
requests and checks the returned names. A transport failure, a missing answer,
an undecodable reply or a refusal at any of those steps is setup failure rather
than a membership assertion. Only after both fixtures are confirmed does the
driver call the public administration client's `deleteConsumer`, retaining its
typed result, and then read the broker's leaf `CONSUMER.INFO` answer: a
recognized API not-found is the deletion's observable effect, and a described
consumer is the first failure. The driver then checks the delete response,
re-seeds and confirms the consumer, and runs the listing operations.

The four membership predicates are plain functions over the parsed values:
`config.name` for the stream description list, exact string equality for the
stream name list, `stream_name` and `name` together for the consumer
description list, and exact string equality for the consumer name list. The
same function is applied before and after each deletion, so the post-delete
observation negates the predicate the pre-delete observation affirmed.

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

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD3

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the listing, naming and delete-response claims are scoped to
that observed server version. A passing invocation prints one `PASS` line and
exits `0`. A first failed relation prints `FAIL` with the expected and observed
values and exits `1`.
