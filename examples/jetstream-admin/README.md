# JetStream administration

A transport-neutral client for JetStream stream and consumer administration,
one adapter that runs it over the LeanIn transport, and three live scenarios that state what the
operations do.

`Nats/JetStream/Admin/Client.lean` is the client. It builds each administration
request over the existing leaf shapes, performs one bounded request/reply
exchange per operation through a caller-supplied host, and classifies the
reply. `JetStreamAdminSupport.lean` is that host for the LeanIn transport: it
supplies the exchange and owns the connection's lifetime. The drivers under
this directory run it against a local broker that `scripts/test.sh` starts.

## The client

- **The transport is a parameter.** `Client transportError` holds a
  `Host transportError` and a `timeoutMs` deadline (5000 by default). A host's
  `request` takes one `Exchange` — subject, payload and deadline — and returns
  either the transport's own error or the core's `Nats.RequestResult`. The
  module imports `Lean.Data.Json`, `Nats.Request` and the two API leaves; it
  imports no transport and opens no connection.
- **One exchange per operation.** Create, info, update and delete are exactly
  one exchange each; a listing is a bounded sequence of page exchanges. There
  is no retry, no implicit read before an update or a delete, and no fallback
  route.
- **Outcomes stay distinct.** `Client.Error` separates `invalidRequest`,
  `request` (the core's request settled without an answer), `transport`,
  `malformed`, `apiError` and `notDeleted`. A delete answered `success: false`
  is `notDeleted`, never a successful deletion.
- **Streams.** `createStream` sends the complete `StreamConfig` and returns
  `Api.Stream.StreamCreateResponse`, whose `did_create` records whether the
  request created the stream. `infoStream` takes an optional
  `StreamInfoRequest` and returns `StreamInfoResponse`. `updateStream` sends
  the complete configuration rather than a patch and returns
  `Api.Stream.StreamUpdateResponse`, the update's distinct response: the
  `StreamInfo` description the server applied. `deleteStream` returns
  `StreamDeleteResponse`.
- **Consumers.** `createConsumer stream consumer config` sends one
  `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` request and returns
  `ConsumerInfo`; `infoConsumer` returns the same description, and
  `deleteConsumer` returns `ConsumerDeleteResponse`.
- **Listings.** `listStreams` and `streamNames` take an optional subject
  filter and decode through `StreamListResponse` and `StreamNamesResponse`;
  `listConsumers` and `consumerNames` are addressed by stream and take no
  filter. All four aggregate every page: the next page starts at the
  server-reported `offset + limit`, not at the number of entries the page
  returned, and a page that does not advance past the requested offset is a
  `malformed` response rather than a loop that never ends. The single-page
  request shapes and typed decoders live in `Nats/JetStream/Api/Stream.lean`
  (`ListRequest`, `NamesRequest`, `ListResult`, `NamesResult`) and
  `Nats/JetStream/Api/Consumer.lean` (`ListRequest`, `NamesRequest`,
  `ListResult`, `NamesResult`).

## The LeanIn adapter

`JetStreamAdminSupport.lean` supplies what the core deliberately does not:

- `host tcp` maps each `Exchange` to one `TransportBridge.Client.request`
  with the exchange's subject, payload and deadline, and no header block. The
  bridge's `ClientError` alias names the transport's `ConnectionError` and is
  returned unchanged, so the client's `transport` case carries exactly what the
  transport reported.
- `client tcp` builds an administration client over that host with the default
  5000 ms deadline; a caller that needs another bound builds
  `{ client with timeoutMs := ... }`.
- `withClient port action` starts the LeanIn client on `127.0.0.1:<port>`, runs
  the action and always closes the client. A connection failure returns before
  the action runs. A close failure replaces the action's result, because a
  client that could not be closed did not finish cleanly; when the action
  throws, the client is closed and the exception is rethrown unchanged. The
  port must be in `0..65535`.

The adapter is example-only. Nothing in `Nats/JetStream/Admin/Client.lean`
imports it or depends on the transport.

## Building

The example is its own Lake package. It requires the core package at `../..`
and the LeanIn transport at `../../packages/transport-leanin`; its library
`JetStreamAdmin` has the adapter as its only root, and its three scenario
drivers are native non-default targets built by the scenario script. From the
repository root:

```bash
cd examples/jetstream-admin
nix develop ../.. -c lake build
```

## Running the scenarios

`scripts/test.sh` runs one scenario without a broker of your own. It builds the
package, starts `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary store>` on
a kernel-chosen loopback port, waits for the server's readiness line, and runs
the selected driver with that port. The broker, its log and the store are
removed on exit; the broker listens on loopback only, and the driver has a
120 s timeout. The script prints the broker version it observed; the development
shell provides `nats-server`, and the runs verified for this page printed
`nats-server: v2.15.3`. No argument runs AD1; `AD2` and `AD3` select the other
two, and any other selector exits `2`. From the repository root:

```bash
nix develop -c bash examples/jetstream-admin/scripts/test.sh        # AD1
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD2    # AD2
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD3    # AD3
```

A passing run prints one `PASS` line and exits `0`; a failed relation prints
`FAIL` with the expected and observed values and exits `1`. A run also fails
when the selected driver is absent, so an advertised route cannot pass as a
build-only success.

## The three scenarios

Each scenario's actor is a Lean application using the public
`Nats.JetStream.Admin.Client`; its boundary is the loopback broker. The
broker's own leaf `STREAM.INFO` or `CONSUMER.INFO` answer, read through the
leaf request builder on the same connection, is the state observer; the
lifecycle and listing actions are the public administration client's. A
recognized API not-found from an observer proves absence; a transport failure,
an undecodable reply or any other API error is a setup failure rather than an
assertion.

| scenario | driver | what a passing run shows |
| --- | --- | --- |
| AD1, stream lifecycle | `JetStreamAdminAD1Contract.lean` | `createStream` creates `AD1_STREAM` with `max_msgs` 100; the broker's leaf `STREAM.INFO` reports that name and limit before the create response is inspected; `infoStream` reports the same name and limit; `updateStream` submits the complete configuration with `max_msgs` 50, and its response keeps the name and reports the new limit; the post-update info reports 50; `deleteStream` reports success |
| AD2, consumer lifecycle | `JetStreamAdminAD2Contract.lean` | `createConsumer` creates `AD2_CONSUMER` on `AD2_STREAM`; the broker's leaf `CONSUMER.INFO` reports both names before the create response is inspected; `infoConsumer` reports the same binding; `deleteConsumer` reports success. The consumer has no delivery subject, so the scenario exercises administration only |
| AD3, list and names | `JetStreamAdminAD3Contract.lean` | after the fixture is seeded and confirmed, `deleteConsumer` is the first effect and a leaf `CONSUMER.INFO` answers a recognized not-found; after re-seeding, `listStreams`, `streamNames`, `listConsumers` and `consumerNames` report the seeded `AD3_STREAM` and `AD3_CONSUMER`; after the later consumer delete the consumer views no longer report it, and after the stream delete the stream views no longer report the stream |

The contract documents behind the scenarios are in `tests/`; each driver
compares parsed typed constructors and their fields and never searches printed
text for tokens.

## See also

- `../../Nats/JetStream/Admin/Client.lean` for the host record, the eleven
  operations and their typed outcomes.
- `../../Nats/JetStream/Api/Stream.lean` and
  `../../Nats/JetStream/Api/Consumer.lean` for the request shapes, the LIST and
  NAMES builders and the response decoders.
- `tests/` for the AD1–AD3 contract documents, and
  `JetStreamAdminSupport.lean` for the LeanIn host and its `withClient` helper.
