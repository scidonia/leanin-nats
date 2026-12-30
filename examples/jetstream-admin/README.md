# JetStream administration

A transport-neutral client for JetStream stream, consumer, message and account
administration, the direct-get request/response model, and stream snapshot and
restore, one adapter that runs the administration and snapshot/restore clients
over the LeanIn transport, and twenty-two live scenarios that state what the
administration, direct-get and snapshot/restore operations do, including a
domain-configured round trip, an account-local mapped/imported prefix, a
domain-configured snapshot/restore round trip and a default-window snapshot
in-flight delivery and bounded subscription read.

`Nats/JetStream/Admin/Client.lean` is the administration client. It builds each
administration request over the existing leaf shapes, performs one bounded
request/reply exchange per operation through a caller-supplied host, and
classifies the reply. `Nats/JetStream/Snapshot.lean` is the transport-neutral
snapshot/restore client described below. `JetStreamAdminSupport.lean` supplies
both hosts for the LeanIn transport and owns the connection's lifetime. The
drivers under this directory run them against a local broker that
`scripts/test.sh` starts.

## The client

- **The transport is a parameter.** `Client transportError` holds a
  `Host transportError` and a `timeoutMs` deadline (5000 by default). A host's
  `request` takes one `Exchange` — subject, payload and deadline — and returns
  either the transport's own error or the core's `Nats.RequestResult`. The
  module imports `Lean.Data.Json`, `Nats.Request`, the `Api.Stream`,
  `Api.Consumer`, `Api.Msg` and `Api.Account` leaves, and the
  `Nats.JetStream.Get` leaf; it imports no transport and opens no connection.
  It also carries `apiPrefix : ApiPrefix := .default`, and every operation
  derives its API request subject under that root: `$JS.API` by default,
  `$JS.<domain>.API` from `ApiPrefix.ofDomain?` (one subject token; reserved
  server names remain a server refusal), or a dotted-token imported/remapped
  prefix from `ApiPrefix.ofPrefix?`. The subjects named below are the default
  `$JS.API...` routes; a configured prefix replaces only that root, leaving
  request bodies, response decoding and data subjects unchanged.
- **One exchange per operation.** Create, info, update, delete, purge,
  pause/resume, account info and limits, and message get and delete are exactly
  one exchange each; a listing is a bounded sequence of page exchanges. There
  is no retry, no implicit read before an update or a delete, and no fallback
  route.
- **Outcomes stay distinct.** `Client.Error` separates `invalidRequest`,
  `request` (the core's request settled without an answer), `transport`,
  `malformed`, `apiError` and `notDeleted`. A delete or purge answered
  `success: false` is `notDeleted`, never a successful deletion or purge.
- **Streams.** Under the client's `apiPrefix`, `createStream` sends the complete
  `StreamConfig` — including the modeled mirror and sources, republish,
  subject transforms (`subject_transform` on the stream and `subject_transforms`
  on its mirror and sources), direct-access flags (`allow_direct`,
  `mirror_direct`, `allow_msg_ttl`), metadata, placement and compression — and
  returns `Api.Stream.StreamCreateResponse`, whose `did_create` records whether
  the request created the stream. `infoStream` takes an optional
  `StreamInfoRequest` and returns `StreamInfoResponse`, whose configuration
  carries the modeled members. `updateStream` sends the complete configuration
  rather than a patch and returns `Api.Stream.StreamUpdateResponse`, the
  update's distinct response: the `StreamInfo` description the server applied.
  `deleteStream` returns `StreamDeleteResponse`. `purgeStream` sends one
  `$JS.API.STREAM.PURGE.{stream}` request whose body carries only the `seq`,
  `filter` and `keep` members the caller set; a `seq` combined with a `keep` is
  refused as `invalidRequest` before anything is sent, and the returned
  `Api.Stream.StreamPurgeResponse` carries `success` and the `purged` message
  count (there is no bytes member on 2.15.3). A `success: false` purge is
  `notDeleted`, naming the stream.
- **Consumers.** `createConsumer stream consumer config` sends one
  `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` request with the complete
  `ConsumerConfig` — including backoff, filter subjects, `max_batch`,
  `flow_control` and `idle_heartbeat`, `pause_until`, `priority_groups`,
  `priority_policy` (`none`, `overflow`, `pinned_client`, `prioritized`) and
  `priority_timeout`, and the `flow_control` and `last_per_subject` policy
  spellings — and returns `ConsumerInfo`; `infoConsumer` returns the same
  structured description, extended with `paused`, optional `pause_remaining`
  nanoseconds (absent on the wire decodes to `false` and `none`) and typed
  `priority_groups` (`PriorityGroupState` entries, absent as empty), and
  `deleteConsumer` returns `ConsumerDeleteResponse`.
  `pauseConsumer stream consumer pauseUntil` sends one
  `$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` request carrying
  `{"pause_until": pauseUntil}`; `resumeConsumer` sends the same subject with
  the empty object body, which clears the pause deadline. Both return
  `Api.Consumer.PauseResponse` (`paused`, `pause_until` and optional
  `pause_remaining`); a name that is not a single subject token is
  `invalidRequest` before anything is sent.
- **Messages.** `getMessage stream selector` sends one
  `$JS.API.STREAM.MSG.GET.{stream}` request built through the
  `Nats.JetStream.Get` leaf's checked selector and body, and returns the
  `StoredMessage` with its raw `hdrs` header bytes on success; every
  `GetResponse` failure is carried as `.apiError` with the whole `ApiError`.
  `deleteMessage stream seq (noErase := false)` sends one
  `$JS.API.STREAM.MSG.DELETE.{stream}` request carrying `seq` and `no_erase`
  only when true, and returns `Api.Msg.MsgDeleteResponse`; a `success: false`
  reply without an error is `notDeleted`, naming the stream and sequence.
- **Account.** `accountInfo` sends one `$JS.API.INFO` request with the empty
  object body and returns `Api.Account.AccountInfo` — usage, the limits object,
  an optional domain and the API statistics; the server's `tiers` map is
  ignored. `accountLimits` performs one `$JS.API.INFO` exchange and returns the
  response's `limits` projection, with no cached state and no fallback route.
  `nats-server` v2.15.3 serves account statistics there and has no
  `$JS.API.ACCOUNT.INFO` or `$JS.API.ACCOUNT.LIMITS` subject.
- **Direct get is not an administration operation.** The closed set is
  eighteen operations. `Nats.JetStream.Api.Direct` models
  `$JS.API.DIRECT.GET.<stream>` (its subject builder also takes an optional
  trailing `ApiPrefix`), its selector/body (`seq`, `last_by_subj`,
  `next_by_subj`, `batch`) and the raw response message decoder
  (`Nats-Stream`/`Nats-Subject`/`Nats-Sequence`/`Nats-Time-Stamp`, optional
  `Nats-Num-Pending`/`Nats-Last-Sequence`, payload and retained headers), with
  typed `.success`, `.noMessageFound`, `.badRequest`, `.endOfBatch` and
  `.status` outcomes. 2.15.3's direct-get request has no `no_wait` member, so
  none is modeled or sent; AD6 sends the request through the example bridge.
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

## Snapshot and restore

`Nats/JetStream/Snapshot.lean` is the transport-neutral snapshot/restore client,
exported from `Nats.lean`. `Api.Stream` carries the snapshot and restore wire
shapes: `StreamSubject.snapshot?` and `restore?` build
`$JS.API.STREAM.SNAPSHOT.{stream}` and `$JS.API.STREAM.RESTORE.{stream}` under
the configured `ApiPrefix`; `SnapshotRequest` carries the delivery subject and
optional `no_consumers`, `chunk_size`, `window_size` and `jsck` members;
`RestoreRequest` carries `config` and `state`; `SnapshotResult` and
`RestoreResult` decode the direct responses; and `StreamState.empty` and
`StreamState.toJson` encode the zero state and the seven modeled state members.

`Snapshot.Host transportError` supplies one bounded request/reply exchange, a
publish, and a subscribe returning a `Subscription` with a bounded `nextWithin`
and an `unsubscribe`. `Snapshot.Client transportError` holds the host, a
`timeoutMs` deadline (5000 by default) and an `apiPrefix`. Every direct request,
snapshot chunk receive, restore chunk request and restore terminator request
carries that deadline; there is no overall deadline and no hidden timeout
constant. `Error transportError` keeps `invalidRequest`, `request`,
`transport`, `malformed`, `apiError`, `protocolStatus` and `incomplete`
distinct, with `Incomplete.timedOut timeoutMs` and `.ended` separate from
`malformed`.

Protocol facts on `nats-server` v2.15.3:

- **Snapshot.** `snapshotStream` subscribes to the caller's validated delivery
  subject, sends one `STREAM.SNAPSHOT.{stream}` request under
  `client.apiPrefix`, decodes the `stream_snapshot_response` (config and state)
  or an `ApiError`, then receives chunks bounded by `timeoutMs`. A data chunk on
  the normal read path carries the reply subject
  `$JS.SNAPSHOT.ACK.<stream>.<nuid>.<len>.<index>` and is acknowledged by
  publishing an empty payload on that exact reply subject. A final partial chunk
  read with an error and a positive byte count is sent with no reply subject and
  no header: it is a valid data chunk and is not acknowledged. The terminal
  message is an empty payload whose header is absent or carries status `204` for
  success; a non-204 status (`408 No Interest`, `408 No Flow Response` or a
  server-reported `500`) becomes `.protocolStatus code description`.
  `snapshotStream` reports the direct response's config and state with the
  received chunk count and byte total.
- **Delivery subscription capacity.** On `nats-server` v2.15.3 the snapshot
  server clamps `chunk_size` to 1 KiB..1 MiB (default 128 KiB) and
  `window_size` to 1 KiB..32 MiB (default 8 MiB); it sets its in-flight window
  `wndSize` to `max(window_size, chunk_size)` and `maxInflight` to
  `wndSize / chunk_size` (default 64, at most `32 MiB / 1 KiB = 32768`), sends
  at most `maxInflight` data chunks without acknowledgements including a
  reply-less trailing partial chunk on a slot, and sends the empty terminal
  message without a slot. A complete snapshot can therefore offer up to
  `maxInflight + 1` messages before the caller acknowledges them. Every host
  must size a snapshot delivery subscription's queue to at least
  `Nats.JetStream.Snapshot.maxSubscriptionCapacity` (32769 messages, the worst
  case over the v2.15.3 clamps) or otherwise guarantee no drop, because a
  queue drop is invisible to `nextWithin`. The bound is scoped to
  `nats-server` v2.15.3's clamps; if those clamps change, that constant and
  its documentation are the single place to update.
- **Checksums are server-reported.** `jsck` is accepted and forwarded;
  `nats-server` v2.15.3's v2 snapshot verifies each record's checksum while
  reading and aborts on a corrupt record, so a checksum or abort failure arrives
  as a direct `ApiError` before streaming or a terminal `500` status mid-stream.
  The client does not parse the archive or verify checksums.
- **Restore.** `restoreStream` validates the stream name, `config.name` and
  that no chunk is empty before any host call, sends one
  `STREAM.RESTORE.{stream}` request carrying `config` and `state`, and decodes
  the `stream_restore_response` whose server-generated `deliver_subject` is
  `$JS.SNAPSHOT.RESTORE.<stream>.<nuid>`. Every chunk is one bounded request on
  that exact subject; an empty reply is the server's flow acknowledgement and a
  non-empty reply carrying a `stream_create_response` error envelope is
  `.apiError`. An empty payload ends the transfer, and the reply to that final
  empty request carries the `stream_create_response` (stream info, config and
  state or an error envelope). The client creates no restore subscription.
- **Prefix and server-returned subjects.** Request routes follow
  `client.apiPrefix` (`$JS.API` by default, `$JS.<domain>.API` for a domain, or
  an imported/remapped root). The live AD21 run on a
  `jetstream { domain: AD21DOM }` broker observes the requests on
  `$JS.AD21DOM.API.STREAM.SNAPSHOT.<stream>` and
  `$JS.AD21DOM.API.STREAM.RESTORE.<stream>` mapped by the server to
  `$JS.API.STREAM.*`, while the server-attached `$JS.SNAPSHOT.ACK...` reply
  subjects and `$JS.SNAPSHOT.RESTORE...` deliver subject carry no domain prefix
  and are used verbatim as received.
- **Release and no hangs.** After a successful snapshot subscribe, the
  subscription is released exactly once on every exit path; a primary failure
  is preserved, and a release failure after a successful snapshot becomes
  `.transport`. No acknowledgement, chunk or terminator is published after a
  failure.

## The LeanIn adapter

`JetStreamAdminSupport.lean` supplies what the core deliberately does not:

- `host tcp` maps each `Exchange` to one `TransportBridge.Client.request`
  with the exchange's subject, payload and deadline, and no header block. The
  bridge's `ClientError` alias names the transport's `ConnectionError` and is
  returned unchanged, so the client's `transport` case carries exactly what the
  transport reported.
- `client tcp` builds an administration client over that host with the default
  5000 ms deadline and an optional trailing
  `(apiPrefix : Nats.JetStream.ApiPrefix := .default)`; a caller that needs
  another bound builds `{ client with timeoutMs := ... }`. The bridge's
  `Config` likewise carries `apiPrefix : Nats.JetStream.ApiPrefix := .default`
  and passes it to the LeanIn `Client.Config`, so a started bridge addresses
  both the administration client it feeds and its own protocol requests under
  the configured root.
- `withClient port action` starts the LeanIn client on `127.0.0.1:<port>`, runs
  the action and always closes the client. A connection failure returns before
  the action runs. A close failure replaces the action's result, because a
  client that could not be closed did not finish cleanly; when the action
  throws, the client is closed and the exception is rethrown unchanged. The
  port must be in `0..65535`.
- `TransportBridge.ReadOutcome` and `Subscription.nextWithin timeoutMs` add a
  bounded typed read to the bridge subscription. The wait races the
  subscription's `next` against a live clock on the subscription's own runtime
  and, on timeout, rechecks `tryNext` so a delivery already handed to the
  mailbox is returned rather than lost; it reports `message`, `silent` or
  `ended`, and a transport failure stays the bridge's `ClientError`. It adds no
  blocking sleep, second connection or dependency, and the existing `next` and
  `tryNext` facades are unchanged.
- `snapshotHost tcp` maps each snapshot/restore exchange to one bridge request,
  acknowledgements to empty bridge publishes, and delivery subscriptions onto
  the bridge's bounded `nextWithin` and `unsubscribe`. Its snapshot delivery
  subscription is sized to `Snapshot.maxSubscriptionCapacity` (32769) with the
  default drop policy, so the server's worst-case offered burst plus the
  terminal message fits without a silent queue drop; the capacity is only a
  bound over the bridge's growable FIFO. `snapshotClient tcp`
  builds a `Snapshot.Client` over that host with the default 5000 ms deadline
  and an optional trailing
  `(apiPrefix : Nats.JetStream.ApiPrefix := .default)`; a caller that needs
  another bound builds `{ snapshotClient tcp with timeoutMs := ... }`. Existing
  `host`, `client` and `withClient` are unchanged.
- `TransportBridge.JetStream.publishWithAck` is a small facade over
  `Nats.Transport.LeanIn.JetStream.publishWithAck` that returns the stream
  acknowledgement outcome and forwards an optional trailing per-message TTL;
  AD6–AD10, AD12–AD14, AD17 and AD18 use it for acknowledged, stored-message
  setup and fixture seeding, and it adds no core model.

The adapter is example-only. Nothing in `Nats/JetStream/Admin/Client.lean`
imports it or depends on the transport.

## Building

The example is its own Lake package. It requires the core package at `../..`
and the LeanIn transport at `../../packages/transport-leanin`; its library
`JetStreamAdmin` has the adapter as its only root, and its twenty-two scenario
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
the selected driver with that port. AD11 is the exception: it starts the broker
from a temporary config that declares explicit account limits under `APP` and
`no_auth_user: app`, so a credential-less connection lands in that account.
AD13 runs its broker with `jetstream { domain: AD13DOM }` and `-DV`, AD14
runs a static explicit-accounts `SYS`/`A`/`B` broker with `-DV`, and AD21 runs
`jetstream { domain: AD21DOM }` with `-DV`; all three pass the trace log path
in `NATS_JETSTREAM_ADMIN_BROKER_LOG` so the driver parses the protocol trace,
and no other selector sets that variable.
The broker, its log and the store are removed on exit; the broker listens on
loopback only, and the driver has a 120 s timeout. The script prints the broker
version it observed; the development shell provides `nats-server`, and the runs
verified for this page printed `nats-server: v2.15.3`. No argument runs AD1;
`AD2`–`AD22` select the other twenty-one, and any other selector exits `2`. From the
repository root:

```bash
nix develop -c bash examples/jetstream-admin/scripts/test.sh        # AD1
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD2    # AD2
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD3    # AD3
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD4    # AD4
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD5    # AD5
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD6    # AD6
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD7    # AD7
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD8    # AD8
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD9    # AD9
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD10   # AD10
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD11   # AD11
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD12   # AD12
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD13   # AD13
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD14   # AD14
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD15   # AD15
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD16   # AD16
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD17   # AD17
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD18   # AD18
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD19   # AD19
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD20   # AD20
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD21   # AD21
nix develop -c bash examples/jetstream-admin/scripts/test.sh AD22   # AD22
```

A passing run prints one `PASS` line and exits `0`; a failed relation prints
`FAIL` with the expected and observed values and exits `1`. A run also fails
when the selected driver is absent, so an advertised route cannot pass as a
build-only success.

## The twenty-two scenarios

Each administration scenario's actor is a Lean application using the public
`Nats.JetStream.Admin.Client`; AD4 and AD5 also exercise the public
`StreamConfig`/`ConsumerConfig` JSON round trip, AD6 exercises the public
`Api.Direct` exchange over the example transport bridge, AD7 parses the
message's returned header block with `Nats.Headers.parseHeaders`, AD9–AD11 use
`TransportBridge` requests or public client operations as same-run controls,
AD12's info view is the public extended `ConsumerInfo`, AD13 runs a
domain-configured client with a same-run default-prefix control on a second
connection, and AD14 uses two authenticated bridge clients on a static
explicit-accounts broker — account A at `$JS.MINE.API` mapped/imported to
account B's JetStream API at `$JS.API`, plus an unmapped `$JS.OTHER.API`
control — with no operator, JWT or resolver plane. AD15 and AD16 exercise the
public `ConsumerConfig`/`ConsumerInfo` JSON boundary and live consumer
operations; AD17 exercises the public `Nats.JetStream.Ttl`/`Submit` publish
header boundary, the LeanIn acknowledged publish path and live stream expiry;
AD18 exercises the public `StreamConfig` JSON boundary and live transformed
storage. AD19–AD22's actor is a Lean application using the public
`Nats.JetStream.Snapshot.Client` (`snapshotStream`, `restoreStream`) beside
`Nats.JetStream.Admin.Client`, reached through `JetStreamAdmin.withClient`,
`client`, `snapshotHost` and `snapshotClient`; their snapshot delivery reads go
through `TransportBridge.Subscription.nextWithin`, and AD20 also drives the
client over a deterministic local fake `Snapshot.Host String`. AD22 runs the
snapshot with `chunk_size` 1024 and `window_size` omitted (the server's default
8 MiB window) over more than 64 chunks, with `snapshotHost` sizing the delivery
subscription to `Snapshot.maxSubscriptionCapacity` (32769), and exercises the
bridge's bounded read on `ad22-watch` with the subscription on the main bridge
connection while a short-lived second bridge connection publishes the watch
payload — the LeanIn transport's CONNECT sends `echo:false` with protocol 1
(`Nats/Connection.lean:303`), so a connection does not receive its own
publications. The boundary is
the loopback broker. For AD1–AD5 the broker's own leaf `STREAM.INFO` or
`CONSUMER.INFO` answer, read through the leaf request builder on the same
connection, is the state observer; the lifecycle and listing actions are the
public administration client's. For AD7–AD12 and AD15–AD22 the state observers
are the public client's own reads — `getMessage`, `infoStream`, `infoConsumer`
— and, for AD11, a raw `$JS.API.INFO` exchange through the bridge. AD13, AD14
and AD21 parse the
broker's `-DV` trace and bind each connection's publications, reply inboxes,
bodies, data-subject publications and `MAPPING` lines to the typed outcomes;
because a domain-configured server also accepts `$JS.API` on its default
account, those contracts bind the observed domain-prefixed wire subjects with a
same-run default-prefix control. AD21 also binds the snapshot and restore
request mappings and the server-attached `$JS.SNAPSHOT.ACK...` reply subjects
and `$JS.SNAPSHOT.RESTORE...` deliver subject, which carry no domain prefix and
are used verbatim. A recognized API not-found from an observer
proves absence; a transport failure, an undecodable reply or any other API
error is a setup failure rather than an assertion.

| scenario | driver | what a passing run shows |
| --- | --- | --- |
| AD1, stream lifecycle | `JetStreamAdminAD1Contract.lean` | `createStream` creates `AD1_STREAM` with `max_msgs` 100; the broker's leaf `STREAM.INFO` reports that name and limit before the create response is inspected; `infoStream` reports the same name and limit; `updateStream` submits the complete configuration with `max_msgs` 50, and its response keeps the name and reports the new limit; the post-update info reports 50; `deleteStream` reports success |
| AD2, consumer lifecycle | `JetStreamAdminAD2Contract.lean` | `createConsumer` creates `AD2_CONSUMER` on `AD2_STREAM`; the broker's leaf `CONSUMER.INFO` reports both names before the create response is inspected; `infoConsumer` reports the same binding; `deleteConsumer` reports success. The consumer has no delivery subject, so the scenario exercises administration only |
| AD3, list and names | `JetStreamAdminAD3Contract.lean` | after the fixture is seeded and confirmed, `deleteConsumer` is the first effect and a leaf `CONSUMER.INFO` answers a recognized not-found; after re-seeding, `listStreams`, `streamNames`, `listConsumers` and `consumerNames` report the seeded `AD3_STREAM` and `AD3_CONSUMER`; after the later consumer delete the consumer views no longer report it, and after the stream delete the stream views no longer report the stream |
| AD4, stream config breadth | `JetStreamAdminAD4Contract.lean` | the public `StreamConfig` JSON round trip binds the members it exercises — `mirror`, `sources`, `republish`, `allow_direct`, `mirror_direct`, `allow_msg_ttl`, `metadata`, `placement` and `compression` — while mirror/source configs with omitted `subjects` re-encode `subjects: []` and an ordinary control re-encodes `[name]`; live `createStream`/`infoStream` and leaf `STREAM.INFO` report the upstream stream's subjects, `max_msgs`, flags, compression, metadata (admitting the broker's `_nats.*` annotation keys), placement and republish, the mirror's mirror name, inherited `mirror_direct`, metadata, compression and empty subjects, and the sourced stream's source entry, metadata and empty subjects (subject transforms are covered by AD18) |
| AD5, consumer config breadth | `JetStreamAdminAD5Contract.lean` | the public `ConsumerConfig` JSON round trip binds `backoff`, `filter_subjects`, `max_batch`, `flow_control`, `idle_heartbeat`, `ack_policy: "flow_control"` and `deliver_policy: "last_per_subject"`, writes `flow_control: false` by default and omits absent/empty members, and still refuses `undefined`; live `createConsumer`/`infoConsumer` and leaf `CONSUMER.INFO` report a pull consumer with two filter subjects, backoff and `max_batch` 50, a `last_per_subject` consumer with its filter, and a flow-control push consumer with `ack_policy: "flow_control"`, `flow_control: true`, `idle_heartbeat: 1000000000` and `max_ack_pending: 10` |
| AD6, direct get | `JetStreamAdminAD6Contract.lean` | after creating `AD6_STREAM` with `allow_direct: true` and storing three messages through acknowledged publishes, `$JS.API.DIRECT.GET.AD6_STREAM` requests built through `Api.Direct` and sent through the bridge decode `.success` by sequence and by last subject for each subject with `Nats-Stream`, `Nats-Subject`, `Nats-Sequence`, a nonempty `Nats-Time-Stamp`, the exact payload and retained headers; a never-stored sequence decodes `.noMessageFound` with status 404 `Message Not Found` |
| AD7, message get | `JetStreamAdminAD7Contract.lean` | after creating `AD7_STREAM` and storing two messages through acknowledged publishes carrying `Nats-Msg-Id`, `getMessage` on the stored second sequence returns `.ok` binding the subject, the acknowledged stored sequence, the exact payload, a nonempty time and a header block whose parsed `Nats-Msg-Id` field equals the published message id; a never-stored sequence returns `.error (.apiError _)` with code 404, err_code 10037 and description `no message found` |
| AD8, message delete | `JetStreamAdminAD8Contract.lean` | after creating `AD8_STREAM` and storing two messages, a pre-delete `getMessage` reads the second sequence; `deleteMessage` with the default erase path returns `success: true`; reading that sequence is the typed 404/10037 missing message; repeating the delete returns the typed 400/10043 error naming the sequence; the first message is still readable and `infoStream` reports one stored message |
| AD9, stream purge bounds | `JetStreamAdminAD9Contract.lean` | after creating `AD9_STREAM` and storing five messages, `purgeStream` with `seq := some <third sequence>` (an exclusive upper bound) returns `success: true` and `purged: 2`, leaving the last three readable and the first two as typed 404/10037; `purgeStream` with `keep := some 1` purges two more and leaves only the last; `seq` with `keep` is refused as `invalidRequest` with the stream unchanged; the empty full purge reports `purged: 1` and `infoStream` reports zero messages |
| AD10, purge by subject filter | `JetStreamAdminAD10Contract.lean` | after creating `AD10_STREAM` and storing four messages on `ad10.orders.created`, `ad10.orders.updated` and `ad10.other`, `purgeStream` with `filter := some "ad10.orders.>"` returns `success: true` and `purged: 3`, leaving the `ad10.other` message readable and the three matching sequences as typed 404/10037, with `infoStream` reporting one message |
| AD11, account info and limits | `JetStreamAdminAD11Contract.lean` | against the AD11-only broker config with `APP` account limits and `no_auth_user: app`, after creating one stream and one consumer, `accountInfo` binds all eight configured limits (`max_memory` 32000000, `max_storage` 96000000, `max_streams` 7, `max_consumers` 9, `max_ack_pending` 11, `memory_max_stream_bytes` 16000000, `storage_max_stream_bytes` 48000000, `max_bytes_required` true), usage `streams: 1` and `consumers: 1`, `domain: none`, `api.level >= 1`, `api.total >= 2`, `api.errors: 0` and `api.inflight: none`; `accountLimits` equals `info.limits`; a raw same-run `$JS.API.INFO` exchange agrees |
| AD12, consumer pause and resume | `JetStreamAdminAD12Contract.lean` | with a durable explicit-ack pull consumer and three stored messages, `infoConsumer` before pausing binds `num_pending: 3`, zero ack-pending, redelivered, waiting, delivered and ack-floor fields, `paused: false` and `pause_remaining: none`; `pauseConsumer` with the fixed timestamp `2099-01-01T00:00:00Z` returns `paused: true`, that exact `pause_until` and a positive `pause_remaining`, and `infoConsumer` while paused reports `paused: true`, a positive `pause_remaining` and `num_pending: 3`; `resumeConsumer` returns `paused: false`, `pause_until: "0001-01-01T00:00:00Z"` and `pause_remaining: none`; the post-resume view is unpaused with the pending and stored counts preserved; pausing a missing consumer returns the typed 404/10014 `consumer not found` |
| AD13, domain API prefix | `JetStreamAdminAD13Contract.lean` | against a broker configured `jetstream { domain: AD13DOM }` with `-DV`, a client configured with `$JS.AD13DOM.API` runs all eighteen administration operations, two acknowledged publishes, direct get through `Api.Direct` and paged listings (1025 streams/consumers); typed results bind the stream, consumer, account `domain: AD13DOM`, stored payloads and headers, while the trace binds exact configured `$JS.AD13DOM.API...` subjects, bodies, the server's mapping lines and unprefixed data-subject publications and payloads; a same-run default-prefix control on its own connection sends exact `$JS.API...` subjects with unchanged payloads |
| AD14, mapped and imported prefix | `JetStreamAdminAD14Contract.lean` | against a static explicit-accounts `SYS`/`A`/`B` broker with `-DV` (account A mapping `$JS.MINE.API.>` to `$JS.API.>` and importing B's `$JS.API.>` service; B with `jetstream: enabled`), A's `$JS.MINE.API` client creates, inspects, publishes to and deletes `AD14_STREAM`/`AD14_CONSUMER`, each request traced and server-mapped to `$JS.API...`; B at default `$JS.API` observes the same stream, metadata and exact payload/header bytes and reads the stored message; an unmapped `$JS.OTHER.API` control returns `.error (.request .noResponders)` without changing B; A's connection has no direct `$JS.API` publication and data publishes stay on unprefixed `ad14.msg` |
| AD15, consumer priority/pause config | `JetStreamAdminAD15Contract.lean` | through the public `ConsumerConfig` JSON boundary, a server-shaped config round-trips `pause_until`, `priority_groups`, `priority_policy` (all four spellings) and `priority_timeout`, a minimal config writes `priority_policy: "none"` and omits absent/empty members, and wrong-typed/`null`/unknown forms are refused beside accepted counterparts; live, `createConsumer`/`infoConsumer` report the `pinned_client` consumer with the server's two-minute `120000000000` ns timeout and paused state, `pauseConsumer`/`resumeConsumer` update and clear `pause_until` in the config, and four invalid creates surface typed API errors `(400, 10196)`, `(400, 10178)`, `(400, 10162)` and `(400, 10159)` beside success controls |
| AD16, priority-group info state | `JetStreamAdminAD16Contract.lean` | literal `CONSUMER.INFO` decodes `priority_groups` into typed `PriorityGroupState` entries (present entries strict, absent as empty, malformed refused) while existing fields stay bound; live, `infoConsumer` on an overflow-policy consumer reports its group with `pinned_ts: "0001-01-01T00:00:00Z"` and no `pinned_client_id`, with `paused: false` and `pause_remaining: none` |
| AD17, general publish TTL | `JetStreamAdminAD17Contract.lean` | `Nats.JetStream.Ttl` encodes accepted durations and refuses sub-second values, `Submit.publishHeaders?` keeps `Nats-Msg-Id` first and appends `Nats-TTL`, and `Submission.headers?`/`Attempt.retry` carry and refuse TTLs accordingly; live, a 1 s TTL publish on an `allow_msg_ttl` stream expires to the typed 404/10037 missing message while a no-TTL control survives, a 60 s TTL on a 2 s `max_age` stream expires at the bound, a disabled stream refuses a TTL publish with `(400, 10166)`, raw malformed `Nats-TTL` literals return `(400, 10165)`, and client-side zero/sub-second TTLs are refused before exchange |
| AD18, stream subject transforms | `JetStreamAdminAD18Contract.lean` | the public `StreamConfig` JSON round trip binds top-level `subject_transform` and source/mirror `subject_transforms` (preserving order, omitting absent/empty, refusing wrong-typed/`null`/incomplete forms), and live `createStream` with `in.raw.> -> out.cooked.>` stores `in.raw.a` as `out.cooked.a` while `in.other` is stored unchanged; a sourced stream's `subject_transforms` array survives `createStream`/`infoStream` |
| AD19, snapshot and restore round trip | `JetStreamAdminAD19Contract.lean` | a multi-chunk snapshot of a file-storage stream with header-bearing messages, `chunk_size`/`window_size` 1024 and `jsck: true` reports its config/state, chunk count and byte total; restoring the received chunks into a fresh stream preserves the messages, subjects, headers, stored times and sequence state; the server's archive is its s2-compressed custom `NATSARC1` archive, so the chunk byte total is not the stream's stored byte count |
| AD20, snapshot and restore errors | `JetStreamAdminAD20Contract.lean` | snapshot of an unknown stream returns `.apiError` 404/10059 and releases the delivery subscription so the same subject serves a control snapshot; restore into an existing stream returns `.apiError` 400/10130 before chunks; a corrupt or truncated chunk source returns `.apiError` 500/10062 with no stream created and a complete control succeeds; fake-host controls bind `.protocolStatus` 408/500/400, `.incomplete` timeout versus ended, `.malformed` shapes, `.transport`/`.request` separation and exactly-once subscription release |
| AD21, snapshot and restore domain prefix | `JetStreamAdminAD21Contract.lean` | against `jetstream { domain: AD21DOM }` with `-DV`, snapshot and restore requests are on `$JS.AD21DOM.API.STREAM.SNAPSHOT.<stream>` and `$JS.AD21DOM.API.STREAM.RESTORE.<stream>` with server `MAPPING` lines to `$JS.API.STREAM.*`; the server-attached `$JS.SNAPSHOT.ACK...` reply subjects and `$JS.SNAPSHOT.RESTORE...` deliver subject carry no domain prefix and are used verbatim; a same-run default-prefix control on its own connection stays on `$JS.API.STREAM.*` with no mapping |
| AD22, snapshot in-flight window and bounded read | `JetStreamAdminAD22Contract.lean` | a snapshot with `chunk_size` 1024 and `window_size` omitted (the server's default 8 MiB window, `maxInflight` 8192) over a file-storage stream spanning more than 64 chunks completes with every chunk and the terminal message delivered (captured chunk count equals `completion.chunks` and is at least 65, summed captured bytes equal `completion.bytes`, config/state match the source, host subscribed and released once) and restores faithfully into a fresh stream with matching config, state and stored records; on `ad22-watch`, `Subscription.nextWithin 100` observes `silent`, a short-lived second bridge connection publishes a known payload, and `nextWithin 2000` observes that exact payload before unsubscribing |

The contract documents behind the scenarios are in `tests/`; each driver
compares parsed values — typed constructors and their fields, or parsed JSON
members bound to the typed controls — and never searches printed text for
tokens.

## See also

- `../../Nats/JetStream/Admin/Client.lean` for the host record, the eighteen
  operations and their typed outcomes.
- `../../Nats/JetStream/Snapshot.lean` for the snapshot/restore client, its
  transport host and outcome types, and the bounded chunk protocol.
- `../../Nats/JetStream/Api/Stream.lean`,
  `../../Nats/JetStream/Api/Consumer.lean`,
  `../../Nats/JetStream/Api/Msg.lean`,
  `../../Nats/JetStream/Api/Account.lean` and
  `../../Nats/JetStream/Api/Direct.lean` for the request shapes, the LIST and
  NAMES builders, the purge and pause exchanges, the snapshot and restore
  exchanges, the account-info and message-delete models, the direct-get
  selector/body and the response decoders.
- `../../Nats/JetStream/Get.lean` for the `STREAM.MSG.GET` selector, request
  body and typed response that `getMessage` uses.
- `../../Nats/JetStream/ApiPrefix.lean` for the checked API root, domain and
  custom-prefix constructors.
- `../../Nats/JetStream/Config/Stream.lean` and
  `../../Nats/JetStream/Config/Consumer.lean` for the configuration records and
  their JSON instances.
- `../../Nats/JetStream/Ttl.lean` for the shared `Nats-TTL` encoder.
- `tests/` for the AD1–AD22 contract documents
  (`AD1-jetstream-admin-stream-lifecycle.contract.md`,
  `AD2-jetstream-admin-consumer-lifecycle.contract.md`,
  `AD3-jetstream-admin-list-and-names.contract.md`,
  `AD4-jetstream-admin-stream-config-breadth.contract.md`,
  `AD5-jetstream-admin-consumer-config-breadth.contract.md`,
  `AD6-jetstream-admin-direct-get.contract.md`,
  `AD7-jetstream-admin-message-get.contract.md`,
  `AD8-jetstream-admin-message-delete.contract.md`,
  `AD9-jetstream-admin-stream-purge.contract.md`,
  `AD10-jetstream-admin-purge-filter.contract.md`,
  `AD11-jetstream-admin-account-info-limits.contract.md`,
  `AD12-jetstream-admin-consumer-pause.contract.md`,
  `AD13-jetstream-admin-domain-api-prefix.contract.md`,
  `AD14-jetstream-admin-account-prefix-remap.contract.md`,
  `AD15-jetstream-admin-consumer-priority-pause-config.contract.md`,
  `AD16-jetstream-admin-consumer-priority-info.contract.md`,
  `AD17-jetstream-admin-publish-ttl.contract.md`,
  `AD18-jetstream-admin-subject-transforms.contract.md`,
  `AD19-jetstream-admin-snapshot-restore-roundtrip.contract.md`,
  `AD20-jetstream-admin-snapshot-restore-errors.contract.md`,
  `AD21-jetstream-admin-snapshot-restore-domain-prefix.contract.md` and
  `AD22-jetstream-admin-snapshot-inflight-window.contract.md`), and
  `JetStreamAdminSupport.lean` for the LeanIn administration and
  snapshot/restore hosts and its `withClient` helper.
