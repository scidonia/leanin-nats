## AD13 — A domain-configured bridge and administration client address every API, direct-get and publish request under `$JS.AD13DOM.API`, a same-run default-prefix control stays on `$JS.API`, and data subjects and payloads stay unchanged

### AD13 — domain-configured administration round-trip

- **Actor:** a Lean application invoking the example's bridge and public
  administration client operations — `TransportBridge.start` configured with
  `apiPrefix := ApiPrefix.ofDomain? "AD13DOM"` (inbox namespace `ad13domain`)
  and `JetStreamAdmin.client tcp domainPrefix` — and a same-run default-prefix
  control (`TransportBridge.start` with no `apiPrefix` field, so
  `ApiPrefix.default`, and `JetStreamAdmin.client tcp`) on its own connection
  (inbox namespace `ad13default`), through the public route
  `bash examples/jetstream-admin/scripts/test.sh AD13`.
- **Boundary:** the live broker's `-DV` protocol trace and the public
  administration client outcomes. The configured client and the default-prefix
  control each open their own LeanIn connection to the script-started,
  isolated, loopback-only `nats-server v2.15.3` (fresh kernel-chosen port,
  temporary store, `jetstream { domain: AD13DOM }` configuration, and
  temporary trace log under the script's exit trap). The trace records the
  exact inbound `PUB`/`HPUB` request subjects, reply inboxes, header blocks
  and payload lines on each connection, and the server's domain `MAPPING`
  lines. No other network, mock broker, clock, or filesystem outside the
  temporary run directory is used.
- **Given:** the domain-configured broker with `-DV`, whose log path the script
  passes in `NATS_JETSTREAM_ADMIN_BROKER_LOG`; a configured bridge client with
  `inboxId := "ad13domain"` and `apiPrefix := "$JS.AD13DOM.API"`
  (`ApiPrefix.ofDomain? "AD13DOM"`), whose `JetStreamAdmin.client tcp
  domainPrefix` carries the same domain prefix and default 5000 ms deadline; a
  default-prefix bridge client with `inboxId := "ad13default"` whose
  `JetStreamAdmin.client tcp` uses the default `$JS.API` root; the main stream
  `AD13_STREAM` with configuration `{ name := "AD13_STREAM", subjects :=
  #["ad13.>"], retention := .limits, storage := .file, max_consumers := 2000,
  max_msgs := -1, max_msgs_per_subject := -1, max_bytes := -1, max_age := 0,
  max_msg_size := -1, discard := .old, num_replicas := 1, no_ack := false,
  duplicate_window := 0, allow_direct := true, metadata := [("ad13",
  "domain")] }`; durable explicit-ack pull consumer `AD13_CONSUMER` on
  `AD13_STREAM` filtered on `ad13.>` with no `deliver_subject`; 1024 padding
  memory-storage streams `AD13P0`..`AD13P1023` owning `ad13pad.<n>.>` and 1024
  padding consumers `AD13C0`..`AD13C1023` on `AD13_STREAM`; fixed messages on
  `ad13.msg` (`"AD13 payload bytes"`, message id `ad13-1`) and `ad13.filter`
  (`"AD13 filter payload"`, message id `ad13-2`); pause deadline
  `"2099-01-01T00:00:00Z"` and resumed zero time `"0001-01-01T00:00:00Z"`; the
  default control stream `AD13_CTRL_STREAM` over `ad13.ctrl.>`, its consumer
  `AD13_CTRL_CONSUMER`, and its acknowledged message on `ad13.ctrl.msg`
  (`"AD13 control payload"`, message id `ad13-ctrl-1`).
- **When:** (1) The configured client runs the administration operations:
  createStream, infoStream, updateStream (`max_msgs := 100`), createConsumer,
  infoConsumer, pauseConsumer, resumeConsumer, two acknowledged publishes on
  the stream data subjects, getMessage (sequence 1), a direct get on
  `$JS.AD13DOM.API.DIRECT.GET.AD13_STREAM` through
  `Nats.JetStream.Api.Direct` and `TransportBridge.Client.request`, filtered
  purgeStream on `ad13.filter`, deleteMessage (sequence 1), the 1024 padding
  stream and consumer creations, listStreams, streamNames, listConsumers,
  consumerNames, accountInfo, accountLimits, deleteConsumer and deleteStream;
  that connection is closed. (2) The default-prefix control creates its stream,
  inspects it, creates its consumer, reads its account info, publishes its
  acknowledged message and reads it back with getMessage on its own connection;
  that connection is closed. (3) The driver reads the broker's `-DV` trace
  from `NATS_JETSTREAM_ADMIN_BROKER_LOG`.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  AD13 property. Every live outcome is matched on the parsed typed constructors
  and their structured fields, and every trace relation parses connection ids,
  `PUB`/`HPUB` frames, subjects, reply subjects, declared sizes, header blocks
  and paired payload lines rather than searching free text.

  1. **Configured stream and consumer lifecycle.** `createStream` returns `.ok
     response` with `config.name == "AD13_STREAM"`, `config.subjects ==
     #["ad13.>"]`, `config.allow_direct == true`, the metadata entry `("ad13",
     "domain")`, `did_create == true` and `state.messages == 0`. `infoStream`
     returns `.ok response` with the same name, subjects, direct flag and
     metadata and `state.messages == 0`. `updateStream` with `max_msgs := 100`
     returns `.ok response` with the preserved name/subjects/direct flag/metadata
     and `config.max_msgs == 100`. `createConsumer` returns `.ok info` with
     `stream_name == "AD13_STREAM"`, `name == "AD13_CONSUMER"`,
     `config.durable_name == some "AD13_CONSUMER"`, `config.ack_policy ==
     .explicit` and `config.deliver_subject == none`. `infoConsumer` returns
     `.ok info` with the same stream/consumer names, `paused == false` and
     `pause_remaining == none`. `pauseConsumer` returns `.ok response` with
     `paused == true`, `pause_until == "2099-01-01T00:00:00Z"` and
     `pause_remaining = some ns` with `ns > 0`; `resumeConsumer` returns `.ok
     response` with `paused == false`, `pause_until ==
     "0001-01-01T00:00:00Z"` and `pause_remaining == none`.

  2. **Published, stored, direct-get, purged and deleted messages.** The
     configured `publishWithAck` calls return `.acknowledged (.stored
     "AD13_STREAM" seq)` with the first stored sequence `1` and the second
     stored sequence `2`. `getMessage` at sequence 1 returns `.ok stored` with
     `subject == "ad13.msg"`, `seq == 1`, `data == "AD13 payload bytes"` bytes
     and `hdrs` equal to the canonical encoded `Nats-Msg-Id: ad13-1` header
     block. The direct-get request built through
     `Api.Direct.DirectGetRequest.make?` under the domain prefix returns a
     message whose `Api.Direct.DirectGetResponse.ofMessage?` is `.success
     direct` with `direct.stream == "AD13_STREAM"`, `direct.subject ==
     "ad13.msg"`, `direct.seq == 1`, `direct.data == "AD13 payload bytes"`
     bytes and a present header block. Filtered `purgeStream` on `ad13.filter`
     returns `.ok response` with `success == true` and `purged == 1`;
     `deleteMessage` at sequence 1 returns `.ok response` with `success ==
     true`.

  3. **Paged listings and names.** After the 1024 padding streams and 1024
     padding consumers are created, `listStreams` returns `.ok` with 1025
     entries containing `AD13_STREAM`, `AD13P0` and `AD13P1023`; `streamNames`
     returns `.ok` with 1025 names containing `AD13_STREAM`, `AD13P0` and
     `AD13P1023`; `listConsumers "AD13_STREAM"` returns `.ok` with 1025
     entries containing `AD13_CONSUMER`, `AD13C0` and `AD13C1023` on
     `AD13_STREAM`; `consumerNames "AD13_STREAM"` returns `.ok` with 1025
     names containing `AD13_CONSUMER`, `AD13C0` and `AD13C1023`. The trace
     shows five `STREAM.LIST` and five `CONSUMER.LIST.AD13_STREAM` requests
     with exact bodies for offsets `0, 256, 512, 768, 1024`, and two
     `STREAM.NAMES` and two `CONSUMER.NAMES.AD13_STREAM` requests with exact
     bodies for offsets `0` and `1024`.

  4. **Account info, limits and cleanup.** `accountInfo` returns `.ok info`
     with `domain == some "AD13DOM"`, `streams == 1025`, `consumers == 1025`
     and default limits `max_memory == -1`, `max_storage == -1`, `max_streams
     == -1` and `max_consumers == -1`; `accountLimits` returns `.ok limits`
     equal to `info.limits`. `deleteConsumer` and `deleteStream` on the
     configured prefix return `.ok response` with `success == true`.

  5. **Configured connection trace relations.** The configured connection's
     publications all lie under `$JS.AD13DOM.API.` when their subject starts
     `$JS.`. For every configured API publication subject, the trace contains
     the server's mapping line `<<- [MAPPING <subject> -> $JS.API.<suffix>]` on
     the same connection. The trace contains exactly the expected publication
     and derived request-body pairs on the configured connection for
     `STREAM.CREATE.AD13_STREAM` (main config JSON), `STREAM.INFO.AD13_STREAM`
     (empty object), `STREAM.UPDATE.AD13_STREAM` (updated config JSON),
     `CONSUMER.CREATE.AD13_STREAM.AD13_CONSUMER` (create body),
     `CONSUMER.INFO.AD13_STREAM.AD13_CONSUMER`, `CONSUMER.PAUSE.AD13_STREAM.AD13_CONSUMER`
     twice with the pause body then the empty resume body,
     `STREAM.MSG.GET.AD13_STREAM` (`{"seq":1}`),
     `DIRECT.GET.AD13_STREAM` (`{"seq":1}`),
     `STREAM.PURGE.AD13_STREAM` (`{"filter":"ad13.filter"}`),
     `STREAM.MSG.DELETE.AD13_STREAM` (`{"seq":1}`),
     `CONSUMER.DELETE.AD13_STREAM.AD13_CONSUMER`, `INFO` twice with the empty
     object body, and `STREAM.DELETE.AD13_STREAM`. Exactly 1025 stream-create
     publications and 1025 consumer-create publications appear on the
     configured connection, and the first and last padding stream create
     bodies equal their configurations. The two configured publishes are
     headerless-data-subject `HPUB` frames on unprefixed `ad13.msg` and
     `ad13.filter` with reply inboxes under `INBOX.ad13domain.`, header block
     status `none`, exact `Nats-Msg-Id` values `ad13-1` and `ad13-2`, and exact
     payload bodies `"AD13 payload bytes"` and `"AD13 filter payload"`.

  6. **Default-prefix control outcomes and trace relations.** The control's
     `createStream` on `AD13_CTRL_STREAM`, `infoStream` (message count 0),
     `createConsumer` on `AD13_CTRL_CONSUMER` and `accountInfo` (`domain ==
     some "AD13DOM"`) bind their typed fields; its `publishWithAck` stores
     sequence `1`, and `getMessage` at sequence 1 returns subject
     `ad13.ctrl.msg`, sequence 1, payload bytes `"AD13 control payload"` and
     the canonical encoded `Nats-Msg-Id: ad13-ctrl-1` header block. The
     control connection is distinct from the configured
     connection; every `$JS.` publication on it starts with `$JS.API.`; and its
     trace contains exactly the exact `$JS.API` subjects and bodies for
     `STREAM.CREATE.AD13_CTRL_STREAM`, `STREAM.INFO.AD13_CTRL_STREAM`,
     `CONSUMER.CREATE.AD13_CTRL_STREAM.AD13_CTRL_CONSUMER`, `INFO` and
     `STREAM.MSG.GET.AD13_CTRL_STREAM`, plus the `HPUB` on unprefixed
     `ad13.ctrl.msg` with reply under `INBOX.ad13default.`, header `Nats-Msg-Id`
     `ad13-ctrl-1` and payload `"AD13 control payload"`.

**Why:** A domain-configured JetStream serves `$JS.<domain>.API...` while the
server's default account also accepts `$JS.API...`, so asserting only that the
operations succeed would pass even if the configured prefix were ignored. The
contract binds every configured administration, direct-get and publish request
to the configured connection and its exact `$JS.AD13DOM.API...` subject and
server mapping line, compares them in the same run against a default-prefix
control on a separate connection whose subjects are exactly the unchanged
`$JS.API...` form, and binds the typed stream/consumer/account/message outcomes,
data-subject publications, headers and payload bytes so only the API routes
moved.

## Fixture

`JetStreamAdminAD13Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It starts two LeanIn bridge clients against
the same isolated domain broker: the configured one uses
`ApiPrefix.ofDomain? "AD13DOM"` (`$JS.AD13DOM.API`) and inbox namespace
`ad13domain`, and the default-prefix control omits `apiPrefix` (so `$JS.API`)
with inbox namespace `ad13default`. All API request bodies are compared with
strings derived from the public request builders (`StreamConfig` JSON,
`Consumer.CreateRequest.body`, `PauseRequest.body`, `GetRequest.body?`,
`MsgDeleteRequest.body`, `DirectGetRequest.body?`, `StreamPurgeRequest.body`,
`ListRequest`/`NamesRequest` bodies and `Account.InfoRequest.body`). Payloads
are compared byte-for-byte; the acknowledged publications' `HPUB` header
blocks are parsed with `Nats.Headers.parseHeaders` and their `Nats-Msg-Id`
fields read with `Nats.JetStream.Submit.messageIdOf`. No fake host or broker is
used, and no sleep or clock is an assertion input (the broker's readiness loop
is the script's setup wait).

The trace is read from the broker's `-DV` log at
`NATS_JETSTREAM_ADMIN_BROKER_LOG`. Lines are parsed into a trace position,
connection id and protocol text; client tags are dropped; inbound
`PUB`/`HPUB` frames are parsed into structures, with payload lines paired to
the following payload marker on the same connection and direction (skipping a
domain `MAPPING` line when present). A traced body is accepted only when its
byte size matches the declared sizes, and an `HPUB` header block is parsed and
checked against the declared header size.

`scripts/test.sh` starts the isolated broker itself for `AD13` with a temporary
`jetstream { domain: AD13DOM }` configuration, `-DV`, and `-sd <temporary
store>`, passes the kernel-selected port as the first argument and in
`NATS_JETSTREAM_ADMIN_PORT`, and passes the broker log path in
`NATS_JETSTREAM_ADMIN_BROKER_LOG`. The store directory, configuration and
broker are removed by the script's exit trap. The `AD13` selector is present in
the script's dispatch and the `jetstream-admin-ad13-contract` executable target
is present in `lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated
domain-configured broker with tracing and runs the driver with that broker's
port and trace path:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD13

The scenario's domain addressing, paging, direct-get, publish, data-subject,
header and payload claims are scoped to `nats-server v2.15.3` as provided by
the flake's shell. A passing run prints one `PASS` line and exits `0`. A first
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
