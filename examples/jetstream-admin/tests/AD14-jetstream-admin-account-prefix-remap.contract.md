## AD14 — An account-local mapped and imported prefix reaches account B's JetStream API from A under `$JS.MINE.API` and from B under `$JS.API`, an unmapped prefix fails without reaching B, and data subjects and payloads stay unchanged

### AD14 — explicit-accounts prefix/remap

- **Actor:** two authenticated Lean applications using `TransportBridge.start`
  with `credential := some (.userPassword ...)` through the public route
  `bash examples/jetstream-admin/scripts/test.sh AD14`: account A
  (`user: a`, inbox namespace `ad14a`) configured with
  `ApiPrefix.ofPrefix? "$JS.MINE.API"` and account B (`user: b`, inbox
  namespace `ad14b`) configured with `ApiPrefix.default` (`$JS.API`).
- **Boundary:** the live broker's `-DV` protocol trace on the A and B
  connections and the public administration client outcomes. The script starts
  an isolated, loopback-only `nats-server v2.15.3` with a static
  explicit-accounts configuration (no operator, JWT or resolver plane):
  `system_account: SYS`; account `SYS` with a user; account `A` with a user,
  `mappings: { "$JS.MINE.API.>": "$JS.API.>" }`, a service import
  `{ service: { account: B, subject: "$JS.API.>" }, to: "$JS.API.>" }` and a
  service import `{ service: { account: B, subject: "ad14.>" }, to:
  "ad14.>" }`; account `B` with `jetstream: enabled`, a user, a service export
  `{ service: "$JS.API.>", accounts: [A] }` and a service export
  `{ service: "ad14.>", accounts: [A] }`. The trace records inbound
  `PUB`/`HPUB` frames, header blocks and payload lines on each connection, and
  the server's `MAPPING` lines. No other network, mock broker, clock, or
  filesystem outside the temporary run directory is used.
- **Given:** the explicit-accounts broker with `-DV`, whose log path the script
  passes in `NATS_JETSTREAM_ADMIN_BROKER_LOG`; account A's bridge with
  `host := "127.0.0.1"`, the script's port, credential `userPassword "a"
  (some "ad14a")`, `inboxId := "ad14a"` and `apiPrefix :=
  ApiPrefix.ofPrefix? "$JS.MINE.API"` (`$JS.MINE.API`); account B's bridge with
  credential `userPassword "b" (some "ad14b")`, `inboxId := "ad14b"` and its
  omitted `apiPrefix` defaulting to `ApiPrefix.default` (`$JS.API`); stream
  `AD14_STREAM` with configuration `{ name := "AD14_STREAM", subjects :=
  #["ad14.>"], retention := .limits, storage := .file, max_consumers := -1,
  max_msgs := -1, max_msgs_per_subject := -1, max_bytes := -1, max_age := 0,
  max_msg_size := -1, discard := .old, num_replicas := 1, no_ack := false,
  duplicate_window := 0, metadata := [("owner", "account-A")] }`; durable
  explicit-ack pull consumer `AD14_CONSUMER` filtered on `ad14.>`; fixture
  message on `ad14.msg` with bytes `"AD14 payload bytes"` and message id
  `ad14-1`; unmapped control prefix `ApiPrefix.ofPrefix? "$JS.OTHER.API"`
  (`$JS.OTHER.API`).
- **When:** (1) Account A creates `AD14_STREAM`, inspects it, publishes the
  acknowledged message on `ad14.msg`, creates and inspects `AD14_CONSUMER`.
  (2) Account B inspects `AD14_STREAM` through its default client. (3) Account
  A, configured with `$JS.OTHER.API`, calls `accountInfo` as the unmapped
  negative control. (4) Account B inspects the stream again, reads the stored
  message with `getMessage` and reads its account info. (5) Account A deletes
  `AD14_CONSUMER` and `AD14_STREAM`; account B inspects the stream after the
  deletion. Both clients are closed and the driver reads the broker's `-DV`
  trace from `NATS_JETSTREAM_ADMIN_BROKER_LOG`.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  AD14 property. Every live outcome is matched on the parsed typed constructors
  and their structured fields, and every trace relation parses connection ids,
  `PUB`/`HPUB` frames, subjects, reply subjects, declared sizes, header blocks
  and paired payload lines rather than searching free text.

  1. **Account A configured prefix and stream/consumer outcomes.** The
     configured prefix and the unmapped control prefix construct with their
     exact roots (`"$JS.MINE.API"`, `"$JS.OTHER.API"`), and account B's
     omitted `apiPrefix` equals `ApiPrefix.default` (`"$JS.API"`); the
     `JetStreamAdmin.client` prefixes carry those same values.
     `createStream` on A returns `.ok response` with `config.name ==
     "AD14_STREAM"`, `config.subjects == #["ad14.>"]`, the metadata entry
     `("owner", "account-A")` and `did_create == true`. `infoStream` on A
     returns `.ok response` with the same name/subjects/metadata and
     `state.messages == 0`. `publishWithAck` on A returns `.acknowledged
     (.stored "AD14_STREAM" seq)` with `seq == 1`. `createConsumer` on A
     returns `.ok info` with `stream_name == "AD14_STREAM"`, `name ==
     "AD14_CONSUMER"`, `config.durable_name == some "AD14_CONSUMER"` and
     `config.deliver_subject == none`; `infoConsumer` on A returns `.ok info`
     with the same names and `paused == false`. `deleteConsumer` and
     `deleteStream` on A return `.ok response` with `success == true`.

  2. **Account B's observations and the unmapped control.** Account B's first
     and second `infoStream` calls return `.ok response` with `config.name ==
     "AD14_STREAM"`, `config.subjects == #["ad14.>"]`, the metadata entry
     `("owner", "account-A")`, `state.messages == 1` and
     `state.consumer_count == 1`, so the unmapped control left B unchanged.
     The control `accountInfo` call with prefix `$JS.OTHER.API` returns
     `.error (.request .noResponders)` — never `.ok`. Account B's `getMessage`
     at the acknowledged sequence returns `.ok stored` with `subject ==
     "ad14.msg"`, `seq == ackSeq`, `data == "AD14 payload bytes"` bytes and
     `hdrs` equal to the canonical encoded `Nats-Msg-Id: ad14-1` header
     block. Account B's `accountInfo` returns `.ok info` with `domain
     == none`, `streams == 1` and `consumers == 1`. After A's cleanup, B's
     `infoStream` returns `.error (.apiError err)` with `err.code == 404`,
     `err.err_code == some 10059` and `err.description == some "stream not
     found"`.

  3. **Account A connection trace relations.** Account A's connection is
     distinct from account B's. Every `$JS.` publication on A is either one of
     the mapped `$JS.MINE.API...` subjects or the unmapped
     `$JS.OTHER.API.INFO` publication; no direct `$JS.API...` publication
     appears on A. For every `$JS.MINE.API...` publication on A the trace
     contains the exact server mapping line `<<- [MAPPING <subject> ->
     $JS.API.<suffix>]` on the same connection, and every mapping line on A
     maps a `$JS.MINE.API...` subject. The trace contains exactly the expected
     publication and derived request-body pairs on A for
     `STREAM.CREATE.AD14_STREAM` (stream config JSON),
     `STREAM.INFO.AD14_STREAM` (empty object),
     `CONSUMER.CREATE.AD14_STREAM.AD14_CONSUMER` (create body),
     `CONSUMER.INFO.AD14_STREAM.AD14_CONSUMER`,
     `CONSUMER.DELETE.AD14_STREAM.AD14_CONSUMER`, `STREAM.DELETE.AD14_STREAM`
     and `$JS.OTHER.API.INFO` (empty object), with no mapping line for the
     unmapped control. A's fixture publish is an `HPUB` on unprefixed
     `ad14.msg` with reply under `INBOX.ad14a.`, header block status `none`,
     exact `Nats-Msg-Id` `ad14-1` and exact payload body `"AD14 payload
     bytes"`.

  4. **Account B connection trace relations.** Every `$JS.` publication on B
     starts with `$JS.API.`. The trace contains exactly three
     `$JS.API.STREAM.INFO.AD14_STREAM` publications with empty-object bodies,
     one `$JS.API.STREAM.MSG.GET.AD14_STREAM` publication with body
     `{"seq":1}`, and one `$JS.API.INFO` publication with an empty-object body
     on B's connection, each with a reply inbox under `INBOX.ad14b.`. B's
     connection has no mapping lines and no `$JS.MINE.API`/`$JS.OTHER.API`
     publication.

**Why:** A static explicit-accounts deployment can remap a local prefix to
`$JS.API` and import another account's JetStream API service, so a client
configured with a custom prefix must send that exact prefix on the wire and its
server mapping must route it to the exporting account's JetStream API. Binding
A's traced publications and server `MAPPING` lines to A's connection, binding
B's typed stream/message results and exact `$JS.API` requests to B's separate
connection, and failing a control address with no mapping prove both the
configured prefix path and the lack of implicit fallback, while the unchanged
`ad14.msg` publish subject, headers and payload bytes prove only the API
requests moved. Only static explicit accounts are exercised; no operator-plane
account management is claimed.

## Fixture

`JetStreamAdminAD14Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It starts two authenticated LeanIn bridge
clients against the same isolated broker: account A uses
`ApiPrefix.ofPrefix? "$JS.MINE.API"` and inbox namespace `ad14a`, and account B
omits `apiPrefix` (so `$JS.API`) with inbox namespace `ad14b`. Request bodies
are compared with strings derived from the public request builders
(`StreamConfig` JSON, `Consumer.CreateRequest.body`, `GetRequest.body?` and
`Account.InfoRequest.body`); payloads are compared byte-for-byte; the publish
header block is parsed with `Nats.Headers.parseHeaders` and its message id read
with `Nats.JetStream.Submit.messageIdOf`. No fake host or broker is used, and
no sleep or clock is an assertion input (the broker's readiness loop is the
script's setup wait).

The trace is read from the broker's `-DV` log at
`NATS_JETSTREAM_ADMIN_BROKER_LOG`. Lines are parsed into a trace position,
connection id and protocol text; all leading quoted client tags (including the
authenticated `"A/user:a"` and `"B/user:b"` tags) are dropped; inbound
`PUB`/`HPUB` frames are parsed into structures, with payload lines paired to
the following payload marker on the same connection and direction (skipping a
`MAPPING` line when present). A traced body is accepted only when its byte
size matches the declared sizes, and an `HPUB` header block is parsed and
checked against the declared header size.

`scripts/test.sh` starts the isolated broker itself for `AD14` with the
temporary static explicit-accounts configuration above, `-DV`, and `-sd
<temporary store>`, passes the kernel-selected port as the first argument and
in `NATS_JETSTREAM_ADMIN_PORT`, and passes the broker log path in
`NATS_JETSTREAM_ADMIN_BROKER_LOG`. The store directory, configuration and
broker are removed by the script's exit trap. The `AD14` selector is present in
the script's dispatch and the `jetstream-admin-ad14-contract` executable target
is present in `lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated
explicit-accounts broker with tracing and runs the driver with that broker's
port and trace path:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD14

The scenario's mapped-prefix, service-import, unmapped-control, data-subject,
header and payload claims are scoped to `nats-server v2.15.3` as provided by
the flake's shell and to static explicit account configuration. A passing run
prints one `PASS` line and exits `0`. A first failed relation prints `FAIL`
with the expected and observed values and exits `1`.
