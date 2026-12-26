# AD11: Account info and limits match the configured account limits

### AD11 — account info and limits match the configured account limits

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations `accountInfo` and `accountLimits`
  (with `createStream` and `createConsumer` for the fixture) and the example
  transport bridge's raw request (`TransportBridge.Client.request` for the
  same-run `$JS.API.INFO` control) through the AD11 scenario driver
  `examples/jetstream-admin/JetStreamAdminAD11Contract.lean`.
- **Boundary:** the public administration client operations
  `Nats.JetStream.Admin.Client.accountInfo` and
  `Nats.JetStream.Admin.Client.accountLimits` (`Nats/JetStream/Admin/Client.lean`)
  and their single bounded `Host` exchanges over the public
  `Nats.JetStream.Api.Account` request/response model
  (`Nats/JetStream/Api/Account.lean`); the loopback JetStream broker's
  `$JS.API.INFO` exchange, reached through the example's LeanIn host
  (`JetStreamAdmin.withClient` / `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`), with the
  credential-less connection landing in the configured account `APP` via
  `no_auth_user: app`. A same-run `$JS.API.INFO` exchange built through the
  public `Api.Account.InfoRequest` and sent through
  `TransportBridge.Client.request` on the same connection is the broker-state
  control; `Admin.Client.createStream` and `Admin.Client.createConsumer` are
  fixture setup only. No fake broker, no external system, no model/clock/network
  outside the isolated loopback broker started by
  `examples/jetstream-admin/scripts/test.sh`.
- **Given:** a fresh loopback broker started by
  `examples/jetstream-admin/scripts/test.sh AD11` from a temporary config
  file (AD11 only):
  server-level `jetstream { max_mem_store: 64000000, max_file_store: 128000000 }`,
  account block
  `accounts { APP { users: [{user: app, password: pass}]; jetstream { max_memory: 32000000,
  max_store: 96000000, max_streams: 7, max_consumers: 9, max_ack_pending: 11,
  memory_max_stream_bytes: 16000000, store_max_stream_bytes: 48000000,
  max_bytes_required: true } } }` and `no_auth_user: app`, started as
  `nats-server -c "$tmp/ad11.conf" -a 127.0.0.1 -p -1 -js -sd "$tmp/store"`
  (the default broker invocation is unchanged for AD1–AD10 and later
  selectors). Fixture setup through the public client creates stream
  `AD11_STREAM` over `subjects: ["ad11.>"]` (`StreamConfig.ofJsonString?`,
  with `max_bytes: 1000000` because the account's `max_bytes_required` limit
  requires a stream config to carry `max_bytes`) and one consumer
  `AD11_CONSUMER` on it (`ConsumerConfig.ofJsonString?` with `name` and
  `durable_name` `AD11_CONSUMER` and `ack_policy: "explicit"`), so the account
  holds one stream and one consumer.
- **When:** one live invocation calls `Admin.Client.accountInfo`, then
  `Admin.Client.accountLimits`, then sends the raw same-run control exchange
  built from `Api.Account.InfoRequest` (`{}` body) through
  `TransportBridge.Client.request` and decodes its reply with
  `Api.Account.InfoResult.ofJsonString?`.
- **Then:** `accountInfo` is `.ok info` and binds every `AccountLimits` field
  to the configured literal: `max_memory == 32000000`,
  `max_storage == 96000000`, `max_streams == 7`, `max_consumers == 9`,
  `max_ack_pending == 11`, `memory_max_stream_bytes == 16000000`,
  `storage_max_stream_bytes == 48000000`, `max_bytes_required == true`;
  `info.streams == 1` and `info.consumers == 1` (usage is nonzero and bound to
  the created objects); `info.domain == none`; `info.api.level >= 1`,
  `info.api.total >= 2` (the two successful fixture creates precede this
  response's API snapshot), `info.api.errors == 0` and `info.api.inflight ==
  none`. `accountLimits` is `.ok limits` with `limits == info.limits` (the
  exact `AccountLimits` record equality) and equal to the configured literal
  record. The raw `$JS.API.INFO` control reply decodes as `.ok rawInfo` with
  `rawInfo.limits == info.limits`, `rawInfo.streams == 1`,
  `rawInfo.consumers == 1`, `rawInfo.domain == none`, `rawInfo.api.level >= 1`,
  `rawInfo.api.errors == 0` and `rawInfo.api.inflight == none`. A malformed
  reply, transport failure, non-answer, wrong-typed member or server refusal is
  a setup failure or failed relation, not a claim of the configured limits. The
  driver compares parsed typed constructors and their fields; a failed relation
  prints one `FAIL` line with expected and observed values and exits 1; a
  passing run prints one `PASS` line and exits 0.

**Why:** This covers the public account-information operations end to end: one
bounded host exchange on `$JS.API.INFO` returning the account's configured
limits, nonzero usage bound to created objects, domain absence and API
statistics through `accountInfo`, the same limits record through
`accountLimits`, and all of it confirmed by a same-run raw `$JS.API.INFO`
exchange on the same connection.

## Fixture

`JetStreamAdminAD11Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It decodes the stream and consumer fixtures
through the public JSON boundaries (`StreamConfig.ofJsonString?`,
`ConsumerConfig.ofJsonString?`), creates stream `AD11_STREAM` over `ad11.>`
(with `max_bytes: 1000000`, required by the account's `max_bytes_required`
limit) and consumer `AD11_CONSUMER` through `Admin.Client.createStream` and
`Admin.Client.createConsumer`, then calls `Admin.Client.accountInfo` and
`Admin.Client.accountLimits`. It binds every one of the eight configured
limits (`max_memory`, `max_storage`, `max_streams`, `max_consumers`,
`max_ack_pending`, `memory_max_stream_bytes`, `storage_max_stream_bytes`,
`max_bytes_required`), the nonzero usage (`streams == 1`, `consumers == 1`),
`domain == none`, and the API snapshot (`level >= 1`, `total >= 2`,
`errors == 0`, `inflight == none`) to the configured fixture. `accountLimits`
must equal both `info.limits` and the configured literal record. Finally it
builds `Api.Account.InfoRequest` with the empty-object body, sends it through
`TransportBridge.Client.request` on the same connection, and decodes the reply
with `Api.Account.InfoResult.ofJsonString?`, binding `rawInfo.limits` to
`info.limits` and the raw control's usage, domain and API statistics to the
same expected values.

`scripts/test.sh` starts the isolated broker itself. For AD11 only it writes a
temporary config (`$tmp/ad11.conf`) with server-level `max_mem_store: 64000000`
and `max_file_store: 128000000`, an `APP` account whose `jetstream` block sets
`max_memory: 32000000`, `max_store: 96000000`, `max_streams: 7`,
`max_consumers: 9`, `max_ack_pending: 11`,
`memory_max_stream_bytes: 16000000`, `store_max_stream_bytes: 48000000` and
`max_bytes_required: true`, and `no_auth_user: app`, and starts the broker as
`nats-server -c "$tmp/ad11.conf" -a 127.0.0.1 -p -1 -js -sd "$tmp/store"`.
Every other selector keeps the unchanged default broker
`nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store"`. The script passes the
kernel-selected port to the driver as the first argument and in
`NATS_JETSTREAM_ADMIN_PORT`; the temp config, store directory and broker are
removed by the exit trap. There is no fake broker: the scenario exercises the
real server process, and every broker-behavior claim above is scoped to the
version reported under **Running**.

## Base-absence observation at a994bf6

Reachability is `new surface`: the intended external boundary — the public
`Admin.Client.accountInfo`/`accountLimits` operations and any `$JS.API.INFO`
account-statistics/limits model — is absent at
`a994bf607f413b84295f4d4e04d20b6bf668d420`. The observation was made on an
isolated archive of that revision
(`git archive
a994bf607f413b84295f4d4e04d20b6bf668d420 | tar -x -C <fresh temp dir outside
the repository>`, archive exit 0), with no cut staged and no pre-fix driver
run.

- **Absence evidence.**
  - `Nats/JetStream/Api/Account.lean` does not exist at the base:
    `test ! -e Nats/JetStream/Api/Account.lean` exits 0 and prints nothing.
  - Whole-tree search on the base archive exits 1 with no output:
    `rg -n '\baccountInfo\b|\baccountLimits\b|\bAccountLimits\b|\bAccountInfo\b|\$JS\.API\.INFO|Api\.Account' Nats NatsTest examples packages`.
  - File-scoped search over the two administration files exits 1 with no
    output:
    `rg -n '\baccountInfo\b|\baccountLimits\b|\bAccountLimits\b|\bAccountInfo\b|\$JS\.API\.INFO|Api\.Account' Nats/JetStream/Api.lean Nats/JetStream/Admin/Client.lean`.
  - `Nats/JetStream/Api.lean` at base imports only `Nats.JetStream.Api.Error`,
    `Nats.JetStream.Api.Stream`, `Nats.JetStream.Api.Consumer` and
    `Nats.JetStream.Api.Direct` (lines 13–16; no `Api.Account`).
    `Nats/JetStream/Admin/Client.lean` at base imports only `Lean.Data.Json`,
    `Nats.Request`, `Nats.JetStream.Api.Stream` and
    `Nats.JetStream.Api.Consumer` (lines 28–31), with no account leaf. The
    closed eleven-operation administration set at base (`createStream` :174
    through `consumerNames` :482) has no account operation.
  - A driver referencing `Admin.Client.accountInfo`/`accountLimits` does not
    compile at the base; that compile failure is not a valid assertion red and
    is not recorded as one. No red run exists and none is manufactured.
- **Equivalent-exposure check under another name.** No account-info or
  account-limits model exists at base under any other name.
  `Nats.JetStream.Api.Stream` models `$JS.API.STREAM.INFO.{stream}`
  (stream-level info), not the account-wide `$JS.API.INFO`; `Nats.Info` parses
  the protocol server `INFO` frame, not JetStream account statistics;
  `Kv`/`Object` bucket and object info/status models address bucket streams,
  not account stats or the `limits` object; no module sends `$JS.API.INFO` or
  defines `AccountLimits`/`AccountInfo`. The account boundary is genuinely
  absent, with no partial equivalent exposure to record.
- **Detector-validity control (same detectors, separate role).** On the same
  base tree:
  - `rg -n '^def (createStream|infoStream|updateStream|deleteStream|deleteConsumer)'
    Nats/JetStream/Admin/Client.lean` exits 0 with matches at lines 174
    (`createStream`), 190 (`infoStream`), 214 (`updateStream`), 232
    (`deleteStream`) and 384 (`deleteConsumer`). The detector finds existing
    administration operations when they are present.
  - `rg -n '\$JS\.API\.STREAM\.INFO|StreamSubject\.info\?'
    Nats/JetStream/Api/Stream.lean Nats/JetStream/Admin/Client.lean` exits 0
    with matches at `Nats/JetStream/Api/Stream.lean` lines 77, 204 and 216
    (the stream-info subject documentation, request subject and
    `StreamSubject.info?` use). The detector finds an info exchange when one
    exists.
  - `rg -n '^structure (Create|Info|Delete|Update|List|Names)Request'
    Nats/JetStream/Api/Stream.lean` exits 0 with matches at lines 145
    (`CreateRequest`), 178 (`UpdateRequest`), 203 (`InfoRequest`), 244
    (`ListRequest`), 271 (`NamesRequest`) and 297 (`DeleteRequest`). The
    detector finds existing `Api.Stream` request builders when present.
  - These affirmative controls run on the same `rg` detectors over the same
    base tree and are distinct from the absence result and the
    equivalent-exposure check.
- **Consequence.** No pre-fix assertion red exists and no reconstructed cut or
  watchdog is staged; reachability is established by the absence observation
  above.

## Running

From the repository root, which builds the example, starts the isolated broker
with the temporary account-limits configuration and runs the driver with that
broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD11

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the eight configured account limits,
the nonzero usage, the absent domain and the API snapshot — are scoped to that
observed version. A passing invocation prints one `PASS` line and exits `0`.
A failed relation prints `FAIL` with the expected and observed values and exits
`1`.
