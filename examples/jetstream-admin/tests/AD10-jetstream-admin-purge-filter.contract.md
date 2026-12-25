# AD10: Purge a stream by subject filter and leave nonmatching messages

### AD10 — purge a stream by subject filter and leave nonmatching messages

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations `purgeStream` and `getMessage` (with
  `createStream` and `infoStream` for the fixture) and the example transport
  bridge's acknowledged publish (`TransportBridge.JetStream.publishWithAck`)
  through the AD10 scenario driver
  `examples/jetstream-admin/JetStreamAdminAD10Contract.lean`.
- **Boundary:** the public administration client operation
  `Nats.JetStream.Admin.Client.purgeStream`
  (`Nats/JetStream/Admin/Client.lean`) with its `filter` member, and its single
  bounded `Host` exchange over the public `Nats.JetStream.Api.Stream` purge
  request/response model (`Nats/JetStream/Api/Stream.lean`); the loopback
  JetStream broker's `$JS.API.STREAM.PURGE.AD10_STREAM` exchange with
  `{"filter":"ad10.orders.>"}`, reached through the example's LeanIn host
  (`JetStreamAdmin.withClient` / `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`).
  `Admin.Client.getMessage` on the acknowledged stored sequences and
  `Admin.Client.infoStream` on the same stream are the broker-state observers
  binding the purged count and the remaining nonmatching stored message. No
  fake broker, no external system, no model/clock/network outside the isolated
  loopback broker started by `examples/jetstream-admin/scripts/test.sh`.
- **Given:** a fresh loopback broker; the stream `AD10_STREAM` over
  `subjects: ["ad10.>"]`, decoded through the public
  `StreamConfig.ofJsonString?` and created through `Admin.Client.createStream`;
  four stored messages published through
  `TransportBridge.JetStream.publishWithAck`, each bound to its acknowledged
  stored sequence: two on `ad10.orders.created` (payloads `first` and `second`,
  message ids `ad10-1` and `ad10-2`), one on `ad10.orders.updated` (`other`, id
  `ad10-3`) and one on `ad10.other` (`keep`, id `ad10-4`). The filter
  `ad10.orders.>` matches `ad10.orders.created` and `ad10.orders.updated` and
  excludes `ad10.other`. A setup control through `Admin.Client.infoStream`
  requires `state.messages == 4`; a discrepancy is a setup failure, not an
  assertion.
- **When:** one live invocation calls `Admin.Client.purgeStream client
  "AD10_STREAM" (filter := some "ad10.orders.>")`, then reads
  `Admin.Client.infoStream` and `Admin.Client.getMessage` on the acknowledged
  stored sequences.
- **Then:** the purge is `.ok response` with `response.success == true` and
  `response.purged == 3` (the two `ad10.orders.created` messages and the
  `ad10.orders.updated` message, bound to the three acknowledged stored
  sequences under the filter); `infoStream` reports `state.messages == 1`;
  `getMessage` on the kept `ad10.other` sequence returns `.ok` with
  `subject == "ad10.other"`, `seq` equal to its acknowledged stored sequence
  and `data == "keep".toUTF8` (same-run remaining-message control);
  `getMessage` on each of the three purged sequences returns `.error
  (.apiError err)` with `err.code == 404`, `err.err_code == some 10037` and
  `err.description == some "no message found"`. A malformed reply, transport
  failure, non-answer or any other API error than the stated `404/10037` is a
  setup failure or failed relation, not a claim of the stated outcome. The
  driver compares parsed typed constructors and their fields; a failed
  relation prints one `FAIL` line with expected and observed values and exits
  1; a passing run prints one `PASS` line and exits 0.

**Why:** This covers the public stream-purge operation's subject-filter
behavior end to end: one bounded host exchange on
`$JS.API.STREAM.PURGE.<stream>` carrying a `filter`, the broker's removed
count bound to the acknowledged matching messages, the kept nonmatching
message still readable through the public get operation, and the purged
sequences observed as the broker's typed missing-message error in the same
run.

## Fixture

`JetStreamAdminAD10Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It creates `AD10_STREAM` through the public
`Admin.Client.createStream` from a config decoded through
`StreamConfig.ofJsonString?`, and stores the four messages through
`TransportBridge.JetStream.publishWithAck`; each matching and kept sequence is
the sequence the stream's acknowledgement reports. Before the purge the driver
inspects the stream through `Admin.Client.infoStream` and requires four stored
messages; a discrepancy is reported as a setup failure. It then calls
`Admin.Client.purgeStream` with `filter := some "ad10.orders.>"` and binds the
response's `success` and `purged` (three) to the three acknowledged matching
messages. After the purge it reads `infoStream` for the one remaining stored
message, reads the kept `ad10.other` sequence through `getMessage` requiring
`subject`, `seq` and exact payload bytes `keep`, and reads each of the three
matching sequences through `getMessage` requiring the broker's own
`404/10037` `no message found` typed API error.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_ADMIN_PORT`.
The store directory and the broker are removed by the script's exit trap.
There is no fake broker: the scenario exercises the real server process, and
every broker-behavior claim above is scoped to the version reported under
**Running**.

## Base-absence observation at a994bf6

Reachability is `new surface`: the intended external boundary — the public
`Admin.Client.purgeStream` operation with an arbitrary stream name and subject
`filter` (and `seq`/`keep`) and the generic `Api.Stream` purge request/response
model — is absent at `a994bf607f413b84295f4d4e04d20b6bf668d420`. The
observation was made on an isolated archive of that revision (`git archive
a994bf607f413b84295f4d4e04d20b6bf668d420 | tar -x -C <fresh temp dir outside
the repository>`, archive exit 0), with no cut staged and no pre-fix driver
run.

- **Absence evidence.**
  - Whole-tree search on the base archive exits 1 with no output:
    `rg -n '\bpurgeStream\b|\bStreamPurgeRequest\b|\bStreamPurgeResponse\b|\bStreamSubject\.purge\b|\bPurgeResult\b' Nats NatsTest examples packages`.
  - File-scoped search over the two administration files exits 1 with no
    output:
    `rg -n '\bpurgeStream\b|\bStreamSubject\.purge\b|\bStreamPurgeRequest\b|\bStreamPurgeResponse\b|\bPurgeResult\b' Nats/JetStream/Api/Stream.lean Nats/JetStream/Admin/Client.lean`.
    (Word boundaries keep the absence detector from matching the bucket-specific
    `BucketPurgeRequest`/`BucketPurgeResult` names, which are recorded under
    equivalent exposure and checked by the controls below.)
  - File-level: `Nats/JetStream/Api/Msg.lean` is absent at the base
    (`test -e Nats/JetStream/Api/Msg.lean` exits 1);
    `Nats/JetStream/Admin/Client.lean` imports only `Lean.Data.Json`,
    `Nats.Request`, `Nats.JetStream.Api.Stream` and
    `Nats.JetStream.Api.Consumer` (lines 28–31); `Nats/JetStream/Api.lean`
    imports only `Error`, `Stream`, `Consumer` and `Direct` (lines 13–16). No
    generic stream purge leaf or import exists.
  - The base `Nats/JetStream/Admin/Client.lean` declares the closed
    eleven-operation administration set at lines 174 (`createStream`), 190
    (`infoStream`), 214 (`updateStream`), 232 (`deleteStream`), 296
    (`listStreams`), 337 (`streamNames`), 350 (`createConsumer`), 366
    (`infoConsumer`), 384 (`deleteConsumer`), 441 (`listConsumers`) and 482
    (`consumerNames`), with no stream-purge operation and no `filter`-carrying
    purge operation under any name.
  - A driver that references `Admin.Client.purgeStream` does not compile at
    the base; that compile failure is not a valid assertion red and is not
    recorded as one. No red run exists and none is manufactured.
- **Equivalent-exposure check under another name.**
  - `Nats.JetStream.Kv.Purge` (`Nats/JetStream/Kv/Purge.lean:57` declares
    `BucketPurgeRequest`, `:92` declares `BucketPurgeResult`, requesting
    `$JS.API.STREAM.PURGE.KV_<bucket>` at `:58`/`:77` with a body carrying only
    the bucket's filter at `:81`) and `Kv.Client.purgeBucket`
    (`Nats/JetStream/Kv/Client.lean:1200`, sending the request at `:1206`)
    expose a *subject-filtered* purge only. It is fixed to the `KV_<bucket>`
    stream namespace and the bucket's own `$KV.<bucket>.>` filter, has no
    arbitrary stream name, no `seq`/`keep` and no `Admin.Client` operation,
    `Host` exchange or `Client.Error` surface.
  - `Nats.JetStream.Object.Client` (`Nats/JetStream/Object/Client.lean:274-278`
    builds `$JS.API.STREAM.PURGE.{stream}`, `:993-994` declares the private
    `PurgeOutcome`, `:1040` the private `decodePurge`, and `:1110` sends the
    exchange inside `delete`) has a private filtered purge for the object chunk
    subject only; it exposes no generic purge operation, no `seq`/`keep` and no
    `Admin.Client` boundary.
  - Thus the KV bucket and object routes are partial equivalent *exchanges*
    (the same server subject/response type, and for KV a filtered purge over a
    fixed stream namespace) but not the intended boundary — an arbitrary
    stream's subject-filtered purge with the removed count through the public
    `Admin.Client.purgeStream` operation. The generic filtered-purge boundary
    is genuinely absent at the base.
- **Detector-validity control (same detectors, separate role).** On the same
  base tree:
  - `rg -n '^def
    (createStream|infoStream|updateStream|deleteStream|deleteConsumer)'
    Nats/JetStream/Admin/Client.lean` exits 0 with matches at lines 174, 190,
    214, 232 and 384. The detector finds existing administration operations
    when they are present.
  - `rg -n 'STREAM\.PURGE|BucketPurgeRequest|BucketPurgeResult|purgeBucket'
    Nats/JetStream/Kv Nats/JetStream/Object` exits 0 with matches at
    `Nats/JetStream/Kv/Purge.lean` lines 2, 10, 23, 54, 57, 64, 71, 73, 77, 81,
    84, 92, 101, 122, 163, 166, `Nats/JetStream/Kv/Client.lean` lines 38, 1180,
    1200, 1202, 1206, 1212, and `Nats/JetStream/Object/Client.lean` lines 36,
    162, 274, 278, 993, 994, 1040, 1074, 1110, 1114. The detector finds
    existing purge code under other names when it is present, and makes the
    equivalent-exposure inventory reproducible.
  - `rg -n '^def (create|info|delete|update|list|names)\?|^structure
    (Create|Info|Delete|Update|List|Names)Request'
    Nats/JetStream/Api/Stream.lean` exits 0 with matches at lines 74, 78, 82,
    86, 92, 97, 145, 178, 203, 244, 271 and 297. The detector finds existing
    `Api.Stream` operation builders when they are present.
  - These affirmative controls run on the same `rg` detector over the same
    base tree and are distinct from the absence result and the
    equivalent-exposure analysis.
- **Consequence.** No pre-fix assertion red exists and no reconstructed cut or
  watchdog is staged; reachability is established by the absence observation
  above.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD10

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the filtered purge's removed count and the
kept nonmatching message — are scoped to that observed version. A passing
invocation prints one `PASS` line and exits `0`. A first failed relation prints
`FAIL` with the expected and observed values and exits `1`.
