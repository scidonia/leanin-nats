# AD9: Purge a stream by sequence and keep bounds, then full purge

### AD9 — purge a stream by sequence and keep bounds, then full purge

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations `purgeStream` and `getMessage` (with
  `createStream` and `infoStream` for the fixture) and the example transport
  bridge's acknowledged publish (`TransportBridge.JetStream.publishWithAck`)
  through the AD9 scenario driver
  `examples/jetstream-admin/JetStreamAdminAD9Contract.lean`.
- **Boundary:** the public administration client operation
  `Nats.JetStream.Admin.Client.purgeStream`
  (`Nats/JetStream/Admin/Client.lean`) and its single bounded `Host` exchange,
  with the public `Nats.JetStream.Api.Stream` purge request/response model
  (`Nats/JetStream/Api/Stream.lean`); the loopback JetStream broker's
  `$JS.API.STREAM.PURGE.AD9_STREAM` exchange, reached through the example's
  LeanIn host (`JetStreamAdmin.withClient` / `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`).
  `Admin.Client.getMessage` on the acknowledged stored sequences and
  `Admin.Client.infoStream` on the same stream are the broker-state observers
  binding the removed counts, the remaining stored messages and the
  no-side-effect client refusal. No fake broker, no external system, no
  model/clock/network outside the isolated loopback broker started by
  `examples/jetstream-admin/scripts/test.sh`.
- **Given:** a fresh loopback broker; the stream `AD9_STREAM` over
  `subjects: ["ad9.>"]`, decoded through the public
  `StreamConfig.ofJsonString?` and created through `Admin.Client.createStream`;
  five stored messages on `ad9.orders.created` published through
  `TransportBridge.JetStream.publishWithAck` in order — payloads `one`, `two`,
  `three`, `four`, `five` with message ids `ad9-1`..`ad9-5` — with each stored
  sequence bound from its acknowledgement `.acknowledged (.stored "AD9_STREAM"
  seq)` and required strictly increasing (`seq1 < seq2 < seq3 < seq4 < seq5`).
  A setup control through `Admin.Client.infoStream` requires
  `state.messages == 5`, `state.first_seq == seq1` and `state.last_seq == seq5`;
  a discrepancy is a setup failure, not an assertion.
- **When:** one live invocation performs, in order:
  1. `Admin.Client.purgeStream client "AD9_STREAM" (seq := some
     (UInt64.ofNat seq3))` — purge strictly below the third stored sequence;
  2. `Admin.Client.purgeStream client "AD9_STREAM" (keep := some 1)` — retain
     the newest matching message;
  3. `Admin.Client.purgeStream client "AD9_STREAM" (seq := some
     (UInt64.ofNat seq1)) (keep := some 1)` — the client's `seq`+`keep`
     refusal;
  4. `Admin.Client.purgeStream client "AD9_STREAM"` — no options (full purge);
  reading `Admin.Client.infoStream` and `Admin.Client.getMessage` on the bound
  stored sequences after each step.
- **Then:**
  - Step 1: `.ok response` with `response.success == true` and
    `response.purged == 2` (the two acknowledged stored messages below `seq3`);
    `infoStream` reports `state.messages == 3`; `getMessage` on `seq1` and
    `seq2` is `.error (.apiError err)` with `err.code == 404`,
    `err.err_code == some 10037` and `err.description == some "no message
    found"`; `getMessage` on `seq3`, `seq4` and `seq5` returns `.ok` with
    `subject == "ad9.orders.created"`, the bound sequence and exact payload
    bytes `three`, `four`, `five` respectively (remaining-message controls).
  - Step 2: `.ok response` with `success == true` and `purged == 2`;
    `infoStream` reports `state.messages == 1`; `getMessage` on `seq3` and
    `seq4` is `.error (.apiError 404/10037 "no message found")`; `getMessage`
    on `seq5` returns `.ok` with payload `five`.
  - Step 3: `.error (.invalidRequest _)` (refused before any exchange);
    `infoStream` still reports `state.messages == 1` and `getMessage` on `seq5`
    still returns `.ok` with payload `five` (no purge side effect from the
    refused request).
  - Step 4: `.ok response` with `success == true` and `purged == 1`;
    `infoStream` reports `state.messages == 0`; `getMessage` on `seq5` is
    `.error (.apiError 404/10037 "no message found")`.
  - Every count is bound to the acknowledged stored messages and the broker's
    state observer. A malformed reply, transport failure, non-answer or any
    other API error than the stated `404/10037` is a setup failure or failed
    relation, not a claim of the stated outcome. The driver compares parsed
    typed constructors and their fields; a failed relation prints one `FAIL`
    line with expected and observed values and exits 1; a passing run prints
    one `PASS` line and exits 0.

**Why:** This covers the public stream-purge operation end to end: one bounded
host exchange on `$JS.API.STREAM.PURGE.<stream>` carrying a `seq` bound, a
`keep` bound, a client-side `seq`+`keep` refusal with no side effect, and the
empty full purge, with the broker's removed message count bound to the
acknowledged stored messages and the remaining and purged state observed
through the public get and info operations in the same run.

## Fixture

`JetStreamAdminAD9Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It creates `AD9_STREAM` through the public
`Admin.Client.createStream` from a config decoded through
`StreamConfig.ofJsonString?`, and stores the five messages through
`TransportBridge.JetStream.publishWithAck`; the stored sequences `seq1`..`seq5`
are the sequences the stream's acknowledgements report, required strictly
increasing. Before any purge the driver inspects the stream through
`Admin.Client.infoStream` and requires five stored messages from `seq1`
through `seq5`; a discrepancy is reported as a setup failure. It then performs
the sequence-bounded purge (`seq := some (UInt64.ofNat seq3)`), the
keep-bounded purge (`keep := some 1`), the refused `seq`+`keep` request
(`seq := some (UInt64.ofNat seq1)`, `keep := some 1`) and the full purge with
no options. After each step it reads `infoStream` for the stored message count
and `getMessage` on the stored sequences: the kept sequences bind `subject`,
`seq` and exact payload bytes and the purged sequences bind the broker's own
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
`Admin.Client.purgeStream` operation with `seq`/`filter`/`keep` and the generic
`Api.Stream` purge request/response model — is absent at
`a994bf607f413b84295f4d4e04d20b6bf668d420`. The observation was made on an
isolated archive of that revision (`git archive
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
    (`consumerNames`), with no stream-purge operation; no `keep`/`seq` purge
    operation exists under any name.
  - A driver that references `Admin.Client.purgeStream` does not compile at
    the base; that compile failure is not a valid assertion red and is not
    recorded as one. No red run exists and none is manufactured.
- **Equivalent-exposure check under another name.**
  - `Nats.JetStream.Kv.Purge` (`Nats/JetStream/Kv/Purge.lean:57` declares
    `BucketPurgeRequest`, `:92` declares `BucketPurgeResult`, requesting
    `$JS.API.STREAM.PURGE.KV_<bucket>` at `:58`/`:77` with a body carrying only
    the bucket's filter at `:81`) and `Kv.Client.purgeBucket`
    (`Nats/JetStream/Kv/Client.lean:1200`, sending the request at `:1206`)
    expose a *bucket-namespaced* purge only. It is fixed to the `KV_<bucket>`
    stream namespace and the bucket's `$KV.<bucket>.>` filter, has no `seq` or
    `keep` bounds, no arbitrary stream name and no `Admin.Client` operation,
    `Host` exchange or `Client.Error` surface.
  - `Nats.JetStream.Object.Client` (`Nats/JetStream/Object/Client.lean:274-278`
    builds `$JS.API.STREAM.PURGE.{stream}`, `:993-994` declares the private
    `PurgeOutcome`, `:1040` the private `decodePurge`, and `:1110` sends the
    exchange inside `delete`) has a private filtered purge for the object chunk
    subject only; it exposes no generic purge operation, no `seq`/`keep` and no
    `Admin.Client` boundary.
  - Thus the KV bucket and object routes are partial equivalent *exchanges*
    (the same server subject and response type) but not the intended boundary
    — an arbitrary stream's `seq`/`keep`/`filter` purge with the removed count
    through the public `Admin.Client.purgeStream` operation. The generic purge
    boundary is genuinely absent at the base.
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

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD9

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the `seq` strict-below and `keep` newest-N
purge counts and the client `seq`+`keep` refusal — are scoped to that observed
version. A passing invocation prints one `PASS` line and exits `0`. A first
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
