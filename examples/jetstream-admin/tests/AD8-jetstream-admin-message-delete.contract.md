# AD8: Delete a stored message and surface the typed missing-sequence error

### AD8 — delete a stored message and surface the typed missing-sequence error

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations `getMessage` and `deleteMessage`
  (with `createStream` and `infoStream` for the fixture) and the example
  transport bridge's acknowledged publish
  (`TransportBridge.JetStream.publishWithAck`) through the AD8 scenario driver
  `examples/jetstream-admin/JetStreamAdminAD8Contract.lean`.
- **Boundary:** the public administration client operation
  `Nats.JetStream.Admin.Client.deleteMessage`
  (`Nats/JetStream/Admin/Client.lean`) and its single bounded `Host` exchange,
  with the public `Nats.JetStream.Api.Msg` request/response model
  (`Nats/JetStream/Api/Msg.lean`); the loopback JetStream broker's
  `$JS.API.STREAM.MSG.DELETE.AD8_STREAM` exchange, reached through the example's
  LeanIn host (`JetStreamAdmin.withClient` / `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`). `Admin.Client.getMessage`
  observes the deleted sequence before and after the delete, and
  `Admin.Client.infoStream` observes the stream's stored message count. No
  fake broker, no external system, no model/clock/network outside the isolated
  loopback broker started by `examples/jetstream-admin/scripts/test.sh`.
- **Given:** a fresh loopback broker; the stream `AD8_STREAM` over
  `subjects: ["ad8.>"]`, decoded through the public
  `StreamConfig.ofJsonString?` and created through `Admin.Client.createStream`;
  two stored messages on `ad8.orders.created` published through
  `TransportBridge.JetStream.publishWithAck` — payload `first` with message id
  `ad8-1` at stored sequence `firstSeq`, then payload `second` with message id
  `ad8-2` at stored sequence `secondSeq`, both bound from the stream
  acknowledgements with `firstSeq < secondSeq`. The pre-delete control
  `Admin.Client.getMessage` on `secondSeq` returns `.ok` with `subject` equal
  to `ad8.orders.created`, `seq` equal to `UInt64.ofNat secondSeq` and `data`
  equal to the exact bytes `second` (fixture existence control).
- **When:** one live invocation deletes `secondSeq` through
  `Admin.Client.deleteMessage` with the default `noErase := false` (the
  server's erase path), reads that sequence again through
  `Admin.Client.getMessage`, repeats `Admin.Client.deleteMessage` on the same
  sequence, reads the remaining first message through `Admin.Client.getMessage`,
  and inspects the stream through `Admin.Client.infoStream`.
- **Then:** the first delete is `.ok response` with `response.success == true`.
  After it, `Admin.Client.getMessage` on `secondSeq` is `.error (.apiError
  err)` with `err.code == 404`, `err.err_code == some 10037` and
  `err.description == some "no message found"`; the repeated delete is
  `.error (.apiError err2)` with `err2.code == 400`,
  `err2.err_code == some 10043` and `err2.description == some "sequence
  <secondSeq> not found"` bound to the actual sequence decimal; the remaining
  first message is still readable with `subject` equal to
  `ad8.orders.created`, `seq` equal to `UInt64.ofNat firstSeq` and `data`
  equal to the exact bytes `first` (same-run remaining-message control); and
  `infoStream` reports `state.messages == 1` (the broker state observer; a
  discrepancy is a setup/observation failure, not silently ignored). The
  pre-delete read success and the post-delete controls occur in the same run. A
  malformed reply, transport failure, non-answer, or any other API error than
  the stated pair is a setup failure rather than a claim of the stated outcome.
  The driver compares parsed typed constructors and their fields; a failed
  relation prints one `FAIL` line with expected and observed values and exits
  1; a passing run prints one `PASS` line and exits 0.

**Why:** This covers the public administration message-delete operation end to
end: one bounded host exchange on `$JS.API.STREAM.MSG.DELETE.<stream>` carrying
`seq` on the default erase path, the broker's positive deletion response, the
typed `404/10037` missing-message outcome when the deleted sequence is read
back, the typed `400/10043` repeated-delete refusal naming the sequence, and
the remaining message plus stored count observed in the same run.

## Fixture

`JetStreamAdminAD8Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It creates `AD8_STREAM` through the public
`Admin.Client.createStream` from a config decoded through
`StreamConfig.ofJsonString?`, and stores the two messages through
`TransportBridge.JetStream.publishWithAck`; the stored sequences `firstSeq` and
`secondSeq` are the sequences the stream's acknowledgements report. The driver
requires `firstSeq < secondSeq`, reads `secondSeq` through `getMessage` as the
fixture existence control, deletes `secondSeq` through `deleteMessage` with the
default `noErase := false`, reads `secondSeq` again and requires the broker's
404/10037 description `no message found`, repeats `deleteMessage` on
`secondSeq` and requires the broker's 400/10043 description `sequence
<secondSeq> not found` with the actual decimal sequence, reads `firstSeq` and
requires its subject, sequence and exact payload bytes `first`, and finally
inspects the stream through `infoStream` requiring one stored message. On the
file-store stream the broker starts with (`nats-server -js -sd <temporary
store>`), deleting the second of two stored messages records that sequence as
deleted, so the repeated delete takes the server's missing-sequence branch and
yields `400/10043` with the sequence in the description.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_ADMIN_PORT`.
The store directory and the broker are removed by the script's exit trap.
There is no fake broker: the scenario exercises the real server process, and
every broker-behavior claim above is scoped to the version reported under
**Running**.

## Base-absence observation at a994bf6

Reachability is `new surface`: the intended external boundary — the public
`Admin.Client.deleteMessage` operation and any `$JS.API.STREAM.MSG.DELETE` /
`Api.Msg` model — is absent at
`a994bf607f413b84295f4d4e04d20b6bf668d420`. The observation was made on an
isolated archive of that revision (`git archive
a994bf607f413b84295f4d4e04d20b6bf668d420 | tar -x -C <fresh temp dir
outside the repository>`), with no cut staged and no pre-fix driver run.

- **Absence evidence.**
  - File-level: `Nats/JetStream/Api/Msg.lean` does not exist at the base
    (`test ! -e Nats/JetStream/Api/Msg.lean` exits 0). `Nats/JetStream/Api.lean`
    imports only `Nats.JetStream.Api.Error`, `Nats.JetStream.Api.Stream`,
    `Nats.JetStream.Api.Consumer` and `Nats.JetStream.Api.Direct` (lines
    13–16; no `Api.Msg`). `Nats/JetStream/Admin/Client.lean` imports only
    `Lean.Data.Json`, `Nats.Request`, `Nats.JetStream.Api.Stream` and
    `Nats.JetStream.Api.Consumer` (lines 28–31; no `Api.Msg`).
  - Message-delete search over the base tree, exit 1 with no output:
    `rg -n 'STREAM\.MSG\.DELETE|MsgDelete|deleteMessage|no_erase|Api\.Msg'
    Nats NatsTest examples packages`.
  - Whole-tree message-access search on the base tree: `rg -n
    'getMessage|deleteMessage' Nats NatsTest examples packages` exits 0 with
    two incidental matches, both inside the local identifier
    `c3TargetMessageId` (the substring `getMessage` spans `Tar` + `getMessage`
    + `Id` in `TargetMessageId`), not an operation, call, request or type:
    `packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean:1097`
    and `:1138`. The word-boundary search `rg -n
    '\bgetMessage\b|\bdeleteMessage\b' Nats NatsTest examples packages` exits 1
    with no output. No message-access operation of either kind exists at the
    base.
  - A driver that references `Admin.Client.deleteMessage` does not compile at
    the base; that compile failure is not a valid assertion red and is not
    recorded as one. No red run exists and none is manufactured.
- **Equivalent-exposure check under another name.** There is no equivalent
  delete exposure at the base. `Nats.JetStream.Get` (`Nats/JetStream/Get.lean`)
  models only `$JS.API.STREAM.MSG.GET` (`GetSubject.get?` at `:57`,
  `GetRequest` at `:108`, `GetResponse` at `:350`), not `STREAM.MSG.DELETE`.
  `Nats/JetStream/Kv/Client.lean` and `Nats/JetStream/Object/Client.lean` use
  `STREAM.MSG.GET`, `STREAM.UPDATE`, `STREAM.DELETE`, `STREAM.PURGE` and
  `CONSUMER.*`, but have no message-delete request or response model;
  `Api.Stream.DeleteRequest` is `$JS.API.STREAM.DELETE` (stream deletion), not
  `STREAM.MSG.DELETE`. No module under any name builds the message-delete
  subject, the `seq`/`no_erase` body or the `success` response decoder. The
  delete boundary is genuinely absent; the existing Get leaf is the nearest
  message-access exposure and is checked here as not equivalent for delete.
- **Detector-validity control (same detector, separate role).** On the same
  base tree:
  - `rg -n '\$JS\.API\.STREAM\.MSG\.GET|GetRequest|GetResponse|StoredMessage'
    Nats/JetStream/Get.lean` exits 0 with matches at lines 2, 52, 59, 88, 108,
    109, 115, 119, 130, 144, 300, 313, 321, 336, 339, 341, 350, 352, 363, 396,
    411, 418, 422 and 425, including the `$JS.API.STREAM.MSG.GET.{stream}`
    subject builder at `:59` and the `StoredMessage`/`GetResponse` declarations
    at `:300` and `:350`. The detector finds a present message-access exchange
    model when one exists.
  - `rg -n '^def
    (createStream|infoStream|updateStream|deleteStream|deleteConsumer)'
    Nats/JetStream/Admin/Client.lean` exits 0 with matches at lines 174, 190,
    214, 232 and 384 (base anchors). The detector finds existing administration
    operations when they are present.
- **Consequence.** No pre-fix assertion red exists and no reconstructed cut or
  watchdog is staged; reachability is established by the absence observation
  above.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD8

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the repeated-delete `400/10043` branch on
the file-store stream — are scoped to that observed version. A passing
invocation prints one `PASS` line and exits `0`. A first failed relation prints
`FAIL` with the expected and observed values and exits `1`.
