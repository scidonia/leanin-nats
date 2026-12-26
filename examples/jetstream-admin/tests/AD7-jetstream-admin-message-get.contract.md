# AD7: Fetch a stored message by sequence with parsed headers

### AD7 — fetch a stored message by sequence with parsed headers

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operation `getMessage` (with `createStream` and
  `infoStream` for the fixture) and the example transport bridge's
  acknowledged publish (`TransportBridge.JetStream.publishWithAck`) through the
  AD7 scenario driver `examples/jetstream-admin/JetStreamAdminAD7Contract.lean`.
- **Boundary:** the public administration client operation
  `Nats.JetStream.Admin.Client.getMessage`
  (`Nats/JetStream/Admin/Client.lean`), its single bounded `Host` exchange,
  and the public `Nats.JetStream.Get` request/response model
  (`Nats/JetStream/Get.lean`); the loopback JetStream broker's
  `$JS.API.STREAM.MSG.GET.AD7_STREAM` exchange, reached through the example's
  LeanIn host (`JetStreamAdmin.withClient` / `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`). State observation is
  the broker's own get reply; `Admin.Client.infoStream` only confirms the
  fixture's stored count and last sequence and is never the message-get
  assertion. No fake broker, no external system, no model/clock/network outside
  the isolated loopback broker started by
  `examples/jetstream-admin/scripts/test.sh`.
- **Given:** a fresh loopback broker; the stream `AD7_STREAM` over
  `subjects: ["ad7.>"]`, decoded through the public
  `StreamConfig.ofJsonString?` and created through `Admin.Client.createStream`;
  two stored messages on `ad7.orders.created` published through
  `TransportBridge.JetStream.publishWithAck` — payload `first` with message id
  `ad7-1`, then payload `second` with message id `ad7-2`. The second stored
  sequence is bound from the stream acknowledgement
  `.acknowledged (.stored "AD7_STREAM" secondSeq)`. A setup control through
  `Admin.Client.infoStream` requires `state.messages == 2` and
  `state.last_seq == secondSeq`; a mismatch is a setup failure, not a scenario
  assertion.
- **When:** one live invocation calls `Admin.Client.getMessage` twice on
  `AD7_STREAM`: once with the stored second sequence
  `{ seq := some (UInt64.ofNat secondSeq) }`, and once with the never-stored
  sequence `{ seq := some (UInt64.ofNat (secondSeq + 1000)) }`.
- **Then:** the stored-sequence reply is `.ok stored` and binds `stored.subject`
  to `ad7.orders.created`, `stored.seq` to `UInt64.ofNat secondSeq`,
  `stored.data` to the exact bytes `second`, `stored.time` nonempty, and
  `stored.hdrs` to `some hdrs` whose
  `Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes hdrs)` is `.ok block` with
  `block.status == none` and a field whose key is byte-equal to `Nats-Msg-Id`
  under `Nats.Wire.viewEqString` and whose `Nats.Wire.viewText?` value is
  `some "ad7-2"` — the parsed header relation binds the field value to the
  published message id rather than searching printed text or checking token
  presence. The never-stored reply is `.error (.apiError err)` with
  `err.code == 404`, `err.err_code == some 10037` and
  `err.description == some "no message found"`, beside the same-run
  stored-message success control. A malformed reply, transport failure,
  non-answer, or any other API error on the success read is a setup failure,
  not an absence claim; only the broker's own 404/10037 proves the typed
  missing-message outcome. The driver compares parsed typed constructors and
  their fields; a failed relation prints one `FAIL` line with expected and
  observed values and exits 1; a passing run prints one `PASS` line and exits
  0.

**Why:** This covers the public administration message-get operation end to
end: one bounded host exchange on `$JS.API.STREAM.MSG.GET.<stream>` returning
the stored message with its raw header bytes and mapping the broker's own
`404/10037` missing-message reply to a typed API error, with the parsed
`Nats-Msg-Id` header value bound to the published message id and a same-run
success control beside the never-stored read.

## Fixture

`JetStreamAdminAD7Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It creates `AD7_STREAM` through the public
`Admin.Client.createStream` from a config decoded through
`StreamConfig.ofJsonString?`, and stores the two messages through
`TransportBridge.JetStream.publishWithAck`, which sends a `Nats-Msg-Id` header
carrying the message id. The stored sequence of the second message is the
sequence the stream's acknowledgement reports. Before any read the driver
inspects the stream through `Admin.Client.infoStream` and requires two stored
messages ending at the acknowledged sequence; a discrepancy is reported as a
setup failure. The driver performs one `Admin.Client.getMessage` on the stored
second sequence and one on a sequence that was never stored (the stored
sequence plus 1000). The stored read binds `StoredMessage`'s `subject`, `seq`,
`data` and `time` fields and parses `hdrs` through
`Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes hdrs)`, requiring a
statusless block carrying a `Nats-Msg-Id` field whose value text is `ad7-2`.
The never-stored read requires `.error (.apiError err)` with `404`, `10037`
and `no message found`.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` — and passes its kernel-selected
port to the driver as the first argument and in `NATS_JETSTREAM_ADMIN_PORT`.
The store directory and the broker are removed by the script's exit trap.
There is no fake broker: the scenario exercises the real server process, and
every broker-behavior claim above is scoped to the version reported under
**Running**.

## Base-absence observation at a994bf6

Reachability is `new surface`: the intended external boundary — the public
`Admin.Client.getMessage` operation, one bounded `Host` exchange returning
`Get.StoredMessage` or `Client.Error` — is absent at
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
    `Nats.JetStream.Api.Consumer` (lines 28–31; no `Api.Msg` or `Get`).
  - Operation-surface search on the base client file, exit 1 with no output:
    `rg -n
    'getMessage|deleteMessage|STREAM\.MSG\.GET|Nats\.JetStream\.Get|MSG\.DELETE'
    Nats/JetStream/Admin/Client.lean`.
  - Whole-tree search on the base tree: `rg -n
    'getMessage|deleteMessage' Nats NatsTest examples packages` exits 0 with
    two incidental matches, both inside the local identifier
    `c3TargetMessageId` (the substring `getMessage` spans `Tar` + `getMessage`
    + `Id` in `TargetMessageId`), not an operation, call, request or type:
    `packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean:1097`
    and `:1138`. The word-boundary search `rg -n
    '\bgetMessage\b|\bdeleteMessage\b' Nats NatsTest examples packages` exits 1
    with no output. No message-get operation exists under any name in the base
    tree.
  - The base `Nats/JetStream/Admin/Client.lean` declares the closed
    eleven-operation administration set at lines 174 (`createStream`), 190
    (`infoStream`), 214 (`updateStream`), 232 (`deleteStream`), 296
    (`listStreams`), 337 (`streamNames`), 350 (`createConsumer`), 366
    (`infoConsumer`), 384 (`deleteConsumer`), 441 (`listConsumers`) and 482
    (`consumerNames`), with no message-access operation.
  - A driver that references `Admin.Client.getMessage` does not compile at
    the base; that compile failure is not a valid assertion red and is not
    recorded as one. No red run exists and none is manufactured.
- **Equivalent-exposure check under another name.** `Nats.JetStream.Get`
  (`Nats/JetStream/Get.lean`) already models the same server exchange at the
  base: `GetSubject.get?` (`:57`, `$JS.API.STREAM.MSG.GET.%s`),
  `GetSelector` (`:73`) and `validate?` (`:91`), `GetRequest` (`:108`) with
  `make?` (`:119`) and `body?` (`:130`), `StoredMessage` (`:300`, keeping raw
  `hdrs : Option ByteArray` and decoding via `ofJson?` at `:321`), and
  `GetResponse` (`:350`: `.success`, `.noMessageFound`, `.streamNotFound`,
  `.badRequest`, `.apiError`; `ofJson?` at `:411`). The KV and object clients
  use it (`Nats/JetStream/Kv/Client.lean`, `Nats/JetStream/Object/Client.lean`).
  That leaf is an equivalent exchange exposure, but it is not the intended
  administration-client boundary: it is a pure request/response model with no
  `Admin.Client` operation, no `Host` exchange, and no `Client.Error` mapping;
  an `Admin.Client` caller has no message-get operation and the leaf returns
  `GetResponse` variants rather than `Client.Error.apiError`. AD7 therefore
  exercises the new `Admin.Client.getMessage` boundary and records the Get
  leaf candidly.
- **Detector-validity control (same detector, separate role).** On the same
  base tree:
  - `rg -n '^def
    (createStream|infoStream|updateStream|deleteStream|listStreams|streamNames|createConsumer|infoConsumer|deleteConsumer|listConsumers|consumerNames)'
    Nats/JetStream/Admin/Client.lean` exits 0 and names all eleven operations
    at the base anchors listed above (174, 190, 214, 232, 296, 337, 350, 366,
    384, 441, 482). The detector finds `def`-declared operations in that file
    and is not an inert search.
  - `rg -n '\$JS\.API\.STREAM\.MSG\.GET|GetRequest|GetResponse|StoredMessage'
    Nats/JetStream/Get.lean` exits 0 with matches at lines 2, 52, 59, 88, 108,
    109, 115, 119, 130, 144, 300, 313, 321, 336, 339, 341, 350, 352, 363, 396,
    411, 418, 422 and 425, including the `$JS.API.STREAM.MSG.GET.{stream}`
    subject builder at `:59` and the `StoredMessage`/`GetResponse` declarations
    at `:300` and `:350`. The detector finds a present message-access exchange
    model when one exists.
- **Consequence.** No pre-fix assertion red exists and no reconstructed cut or
  watchdog is staged; reachability is established by the absence observation
  above.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD7

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims are scoped to that observed version. A passing
invocation prints one `PASS` line and exits `0`. A first failed relation prints
`FAIL` with the expected and observed values and exits `1`.
