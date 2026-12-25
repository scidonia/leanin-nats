# AD6: Direct get reads stored messages by sequence and last subject from an allow_direct stream

- **Actor:** a Lean application using the public
  `Nats.JetStream.Api.Direct` exchange model (`DirectSubject.get?`,
  `DirectGetSelector`, `DirectGetRequest.make?`/`body?`,
  `DirectGetResponse.ofMessage?`/`DirectMessage.ofMessage?`) and the public
  `Nats.JetStream.Admin.Client` (`createStream` for the stream fixture)
  through the AD6 scenario driver.
- **Boundary:** the public direct-get leaf API
  (`Nats/JetStream/Api/Direct.lean`) — request subject, selector/body encoding
  and raw response message decoding with typed outcomes — and the public
  administration client `createStream`, with the example transport bridge
  (`TransportBridge.Client.request` for the `$JS.API.DIRECT.GET.<stream>`
  exchange; `TransportBridge.JetStream.publishWithAck` for acknowledged,
  stored-message setup) over the loopback JetStream broker started by
  `examples/jetstream-admin/scripts/test.sh`. No fake broker, no external
  system, no model/clock/network outside the loopback broker; fixture setup
  uses the public config JSON boundary (`StreamConfig.ofJsonString?`) and
  acknowledged publish acknowledgements so reads see stored messages.
- **Given:** a fresh broker; the stream `AD6_STREAM` over
  `subjects: ["ad6.>"]` with `allow_direct: true` created through
  `Admin.Client.createStream`; three stored messages published with
  acknowledged publishes (`TransportBridge.JetStream.publishWithAck`) — two on
  subject `ad6.orders.created` with payloads `first` and `second`, and one on
  `ad6.orders.updated` with payload `other` — so the driver knows the stored
  stream sequence of the later `ad6.orders.created` message and of the
  `ad6.orders.updated` message.
- **When:** one live invocation performs four direct-get requests on
  `$JS.API.DIRECT.GET.AD6_STREAM`: `{seq: <stored sequence of second>}`;
  `{last_by_subj: "ad6.orders.created"}`; `{last_by_subj:
  "ad6.orders.updated"}`; and a sequence that was never stored (the last
  stored sequence plus 1000). Each request is built through
  `DirectGetRequest.make?`/`body?`, sent through
  `TransportBridge.Client.request`, and its reply message decoded through
  `DirectGetResponse.ofMessage?`.
- **Then:** the by-sequence reply decodes as `.success`, binding `Nats-Stream`
  to `AD6_STREAM`, `Nats-Subject` to `ad6.orders.created`, `Nats-Sequence` to
  the stored sequence, a nonempty `Nats-Time-Stamp`, `data` to the exact bytes
  of `second`, and the response header block retained (no status line); the
  `last_by_subj` reply for `ad6.orders.created` decodes as `.success` with the
  same stream, subject, sequence and payload `second`; the `last_by_subj`
  reply for `ad6.orders.updated` decodes as `.success` with subject
  `ad6.orders.updated`, the stored sequence and payload `other`; the
  never-stored sequence decodes as `.noMessageFound` carrying the broker status
  `404` with exact description `Message Not Found`, beside the same-run
  by-sequence success control. A malformed reply, a transport failure, a
  non-answer, or a broker refusal on a success read is a setup failure, not a
  claim of absence; only the broker's own `404 Message Not Found` status
  proves `noMessageFound`. The driver compares parsed typed constructors and
  their fields; a failed relation prints one `FAIL` line with expected and
  observed values and exits 1.

**Why:** This covers the direct-get exchange added for #62 end to end: the
public request subject, selector/body encoding and raw response message
decoding through typed outcomes, and live reads of stored messages by sequence
and by last subject from an `allow_direct` stream on a real broker, with the
broker's own missing-message status beside a same-run success control.

## Fixture

`JetStreamAdminAD6Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It creates `AD6_STREAM` through the public
`Admin.Client.createStream` from a config decoded through
`StreamConfig.ofJsonString?`, and stores the three messages through
`TransportBridge.JetStream.publishWithAck`; the stored stream sequence of the
later `ad6.orders.created` message and of the `ad6.orders.updated` message is
the sequence the stream's acknowledgement reports. If the broker's stored
sequence assignment differs from the publish acknowledgement's reported
sequence (it should not), the driver uses the acknowledged sequence and
reports the discrepancy as a setup failure: it reads the stream state through
`Admin.Client.infoStream` and requires three stored messages ending at the
last acknowledged sequence before any read. The `publishWithAck` facade returns
the stream acknowledgement's sequence, so the stored sequence is known before
the read. Each direct-get request is built through
`DirectGetRequest.make?`/`body?` and its reply decoded through
`DirectGetResponse.ofMessage?`; the success reads bind `DirectMessage`'s
`stream`, `subject`, `seq`, `time`, `data` and retained `headers` to the
stored values, and the never-stored read binds `.noMessageFound`'s status code
and description bytes. No `no_wait` member is sent (2.15.3 has none); batch is
not driven live (its request shape and refusals are covered by
`NatsTest/JetStream/Direct.lean`).

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_ADMIN_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process, and every
broker-behavior claim above is scoped to the version reported under
**Running**.

## Base-absence observation at 73ea15e

Reachability is `new surface`: the intended external boundary — any public
direct-get exchange model, under any name — is absent at
`73ea15e3697da8c45eb2f5a394813a9d3be27731`. The observation was made on an
isolated archive of that revision (`git archive
73ea15e3697da8c45eb2f5a394813a9d3be27731 | tar -x -C <fresh temp dir>`), with
no cut staged and no pre-fix red run.

- **Absence evidence.**
  - File-level: `Nats/JetStream/Api/Direct.lean` does not exist at the base
    (`test ! -e Nats/JetStream/Api/Direct.lean` succeeds), and
    `Nats/JetStream/Api.lean` at the base imports only
    `Nats.JetStream.Api.Error`, `Nats.JetStream.Api.Stream` and
    `Nats.JetStream.Api.Consumer` (no Direct).
  - Symbol/subject search over the base tree: `rg -n
    'DIRECT\.GET|Api\.Direct|DirectGet|DirectSubject|DirectMessage|Nats-Stream|Nats-Time-Stamp'
    Nats NatsTest examples packages` exits 1 with no matches.  The broader
    pattern that also includes `Nats-Sequence` finds only one incidental
    header literal, `NatsTest/JetStream/Fetch.lean:242`, a delivery
    classification fixture for fetched messages rather than a direct-get
    decoder; no `$JS.API.DIRECT.GET` subject builder, direct-get request or
    response type, or decoder for the raw direct-get response headers
    (`Nats-Stream`, `Nats-Sequence`, `Nats-Time-Stamp`,
    `Nats-Num-Pending`, `Nats-Last-Sequence`) exists under any name.
    `NatsTest/JetStream.lean` at the base imports no direct-get check, and
    `NatsTest/JetStream/Umbrellas.lean` checks only
    `Nats.JetStream.StreamConfig`, `Nats.JetStream.Api.Consumer.CreateResult`
    and `Nats.JetStream.Fetch.FetchRequest`.
- **Equivalent-exposure check under another name.** The only message-get
  route at the base is `Nats.JetStream.Get` (`Nats/JetStream/Get.lean`),
  which models `$JS.API.STREAM.MSG.GET.<stream>` (`GetSubject.get?` at
  `Nats/JetStream/Get.lean:57`, subject built at `:59`), a JSON request/reply
  exchange with `GetResponse`/`StoredMessage`; the KV and object clients use
  the same `STREAM.MSG.GET` exchange (`Nats/JetStream/Kv/Client.lean`,
  `Nats/JetStream/Object/Client.lean`). It neither builds
  `$JS.API.DIRECT.GET` nor decodes the raw header-block response, and no other
  module does.
- **Detector-validity control (same detector the observation relied on).** On
  the same base tree the search pattern finds the existing request/reply
  message-get route when one exists:
  `rg -n '\$JS\.API\.STREAM\.MSG\.GET' Nats/JetStream/Get.lean` matches lines
  2, 52, 59 and 109 (line 59 is the
  `pure s!"$JS.API.STREAM.MSG.GET.{stream}"` builder), and
  `rg -n 'GetRequest|GetResponse' Nats/JetStream/Get.lean` matches the
  `GetRequest`/`GetResponse` declarations starting at lines 108 and onward
  (plus the `GetRequest.make?`/`body?` doc reference at line 88). The search
  therefore finds a present message-get route when one exists, so the empty
  result for direct get is evidence of absence rather than an inert detector.
- **Consequence.** No pre-fix assertion red exists and no reconstructed cut or
  watchdog is staged; the approved AD6 contract is pinned and run green on the
  final worktree bytes.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD6

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the direct-get claims are scoped to that observed server
version. A passing invocation prints one `PASS` line and exits `0`. A first
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
