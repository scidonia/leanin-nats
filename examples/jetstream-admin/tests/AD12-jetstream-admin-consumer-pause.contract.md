# AD12: Pause and resume a consumer with structured consumer info

### AD12 — pause and resume a consumer with structured consumer info

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations `pauseConsumer`, `resumeConsumer`,
  `infoConsumer`, `createStream` and `createConsumer` (with
  `TransportBridge.JetStream.publishWithAck` for the fixture messages) through
  the AD12 scenario driver `examples/jetstream-admin/JetStreamAdminAD12Contract.lean`.
- **Boundary:** the public administration client operations
  `Nats.JetStream.Admin.Client.pauseConsumer`,
  `Nats.JetStream.Admin.Client.resumeConsumer` and
  `Nats.JetStream.Admin.Client.infoConsumer` (`Nats/JetStream/Admin/Client.lean`)
  and their single bounded `Host` exchanges over the public
  `Nats.JetStream.Api.Consumer` request/response model
  (`Nats/JetStream/Api/Consumer.lean`); the loopback JetStream broker's
  `$JS.API.CONSUMER.PAUSE.AD12_STREAM.AD12_CONSUMER` and
  `$JS.API.CONSUMER.INFO.AD12_STREAM.AD12_CONSUMER` exchanges, reached through
  the example's LeanIn host (`JetStreamAdmin.withClient` /
  `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`).
  `Admin.Client.infoConsumer` is the structured consumer-info view (existing
  fields plus `paused`/`pause_remaining`); `Admin.Client.infoStream` observes
  the stored message count, and `Admin.Client.createStream`,
  `Admin.Client.createConsumer` and `TransportBridge.JetStream.publishWithAck`
  are fixture setup only. No fake broker, no external system, no model/clock
  outside the isolated loopback broker started by
  `examples/jetstream-admin/scripts/test.sh`.
- **Given:** a fresh loopback broker started by
  `examples/jetstream-admin/scripts/test.sh AD12` with the default broker
  invocation `nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store"` (unchanged
  for AD12; the AD11-only configuration branch stays AD11-only). Fixture setup
  through the public client decodes the stream and consumer configs through the
  public JSON boundaries (`StreamConfig.ofJsonString?`,
  `ConsumerConfig.ofJsonString?`), creates stream `AD12_STREAM` over
  `subjects: ["ad12.>"]` through `Admin.Client.createStream`, and creates
  durable explicit-ack pull consumer `AD12_CONSUMER` on `AD12_STREAM` (config
  naming `AD12_CONSUMER` in both `name` and `durable_name`, `ack_policy:
  "explicit"`, `deliver_policy: "all"`, and no `deliver_subject`) through
  `Admin.Client.createConsumer`. Three stored messages on
  `ad12.orders.created` are published through
  `TransportBridge.JetStream.publishWithAck` with payloads `one`, `two` and
  `three` and message ids `ad12-1`, `ad12-2` and `ad12-3`; the stored
  sequences are bound from the acknowledgements, and a setup check through
  `Admin.Client.infoStream` requires `state.messages == 3`. Fixed timestamps:
  the pause request uses `"2099-01-01T00:00:00Z"`, and the resumed zero-time
  response is expected as `"0001-01-01T00:00:00Z"` (both fixed literals; the
  driver reads no wall clock).
- **When:** one live invocation performs, in order: a pre-pause `infoConsumer`
  control; `pauseConsumer client "AD12_STREAM" "AD12_CONSUMER"
  "2099-01-01T00:00:00Z"`; `infoConsumer` while paused; `resumeConsumer client
  "AD12_STREAM" "AD12_CONSUMER"`; `infoConsumer` after resume; and a typed
  error control `pauseConsumer client "AD12_STREAM" "AD12_MISSING"
  "2099-01-01T00:00:00Z"` on the same stream beside the same-run pause/resume
  success controls.
- **Then:** the pre-pause `infoConsumer` is `.ok info` binding the preserved
  structured fields and the pause fields to the fresh-consumer state:
  `num_pending == 3`, `num_ack_pending == 0`, `num_redelivered == 0`,
  `num_waiting == 0`, `delivered.consumer_seq == 0`, `delivered.stream_seq ==
  0`, `ack_floor.consumer_seq == 0`, `ack_floor.stream_seq == 0`, `paused ==
  false`, `pause_remaining == none` and a nonempty `ts`. The pause call
  returns `.ok response` with `paused == true`, `pause_until ==
  "2099-01-01T00:00:00Z"` (bound to the fixed timestamp the server stores and
  serializes) and `pause_remaining = some ns` with `ns > 0`. `infoConsumer`
  while paused returns `.ok info` with `paused == true`, `pause_remaining =
  some ns2` with `ns2 > 0` and `num_pending == 3` (the stored pending count is
  preserved while paused). The resume call returns `.ok response` with
  `paused == false`, `pause_until == "0001-01-01T00:00:00Z"` (the exact
  zero-time serialization the server returns) and `pause_remaining == none`.
  `infoConsumer` after resume returns `.ok info` with `paused == false`,
  `pause_remaining == none` and `num_pending == 3`; the `infoStream` message
  count stays 3. The missing-consumer pause call returns `.error (.apiError
  err)` with `err.code == 404`, `err.err_code == some 10014` and
  `err.description == some "consumer not found"`. A malformed reply, transport
  failure, non-answer, wrong-typed member or any other API error is a setup
  failure or failed relation, not a claim of the stated outcome. A failed
  relation prints one `FAIL` line with expected and observed values and exits
  1; a passing run prints one `PASS` line and exits 0.

**Why:** This covers the public consumer pause/resume operations and the
structured consumer-info view end to end: one bounded `CONSUMER.PAUSE`
exchange with a fixed far-future deadline pauses the durable pull consumer and
reports the stored timestamp and positive remaining time; `CONSUMER.INFO` while
paused reports `paused` and `pause_remaining` while preserving the pending
count; an empty-object resume exchange reports the server's zero-time
serialization and omitted remaining time; the info view returns to unpaused
with the pending count and stored message count unchanged; and pausing a
missing consumer returns the broker's typed 404/10014 error beside the
same-run success controls.

## Fixture

`JetStreamAdminAD12Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It decodes the stream and consumer fixtures
through the public JSON boundaries (`StreamConfig.ofJsonString?`,
`ConsumerConfig.ofJsonString?`), creates stream `AD12_STREAM` over `ad12.>` and
consumer `AD12_CONSUMER` (durable, explicit ack, delivery policy `all`, no
`deliver_subject`, so a pull consumer) through `Admin.Client.createStream` and
`Admin.Client.createConsumer`, and publishes three acknowledged messages on
`ad12.orders.created` through `TransportBridge.JetStream.publishWithAck`
(payloads `one`, `two`, `three`; message ids `ad12-1`..`ad12-3`). The stored
sequences are bound from the publish acknowledgements, and a setup check
through `Admin.Client.infoStream` requires `state.messages == 3`. It then
performs the pre-pause `infoConsumer` control, binding `num_pending == 3`,
`num_ack_pending == 0`, `num_redelivered == 0`, `num_waiting == 0`,
`delivered.consumer_seq == 0`, `delivered.stream_seq == 0`,
`ack_floor.consumer_seq == 0`, `ack_floor.stream_seq == 0`, `paused == false`,
`pause_remaining == none` and a nonempty `ts`. The pause request uses the fixed
literal `"2099-01-01T00:00:00Z"` and binds `paused == true`, `pause_until ==
"2099-01-01T00:00:00Z"` and `pause_remaining = some ns` with `ns > 0` (only
positivity is compared, never an exact nanosecond value). While paused,
`infoConsumer` binds `paused == true`, a positive `pause_remaining` and
`num_pending == 3`. The resume request uses the empty-object body and binds
`paused == false`, `pause_until == "0001-01-01T00:00:00Z"` and
`pause_remaining == none`; after resume, `infoConsumer` binds `paused ==
false`, `pause_remaining == none` and `num_pending == 3`, and `infoStream`
still reports 3 stored messages. Finally, `pauseConsumer` on the same stream
for the absent consumer `AD12_MISSING` binds `.error (.apiError err)` with
`code == 404`, `err_code == some 10014` and `description == some "consumer not
found"`.

**Structured-view scope:** the existing structured fields (`delivered`,
`ack_floor`, `num_ack_pending`, `num_redelivered`, `num_waiting`,
`num_pending`, `ts`) are preserved controls observed at the fresh
pull-consumer values above; nonzero ack-floor or redelivery counts are not
driven by this administration-client scenario. The behavior asserted here is
pause/resume and the `paused`/`pause_remaining` fields on `ConsumerInfo` and
the pause response.

`scripts/test.sh` starts the isolated default broker itself
(`nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store"`; the AD11-only temporary
account-limits configuration branch is not taken for AD12), passes the
kernel-selected port to the driver as the first argument and in
`NATS_JETSTREAM_ADMIN_PORT`, and removes the store directory and broker through
the exit trap. There is no fake broker: the scenario exercises the real server
process, and every broker-behavior claim above is scoped to the version
reported under **Running**.

## Base-absence observation at a994bf6

Reachability is `new surface`: the intended external boundary — the public
`Admin.Client.pauseConsumer`/`resumeConsumer` operations, the
`$JS.API.CONSUMER.PAUSE` request/response model and the
`ConsumerInfo.paused`/`pause_remaining` fields — is absent at
`a994bf607f413b84295f4d4e04d20b6bf668d420`. The observation was made on an
isolated archive of that revision (`git archive
a994bf607f413b84295f4d4e04d20b6bf668d420 | tar -x -C <fresh temp dir outside
the repository>`, archive exit 0),
with no cut staged and no pre-fix driver run.

- **Absence evidence.**
  - `Nats/JetStream/Api/Consumer.lean` has no `ConsumerSubject.pause?`,
    `PauseRequest`, `PauseResponse` or `PauseResult`, and `ConsumerInfo`
    (`:382`) has no `paused`/`pause_remaining` fields;
    `Nats/JetStream/Admin/Client.lean` has no `pauseConsumer`/`resumeConsumer`
    operation and its closed eleven-operation set (`createStream` `:174`
    through `consumerNames` `:482`) has no pause or resume.
  - Whole-tree pause-subject/API search on the base archive exits 1 with no
    output:
    `rg -n 'CONSUMER\.PAUSE|\bConsumerSubject\.pause\b|\bPauseRequest\b|\bPauseResponse\b|\bPauseResult\b|\bpauseConsumer\b|\bresumeConsumer\b|\bpause_until\b|\bpause_remaining\b' Nats NatsTest examples packages`.
  - File-scoped pause-field/operation search on the two model files exits 1
    with no output:
    `rg -n '\bpaused\b|pause_remaining|pause_until|\bpause\?' Nats/JetStream/Api/Consumer.lean Nats/JetStream/Admin/Client.lean`.
  - The bare word-boundary `paused` whole-tree search at base exits 0 with
    unrelated incidental matches; it is recorded for accuracy, not as an
    absence detector. The actual output of
    `rg -n '\bpaused\b' Nats NatsTest examples packages` (exit 0) is:

        NatsTest/JetStream/ConsumerApi.lean:281:and `paused` and `priority_groups` are members this layer does not model. -/
        NatsTest/JetStream/ConsumerApi.lean:292:  "\"paused\":false,\"priority_groups\":[]}"
        NatsTest/JetStream/ConsumerConfig.lean:159:    "{\"description\":\"ignored\",\"max_bytes\":1024,\"priority_groups\":[{\"group\":\"workers\"}],\"paused\":true}"
        examples/jetstream-echo/JetStreamEchoContract.lean:256:/-- Wait until the paused worker holds no pull request the broker could still
        examples/jetstream-echo/JetStreamEchoContract.lean:267:        s!"the paused worker still holds a pull request: num_waiting = {info.num_waiting}")
        examples/jetstream-echo/JetStreamEchoContract.lean:272:      throw (IO.userError s!"could not observe the paused worker's pull state: {message}")
        examples/jetstream-echo/JetStreamEchoContract.lean:277:worker paused, one control delivery is taken through the public fetch API and
        examples/jetstream-echo/JetStreamEchoContract.lean:480:One worker lifetime creates the durable consumer and is then paused for the
        examples/jetstream-echo/JetStreamEchoTermContract.lean:464:/-- Wait until the paused worker holds no pull request the broker could still
        examples/jetstream-echo/JetStreamEchoTermContract.lean:473:        s!"the paused worker still holds a pull request: num_waiting = {info.num_waiting}")
        examples/jetstream-echo/JetStreamEchoTermContract.lean:478:      throw (IO.userError s!"could not observe the paused worker's pull state: {message}")
        examples/jetstream-echo/tests/JE2-jetstream-echo-terminal-malformed-work.contract.md:48:worker paused it publishes one control delivery on `echo.control` (inside the
        packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean:2974:/-- Whether the driver has released a paused effect walk. -/
        packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean:2999:a transition can be paused after its first send and before its second. -/

    None of these is a consumer-info pause field or a pause operation: the
    `ConsumerApi.lean` lines and the `ConsumerConfig.lean` fixture concern an
    ignored unknown member of the consumer-configuration object, the echo
    contract prose describes pausing a worker by controlling its fetch loop,
    the JE2 document repeats that prose, and the `Dispatch.lean` matches are
    comments about a paused effect walk. The file-scoped search above and the
    pause-subject search are the absence detectors.
  - A driver that references `Admin.Client.pauseConsumer`/`resumeConsumer`
    does not compile at the base; that compile failure is not a valid
    assertion red and is not recorded as one. No red run exists and none is
    manufactured.
- **Equivalent-exposure check under another name.**
  - At base `Nats.JetStream.Api.Consumer.ConsumerInfo` (`:382`) already
    exposes the structured view fields (`stream_name`, `name`, `created`,
    `config`, `delivered`, `ack_floor`, `num_ack_pending`, `num_redelivered`,
    `num_waiting`, `num_pending`, `ts`), but has no `paused`/`pause_remaining`
    fields and no pause operation; those existing fields are preserved
    controls observed by AD12, not equivalent exposure for the new pause
    fields or pause/resume operations.
  - `ConsumerConfig` ignores unmodeled members
    (`Nats/JetStream/Config/Consumer.lean`) and the base
    `NatsTest/JetStream/ConsumerConfig.lean` fixture's `"paused":true` (and
    the `ConsumerApi.lean` config fixture's `"paused":false`) is only an
    ignored unknown config member, not a consumer-info pause field; the
    configuration's own `pause_until` is unmodeled at base and at this revision.
  - `examples/jetstream-echo` pauses a worker by controlling its fetch loop,
    not through `$JS.API.CONSUMER.PAUSE`; no module at base builds the pause
    subject, the `pause_until`/resume body, the pause response decoder or the
    info pause fields under any other name. The pause/resume boundary is
    genuinely absent, with no partial equivalent exposure.
- **Detector-validity control (same detectors, separate role).** On the same
  base tree:
  - The same `rg`-over-base-file detector finds existing consumer operations
    when present: `rg -n '^def (createConsumer|infoConsumer|deleteConsumer)'
    Nats/JetStream/Admin/Client.lean` exits 0 with matches at base lines 350
    (`createConsumer`), 366 (`infoConsumer`) and 384 (`deleteConsumer`).
  - The same `rg`-over-base-file detector finds the existing structured
    consumer-info fields when present: `rg -n '^structure
    ConsumerInfo|num_ack_pending|ack_floor|num_redelivered|num_pending'
    Nats/JetStream/Api/Consumer.lean` exits 0 with matches at lines 382
    (`structure ConsumerInfo`), 394 (`ack_floor`), 396 (`num_ack_pending`),
    398 (`num_redelivered`) and 402 (`num_pending`), plus the decoder and
    constructor lines 420–424 and 429–433.
  - The same whole-tree/file detector finds the existing consumer-info
    exchange when present: `rg -n 'CONSUMER\.INFO|ConsumerSubject\.info'
    Nats/JetStream/Api/Consumer.lean Nats/JetStream/Admin/Client.lean` exits 0
    with matches at `Nats/JetStream/Api/Consumer.lean` lines 19, 31, 76, 107,
    171, 173, 182, 380 and 581 (the `CONSUMER.INFO` documentation, subject
    builder, request type and the consumer description the response carries).
  - These affirmative controls run on the same `rg` detectors over the same
    base tree and are distinct from the absence result and the
    equivalent-exposure check. The detectors find present consumer
    operation/info code, so the empty pause results are evidence of absence
    rather than inert searches.
- **Consequence.** No pre-fix assertion red exists and no reconstructed cut or
  watchdog is staged; reachability is established by the absence observation
  above.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD12

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the pause and resume response
serializations, the structured consumer-info state and the missing-consumer
error — are scoped to that observed version. Against that broker the pause
response decodes with `paused == true`, `pause_until == "2099-01-01T00:00:00Z"`
and a present positive `pause_remaining` in nanoseconds; the paused info view
decodes with `paused == true`, a present positive `pause_remaining` and
`num_pending == 3`; the resume response decodes with `paused == false`,
`pause_until == "0001-01-01T00:00:00Z"` and an absent `pause_remaining`
(`none`); the resumed info view decodes with `paused == false`,
`pause_remaining == none` and `num_pending == 3` while the stream still holds
3 stored messages; and pausing `AD12_MISSING` returns the broker's `404` /
`10014` error with description `"consumer not found"`. A passing invocation
prints one `PASS` line and exits `0`. A failed relation prints `FAIL` with the
expected and observed values and exits `1`.
