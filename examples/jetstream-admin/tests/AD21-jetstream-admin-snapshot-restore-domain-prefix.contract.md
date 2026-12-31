# AD21: Domain-configured snapshot and restore API prefix, server-returned chunk subjects and default-prefix control over the LeanIn bridge

### AD21 — domain-configured snapshot and restore requests under `$JS.AD21DOM.API` with server mapping, verbatim server-returned acknowledgement and restore-deliver subjects, and a default-prefix control

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `infoStream`,
  `getMessage`, `deleteStream`), the public `Nats.JetStream.Snapshot.Client`
  operations (`snapshotStream`, `restoreStream`), and the example bridge's
  header publish (`TransportBridge.Client.publish`) through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD21Contract.lean`, reached through
  `JetStreamAdmin.client`, `JetStreamAdmin.snapshotClient` and a recording
  wrapper around `JetStreamAdmin.snapshotHost` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`.
- **Boundary:** the live broker's `-DV` protocol trace and the public
  administration and snapshot client outcomes. The configured connection opens
  its own LeanIn connection with `inboxId := "ad21domain"` and
  `apiPrefix := ApiPrefix.ofDomain? "AD21DOM"`; the same-run default-prefix
  control opens its own connection with `inboxId := "ad21default"` and the
  default `$JS.API` prefix. The trace records each connection's inbound
  `PUB`/`HPUB` frames, reply inboxes, declared sizes, header blocks and paired
  payload lines, the server's outbound `MSG`/`HMSG` delivery frames and the
  server's domain `MAPPING` lines. No mock broker, no external network, no
  fixed clock, and no cluster/meta plane.
- **Given:** an isolated `nats-server v2.15.3` configured with
  `jetstream { domain: AD21DOM }` and `-DV`, whose trace path the script passes
  in `NATS_JETSTREAM_ADMIN_BROKER_LOG`; the configured connection's file-storage
  stream `AD21DOM_SOURCE` over `subjects: ["ad21dom.>"]` and the control
  connection's file-storage stream `AD21CTRL_SOURCE` over
  `subjects: ["ad21ctrl.>"]`; four fixture messages per stream published on
  `<prefix>.msg.<i>` (i = 0..3), each payload `<prefix>-payload-<i>:` followed
  by 768 deterministic pseudo-random bytes and carrying the headers
  `Nats-Msg-Id: <prefix>-msg-<i>` and `X-AD21-Fixture: value-<i>`; snapshot
  options `deliver_subject: "ad21dom.snapshot.deliver"` (configured) and
  `"ad21ctrl.snapshot.deliver"` (control), `chunk_size: 1024`,
  `window_size: 1024` and `jsck: true`; and restore configurations renamed to
  `AD21DOM_RESTORED` and `AD21CTRL_RESTORED` with the source configurations.
- **When:** one live invocation runs each connection's round trip in turn:
  create its source stream, publish and flush the four header-bearing fixture
  messages, poll `infoStream` to the stored count, read the source info and
  stored messages, snapshot the source stream while the recording host captures
  the chunks, request subjects and payloads, acknowledgement publications and
  the server-returned restore delivery subject from the direct restore
  response, delete the source stream so the renamed restore configuration can
  reuse the source subjects, restore the captured chunks and snapshot state
  into the renamed stream, and read the restored stream info and stored
  messages; then the driver reads and parses the broker's `-DV` trace.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  AD21 property. Every live outcome is matched on parsed typed constructors and
  their structured fields, and every trace relation parses connection ids,
  inbound and outbound frames, subjects, reply subjects, declared sizes, header
  blocks and paired payload lines rather than searching free text.

  1. **Configured snapshot round-trip fidelity.** The configured connection's
     snapshot completion reports `config.name == "AD21DOM_SOURCE"`, its config
     equal to the source `infoStream` config (ignoring the server's per-request
     internal `metadata` entries), and its state equal on `messages`, `bytes`,
     `first_seq`, `last_seq`, `first_ts` and `last_ts`. Its collected chunk
     count equals `completion.chunks` and is at least 2 (observed on the pinned
     nats-server v2.15.3 run for this fixture: 4 chunks, three 1024-byte
     chunks and one 388-byte trailing partial chunk; an observation, not an
     asserted requirement); the collected chunks' summed payload sizes equal
     `completion.bytes` and are at least the summed fixture payload bytes. The
     restore response names `AD21DOM_RESTORED`, matches the renamed source
     config ignoring `metadata`, and acknowledges the same chunk and byte
     counts. The restored stream's `infoStream` state equals the source state,
     its config with the name mapped back to `AD21DOM_SOURCE` equals the source
     config ignoring `metadata`, and every restored stored message equals the
     captured source record in subject, sequence, payload bytes, exact stored
     header bytes and server-side store time; the source stored headers parse
     to the fixture `Nats-Msg-Id` and `X-AD21-Fixture` fields.

  2. **Configured live host frame.** The recording host subscribed on
     `ad21dom.snapshot.deliver`; recorded exactly the snapshot direct request on
     `$JS.AD21DOM.API.STREAM.SNAPSHOT.AD21DOM_SOURCE` with the checked
     snapshot-options body, the restore direct request on
     `$JS.AD21DOM.API.STREAM.RESTORE.AD21DOM_RESTORED` with the checked
     config/state body, one request per captured chunk on the exact
     server-returned restore delivery subject with the chunk bytes, and the
     empty terminator request on that same subject. Every acknowledgement
     publication had an empty payload on a subject under
     `$JS.SNAPSHOT.ACK.AD21DOM_SOURCE.` carrying no `$JS.AD21DOM` prefix, and
     the restore delivery subject under
     `$JS.SNAPSHOT.RESTORE.AD21DOM_RESTORED.` carried no domain prefix.

  3. **Configured connection trace relations.** The configured connection is
     identified by its snapshot request publication with a reply inbox under
     `INBOX.ad21domain.`; it is distinct from the control connection. Every
     `$JS.` publication on the configured connection lies under
     `$JS.AD21DOM.API.` or under the server-returned `$JS.SNAPSHOT.ACK.` /
     `$JS.SNAPSHOT.RESTORE.` subjects, and none lies under the default
     `$JS.API.` root. Every configured API publication has a server
     `<<- [MAPPING <subject> -> $JS.API.<suffix>]` line on the same connection,
     including the snapshot request (`$JS.AD21DOM.API.STREAM.SNAPSHOT.AD21DOM_SOURCE`
     mapped to `$JS.API.STREAM.SNAPSHOT.AD21DOM_SOURCE`) and the restore
     request (`$JS.AD21DOM.API.STREAM.RESTORE.AD21DOM_RESTORED` mapped to
     `$JS.API.STREAM.RESTORE.AD21DOM_RESTORED`). The traced snapshot direct
     request body equals the live recorded body; the direct restore response's
     decoded `deliver_subject` equals the live recorded restore delivery
     subject. On the snapshot delivery subject the trace shows the captured
     chunk payloads in order as `MSG` frames, the reply-less trailing partial
     chunk last, and the terminal `HMSG` carrying the empty 204 header block.

  4. **Configured acknowledgement and restore-delivery subject relations.**
     For every reply-bearing snapshot chunk delivery frame, the client's
     acknowledgement publication equals the server-attached reply subject
     exactly, in order: the trace inbound acknowledgement `PUB` subjects, the
     server-attached reply subjects on the delivery frames and the live
     recording host's publish subjects are the same sequence. The restore chunk
     and empty terminator publications equal the server-returned
     `deliver_subject` from the direct restore response exactly and verbatim,
     with each chunk's captured bytes and sizes and a reply inbox under
     `INBOX.ad21domain.` on every publication. Observed on nats-server
     v2.15.3: the snapshot chunk acknowledgement reply subjects are
     `$JS.SNAPSHOT.ACK.<stream>.<nuid>.<chunk-bytes>.<index>` (observed
     `$JS.SNAPSHOT.ACK.AD21DOM_SOURCE.<nuid>.1024.1`,
     `$JS.SNAPSHOT.ACK.AD21DOM_SOURCE.<nuid>.1024.2` and
     `$JS.SNAPSHOT.ACK.AD21DOM_SOURCE.<nuid>.1024.3` for the three 1024-byte
     chunks, with the reply-less 388-byte trailing chunk unacknowledged), and
     the restore delivery subject is
     `$JS.SNAPSHOT.RESTORE.<stream>.<nuid>` (observed
     `$JS.SNAPSHOT.RESTORE.AD21DOM_RESTORED.<nuid>`); neither carries the
     configured domain prefix `$JS.AD21DOM`. The driver asserts the observed
     exact subject equality and the recorded form rather than rebuilding
     either subject from the API prefix.

  5. **Default-prefix control round-trip and trace relations.** The control
     connection's snapshot and restore round trip reproduces the configured
     fidelity relations over `AD21CTRL_SOURCE` and `AD21CTRL_RESTORED` (state,
     metadata-normalised config, messages, exact stored headers and stored
     times), with the chunk-count and chunk-byte relations of item 1 (observed
     on the pinned nats-server v2.15.3 run for this fixture: four chunks,
     three 1024-byte chunks and one 388-byte trailing partial chunk; an
     observation, not an asserted requirement). Its connection id is distinct
     from the configured connection. Its snapshot and restore direct requests
     are on `$JS.API.STREAM.SNAPSHOT.AD21CTRL_SOURCE` and
     `$JS.API.STREAM.RESTORE.AD21CTRL_RESTORED` with no `$JS.AD21DOM` subject
     anywhere on the connection, and the control connection carries no server
     `MAPPING` line. Its acknowledgement and restore-delivery subjects satisfy
     the same exact-equality relations, observed as
     `$JS.SNAPSHOT.ACK.AD21CTRL_SOURCE.<nuid>.1024.<index>` (indexes 1..3) and
     `$JS.SNAPSHOT.RESTORE.AD21CTRL_RESTORED.<nuid>`.

  6. **Fixture data publications.** On both connections the four fixture
     messages are traced as `HPUB` frames on the unprefixed data subjects
     `ad21dom.msg.<i>` and `ad21ctrl.msg.<i>`, with no reply subject, parsed
     header blocks carrying the `Nats-Msg-Id` and
     `X-AD21-Fixture` fields, and payload bodies equal to the fixture payload
     bytes. A malformed reply, transport failure, non-answer or wrong-typed
     error is a setup failure or failed relation, not a claim of the stated
     outcome. A failed relation prints one `FAIL` line with expected and
     observed values and exits 1; a passing run prints one `PASS` line and
     exits 0.

**Why:** A domain-configured JetStream serves the API on `$JS.<domain>.API`
and maps it to `$JS.API`, while the server's snapshot acknowledgement and
restore delivery subjects are internal `$JS.SNAPSHOT.*` subjects that do not
match the domain mapping table. Asserting only that snapshot and restore
succeed would pass even if the configured API prefix were ignored or if the
client rebuilt server-returned subjects from the prefix. The contract binds
the configured snapshot/restore request subjects to the configured connection
and its server mapping lines, binds the client's acknowledgement and restore
chunk publications to the exact server-attached reply subjects and the
server-returned `deliver_subject` through both the live host seam and the
broker trace, records the observed non-domain-prefixed subject forms, and
compares them in the same run against a default-prefix control on a separate
connection whose requests stay on untouched `$JS.API`.

## Fixture

`JetStreamAdminAD21Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It starts two LeanIn bridge clients
against the same isolated domain-configured broker: the configured one uses
`ApiPrefix.ofDomain? "AD21DOM"` (`$JS.AD21DOM.API`) and inbox namespace
`ad21domain`, and the default-prefix control omits `apiPrefix` (so `$JS.API`)
with inbox namespace `ad21default`. The configured and control snapshot
clients each wrap `JetStreamAdmin.snapshotHost` with a recording host that
records every request subject and byte-exact payload, every acknowledgement
subject and payload size, the subscribed delivery subject, the captured data
chunks, and the server-returned `deliver_subject` decoded from the direct
restore response. Snapshot and restore request bodies are compared with the
strings derived from the public
`Api.Stream.SnapshotRequest.body`/`Api.Stream.RestoreRequest.body` builders
under the connection's prefix. Restored records are compared byte-for-byte and
by stored time with the captured source records; header blocks are parsed with
`Nats.Headers.parseHeaders`. No fake host or broker is used, and no sleep or
clock is an assertion input (the broker readiness loop is the script's setup
wait and the stored-message poll is bounded by a deadline and attempt count).

The trace is read from the broker's `-DV` log at
`NATS_JETSTREAM_ADMIN_BROKER_LOG`. Lines are parsed into a trace position,
connection id and protocol text; client tags are dropped; inbound
`PUB`/`HPUB` frames and outbound `MSG`/`HMSG` frames are parsed into typed
structures with their reply subjects, declared sizes and header sizes, and
each frame is paired with the following `MSG_PAYLOAD` line on the same
connection and direction (skipping server `MAPPING` lines), decoding the
Go-quoted trace payload bytes and checking them against the declared size.
Header blocks are parsed with `Nats.Headers.parseHeaders` for the terminal 204
message and the fixture `HPUB` messages. Observed in a nats-server v2.15.3 run:
the configured reference forms are
`$JS.SNAPSHOT.ACK.AD21DOM_SOURCE.<nuid>.1024.<index>` and
`$JS.SNAPSHOT.RESTORE.AD21DOM_RESTORED.<nuid>`, and the control forms are
`$JS.SNAPSHOT.ACK.AD21CTRL_SOURCE.<nuid>.1024.<index>` and
`$JS.SNAPSHOT.RESTORE.AD21CTRL_RESTORED.<nuid>`; none carries the `$JS.AD21DOM`
prefix. The driver asserts exact equality with the trace's server-attached
reply and response subjects rather than assuming that form.

`scripts/test.sh` starts the isolated broker itself for `AD21` with a temporary
`jetstream { domain: AD21DOM }` configuration, `-js -DV -sd <temporary store>`,
passes the kernel-selected port as the first argument and in
`NATS_JETSTREAM_ADMIN_PORT`, and passes the broker log path in
`NATS_JETSTREAM_ADMIN_BROKER_LOG`. The store directory, configuration and
broker are removed by the script's exit trap. The `AD21` selector is present in
the script's dispatch and the `jetstream-admin-ad21-contract` executable target
is present in `lakefile.toml`; AD13's domain branch and AD14's accounts branch
are unchanged.

## Reachability

`new surface` at base `22a05f5806bf3ba3f7e2c510ac15f74929932829`.

## Base observation at 22a05f5

At `22a05f5806bf3ba3f7e2c510ac15f74929932829` the snapshot/restore surface,
the domain-configured contract and this scenario's driver are absent under any
name:

- Absence evidence: `Nats/JetStream/Snapshot.lean`,
  `examples/jetstream-admin/JetStreamAdminAD21Contract.lean` and
  `examples/jetstream-admin/tests/AD21-jetstream-admin-snapshot-restore-domain-prefix.contract.md`
  do not exist (`git cat-file -e` fails for each), and
  `bash examples/jetstream-admin/scripts/test.sh AD21` exits `2` with
  `unknown scenario selector 'AD21': expected AD1, AD2, AD3, AD4, AD5, AD6,
  AD7, AD8, AD9, AD10, AD11, AD12, AD13, AD14, AD15, AD16, AD17 or AD18`.
  The base `Nats/JetStream/Api/Stream.lean` and `Admin.Client` surfaces expose
  no snapshot or restore operation under any other name.
- Detector-validity control (separate role, same selector/config/trace
  detector): on the same base script
  `git show 22a05f5:examples/jetstream-admin/scripts/test.sh` contains the
  `AD13)` selector arm with its `jetstream { domain: AD13DOM }` branch, and
  `examples/jetstream-admin/JetStreamAdminAD13Contract.lean` exists at that
  revision, so the domain-selector and `-DV` trace detector resolves an
  existing byte-pinned scenario on the same base; on the current tree the
  existing AD19 and AD20 selector arms and drivers are also present and green
  as same-detector controls.

No cut or reconstructed baseline is staged; the scenario is pinned and green on
the final bytes.

## Running

From the repository root, which builds the example, starts the isolated
domain-configured broker with tracing, and runs the driver with that broker's
port and trace path:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD21

The scenario's domain addressing, mapping, observed acknowledgement and
restore-delivery subject forms, and chunk-byte claims are scoped to
`nats-server v2.15.3` as provided by the flake's shell. A passing run prints
one `PASS` line and exits `0`. A first failed relation prints `FAIL` with the
expected and observed values and exits `1`.
