# AD19: Multi-chunk stream snapshot/restore round-trip through the snapshot and recovery clients over the LeanIn bridge

### AD19 — stream snapshot and restore round-trip with headers, stored times and sequence state

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `infoStream`,
  `getMessage`), the public `Nats.JetStream.Snapshot.Client` operations
  (`snapshotStream`, `restoreStream`), and the example bridge's header publish
  (`TransportBridge.Client.publish`) through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD19Contract.lean`, reached through
  `JetStreamAdmin.withClient`, `JetStreamAdmin.client` and
  `JetStreamAdmin.snapshotHost`/`snapshotClient` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`.
- **Boundary:** the loopback JetStream broker's
  `$JS.API.STREAM.SNAPSHOT.<stream>` and `$JS.API.STREAM.RESTORE.<stream>`
  routes, the server-streamed snapshot chunk and acknowledgement protocol on
  the caller's delivery subject, and the administration routes
  `$JS.API.STREAM.CREATE.<stream>`, `$JS.API.STREAM.INFO.<stream>` and
  `$JS.API.STREAM.MSG.GET.<stream>`. The snapshot client's received chunk bytes
  are observed through the public `Nats.JetStream.Snapshot.Host` seam wrapped
  around `JetStreamAdmin.snapshotHost` and handed unchanged as the
  `RestoreOptions.chunks` source to `restoreStream`. No mock broker, no
  external network, no fixed clock, and no cluster/meta plane.
- **Given:** an isolated default `nats-server -js` broker (store directory
  under the run's temporary directory, kernel-chosen loopback port); the
  file-storage stream `AD19_SOURCE` over `subjects: ["ad19.>"]` created through
  `Admin.Client.createStream`; eight fixture messages published with headers
  through `TransportBridge.Client.publish` on `ad19.msg.<i>` (i = 0..7), each
  payload `ad19-payload-<i>:` followed by 768 deterministic pseudo-random
  bytes (so the server's s2-compressed snapshot archive spans multiple 1024-byte
  chunks) and carrying the headers `Nats-Msg-Id: ad19-msg-<i>` and
  `X-AD19-Fixture: value-<i>`;
  snapshot options `deliver_subject: "ad19.snapshot.deliver"`,
  `chunk_size: 1024`, `window_size: 1024` and `jsck: true`; and a restore
  configuration taken from the snapshot's reported config with its name
  replaced by `AD19_RESTORED`.
- **When:** one live invocation creates `AD19_SOURCE`, publishes the eight
  header-bearing fixture messages and flushes the connection, polls
  `Admin.Client.infoStream` to the eight-message count, reads the source stream
  info and all eight stored messages by sequence, snapshots `AD19_SOURCE`
  through `Snapshot.Client.snapshotStream` while recording the data chunk
  payloads through the public host wrapper, deletes `AD19_SOURCE` through
  `Admin.Client.deleteStream` so the renamed restore configuration can reuse
  its subjects, restores the recorded chunks and the snapshot's reported state
  into `AD19_RESTORED` through `Snapshot.Client.restoreStream` with the
  renamed config, and then reads the restored stream info and all eight
  restored stored messages by sequence through
  `Admin.Client.infoStream`/`getMessage`.
- **Then:** the snapshot completion's `config` equals the source stream's
  info config (ignoring the server's per-request internal `metadata` entries)
  and its `state` equals the source stream's info state
  (`messages`, `bytes`, `first_seq`, `last_seq`, `first_ts`, `last_ts`); the
  collected chunk count equals `completion.chunks` and is at least 2, the
  collected chunks' summed payload sizes equal `completion.bytes`, and
  `completion.bytes` is at least the summed fixture payload bytes (the
  snapshot archive is the server's s2-compressed custom archive with magic
  `NATSARC1` — `archive.MagicBytes` with `archive.NewWriter` over
  `s2.NewWriter` in nats-server `server/stream_backup.go` — and not a tar
  stream, so its byte count is not the stream's stored byte count). The restore
  completion's `response.config.name` is `AD19_RESTORED`, its
  `response.config` equals the renamed source config ignoring the server's
  per-request internal `metadata` entries (the driver's `checkConfigMatches`,
  as used for the snapshot and restored-info configs), and its
  `chunks`/`bytes` equal the snapshotted chunk count and summed byte size. The
  restored stream's `infoStream` reports the same `messages`, `bytes`,
  `first_seq`, `last_seq`,
  `first_ts` and `last_ts` as the source stream's state, and its config with
  the name mapped back to `AD19_SOURCE` equals the source config (both compared
  ignoring the server's per-request internal `metadata` entries). For every
  fixture sequence 1..8, the source stored message carries the fixture
  subject, sequence and payload bytes, a nonempty server-side store time, and
  stored header bytes that parse to the fixture `Nats-Msg-Id` and
  `X-AD19-Fixture` fields; the restored stored message equals the captured
  source stored message in subject, sequence, payload bytes, stored header
  bytes and server-side store time. A malformed reply, transport failure, non-answer or
  wrong-typed error is a setup failure or failed relation, not a claim of the
  stated outcome. A failed relation prints one `FAIL` line with expected and
  observed values and exits 1; a passing run prints one `PASS` line and exits
  0.

**Why:** Stream snapshot and restore use a chunked protocol whose chunk
boundaries must be transparent: a multi-chunk snapshot of a file-storage
stream carrying message headers, subjects, payloads, store times and sequence
state must restore into a fresh stream with the identical stored records, and
both the administration client and the snapshot client must operate unchanged
over the example LeanIn transport bridge's request, publish, subscribe and
bounded-receive seam.

## Reachability

`new surface` at base `22a05f5806bf3ba3f7e2c510ac15f74929932829`.

## Base observation at 22a05f5

At `22a05f5806bf3ba3f7e2c510ac15f74929932829` the snapshot/restore route and
this scenario's driver are absent under any name:

- Absence evidence: `Nats/JetStream/Snapshot.lean`,
  `examples/jetstream-admin/JetStreamAdminAD19Contract.lean` and
  `examples/jetstream-admin/tests/AD19-jetstream-admin-snapshot-restore-roundtrip.contract.md`
  do not exist (`git cat-file -e` fails for each), and
  `bash examples/jetstream-admin/scripts/test.sh AD19` exits `2` with
  `unknown scenario selector 'AD19': expected AD1, AD2, AD3, AD4, AD5, AD6,
  AD7, AD8, AD9, AD10, AD11, AD12, AD13, AD14, AD15, AD16, AD17 or AD18`
  (the refusal lists AD1–AD18).
  The base `Nats/JetStream/Api/Stream.lean` and `Admin.Client` surfaces expose
  no snapshot or restore operation under any other name.
- Detector-validity control (separate role, same selector detector): on the
  same base script `git show 22a05f5:examples/jetstream-admin/scripts/test.sh`
  contains the `AD18)` selector arm, and
  `examples/jetstream-admin/JetStreamAdminAD18Contract.lean` exists at that
  revision, so the selector/driver detector finds an existing scenario on the
  same base.

No cut or reconstructed baseline is staged; the scenario is pinned and green on
the final bytes.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD19

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
protocol claims — including the multi-chunk delivery, the completion chunk and
byte counts, header survival and stored-time preservation — are scoped to that
observed version. A passing invocation prints one `PASS` line and exits `0`; a
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
