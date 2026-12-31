# AD20: Snapshot and restore typed errors with complete controls and subscription release over the LeanIn bridge

### AD20 — snapshot and restore typed errors for unknown streams, existing streams and corrupt or truncated chunk sources with complete controls and released subscriptions

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `infoStream`,
  `getMessage`, `deleteStream`), the public `Nats.JetStream.Snapshot.Client`
  operations (`snapshotStream`, `restoreStream`), and the example bridge's
  publish (`TransportBridge.Client.publish`) through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD20Contract.lean`, reached through
  `JetStreamAdmin.withClient`, `JetStreamAdmin.client` and
  `JetStreamAdmin.snapshotClient` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`; the driver's fake-host
  controls exercise the public snapshot client over a local recording
  `Nats.JetStream.Snapshot.Host String`.
- **Boundary:** the loopback JetStream broker's
  `$JS.API.STREAM.SNAPSHOT.<stream>` and `$JS.API.STREAM.RESTORE.<stream>`
  routes, the server-streamed snapshot chunk and acknowledgement protocol on
  the caller's delivery subject, and the administration routes
  `$JS.API.STREAM.CREATE.<stream>`, `$JS.API.STREAM.INFO.<stream>`,
  `$JS.API.STREAM.MSG.GET.<stream>` and `$JS.API.STREAM.DELETE.<stream>`. The
  snapshot client's received chunk bytes are observed through the public
  `Nats.JetStream.Snapshot.Host` seam wrapped around
  `JetStreamAdmin.snapshotHost` and handed unchanged as the
  `RestoreOptions.chunks` source to `restoreStream`, while the same recording
  host logs every request, publish and subscription release. The fake-host
  controls reach only the local `Snapshot.Host` callback surface: no network,
  broker or clock. No mock broker, no external network, no fixed clock, and no
  cluster/meta plane.
- **Given:** an isolated default `nats-server -js` broker (store directory
  under the run's temporary directory, kernel-chosen loopback port); the
  file-storage streams `AD20_SOURCE` over `subjects: ["ad20.source.>"]` and
  `AD20_EXISTING` over `subjects: ["ad20.existing.>"]` created through
  `Admin.Client.createStream`; four fixture messages published on
  `ad20.source.msg.<i>` (i = 0..3), each payload `ad20-payload-<i>:` followed
  by 768 deterministic pseudo-random bytes (so the server's s2-compressed
  snapshot archive spans multiple 1024-byte chunks); one existing-stream
  message on `ad20.existing.msg.0` with payload `ad20-existing-message`;
  snapshot options `deliver_subject: "ad20.snapshot.reuse"`,
  `chunk_size: 1024`, `window_size: 1024` and `jsck: true`; restore
  configurations renamed from `AD20_SOURCE` to `AD20_CORRUPT`, `AD20_COMPLETE`
  and `AD20_TRUNCATED` with the source subjects; the literal non-archive chunk
  source `["not-a-snapshot-archive"]`; and a proper prefix of the captured
  snapshot chunks formed by dropping the last captured chunk.
- **When:** one live invocation creates `AD20_SOURCE` and `AD20_EXISTING`,
  publishes the fixture messages and polls `infoStream` to the stored counts,
  reads the existing stream's info and stored message, snapshots the unknown
  stream `AD20_UNKNOWN` into `ad20.snapshot.reuse`, snapshots `AD20_SOURCE`
  into the same delivery subject with the fixture options while capturing the
  chunks, attempts to restore the captured chunks into the existing stream
  `AD20_EXISTING`, re-reads the existing stream's info and stored message,
  deletes `AD20_SOURCE`, attempts a corrupt restore into `AD20_CORRUPT`,
  performs a complete restore of the captured chunks into `AD20_COMPLETE`,
  reads the restored stream and deletes it, attempts a truncated restore into
  `AD20_TRUNCATED`, and then restores the complete captured chunks into
  `AD20_TRUNCATED`; in the same process the driver runs its fake-host controls
  over scripted direct replies, chunk and terminal arrivals, and configured
  publish, subscribe and unsubscribe failures.
- **Then:** the unknown-stream snapshot returns `.error (.apiError error)` with
  the server's stream-not-found `code` 404, `err_code` 10059 and description
  `stream not found`; the recording host shows the snapshot subscribed on
  `ad20.snapshot.reuse`, sent the snapshot request, and released the
  subscription exactly once with no publications; the same delivery subject
  then serves the successful control snapshot of `AD20_SOURCE`, whose typed
  completion reports the source config and state with at least two chunks and
  where the captured chunk count and summed payload bytes equal
  `completion.chunks` and `completion.bytes`, with each acknowledgement
  published empty on an acknowledgement subject under
  `$JS.SNAPSHOT.ACK.AD20_SOURCE.` and the subscription released once at the
  end. The existing-stream restore returns `.error (.apiError error)` with the
  server's `code` 400, `err_code` 10130 and description `stream name already
  in use, cannot restore`; the recording host records only the single direct
  `$JS.API.STREAM.RESTORE.AD20_EXISTING` request and no chunk publication,
  because no `deliver_subject` was returned; the existing stream's info state,
  metadata-normalized config, and stored message subject and payload remain
  unchanged. The corrupt restore returns
  `.error (.apiError error)` with `code` 500 and `err_code` 10062 and a
  non-empty description, leaves no `AD20_CORRUPT` stream created
  (`infoStream` reports the server's stream-not-found error), and the complete
  restore control into `AD20_COMPLETE` succeeds with matching chunk and byte
  counts, the snapshot's restored state and a readable first restored message.
  The truncated restore returns `.error (.apiError error)` with `code` 500 and
  `err_code` 10062 and a non-empty description, leaves no `AD20_TRUNCATED`
  stream created, and restoring the complete captured chunks into
  `AD20_TRUNCATED` succeeds with matching chunk and byte counts, restored
  state and a readable first restored message. Observed with nats-server
  v2.15.3, both the corrupt and the truncated archive errors arrived on the
  final (empty terminator) reply rather than on a chunk reply; the driver
  asserts this recorded reply path without asserting the error message text
  beyond the typed `ApiError` constructor, `code`/`err_code` and a non-empty
  description. In the fake-host controls: terminal non-204 statuses surface as
  `.error (.protocolStatus code description)` with exact code and description
  for 408 `No Flow Response` after an acknowledged chunk, 500
  `snapshot failed: checksum mismatch`, and 400 `snapshot aborted: corrupt
  record`; a silent bounded receive surfaces as
  `.error (.incomplete (.timedOut 4321))` and an ended subscription as
  `.error (.incomplete .ended)`, distinct from `.malformed`; malformed direct
  replies, malformed restore chunk and final replies, a data chunk with a
  wildcard or empty acknowledgement reply subject, and a data chunk carrying a
  terminal status header each surface as `.error (.malformed ...)` with no
  acknowledgement publication; a restore chunk reply carrying a `stream_create`
  error envelope surfaces as `.apiError` with the whole `ApiError` (`code`
  `500`, `err_code` `10055` and description `stream restore failed`) and stops
  before the remaining chunk and terminator; a direct transport failure
  surfaces as `.transport` carrying its error and a settled request timeout as
  `.request .timeout`, distinct constructors; snapshot success, direct API
  error, protocol status, timeout, ended, malformed direct reply, malformed
  chunk and acknowledgement publish failure each attempt `unsubscribe` exactly
  once as
  the final host call, a failed subscribe releases nothing and sends no
  request, a release failure after a successful snapshot becomes `.transport`
  while a primary API error is preserved, and the restore success control
  records the direct request, one request per chunk on the server-returned
  deliver subject with the chunk payload sizes, and the empty terminator
  request with the completion's decoded response and chunk/byte counts. A
  malformed reply, transport failure, non-answer or wrong-typed error is a
  setup failure or failed relation, not a claim of the stated outcome. A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1; a passing run prints one `PASS` line and exits 0.

**Why:** Snapshot and restore must surface server refusals and chunk protocol
failures as typed outcomes rather than text or silent hangs, must leave both
the delivery subscription and any untouched existing stream in a known state,
and must distinguish protocol status, incomplete bounded receive, malformed
reply, transport failure and request settlement. The live contract pins the
server's actual error envelopes, reply path and same-run recovery controls for
unknown streams, existing streams, corrupt chunk bytes and a truncated
multi-chunk source; the deterministic fake-host controls pin the error
constructors, event order, chunk counts and exactly-once subscription release
for paths that cannot be induced reliably against a live broker.

## Reachability

`new surface` at base `22a05f5806bf3ba3f7e2c510ac15f74929932829`.

## Base observation at 22a05f5

At `22a05f5806bf3ba3f7e2c510ac15f74929932829` the snapshot/restore error
boundary and this scenario's driver are absent under any name:

- Absence evidence: `Nats/JetStream/Snapshot.lean`,
  `examples/jetstream-admin/JetStreamAdminAD20Contract.lean` and
  `examples/jetstream-admin/tests/AD20-jetstream-admin-snapshot-restore-errors.contract.md`
  do not exist (`git cat-file -e` fails for each), and
  `bash examples/jetstream-admin/scripts/test.sh AD20` exits `2` with
  `unknown scenario selector 'AD20': expected AD1, AD2, AD3, AD4, AD5, AD6,
  AD7, AD8, AD9, AD10, AD11, AD12, AD13, AD14, AD15, AD16, AD17 or AD18`
  (the refusal lists AD1–AD18).
  The base `Nats/JetStream/Api/Stream.lean` and `Admin.Client` surfaces expose
  no snapshot or restore operation under any other name.
- Detector-validity control (separate role, same selector detector): on the
  same base script `git show 22a05f5:examples/jetstream-admin/scripts/test.sh`
  contains the `AD18)` selector arm, and
  `examples/jetstream-admin/JetStreamAdminAD18Contract.lean` exists at that
  revision, so the selector/driver detector finds an existing scenario on the
  same base; on the current tree the existing AD19 selector arm and driver are
  likewise present and green as the same-detector control.

No cut or reconstructed baseline is staged; the scenario is pinned and green on
the final bytes.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD20

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
protocol claims — including the observed error codes and the final-reply
arrival of corrupt and truncated restore errors — are scoped to that observed
version. The driver's fake-host controls run in the same process and require no
broker connection beyond the shared harness start. A passing invocation prints
one `PASS` line and exits `0`; a failed relation prints `FAIL` with the
expected and observed values and exits `1`.
