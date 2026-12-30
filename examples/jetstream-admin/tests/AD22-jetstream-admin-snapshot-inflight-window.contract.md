# AD22: Default-window snapshot in-flight delivery and bounded subscription read over the LeanIn bridge

### AD22 — default-window stream snapshot over more than 64 chunks with complete delivery, faithful restore, and a bounded subscription read

- **Actor:** a Lean application using the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `infoStream`,
  `getMessage`, `deleteStream`), the public `Nats.JetStream.Snapshot.Client`
  operations (`snapshotStream`, `restoreStream`), and the example bridge's
  public subscription surface (`TransportBridge.Client.subscribe`,
  `TransportBridge.Subscription.nextWithin`,
  `TransportBridge.Client.publish`, `TransportBridge.Client.unsubscribe`)
  through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD22Contract.lean`, reached through
  `JetStreamAdmin.withClient`, `JetStreamAdmin.client` and
  `JetStreamAdmin.snapshotHost`/`snapshotClient` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`. The main bridge
  connection carries the administration and snapshot clients and the watched
  subscription; a short-lived second `TransportBridge` client connection to the
  same loopback broker is the watch publisher. The LeanIn transport CONNECT
  sends `echo:false` with protocol 1 (`Nats/Connection.lean:303`), so a
  client's own PUB is not delivered to its own subscription; the second
  connection exists only as the watch publisher because `echo:false` suppresses
  self-delivery, and changes neither the transport nor the snapshot host.
- **Boundary:** the loopback JetStream broker's
  `$JS.API.STREAM.SNAPSHOT.<stream>` and `$JS.API.STREAM.RESTORE.<stream>`
  routes, the server-streamed snapshot chunk and acknowledgement protocol on
  the caller's delivery subject, and the administration routes
  `$JS.API.STREAM.CREATE.<stream>`, `$JS.API.STREAM.INFO.<stream>`,
  `$JS.API.STREAM.MSG.GET.<stream>` and `$JS.API.STREAM.DELETE.<stream>`. The
  snapshot client's received chunk bytes are observed through the public
  `Nats.JetStream.Snapshot.Host` seam wrapped around
  `JetStreamAdmin.snapshotHost` and handed unchanged as the
  `RestoreOptions.chunks` source to `restoreStream`, while the recording host
  also counts subscriptions and releases. The bounded-read leg reaches only
  the public bridge subscription and client surface. No mock broker, no
  external network, no fixed clock, and no cluster/meta plane.
- **Given:** an isolated default `nats-server -js` broker (store directory
  under the run's temporary directory, kernel-chosen loopback port); the
  file-storage stream `AD22_SOURCE` over `subjects: ["ad22.>"]` created through
  `Admin.Client.createStream`; four fixture messages published with headers
  through `TransportBridge.Client.publish` on `ad22.msg.<i>` (i = 0..3), each
  payload `ad22-payload-<i>:` followed by 64 KiB of deterministic pseudo-random
  bytes (so the server's s2-compressed snapshot archive spans more than 64
  1024-byte chunks) and carrying the headers `Nats-Msg-Id: ad22-msg-<i>` and
  `X-AD22-Fixture: value-<i>`; snapshot options
  `deliver_subject: "ad22.snapshot.deliver"`, `chunk_size: 1024`,
  `window_size` omitted so the server applies its default 8 MiB window
  (`maxInflight` 8192, above 64), and `jsck: true`; the bounded-read subject
  `ad22-watch` (a single token outside `AD22_SOURCE`'s `ad22.>` subjects so
  the watch publish is not stored by the source stream) and the watch payload
  whose literal bytes are exactly `ad22-watch-payload-<k>`, the angle-bracketed
  token included; and a restore configuration taken from the
  snapshot's reported config with its name replaced by `AD22_RESTORED`.
- **When:** one live invocation creates `AD22_SOURCE`, publishes the four
  header-bearing fixture messages and flushes the connection, polls
  `Admin.Client.infoStream` to the four-message count, and reads the source
  stream info and all four stored messages by sequence. On the main bridge
  connection it subscribes to `ad22-watch` and flushes, calls
  `Subscription.nextWithin 100` on the main subscription and observes silence
  (no message, no parked take); the short-lived second connection then
  publishes that literal payload on `ad22-watch` and flushes, and the main
  subscription's `nextWithin 2000` observes a message with that exact payload;
  the main connection then unsubscribes and the second connection closes. The
  invocation snapshots `AD22_SOURCE` through
  `Snapshot.Client.snapshotStream` while recording the data chunk payloads and
  counting subscriptions and releases through the public host wrapper, deletes
  `AD22_SOURCE` through `Admin.Client.deleteStream` so the renamed restore
  configuration can reuse its subjects, restores the recorded chunks and the
  snapshot's reported state into `AD22_RESTORED` through
  `Snapshot.Client.restoreStream` with the renamed config, and reads the
  restored stream info and all four restored stored messages by sequence
  through `Admin.Client.infoStream`/`getMessage`.
- **Then:** the timeout arm on the main subscription is the 100 ms silent
  bound, and the recheck arm receives the queued message: the first
  `nextWithin 100` reports `silent`, and after the short-lived second
  connection publishes the literal payload `ad22-watch-payload-<k>` (the
  angle-bracketed token included) and flushes, `nextWithin 2000` returns
  `message` with the exact subject `ad22-watch` and those exact payload bytes.
  The snapshot completion's `config` equals the source stream's info config
  (ignoring the server's per-request internal `metadata` entries) and its
  `state` equals the source stream's info state (`messages`, `bytes`,
  `first_seq`, `last_seq`, `first_ts`, `last_ts`); the collected chunk count
  equals `completion.chunks` and is greater than 64 (at least 65), the
  collected chunks' summed payload sizes equal `completion.bytes`, and the
  recording host subscribed exactly once and released the subscription exactly
  once. The restore completion's `response.config.name` is `AD22_RESTORED`, its
  `response.config` equals the renamed source config ignoring the server's
  per-request internal `metadata` entries, and its `chunks`/`bytes` equal the
  snapshotted chunk count and summed byte size. The restored stream's
  `infoStream` reports the same `messages`, `bytes`, `first_seq`, `last_seq`,
  `first_ts` and `last_ts` as the source stream's state, and its config with
  the name mapped back to `AD22_SOURCE` equals the source config (both compared
  ignoring the server's per-request internal `metadata` entries). For every
  fixture sequence 1..4, the source stored message carries the fixture
  subject, sequence and payload bytes, a nonempty server-side store time, and
  stored header bytes that parse to the fixture `Nats-Msg-Id` and
  `X-AD22-Fixture` fields; the restored stored message equals the captured
  source stored message in subject, sequence, payload bytes, stored header
  bytes and server-side store time. A malformed reply, transport failure,
  non-answer or wrong-typed error is a setup failure or failed relation, not a
  claim of the stated outcome. A failed relation prints one `FAIL` line with
  expected and observed values and exits 1; a passing run prints one `PASS`
  line and exits 0.

**Why:** On nats-server v2.15.3 the snapshot server sends at most
`maxInflight = wndSize / chunk_size` data chunks before acknowledgements and
then the empty terminal message without a slot, so a snapshot delivery
subscription must hold up to `maxInflight + 1` messages; a 64-item delivery
queue would drop silently if it were the effective bound once the default
8 MiB window allows more than 64 in-flight chunks (the LeanIn dispatch drains
the bounded core queue into an unbounded mailbox per transition, so the uncut
pre-fix run passes; see the base observations). The example LeanIn host
therefore sizes each snapshot delivery subscription to
`Nats.JetStream.Snapshot.maxSubscriptionCapacity` (32769), and this scenario
checks that a default-window snapshot spanning more than 64 chunks delivers
every chunk and the terminal message, restores faithfully, and that the
bridge subscription's bounded read reports silence before a message arrives
and then returns the queued message.

## Reachability

`vacuous` at pre-fix revision `40aeefb8ef50bf23d636a3efc1e3295cc0a0d104`;
`new surface` at original base `22a05f5806bf3ba3f7e2c510ac15f74929932829`
for the live scenario boundary. The intended boundary existed at `40aeefb`
and the uncut scenario PASSED (exit 0); as a vacuous pass it is not
red/green contract evidence and is retained only as a live regression
guard. The correction's contract evidence is the S2
`subscriptionCapacityBound` pure check (`new surface` at `40aeefb`) and the
documented host bound.

## Base observation at 22a05f5

At `22a05f5806bf3ba3f7e2c510ac15f74929932829` the snapshot/restore surface,
the AD22 selector and this scenario's driver are absent under any name:

- Absence evidence: `Nats/JetStream/Snapshot.lean`,
  `examples/jetstream-admin/JetStreamAdminAD22Contract.lean` and
  `examples/jetstream-admin/tests/AD22-jetstream-admin-snapshot-inflight-window.contract.md`
  do not exist (`git cat-file -e` fails for each), and
  `bash examples/jetstream-admin/scripts/test.sh AD22` exits `2` with
  `unknown scenario selector 'AD22': expected AD1, AD2, AD3, AD4, AD5, AD6,
  AD7, AD8, AD9, AD10, AD11, AD12, AD13, AD14, AD15, AD16, AD17 or AD18`.
  The base `Nats/JetStream/Api/Stream.lean` and `Admin.Client` surfaces expose
  no snapshot or restore operation under any other name.
- Detector-validity control (separate role, same selector/driver detector): on
  the same base script `git show 22a05f5:examples/jetstream-admin/scripts/test.sh`
  contains the `AD18)` selector arm, and
  `examples/jetstream-admin/JetStreamAdminAD18Contract.lean` exists at that
  revision, so the selector/driver detector finds an existing scenario on the
  same base.

## Base observation at 40aeefb

At `40aeefb8ef50bf23d636a3efc1e3295cc0a0d104`, in a disposable archive copy
outside the repository with only the AD22 scenario's driver, selector,
lakefile target and contract document added, the scenario compiles against the
unchanged public API and example host and the uncut scenario PASSES (exit 0;
vacuous), no `FAIL`: the base `Nats/JetStream/Snapshot.lean` sha256
`ead9f7557837d420930c04afb29b47807088ad81e7b9cd6bfb74a187df71b61d` and
`examples/jetstream-admin/JetStreamAdminSupport.lean` sha256
`a55faab1283a74ae8ccfa3fefba6bf2aa829062e926a6a5b70a9bc0cbe95bb4f` were
verified without `maxSubscriptionCapacity`; `lake build
jetstream-admin-ad22-contract JetStreamAdmin` built 693 jobs; and
`bash examples/jetstream-admin/scripts/test.sh AD22` printed `PASS`, exit 0,
no `FAIL`. Mechanism (source-verified): the LeanIn dispatch delivery
enqueues into an unbounded FIFO `Mailbox` (`Dispatch.lean:790`), `drainSid`
drains the core bounded queue into that mailbox after each transition
(`:2043`, `:4088-4120`), and `readSize := 65536` (`:157`) bounds
per-transition enqueues below 64 for >=1 KiB chunks; no staged cut is used.
The same scenario bytes are green on the fixed tree
(`Nats.JetStream.Snapshot.maxSubscriptionCapacity` 32769; `nats-test` 701
checks; AD22/AD19/AD20/AD21 all `PASS`). Detector-validity control (separate
role, same selector/driver/broker detector): the same detector resolves AD18
and AD13 at `40aeefb` and AD19–AD21 on the fixed tree as byte-pinned existing
scenarios.

No cut or reconstructed baseline is staged; the scenario is pinned and green on
the final bytes as a live regression guard.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD22

The scenario's protocol claims — the default 8 MiB window with 1024-byte
chunks, the more-than-64 chunk delivery, the completion chunk and byte counts,
the subscription capacity sizing, header survival and stored-time preservation,
the second-connection watch publish under `echo:false`, and the bounded read's
silent-then-message arms — are scoped to `nats-server v2.15.3` as provided by
the flake's shell. A passing invocation prints one `PASS` line and exits `0`;
a failed relation prints `FAIL` with the expected and observed values and exits
`1`.
