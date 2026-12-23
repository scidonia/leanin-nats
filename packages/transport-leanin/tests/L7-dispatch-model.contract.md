# The born-pinned dispatch episode over plaintext TCP

This contract covers `Nats.Transport.LeanIn.Dispatch.start` and the public
`Episode` operations against a scripted loopback TCP peer. The actor is a test
caller driving one born-pinned dispatch episode per sub-run, with a
controller loopback peer that speaks the NATS handshake and a subscription and
nothing else; no broker and no external system is contacted.

The driver is `NatsTransportLeanInTest.ContractDispatch`, built as the
non-default `nats-transport-leanin-contract-dispatch` target. The `ec` selector
prints one `EC|<relation>|PASS|…` or `EC|<relation>|FAIL|…` line per relation
and ends with `EC|result|PASS|<n> relations` or
`EC|result|FAIL|<failed> of <n> relations failed`. It exits `0` when
every relation holds, `1` when a relation fails, and `2` when the run could not
reach its observations (a listener, a watchdog bound, a start, a subscribe, a
close, or a runtime-loop failure). No peer outlives the invocation that created
it, and no scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch ec'
```

### ec — a peer-initiated clean close and a local close report distinct typed exit causes

- **Actor:** a test caller driving the public
  `Nats.Transport.LeanIn.Dispatch` episode surface (`Dispatch.start`,
  `Episode.subscribe`, `Episode.close`, `Episode.waitClosed`) against a
  scripted loopback TCP peer that greets with one `INFO`, answers the
  handshake `PING` with `PONG`, and records the `SUB`.
- **Boundary:** the public `Episode.waitClosed` exit surface (`ExitCause` at
  `Dispatch.lean:193`). The peer's bytes and the driver's calls are the only
  inputs; no internal `race2` or session state is asserted.
- **Given:** one controlled loopback listener on an OS-chosen port; the peer
  answers the handshake on each accepted connection; the episode's
  `Config.recovery` disables redial on an established loss so a peer-initiated
  close is observed as a terminal exit without elapsed time; the watchdog is a
  setup bound only.
- **When:** two sub-runs in one selector — (a) a fresh episode completes its
  handshake and `Episode.subscribe`, then the peer closes the connection
  cleanly, and the caller awaits `Episode.waitClosed`; (b) a fresh episode
  completes its handshake, the caller calls public `Episode.close`, and awaits
  `Episode.waitClosed`.
- **Then:** the peer-initiated clean close yields an `ExitCause` whose parsed
  constructor is `connectionLost` (`peer-clean-close-connection-lost`); the
  local `Episode.close` yields an `ExitCause` whose parsed constructor is
  `bodyEnded` (`local-close-body-ended`); and the two causes are distinct
  constructors, each bound to the side that initiated its run's end
  (`distinct-exit-cause-constructors`), judged by pattern match on the parsed
  value rather than the presence of any token in printed text.

**Why:** the episode's retry loop consumes the pinned body's two outcomes —
a clean body end versus a lost carrier — and maps them to structurally distinct
exit causes. A caller that receives the same cause for both, or that can only
recognise a cause from its text, cannot tell a deliberate local close from a
connection the peer tore down, and the retry policy would treat them
identically. Binding each run's parsed constructor to its initiating side makes
that distinction observable at the public exit surface.

### ar — the compiled connection reader keeps a mid-stream delivery stream exact and ordered

The `ar` selector runs two cases over the same public delivery surface and
prints one `AR|<relation>|PASS|…` or `AR|<relation>|FAIL|…` line per relation and
ends with `AR|result|PASS|<n> relations` or
`AR|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a
delivery observation, a flush, a close, or a runtime-loop failure). Case 1
gates the tail on the control's own wire event; Case 2 leaves A's second frame
ungated so it races the control wake.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch ar'
```

- **Actor:** a test caller driving the public episode delivery surface —
  `Nats.Transport.LeanIn.Dispatch.start`, then
  `Episode.subscribeWithHandler episode subject handler SubscriptionAffinity.bound`
  with a `DeliveryHandler` that records each delivered `Nats.Msg`'s payload
  sequence number under a test-owned mutex — against a byte-scripted loopback
  TCP peer; no broker and no external system is contacted.
- **Boundary:** the public delivery surface. The compiled connection loop's
  reader (`connectionReader`, a compiled `async def` pinned-body machine
  spawned by `connectionBody` through `connectionReader.spawn`, issuing one
  carrier read at a time through `readerTurn` and `Channel.read?` and for TCP
  awaiting `PinnedConn.awaitEagerRecvAsync` in the compiled `carrierRecv`
  machine (the LeanIn v0.34 lowered form of the source `PinnedConn.recvAsync`
  await), and queueing each chunk to the owner queue through
  `sendOwnerEvent`) and the subscription delivery internals (the
  per-subscription mailbox, its dispatcher task and in-flight delivery state)
  are implementation sites and are never asserted directly. The composition
  relies on the carrier read
  contract: the compiled reader issuing one read at a time
  (`NatsTransport/LeanIn/Dispatch.lean:4348`, `:4375`), the compiled
  `carrierRecv` machine's v0.34 lowered `PinnedConn.awaitEagerRecvAsync`
  machine-await on the connection owner lane (lowered from the source
  `PinnedConn.recvAsync` call at
  `NatsTransport/LeanIn/Dispatch.lean:1336-1340`), and
  `Channel.read?`'s per-carrier read paths
  (`NatsTransport/LeanIn/Dispatch.lean:1587`); the direct-TLS bounded-stall
  pump read and the pending/sized read split retaining the unreturned suffix
  `NatsTransport/LeanIn/Tls.lean:411, :453-467, :567`; `ReadSlot.close`
  resolving waiters without consuming data
  `leanin:LeanIn/Net/Transport.lean:456-465`; and the
  `lbc1tcp`/`lbc2tcp`/`lbc1tls`/`lbc2tls` stop/deadline-ends-pending-read
  contract family in `tests/L1-channel-cancellation.contract.md`.
- **Given:** one controlled loopback listener on an OS-chosen port; the peer
  greets with one `INFO`, answers the handshake `PING` with `PONG`, and records
  the subscription's `SUB`; the episode's `Config.recovery` disables redial on an
  established loss; the subject is `dispatch.ar.subject` with six
  sequence-numbered payloads (`"1"` through `"6"`); the watchdog is a setup bound
  only.
- **When:** the caller starts the episode and subscribes a bound handler; the
  peer writes the first batch (frames `"1"`, `"2"`) and gates the rest on its own
  read flow; once those two deliveries are recorded, the caller submits the
  public `Episode.flush` control from a separate task; the peer observes the
  flush `PING` on the wire and only then releases frames `"3"` through `"6"`,
  followed by the flush `PONG`; the caller awaits every delivery and the flush,
  then closes the episode.
- **Then:** all six frames arrive at the bound handler exactly once, in wire
  order — the delivered sequence equals the sent sequence `["1", "2", "3", "4",
  "5", "6"]`, with no gaps, duplicates or reordering, which is also the
  near-miss control (`all-frames-delivered`,
  `delivered-sequence-equals-sent-sequence`); and the control wake crossed
  mid-stream, with exactly the two first-batch frames delivered when the flush
  control was submitted and the four tail frames released only after the peer
  observed that control's `PING` (`midstream-control-gate-crossed`). The peer's
  bytes are gated by its own socket flow, never by sleeps or elapsed time; a
  timeout is a watchdog that turns a hang into a failure, never the `Then`.

**Why:** the compiled `connectionReader` loop issues one carrier read at a time
— `readerTurn` through `Channel.read?`, and for TCP the compiled `carrierRecv`
machine awaiting `PinnedConn.awaitEagerRecvAsync` (v0.34 lowered from
`PinnedConn.recvAsync`) on the connection owner lane — and
queues each chunk to the owner queue through `sendOwnerEvent` in append order;
a control wake never stops or re-issues a read, so bytes arriving across a
control event remain in the in-flight read or queued to the owner and are fed
to `Session.feed` in order. A delivery path that drops or duplicates queued
frames while offering them to a bound handler, or whose reader fails to retain
the in-flight read outcome or the carrier suffix before feeding the next chunk,
loses or repeats sequence numbers across the control event. Comparing the
handler's delivered sequence with the peer's sent sequence across a control
event that crosses that boundary makes lost, duplicated or reordered delivery
observable at the public surface without asserting the internal reader state.

- **Case 2 — an ungated frame sent across a control wake is not lost:**
  - **Actor:** the same test caller driving the public episode delivery surface
    with two bound subscriptions — A on `dispatch.ar.ungated.a`, whose handler
    records each delivered payload and parks once on `ParkGate`, and B on
    `dispatch.ar.ungated.b` with a recording handler — against a byte-scripted
    loopback TCP peer; no broker and no external system is contacted.
  - **Boundary:** the same public delivery surface. The parked subscription's
    one-in-flight delivery state, the compiled `connectionReader` loop's chunk
    hand-off to the owner queue, and the owner loop's drain are implementation
    sites and are never asserted directly.
  - **Given:** one controlled loopback listener on an OS-chosen port; the peer
    greets with one `INFO`, answers the handshake `PING` with `PONG`, and
    records both subscriptions' `SUB` lines; once both subscriptions are
    registered the peer writes A's first two frames (`ar-wake-1`, `ar-wake-2`)
    back-to-back with no gate, so the second frame is in flight while A's
    handler is parked on the first; the episode's `Config.recovery` disables
    redial on an established loss; the watchdog is a setup bound only.
  - **When:** A's handler records `ar-wake-1` and parks, announcing entry on
    `ParkGate.entered`; the caller samples A's recorded payloads and submits the
    public `Episode.flush` control from a separate task; the peer answers that
    flush's `PING` by writing the trailing frame `ar-wake-end` for A and then
    `PONG`; the caller awaits the flush completion, releases A with
    `ParkGate.releaseFromTask`, and awaits A's trailing-frame delivery.
  - **Then:** while A is parked, one in-flight is held and A's recorded
    sequence is exactly the first frame (`one-in-flight-held-while-parked`);
    after release and resumption, A's recorded sequence equals the full sent
    sequence `["ar-wake-1", "ar-wake-2", "ar-wake-end"]`, with no gap at the
    ungated second frame (`ungated-frame-not-lost-across-wake`). The peer's
    second frame is deliberately ungated across the control wake; its trailing
    frame is written only after the peer observes the flush `PING`, never on a
    sleep or elapsed time, and a timeout is a watchdog that turns a hang into a
    failure, never the `Then`.

**Why (Case 2):** a control wake does not race the read: the compiled
`connectionReader` loop keeps its one carrier read in flight across the wake
through `readerTurn` and the compiled `carrierRecv` machine's
`PinnedConn.awaitEagerRecvAsync` await (v0.34 lowered from
`PinnedConn.recvAsync`), and the owner drains queued `.bytes` events from the
owner queue in append order. Bytes that complete the in-flight read while
the owner handles the flush control are queued and must not vanish before
`Session.feed`; on direct TLS, a sized read's unreturned suffix stays in the
pending buffer, and a close resolves parked waiters without consuming data.
Sending the next frame for a parked subscription ungated across that wake puts
bytes inside the wake window, so a read loop that discards or duplicates bytes
across that window loses the frame while the gated Case 1 pacing stays green;
comparing A's recorded sequence with the sent sequence after release makes that
loss observable at the public delivery surface.

### ha — a parked handler yields the connection worker so sibling delivery and flush continue

The `ha` selector prints one `HA|<relation>|PASS|…` or `HA|<relation>|FAIL|…`
line per relation and ends with `HA|result|PASS|<n> relations` or
`HA|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a parked
entry, a sibling delivery, a flush, a resumed delivery, a close, or a
runtime-loop failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch ha'
```

- **Actor:** a test caller driving the public episode delivery surface —
  `Nats.Transport.LeanIn.Dispatch.start`, then two
  `Episode.subscribeWithHandler episode subject handler SubscriptionAffinity.bound`
  subscriptions (A on `dispatch.ha.a`, B on `dispatch.ha.b`) with handlers built
  from `NatsTransportLeanInTest.DispatchPeers` (`ParkGate` for A's parked
  downstream, a recording handler for B, and the `ThreadLog`/`currentThreadId`
  thread-id recorder on both handlers' delivery steps) — against a byte-scripted
  loopback TCP peer that speaks the NATS handshake and two subscriptions; no
  broker and no external system is contacted.
- **Boundary:** the public delivery surface's handler-execution seam. The
  connection engine's private session and handler state are implementation
  sites and are never asserted directly.
- **Given:** one controlled loopback listener on an OS-chosen port; the peer
  greets with one `INFO`, answers the handshake `PING` with `PONG`, records both
  subscriptions' `SUB` lines, sends A's first frame (`ha-a-1`) once both
  subscriptions are registered, and on the public flush's `PING` awaits A's
  `ParkGate.entered` cell and only then writes A's second frame (`ha-a-2`) and
  B's frames (`ha-b-1`, `ha-b-2`) before its `PONG`; the episode's
  `Config.recovery` disables redial on an established loss; the driver records
  the connection worker thread's OS thread id — the thread running the episode
  body/carrier loop on the single-worker executor — and each handler delivery
  step records its own executing thread id in the scenario's `ThreadLog`; the
  watchdog is a setup bound only.
- **When:** A's handler records the first delivery and its executing thread id,
  then enters `ParkGate.park`, announcing entry on the gate's `entered` cell;
  while A is parked, the driver submits a public `Episode.flush` from a separate
  task and awaits B's first recorded delivery and the flush completion; the
  driver then samples both subscriptions' recorded payloads, calls
  `ParkGate.releaseFromTask` from its own task, and awaits A's second delivery;
  B's handler likewise records each of its delivery steps and its executing
  thread id.
- **Then:** while A is parked, B's handler records at least one delivery from
  the peer-driven B frames and the public flush completes
  (`sibling-progress-during-park`); A's second message is not delivered before
  release — A's recorded set is exactly the first message (`one-in-flight-held`);
  after release A's second message is delivered with the sequence preserved —
  A's recorded payloads equal `["ha-a-1", "ha-a-2"]` (`resumed-after-release`);
  and every recorded A and B handler-step thread id is non-empty and equals the
  connection worker thread id the episode body recorded
  (`handler-steps-on-connection-worker`), binding the recorded handler ids to
  that worker thread. The peer's B frames are gated on the observed park entry,
  never on sleeps or elapsed time; a timeout is a watchdog that turns a hang into
  a failure, never the `Then`. The sibling-progress relation is also the
  near-miss control: a topology where A's park blocks the connection worker
  cannot complete B's delivery or the public flush while A is parked.

**Why:** a parked handler's await must yield the connection's worker so sibling
subscriptions' deliveries and the connection's control traffic continue, while
the subscription's own one-in-flight discipline keeps its next head queued
until the handler returns. Under one connection engine per worker, handler
steps execute on the connection's worker; a topology that blocks that worker on
a parked handler, or that offers the next head while the first delivery is
still unacknowledged, fails one of the four relations at the public delivery
surface.

**What is pinned and what is not.** This contract pins worker-local handler
execution by thread identity (every handler delivery step runs on the
connection worker thread the episode body recorded), per-subscription
serialization (the one-in-flight-held and resumed-after-release relations), and
sibling progress during the park. It does not claim resumption affinity for
arbitrary handler-body awaits: under LeanIn v0.26.0's documented resolver-push
delivery rule, a waiting computation's continuation is delivered as an item on
the resolving step's route — `Task/Basic.lean:1609-1611` (`Join.deliver push ctx run v`,
called from `Join.deliverWaiters` at `:1649`) and `Task/Basic.lean:1973`
(`Task.Async.await`), with channel wakes routed the same way at
`Task/Sync.lean:360-379` and `Task/Sync.lean:381-404` — so a
handler body that awaits may resume on the resolver's lane rather than a fixed
carrier. The relation therefore asserts only that the handler's recorded
delivery-step threads equal the connection worker thread, not which thread
resumes a handler await. CO1 resumption affinity is pinned instead for the pull
receiver in `hc`.

**Reachability (`red` at `3f69edd758174f200203a3a1977a2c51feb79821`).** The
delivery surface exists at that base; the old handler offload ran handler
steps on `ExternalWorker` OS threads distinct from the connection worker
thread, so `handler-steps-on-connection-worker` fails at its own `Then` while
rows 1–3 pass as preservation controls. On the per-worker engine all four
relations pass (`HA|result|PASS|4 relations`).

### WC7 — a blocking handler occupies its own connection worker

The `hb` selector prints one `HB|<relation>|PASS|…` or `HB|<relation>|FAIL|…`
line per relation and ends with `HB|result|PASS|<n> relations` or
`HB|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a blocking
entry, a peer send, a resumed handler, a close, or a runtime-loop failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hb'
```

- **Actor:** a dispatch consumer driving the public episode delivery surface —
  `Nats.Transport.LeanIn.Dispatch.start`, then two
  `Episode.subscribeWithHandler episode subject handler SubscriptionAffinity.bound`
  subscriptions (A on `dispatch.hb.a` with a `SpinGate` blocking handler, B on
  `dispatch.hb.b` with a recording handler) on one worker's connection, and a
  second episode on a separate worker's executor with a recording handler on
  `dispatch.hb.control` — against a controlled scripted loopback TCP peer that
  speaks the NATS handshake and the three subscriptions; no broker and no
  external system is contacted.
- **Boundary:** the public episode delivery surface (`Dispatch.start`,
  `Episode.subscribeWithHandler`, delivery handlers, `Episode.close`,
  `Episode.waitClosed`); no engine, mailbox, or worker internals are asserted
  directly.
- **Given:** a controlled in-process loopback listener on an OS-chosen port;
  worker A's episode runs on its own single-worker executor with a persistent
  carrier loop on a dedicated OS thread and subscribes A and B on the same
  connection; worker C's separate episode runs on its own single-worker
  executor with its own carrier loop and subscribes C; the peer greets both
  connections, answers their handshakes, records each connection's `SUB` lines,
  and sends A's first frame (`hb-a-1`) once both A-subject subscriptions are
  recorded; A's handler records it, announces `SpinGate.entered`, and
  synchronously busy-waits on `SpinGate.released` on worker A; the episodes'
  `Config.recovery` disables redial on an established loss; the watchdog is a
  setup bound only.
- **When:** after A's entry is observed, the peer writes B's frames
  (`hb-b-1`, `hb-b-2`) and A's second frame (`hb-a-2`) on connection A and C's
  frame (`hb-c-1`) on connection C, then signals `framesSent`; while A's gate is
  unreleased, the driver waits boundedly for B's delivery (a pacing bound whose
  expiry leaves B's sample empty) and waits boundedly for C's handler
  completion, samples B's recorded deliveries, C's recorded payload and
  completion cell, and A's completion state without releasing A; then the
  driver releases A's gate, awaits A's handler completion and second delivery,
  B's post-release deliveries, and C's completion, and closes both episodes.
- **Then:** `worker-local-sibling-blocked-during-block` holds when while A is
  blocked the sampled B deliveries are empty and A has not completed, and after
  release A's handler completed with A's recorded payload sequence equal to
  `["hb-a-1", "hb-a-2"]` and B recorded `["hb-b-1", "hb-b-2"]` in order;
  `cross-worker-progress-during-block` holds when while A is still blocked C's
  handler recorded exactly its sent payload `hb-c-1` with its completion cell
  resolved while A's handler was not complete, and after release the same C
  delivery remains and A completes. Both operands are bound to the same run's
  subscriptions and sent payloads; the peer's sends are gated on observed
  entry, never sleeps, and the bounded waits only bound setup and pacing.

**Why:** with one connection engine per worker, handler execution is
worker-local: a parked handler yields its worker, but a synchronously blocking
handler occupies its worker and its same-worker siblings while another worker's
connection continues. The sibling's post-release delivery and the other
worker's progress remain observable at the public delivery surface.

**Reachability (`red` at `3f69edd758174f200203a3a1977a2c51feb79821`).**
`worker-local-sibling-blocked-during-block` fails at its own `Then` at that
base: the old off-connection-lane handler execution lets the same-worker
sibling B deliver both queued frames while A is still blocked, so the sampled B
deliveries are non-empty. `cross-worker-progress-during-block` passes as the
preservation control at the same base. On the per-worker engine both relations
pass with B empty and C delivered while A is blocked (`HB|result|PASS|2
relations`).

### hc — a pull receiver resumes on the caller's carrier

The `hc` selector prints one `HC|<relation>|PASS|…` or `HC|<relation>|FAIL|…`
line per relation and ends with `HC|result|PASS|<n> relations` or
`HC|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a parked
take, an acknowledgement, a close, or a runtime-loop failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hc'
```

- **Actor:** a test caller driving the public pull delivery surface —
  `Nats.Transport.LeanIn.Dispatch.start`, then
  `Episode.subscribePull episode "dispatch.hc.subject"` and a pull loop of
  `PullSubscription.take` and `PullSubscription.ack` — against a byte-scripted
  loopback TCP peer that speaks the NATS handshake and one subscription; no
  broker and no external system is contacted.
- **Boundary:** the public pull delivery surface (`Episode.subscribePull`,
  `PullSubscription.take`, `PullSubscription.ack`). The owner loop internals and
  the caller-owned capacity-one `Mpsc` pull handoff with caller-side
  announced/unacked bookkeeping and the home-ready/home-done events are
  implementation sites and are never asserted directly.
- **Given:** one controlled loopback listener on an OS-chosen port; the peer
  greets with one `INFO`, answers the handshake `PING` with `PONG`, records the
  subscription's `SUB`, and writes two sequence-numbered frames (`"1"`, `"2"`)
  once that `SUB` is recorded; the episode's `Config.recovery` disables redial
  on an established loss; the caller records its executing thread id with the
  `NatsTransportLeanInTest.DispatchPeers.currentThreadId` primitive; the
  watchdog is a setup bound only.
- **When:** the caller starts the episode and subscribes the pull home, records
  its executing thread id before its first `PullSubscription.take`, then for
  each of the two scripted frames parks in `PullSubscription.take`, records its
  executing thread id immediately after receiving the message, calls
  `PullSubscription.ack`, and takes the next frame; after the two frames it
  closes the episode.
- **Then:** the thread id recorded before the first parked `take` equals the
  thread id recorded after receiving each of the two sequence-numbered messages
  (`pull-resumes-on-caller-carrier`), binding the same caller computation's
  thread before and after the parked take. The peer's frames are written on the
  observed `SUB` wire event, never on a sleep or elapsed time; a timeout is a
  watchdog that turns a hang into a failure, never the `Then`.

**Why:** a pull subscription's single receiver parks on the caller-owned
capacity-one `Mpsc` pull handoff's strict owner wake inside
`PullSubscription.take`; when the owner offers a message, the strict owner wake
push routes the parked caller's continuation back to its recorded carrier
(resolver-push via LeanIn's task/Join route), so the same caller computation
resumes after the take on the thread that parked it. Comparing the caller's
thread id before the first take with the ids recorded after each received
message makes a resume that drifts to another carrier observable at the public
pull surface. What is pinned here is CO1 resumption affinity for the pull
receiver (and the home receiver path), alongside owner-lane exclusion and
per-home serialization in `ha`; per-home resumption for arbitrary handler-body
awaits is not claimed, because LeanIn v0.26.0's documented resolver-push
delivery rule delivers a waking waiter's continuation on the resolving step's
route (`Task/Basic.lean:1609-1611` `Join.deliver push ctx run v`, called at `:1649`;
`Task/Basic.lean:1973` `Task.Async.await`).

### hw — the not-yet-scheduled window applies the bounded-with-drop policy

The `hw` selector prints one `HW|<relation>|PASS|…` or `HW|<relation>|FAIL|…`
line per relation and ends with `HW|result|PASS|<n> relations` or
`HW|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a
flush, an observation, a first take, an acknowledgement, a close, or a
runtime-loop failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hw'
```

- **Actor:** a test caller driving the public pull delivery surface —
  `Nats.Transport.LeanIn.Dispatch.start`, then
  `Episode.subscribePull episode "dispatch.hw.subject" none options` with
  `options` carrying a bounded-with-drop policy (`queueCapacity := 2`,
  `queuePolicy := .dropNewest`, no byte cap), and a pull loop of
  `PullSubscription.take` and `PullSubscription.ack` — against a byte-scripted
  loopback TCP peer that speaks the NATS handshake and one subscription and
  delivers N = 5 sequence-numbered payloads (`"hw-1"` through `"hw-5"`) as
  `MSG` frames for the recorded sid once that `SUB` is observed; no broker and
  no external system is contacted.
- **Boundary:** the public pull delivery surface (`Episode.subscribePull`,
  `PullSubscription.take`, `PullSubscription.ack`) and the read-only
  `Episode.observeSubscription` snapshot (`SubscriptionObservation` in
  `Dispatch.lean`). The owner loop internals, the caller-owned capacity-one
  `Mpsc` pull handoff with caller-side announced/unacked bookkeeping, the core
  queue's internal transitions, and the `slowConsumer` event plumbing are
  implementation sites and are never asserted directly; the policy's accounting
  and the delivered sequence are observed at the public surface.
- **Given:** one controlled loopback listener on an OS-chosen port; the peer
  greets with one `INFO`, answers the handshake `PING` with `PONG`, records the
  subscription's `SUB` sid, and once that `SUB` is observed writes all
  N = 5 `MSG` frames for the sid in one whole buffer before answering any later
  `PING`; the caller knows this subscription's sid from the peer's recorded
  `SUB`; the episode's `Config.recovery` disables redial on an established
  loss; the watchdog is a setup bound only. The pull home has no receiver until
  the caller's first `PullSubscription.take`, so the messages stay at the core
  queue head under the subscribe-time policy until that first take.
- **When:** the caller starts the episode and subscribes the pull home with no
  receiver under the capacity-k (`k = 2`) `dropNewest` policy; the peer writes
  the N = 5 sequence-numbered payloads (`"hw-1"` through `"hw-5"`) once it has
  observed the `SUB`, and the caller awaits public `Episode.flush` so every
  arrival is applied before sampling; the caller then reads
  `Episode.observeSubscription episode sid` before its first `take`, runs a
  take/ack loop for the retained count calling `PullSubscription.take` and
  `PullSubscription.ack` and recording each payload, and closes the episode.
- **Then:** before the first take, the subscription observation for this sid
  reports the retained set bounded by the policy — `queued = k` (bounded by k),
  nothing delivered (`delivered = 0`, `inFlight` false), no block slot, and the
  observation bound to the subscribed sid (`retained-set-bounded`); the
  observation accounts for exactly N arrivals with `received = N = 5`,
  `dropped = N − k = 3` and the slow-consumer edge reported (`slowConsumer`
  true with at least one report), with both operands bound to this sid's
  observation (`drops-counted`); and the take loop's delivered sequence matches
  the retained sequence — the pulled payloads equal the retained first k
  (`["hw-1", "hw-2"]`) in wire order, with the dropped suffix (`"hw-3"` through
  `"hw-5"`) absent (`retained-deliver-in-order-after-start`). The window is
  deterministic: the caller's first `take` happens only after the observation
  sampling, so no scheduling decides which arrivals are retained or dropped.
  The peer's frames are written on the observed `SUB` wire event in one whole
  batch, never on a sleep or elapsed time; a timeout is a watchdog that turns a
  hang into a failure, never the `Then`. With N > k the queue capacity is
  exceeded and the drop path engaged, so a policy that did not apply would
  report `dropped = 0` and `queued = N` and deliver past the retained set.

**Why (and the subscribe-time policy decision):** `Nats.Options` is carried by
the subscribe control into the core session's interest. Its default is a
bounded queue — `queueCapacity := 64`, `queuePolicy := .dropNewest`, no byte
cap — and this contract pins the bounded-with-drop decision at the subscribe
site: `queueCapacity` and `queuePolicy` are chosen at subscribe time, kept on
the core interest, and applied by the core `Queue.receive` on every arriving
message; capacity and byte-cap drops are counted by the core `dropped` counter
with its edge-triggered `slowConsumer` signal, and the retained messages stay
in the core subscription queue (C45–C49 remain the store contract). The
dispatch owner holds no second queue: it peeks the core head, offers it to a
ready home, and dequeues through the core `dequeue` transition only after the
offer is accepted, so messages waiting for a handler stay at the core queue
head and are re-offered when the home is ready. `block` is a compatibility
policy only — one pending message outside the queue, later arrivals counted as
drops — not per-subscription backpressure, and whole-connection read
withholding is not offered by this transport. The push side's window between
subscribe and the handler's first run is scheduler-dependent — the handler's
first run can park after marking entry, so the owner may offer the head while
later arrivals fill the queue, and the peer's single write does not guarantee a
single transport read — so its accounting invariants are pinned by the core
queue proofs and the `ha`/`ar` delivery relations rather than by exact
retained/drop counts here; this pull variant is that window's deterministic
pin, with the caller's first `take` controlling when the window closes.

**Reachability (`new surface` at `7fd140299b1f1cfb94ff3f4dad2c27ef8922db3e`).**
The intended external boundary — the dispatch episode's subscribe-time policy
surface and `Episode.observeSubscription` / `SubscriptionObservation` — is
absent at that base under any name, so there is no pre-change observation and
no red reconstruction. The base observation uses one detector, a literal search
over the isolated base transport source tree, with the absence evidence, the
detector-validity control and the equivalent-exposure check named separately.

Absence evidence (literal search over the extracted base transport package,
with the archive including the package and the core `Nats/` tree for the
`Nats.Options` check):

```sh
BASE=$(mktemp -d)
git archive 7fd140299b1f1cfb94ff3f4dad2c27ef8922db3e packages/transport-leanin Nats | tar -x -C "$BASE"
( cd "$BASE" && for term in 'Episode' 'subscribePull' 'observeSubscription' 'SubscriptionObservation' 'Dispatch.start'; do printf '%s files=%s lines=%s\n' "$term" "$(grep -RIl -- "$term" packages/transport-leanin | wc -l)" "$(grep -RIn -- "$term" packages/transport-leanin | wc -l)"; done )
```

Observed output (extraction and loop exit `0`):

```text
Episode files=0 lines=0
subscribePull files=0 lines=0
observeSubscription files=0 lines=0
SubscriptionObservation files=0 lines=0
Dispatch.start files=0 lines=0
```

The same terms have 0 files and 0 lines over
`packages/transport-leanin/NatsTransport` alone; `PullSubscription` is likewise
0 files and 0 lines, and `NatsTransport/LeanIn/Dispatch.lean` does not exist at
this base.

Detector-validity control (same search detector and same base tree, finding
retained code):

```sh
( cd "$BASE" && printf 'subscribe files=%s lines=%s\n' "$(grep -RIl -- 'subscribe' packages/transport-leanin | wc -l)" "$(grep -RIn -- 'subscribe' packages/transport-leanin | wc -l)"; printf 'Client.subscribe files=%s lines=%s\n' "$(grep -RIl -- 'Client.subscribe' packages/transport-leanin | wc -l)" "$(grep -RIn -- 'Client.subscribe' packages/transport-leanin | wc -l)" )
```

Observed output:

```text
subscribe files=27 lines=313
Client.subscribe files=18 lines=47
```

The control exits `0`; the `subscribe` counts match the 27-files/313-lines
control recorded for `hf`/`hq`/`hd`, proving the same detector finds retained
code.

Equivalent-exposure check (same search detector and same base tree, over the
observation, pull and core queue-policy names):

```sh
( cd "$BASE" && grep -RInE 'observeSubscription|SubscriptionObservation|subscribePull|queuePolicy|dropNewest|slowConsumer' packages/transport-leanin/NatsTransport || true )
( cd "$BASE" && grep -RInE 'observeSubscription|SubscriptionObservation|subscribePull|queuePolicy|dropNewest|slowConsumer' packages/transport-leanin || true )
( cd "$BASE" && grep -RInE 'queuePolicy|dropNewest|slowConsumer' Nats | wc -l )
```

Observed output: the `NatsTransport` search matches only two doc-comment lines
in `packages/transport-leanin/NatsTransport/LeanIn/Client.lean` (`:77` and
`:3207`, both mentioning `slowConsumer`); the wider `packages/transport-leanin`
search matches 7 lines in 3 files:

```text
packages/transport-leanin/NatsTransport/LeanIn/Client.lean:77:session's own per-subscription queue bounds and their `slowConsumer`/`suspended`
packages/transport-leanin/NatsTransport/LeanIn/Client.lean:3207:a `slowConsumer` drop at a subscription's bound, or a `suspended` arrival under
packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean:2087:  | some (.ok (.ok (some (.slowConsumer reported)))) => reported == sid
packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean:2122:{repr (Nats.Client.Session.Event.slowConsumer subscription.sid)}" } ]
packages/transport-leanin/tests/L2-client-lifecycle.contract.md:113:  `queueByteCap := some 0` and the default `.dropNewest` policy.
packages/transport-leanin/tests/L2-client-lifecycle.contract.md:121:  `.some (.slowConsumer subscription.sid)` for the subscription the caller
packages/transport-leanin/tests/L2-client-lifecycle.contract.md:130:asserting `.slowConsumer` with the returned handle's own sid binds the core's
```

and the `Nats/` search matches 146 lines, including
`Nats/Subscription.lean:29` (`inductive QueuePolicy`),
`Nats/Subscription.lean:46` (`structure Options`), and
`Nats/Client/Queue.lean:131` (`def receive (options : Options) (subscription : Subscription) (msg : Msg)`).

Base surface facts (same base tree): the public client route is
`Client.subscribe (client : Client) (subject : String) (options : Nats.Options := {}) (queueGroup : Option String := none) : LeanIn.Task.EAsync ConnectionError Subscription`
at `Client.lean:3116`, which passes `options` into the core session's
`Session.subscribe`; the core `Queue.receive` (`Nats/Client/Queue.lean:131`)
applies `Nats.Options` (`Nats/Subscription.lean:46`) and `QueuePolicy`
(`Nats/Subscription.lean:29`) in the session. The client then drains each
queued session delivery into the private unbounded `Mailbox` (`Client.lean:402`,
`:494`, `drainSid` at `:2208`), and public `Subscription.next`
(`Client.lean:748`) and `tryNext` consume only that mailbox;
`Client.nextEvent` (`Client.lean:3209`) reports the session's `slowConsumer`
event. The service serving path subscribes through `Client.subscribe`
(`Service.lean:1316`, `:1323`) and reads via `Subscription.next`
(`Service.lean:954`). The private `holdHandoff` helper in `Service.lean`
appears once in the same tree (`Service.lean:635` definition, `:888` call; 1
file, 2 lines), a test-seam helper rather than a public handoff route. Core
`Nats.Options`/queue policy is a core input, not the absent transport
pull/observation boundary: no base public route exposes `Episode.subscribePull`
with caller-supplied `Nats.Options` and `Episode.observeSubscription`/
`SubscriptionObservation` reporting `queued`/`received`/`dropped`/
`slowConsumer`/`slowConsumerReports` with `PullSubscription.take`/`ack`
retained order. The base client and service serving paths hold
not-yet-consumed messages in the unbounded mailbox with no
`SubscriptionObservation` snapshot and no pull `take`/`ack` boundary.

### hf — a faulting bound handler stays scoped and keeps serving while siblings flow

The `hf` selector prints one `HF|<relation>|PASS|…` or `HF|<relation>|FAIL|…`
line per relation and ends with `HF|result|PASS|<n> relations` or
`HF|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a handler
entry, a delivery observation, a flush, a close, or a runtime-loop failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hf'
```

- **Actor:** a test caller driving the public episode delivery surface —
  `Nats.Transport.LeanIn.Dispatch.start`, then two
  `Episode.subscribeWithHandler episode subject handler SubscriptionAffinity.bound`
  subscriptions (A on `dispatch.hf.a`, B on `dispatch.hf.b`) against a
  byte-scripted loopback TCP peer that speaks the NATS handshake and two
  subscriptions; no broker and no external system is contacted.
- **Boundary:** the episode's per-home fault-scoping surface: the public
  subscribe/deliver path plus `Episode.observeSubscription`'s `faults` and
  `lastFault` observation (`SubscriptionObservation` in `Dispatch.lean`), and
  the public `Episode.flush` connection-liveness control.
- **Given:** one controlled loopback listener on an OS-chosen port; the peer
  greets with one `INFO`, answers the handshake `PING` with `PONG`, records
  both subscriptions' `SUB` lines, and sends A's first frame once both
  subscriptions are registered; A's handler is a test seam that parks on a
  per-delivery `ParkGate` and then raises the fixed
  `IO.userError "transport-leanin controlled dispatch fault"` on every message
  it receives; B's handler records every delivered payload in a test-owned log
  and resolves delivery-count milestone cells; each later flush `PING` releases
  the next peer-gated wave (A's second frame, B's first pair, A's third with
  B's second pair, then A's fourth) before its `PONG`; the episode's
  `Config.recovery` disables redial on an established loss; the watchdog is a
  setup bound only.
- **When:** the caller starts the episode and subscribes both bound homes; A's
  first handler enters its gate, the caller releases it to raise the first
  fault and runs public `Episode.flush`; A's second handler entering its gate
  proves the first fault was recorded and the home re-offered, and the caller
  samples `Episode.observeSubscription episode aSid`; a second public flush
  carries B's first two frames while A's second handler is parked before it
  faults, the caller awaits B's two-delivery milestone and samples the A
  observation again; the caller releases A's second gate to raise the second
  fault and runs a third flush carrying A's third frame and B's second pair,
  awaits A's third handler entry and B's four-delivery milestone, and samples
  A's observation; it releases A's third gate to raise the third fault and runs
  a fourth flush carrying A's fourth frame, awaits A's fourth handler entry,
  and samples A's observation; it then releases A's fourth handler, awaits its
  throw, and closes the episode. No frame is written on a sleep or elapsed
  time, and no observation depends on the next handler's fault returning.
- **Then:** each successive observation of A's subscription binds `lastFault` to
  the subscribed A sid with the exact typed fault message and advances the
  fault count one per delivered fault (`faults-typed-and-scoped`); B's recorded
  payloads grow from its first pair to its full four-payload sequence while A's
  observations report the advancing scoped faults (`sibling-flows-during-faults`);
  A's `received` and `delivered` counters advance through `2, 3, 4` across the
  observed faults `1, 2, 3`, showing the home keeps serving after every fault
  (`keep-serving-after-faults`); and all four public `Episode.flush` controls
  complete while A is faulting and its faults keep being recorded, so the
  connection stays live (`connection-stays-live`).

**Why:** a bound handler that faults on every message must report each failure
as one typed fault scoped to its own subscription and home, release that home
once per delivery, and keep serving its next queued message while sibling
subscriptions and the connection's control traffic continue. A handler failure
that stayed unscoped, stranded the home after the first fault, or stalled the
connection would stop A's next delivery (the next observation's `received` or
`delivered` would not advance) or prevent B's deliveries and the public flush
from completing. Sustaining the fault across multiple gated deliveries, with
the next handler parked before it faults, binds each observation to a completed
prior fault and makes a single-fault or stranded-home implementation
observable at the public surface.

**Reachability (`new surface` at `7fd1402`).** The intended external boundary —
the dispatch episode's delivery surface and its per-home fault-scoping paths
(`Episode.subscribeWithHandler`, `Episode.observeSubscription`,
`SubscriptionFault`, and the episode's fault recording) — is absent at
`7fd1402` under any name, so there is no pre-change observation and no red
reconstruction. Base confirmation in the archived `7fd1402`
`packages/transport-leanin` tree found 0 matching lines and 0 files for each of
`observeSubscription`, `SubscriptionFault`, and `subscribeWithHandler`; the
same detector applied to the existing symbol `subscribe` found 27 files and 313
lines, confirming the search detects an existing route. The equivalent boundary
under another name is the preserved shell route's fault reporting: HP3 in
`tests/L4-service.contract.md` records the shell route's fault-once,
drop-tail, and no-answer behavior for a refused queued publication through
`Service.start`, observed via `Responder.nextFault`; the affirmative control is
the service contract driver's `failure` selector, run on the same bytes, which
reported 18 relations passing including the exact scoped handler-fault texts
and publication-fault text, ending `SERVICE|result|PASS|failure` (exit 0). The
dispatch episode's `hf` relations are pinned green on the final bytes.

### hq — queue-group distribution delivers each message once across the group's members

The `hq` selector prints one `HQ|<relation>|PASS|…` or `HQ|<relation>|FAIL|…`
line per relation and ends with `HQ|result|PASS|<n> relations` or
`HQ|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a missing or unpinned broker, a temporary directory or
child-process failure, a member or caller carrier failure, or a carrier
establishment, subscription, close, or publish failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hq'
```

- **Actor:** a test caller starting two dispatch episodes, one per dedicated
  carrier, each subscribing the same subject and queue group via
  `Nats.Transport.LeanIn.Dispatch.Episode.subscribeWithHandler episode subject
  handler SubscriptionAffinity.bound (queueGroup := some "dispatch-hq-group")`
  with recording handlers from
  `NatsTransportLeanInTest.DispatchPeers.recordingGroupHandler`, plus a caller
  client (`Nats.Transport.LeanIn.Connection.startOn` with a `Client` handle for
  `publish`, `Connection.flush` and `Connection.close`)
  publishing 20 ordered messages, all against a real loopback `nats-server`
  2.15.3.
- **Boundary:** the public episode subscribe surface over a real broker; the
  broker's distribution decision is observed through the delivered payloads and
  the broker's debug/trace log, never asserted internally. The two members are
  two episodes with their own connections; no cross-member registry or affinity
  is asserted.
- **Given:** one freshly started loopback broker on a `127.0.0.1` wildcard port
  with its debug/trace log in a temporary directory; member A and member B each
  start an episode on their own dedicated carrier loop and subscribe the shared
  subject `dispatch.hq.subject` with the one queue group
  `dispatch-hq-group` through the public `subscribeWithHandler` route, each also
  subscribing a distinct marker subject (`dispatch.hq.member.a`,
  `dispatch.hq.member.b`) on the same connection so the traced `SUB` rows bind
  to each member's own connection, and flushing so the broker has parsed both
  subscriptions; the caller client starts on a third dedicated carrier loop;
  the payload sequence is `["hq-1", …, "hq-20"]`; every episode disables redial
  on an established loss; watchdogs are setup bounds only.
- **When:** the caller client publishes the 20 ordered payloads in order and
  flushes, then closes; the driver waits bounded for the union of the two
  members' recorded deliveries to cover all 20 payloads, samples both recorded
  sequences, closes both episodes through public `Episode.close` and awaits
  `Episode.waitClosed`, then reads the broker's trace log once and parses its
  `SUB` rows bound to the accepted connection ids.
- **Then:** the union of the two members' delivered payload sequences covers
  all 20 sent payloads with no duplicates, omissions, or unexpected payloads
  (`group-distribution-exactly-once`); each member's own delivered sequence is
  a subsequence of the sent order, preserving per-member order with no
  cross-member order claimed (`per-member-order-preserved`); and the broker
  trace holds exactly one `SUB` for the shared subject on each member's own
  connection, each carrying the queue group token, on distinct connections
  bound through the two marker subjects' `SUB` rows
  (`group-on-both-members-subs`). The exactly-once union is the near-miss
  control: a duplicate delivery or a lost message fails it. The broker chooses
  the member per message, so the per-member split may vary from run to run; the
  relations do not depend on the split. Pacing is publish-gated: the driver
  publishes the ordered messages and waits bounded for the union to complete,
  with no sleeps in the delivery pacing, and a bounded delivery wait's expiry
  leaves the sampled sequences judged by the relation rather than failing
  setup.

**Why:** two dispatch episodes that subscribe the same subject under one queue
group ask the broker to distribute each published message to exactly one
member. A subscription path that dropped the queue-group token, registered a
member twice, or lost or duplicated a delivery across the two connections would
break the exactly-once union or per-member order, while a missing group token
would show on the broker's own traced `SUB` rows. Binding the union and order
to the members' delivered payload sequences, and the `SUB` rows to both
members' connections and the group token, makes distribution observable at the
public episode surface over a real broker without asserting broker internals.
Both members receive at least one delivery across the repeated runs, so the
exactly-once union is not satisfied by a single member receiving everything.

**Reachability (`new surface` at `7fd1402`).** The intended external boundary —
the dispatch episode's subscribe surface with queue-group distribution
(`Episode.subscribeWithHandler` and `Dispatch.start`) — is absent at `7fd1402`
under any name, so there is no pre-change observation and no red
reconstruction. Base confirmation in the archived `7fd1402`
`packages/transport-leanin` tree found 0 matching lines and 0 files for each of
`subscribeWithHandler` and `Dispatch.start`, and 0 dispatch module paths; the
same detector applied to the existing symbol `subscribe` found 27 files and 313
lines, confirming the search detects an existing route. The equivalent
boundaries under another name are the `machine` selector's queue-group `SUB`
topology over the service routes (`Service.startMachineQueueGroup`, whose
`SERVICE|capability-topology` relation records `SUB <subject> <group>` per
connection) and the client `tcp` selector's grouped delivery. The affirmative
control is the service contract driver's `machine` selector, run on the same
bytes, which reported 13 PASS rows ending `SERVICE|result|PASS|machine` (exit
0), including `SERVICE|capability-topology|PASS` with two `SUB` rows carrying
`transport-leanin-capability` on distinct connections 7 and 8. The dispatch
episode's `hq` relations are pinned green on the final bytes.

### hd — an end-to-end pipelined publish stream is delivered in exact publish order

The `hd` selector prints one `HD|<relation>|PASS|…` or `HD|<relation>|FAIL|…`
line per relation and ends with `HD|result|PASS|<n> relations` or
`HD|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a missing or unpinned broker, a temporary directory or
child-process failure, a carrier establishment, subscription, flush, publish,
or close failure).

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hd'
```

- **Actor:** a test caller starting one dispatch episode over a real loopback
  `nats-server` 2.15.3, subscribing one subject (`dispatch.hd.subject`)
  through `Nats.Transport.LeanIn.Dispatch.Episode.subscribeWithHandler
  episode subject handler SubscriptionAffinity.bound` with a recording handler
  from `NatsTransportLeanInTest.DispatchPeers.recordingGroupHandler`, and a
  caller client (`Nats.Transport.LeanIn.Connection.startOn` with a `Client`
  handle for `publish`, `Connection.flush` and `Connection.close`) publishing
  N = 50 sequence-numbered payloads (`"hd-1"` through
  `"hd-50"`) pipelined with no flush between publishes and one final flush.
- **Boundary:** the public episode subscribe/publish surface over a real
  broker; the ordering is observed through the subscription's recording
  handler and never asserted internally. The broker's own dispatch and the
  episode's read composition are not inspected; the handler's recorded payload
  sequence is the only delivery observation.
- **Given:** one freshly started loopback broker on a `127.0.0.1` wildcard port
  with its debug/trace log in a temporary directory; the episode runs on a
  dedicated carrier loop and subscribes `dispatch.hd.subject` through the
  public bound-handler route, then flushes so the broker has parsed the `SUB`
  before the caller starts; the caller client runs on a second dedicated
  carrier loop; the episode disables redial on an established loss; watchdogs
  are setup bounds only.
- **When:** the caller client submits all 50 publishes in order without an
  intervening flush and issues one final flush, then closes; the driver waits
  bounded for the recording to complete (the handler resolves its completion
  promise once the recorded count reaches 50). After the 50th recording the
  driver closes the delivery path before sampling: it calls public
  `Episode.unsubscribe` for the subscription's sid and awaits its completion
  (the withdrawn home accepts no further delivery), awaits the completing
  handler's return and acknowledgement, and only then samples the recorded
  payloads and asserts the relations; the post-unsubscribe
  `Episode.observeSubscription` result is noted in the relation detail and not
  asserted on. The driver then closes the episode through public
  `Episode.close` and awaits `Episode.waitClosed`.
- **Then:** the delivered sequence equals the sent sequence exactly — the
  handler's recorded payloads equal `["hd-1", …, "hd-50"]` in publish order,
  with both operands bound to this subscription's recording
  (`end-to-end-order-preserved`); and each sent payload appears exactly once
  across the recording, with no missing, duplicated or unexpected payload
  (`exactly-once-delivery`). The exact-sequence equality is the near-miss
  control: any reordering, loss, or duplication fails it. Pacing is
  publish-gated: the caller pipelines all 50 publishes and flushes once, and
  the driver's bounded delivery wait only bounds the wait; no sleep paces a
  frame, and a bounded wait's expiry leaves the recorded sequence judged by the
  relations rather than failing setup.

**Why:** the ordered path carries every published message through one
persistent serial reader whose outcomes the owner drains oldest-first,
`Session.feed` wire-order processing with partial-frame retention, core-queue
head-only offers, the one-in-flight bound home, and ack/re-offer, with no
second queue or reordering point. A pipeline of 50 publishes followed by one
flush puts the whole run of frames through that read composition under broker
load; comparing the bound handler's recorded sequence with the sent sequence
makes any reordering, loss, or duplication observable at the public delivery
surface.

**Reachability (`new surface` at `7fd1402`).** The intended external boundary —
the dispatch episode's subscribe surface with the bound-handler delivery
surface (`Episode.subscribeWithHandler` and `Dispatch.start`) — is absent at
`7fd1402` under any name, so there is no pre-change observation and no red
reconstruction. Base confirmation in the archived `7fd1402`
`packages/transport-leanin` tree found 0 matching files and 0 matching lines
for each of `subscribeWithHandler` and `Dispatch.start`; the same detector
applied to the existing symbol `subscribe` found 27 files and 313 lines,
confirming the search detects an existing route. The equivalent boundary under
another name is the client `tcp` selector's per-subscription delivery
observations over the shell route (`Client.subscribe`'s own mailbox FIFO and
broker `MSG` trace rows in `tests/L2-client-tcp.contract.md`); the affirmative
control is the client contract driver's `tcp` selector, run on the same bytes,
which exited 0 with 21 `|PASS|` rows (20 relations plus the result row) ending
`CLIENT|result|PASS|tcp`, including the `c5-own-mailbox-fifo` relation's
per-subscription delivery order. The dispatch episode's `hd` relations are
pinned green on the final bytes.

### hoff — the bounded data/control handoff refuses full and sealed offers, charges takes in-flight, and settles its drain predicate

The `hoff` selector runs the offer, in-flight, drain, owner-route and destroy
scenarios and prints one `HOFF|<relation>|PASS|…` or
`HOFF|<relation>|FAIL|…` line per relation and ends with
`HOFF|result|PASS|<n> relations` or `HOFF|result|FAIL|<failed> of <n> relations
failed`; the `hoff-owner` and `hoff-destroy` selectors run their single
corresponding scenario with the same `HOFF|` report format. Each exits `0` when
every relation holds, `1` when a relation fails, and `2` when the run could not
reach its observations (a setup failure before the scenario operations run).
The driver contacts no network, broker, external service, filesystem or real
clock: it runs its scenario body on an in-process single-worker LeanIn
`Sched.Executor` under `Runtime.withCarrierLoop` and `Runtime.runOn`, supplies
test-owned `LeanIn.Runtime.LaneHandoff.WakeTarget` routes (recording owner
pushes with no-op fallbacks; the owner-wake target records and executes each
wake item with `Task.Item.fireWith 0`), and drives only the public
`Nats.Transport.LeanIn.Dispatch.Handoff (α γ)` operations and their typed
`LeanIn.Runtime.LaneHandoff` results and read-only counts.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hoff'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hoff-owner'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch hoff-destroy'
```

### hoff-offer — full and sealed offers refuse or park with their typed outcome

- **Actor:** a dispatch library consumer calling the public
  `Nats.Transport.LeanIn.Dispatch.Handoff` offer operations.
- **Boundary:** the public `Handoff` surface (`Handoff.new`,
  `Handoff.attachOwner`, `Handoff.tryOffer`, `Handoff.offer`,
  `Handoff.tryOfferControl`, `Handoff.offerControl`,
  `Handoff.takeDataBatch`, `Handoff.sealData`, `Handoff.sealControl`). The
  driver observes the typed `OfferOutcome` and `BatchOutcome` constructors and
  the public read-only counts; it never reads the underlying queue, its private
  state, a source search, or printed error text.
- **Given:** a fresh `Handoff String String` with data capacity 1 and control
  capacity 1, with the test owner wake target attached once; for the blocking
  offer a fresh capacity-1 data handoff with its owner target attached; for
  the sealed blocking offers a fresh capacity-1 handoff with both admission
  cuts sealed and its owner target attached.
- **When:** offer `"d1"` with `tryOffer`; try `"d2"` into the full data ring;
  offer `"c1"` with `tryOfferControl`; try `"c2"` into the full control ring;
  call `sealData` and then try `"d3"`; call `sealControl` and then try `"c3"`;
  on the fresh handoff seed `"d1"` with `tryOffer`, start a blocking
  `Handoff.offer` of `"d2"` as a spawned task on the runtime, wait for the
  post-submission signal that fires only after the offer step has entered and
  parked or returned, confirm the blocking offer is still pending, free room with
  `Handoff.takeDataBatch 1`, await the blocking offer outcome and take the
  queued `"d2"` with another `Handoff.takeDataBatch 1`; on the sealed fresh
  handoff call blocking `Handoff.offer` and `Handoff.offerControl` and await
  their outcomes.
- **Then:** the typed `OfferOutcome` for the full data and full control calls
  is `.full` (`offer-data-full-refused`, `offer-control-full-refused`), and the
  initial offers are `.accepted` (`offer-data-accepted`,
  `offer-control-accepted`); the calls after `sealData` and `sealControl` are
  `.closed` (`sealed-data-offer-closed`, `sealed-control-offer-closed`). The
  blocking data offer is pending before the take, the first take returns
  `.batch ["d1"]`, and the blocking offer settles `.accepted` (never `.full`)
  only after that take (`blocking-offer-parked-until-take`,
  `blocking-offer-resumes-accepted`), with `"d2"` returned by the next
  `takeDataBatch 1` as `.batch ["d2"]` (`blocking-offer-queues-taken-item`).
  Blocking `offer` and `offerControl` on the sealed lane return `.closed` and
  enqueue nothing, with data and control counts remaining 0
  (`sealed-blocking-offer-closed`, `sealed-blocking-control-offer-closed`,
  `sealed-blocking-offers-enqueue-nothing`). Every relation binds the observed
  constructor and payload to the lane and inputs it was driven with by
  constructor equality, never printed text.

**Why:** the handoff's admission result distinguishes an accepted borrow, a
full ring that refuses a non-blocking offer, and a sealed cut that refuses
both offer forms; a blocking producer must park on the full ring and settle
only when a take frees a slot, while a sealed lane must settle `.closed`
without retaining the item. Binding the constructor to the driven lane and
item makes a refusal reported as acceptance, a blocking offer that returns
early, or a sealed offer that enqueues observable at the public handoff
surface.

### hoff-inflight — takes charge in-flight and `settleInFlight` restores the accounting

- **Actor:** a dispatch library consumer acting as the handoff's owner.
- **Boundary:** the public `Handoff` surface (`Handoff.tryOffer`,
  `Handoff.tryOfferControl`, `Handoff.takeDataBatch`, `Handoff.takeControl`,
  `Handoff.settleInFlight`, `Handoff.inFlight`, `Handoff.dataCount`,
  `Handoff.controlCount`). The driver observes the typed take outcomes and the
  public read-only counts; it never reads the underlying queue or private
  state.
- **Given:** a fresh `Handoff String String` with data capacity 2 and control
  capacity 2, with the test owner wake target attached once.
- **When:** offer data `"d1"` and control `"c1"` with `tryOffer` and
  `tryOfferControl` (no further offers are issued after enqueueing); read
  `inFlight`, `dataCount` and `controlCount`; call `takeDataBatch 1` and
  `takeControl`; read `inFlight`, `dataCount` and `controlCount`; call
  `settleInFlight 1`, then `settleInFlight 1`, then `settleInFlight 1` again,
  reading `inFlight` after each; read final `dataCount` and `controlCount`.
- **Then:** the offers are `.accepted`, `takeDataBatch 1` returns
  `.batch ["d1"]` and `takeControl` returns `.item "c1"`
  (`inflight-takes-return-items`); after the takes `inFlight` equals 2 with
  data and control counts 0, from before-take counts 1 and 1 and in-flight 0
  (`inflight-takes-charge-two`); the first `settleInFlight 1` returns 1 with
  the observed `inFlight` equal to that remaining count
  (`inflight-first-settle-returns-one`), the second returns 0 with `inFlight`
  0 (`inflight-second-settle-returns-zero`), and the third returns 0 with
  `inFlight` remaining 0 and no negative or leaked count
  (`inflight-extra-settle-stays-zero`); the settled state has data and control
  counts 0 and in-flight 0 (`inflight-settled-state-empty`). Each
  `settleInFlight` return is bound to the `inFlight` snapshot observed before
  and after it. Capacity restoration is observed by `hoff-offer`'s
  blocked-offer-then-take relation; no assertion claims `settleInFlight`
  changes a ring's admission cut or capacity.

**Why:** an owner take charges the taken data batch or control item to the
handoff's in-flight count so those items remain accounted until the owner
settles them; settling restores the accounting without dropping payloads or
going negative. A take that failed to charge, a settlement that miscounted or
underflowed, or a leaked in-flight count would leave the drain predicate
unreachable or report a remaining count inconsistent with the observed
snapshot, all visible at the public handoff surface.

### hoff-drain — `drainSettled` holds only with both cuts sealed and all counts empty

- **Actor:** a dispatch library consumer acting as the handoff's owner.
- **Boundary:** the public `Handoff` surface (`Handoff.drainSettled`,
  `Handoff.finish`, `Handoff.phase`, `Handoff.sealData`,
  `Handoff.sealControl`, `Handoff.tryOffer`, `Handoff.tryOfferControl`,
  `Handoff.takeDataBatch`, `Handoff.settleInFlight`, `Handoff.dataCount`,
  `Handoff.controlCount`, `Handoff.inFlight`). The driver observes the typed
  finish outcome, close phase, drain predicate and public read-only counts; it
  never reads the underlying queue or private state.
- **Given:** a fresh `Handoff String String` with data capacity 1 and control
  capacity 1 and its test owner wake target attached once for each isolated
  sole-blocker condition, plus a fresh handoff for the all-satisfied path.
- **When/Then, each case on its own fresh handoff with every observed count,
  seal probe, drain predicate and finish/phase constructor bound in the same
  run:** (a) with only `sealControl` called, `tryOfferControl` returns
  `.closed`, both counts and in-flight are 0, `drainSettled` is `false` and
  `finish` is `.notSealed` — the data cut is the sole blocker
  (`drain-data-cut-open-sole-blocker`); (b) with only `sealData` called,
  `tryOffer` returns `.closed`, both counts and in-flight are 0,
  `drainSettled` is `false` and `finish` is `.notSealed` — the control cut is
  the sole blocker (`drain-control-cut-open-sole-blocker`); (c) with data
  `"d1"` queued before both seals, both sealed probes return `.closed`,
  `dataCount` is 1, `controlCount` 0, `inFlight` 0, `drainSettled` is `false`
  and `finish` is `.blocked` — the queued data item is the sole blocker
  (`drain-data-count-sole-blocker`); (d) with control `"c1"` queued before both
  seals, both sealed probes return `.closed`, `dataCount` is 0,
  `controlCount` 1, `inFlight` 0, `drainSettled` is `false` and `finish` is
  `.blocked` — the queued control item is the sole blocker
  (`drain-control-count-sole-blocker`); (e) with data `"d1"` queued, both cuts
  sealed and `takeDataBatch 1` returning `.batch ["d1"]`, both counts are 0,
  `inFlight` is 1, `drainSettled` is `false` and `finish` is `.blocked` — the
  single in-flight item is the sole blocker (`drain-inflight-sole-blocker`).
  (f) On the fresh all-satisfied handoff, after queueing data, sealing both
  cuts and settling the taken item, `drainSettled` is `true` with `phase`
  `.closing` and all counts and in-flight 0
  (`drain-settled-phase-closing`), `finish` returns `.settled` and `phase`
  becomes `.closed` with all counts 0 (`drain-finish-settled-closes-phase`),
  and a repeat `drainSettled` read remains `true`
  (`drain-settled-repeat-read`). `drainSettled` alone does not close the
  handoff; `finish` is the closing operation.

**Why:** `drainSettled` and `finish` decide whether the handoff may close:
both admission cuts must be sealed, both rings must be empty, and every
owner-taken item must be settled. Isolating each condition as the sole blocker
on a fresh handoff ties every `false` to that exact condition and proves the
seals by public offer probes; a predicate that ignored an open cut, a queued
item or in-flight work, a `finish` that reported `.settled` while blocked, or a
drain predicate that closed the handoff prematurely would fail one of the
isolated relations.

### hoff-owner — attach refuses a missing route and owner readiness is typed

- **Actor:** a dispatch library consumer acting as the handoff owner with a
  test-owned `WakeTarget`.
- **Boundary:** the public `Handoff` surface (`Handoff.new`,
  `Handoff.attachOwner`, `Handoff.tryOffer`, `Handoff.takeDataBatch`,
  `Handoff.settleInFlight`, `Handoff.sealData`, `Handoff.sealControl`,
  `Handoff.awaitOwner`, `Handoff.destroy`, `Handoff.phase`) and the
  `LeanIn.Runtime.LaneHandoff.WakeTarget` route the owner supplies; no private
  queue or `Mpsc` state is read.
- **Given:** one fresh capacity-1 handoff for the invalid-route probe and one
  fresh capacity-1 handoff for the valid route; the invalid target has
  `ownerPush = none`; the valid target's `ownerPush` records the wake, executes
  its item with `Task.Item.fireWith 0` and returns `.accepted`, while its
  fallback increments a counter that must stay zero; a distinct second valid
  target has its own push and fallback counters; the owner-await task runs on
  the carrier loop and signals after its step has armed and parked.
- **When:** attach the invalid target; probe the handoff with `tryOffer` and
  `takeDataBatch 1`; attach the first valid target once and then attempt to
  attach the distinct second target; start `awaitOwner`, wait for its
  post-submission signal, offer one data item, await `.work`, take and settle
  that item, seal both cuts, await `awaitOwner` again, call `destroy`, and
  await `awaitOwner` once more.
- **Then:** the invalid attach is refused with a typed `IO.Error` and the
  handoff remains usable, accepting and taking the probe item
  (`attach-refuses-missing-owner-route`); the first valid attach succeeds,
  the distinct second attach is refused with a typed `IO.Error`, and neither
  target's push nor fallback has run yet (`attach-refuses-second-target`); the
  offer is `.accepted`, `awaitOwner` returns `.work`, the first target's strict
  `ownerPush` was invoked exactly once, the second target's push count is zero,
  and both fallback counters are zero (`owner-wake-resumes-work-strict`); after
  the taken item is settled and both cuts are sealed, `awaitOwner` returns
  `.sealed` with the second target's push count and both fallback counters
  still zero (`owner-await-sealed-after-drain`); after `destroy`, `awaitOwner`
  returns `.closed` with `phase` `.closed`, the second target's push count and
  both fallback counters still zero (`owner-await-closed-after-destroy`).
  Constructors and both targets' route counters are bound by equality, never
  printed text.

**Why:** the handoff's owner wake route is strict: it refuses a target without
an owner push and a duplicate attach, accepts only the first recorded route
without swapping in the rejected second target or falling back, and reports
owner readiness as the typed `.work`, `.sealed` or `.closed` outcome matching
queue state and phase. Distinct second-target push and fallback counters show
the rejected route is never installed: a target without a push being accepted,
a duplicate attach that swapped the second target before refusing, a fallback
wake, or an owner wake that reported the wrong readiness would fail one of the
typed returns and route counters at the public handoff surface.

### hoff-destroy — destroy closes admission, releases residual payloads, and settles parked producers

- **Actor:** a dispatch library consumer acting as the handoff owner.
- **Boundary:** the public `Handoff` surface (`Handoff.new`,
  `Handoff.tryOffer`, `Handoff.tryOfferControl`, `Handoff.offer`,
  `Handoff.takeDataBatch`, `Handoff.takeControl`, `Handoff.destroy`,
  `Handoff.phase`, `Handoff.dataCount`, `Handoff.controlCount`) with a
  test-owned owner wake target attached once; no private queue state is read.
- **Given:** a fresh capacity-1 data/control handoff with a queued data item
  and a queued control item, and a blocking `Handoff.offer` spawned on the
  full data ring with a post-submission signal confirming the offer is parked,
  with data and control counts both 1 before destroy.
- **When:** call `destroy`; read `phase`, `dataCount` and `controlCount`; call
  `tryOffer` and `tryOfferControl` again and read the counts; call
  `takeDataBatch 1` and `takeControl`; await the parked producer; call
  `destroy` a second time and read `phase` and the counts.
- **Then:** `destroy` moves `phase` to `.closed` and subsequent data and
  control offers return `.closed` while both counts remain 0
  (`destroy-refuses-new-offers-and-empty-counts`); the residual counts are 0
  and both takes observe `.closed` (`destroy-takes-observe-closed`); the
  producer was pending before destroy and settles `.closed`
  (`destroy-settles-parked-offer-closed`); and the second `destroy` succeeds
  idempotently with `phase` `.closed` and both counts 0
  (`destroy-idempotent-closed`). Every constructor and count is bound by value
  equality, never printed text.

**Why:** `destroy` is the terminal close that releases residual accepted items
and wakes parked producers with `.closed`, after which offers and takes must
observe closure and repeated destruction must be harmless. A destroy that left
queued counts, admitted a later offer, left a parked producer parked, or failed
on repetition would strand accepted payloads or producers; the typed outcomes
and public counts expose each outcome.

**Reachability (`new surface` at
`9741d244888c7fb2ca4c12dcf5a937243497279c`).** The intended external boundary
— the public `Nats.Transport.LeanIn.Dispatch.Handoff (α γ)` surface and its
operations — is genuinely absent at that base under any name, so there is no
pre-change observation and no reconstructed cut. The base observation uses one
detector, a literal declaration search over the isolated base package source
tree, with the absence evidence, the detector-validity control and the
equivalent-exposure check named separately.

Absence evidence (search detector over the extracted base package source):

```sh
BASE=$(mktemp -d)
git archive 9741d244888c7fb2ca4c12dcf5a937243497279c packages/transport-leanin/NatsTransport | tar -x -C "$BASE"
( cd "$BASE" && for term in 'def Handoff' 'namespace Handoff' 'structure Handoff' 'Handoff.new' 'def tryOffer' 'def takeDataBatch' 'def takeControl' 'def settleInFlight' 'def drainSettled' 'LaneHandoff' 'attachOwner' 'awaitOwner' 'destroy'; do printf '%s=' "$term"; grep -RIn -- "$term" packages/transport-leanin/NatsTransport | wc -l; done )
```

Observed output (extraction and loop exit `0`):

```text
def Handoff=0
namespace Handoff=0
structure Handoff=0
Handoff.new=0
def tryOffer=0
def takeDataBatch=0
def takeControl=0
def settleInFlight=0
def drainSettled=0
LaneHandoff=0
attachOwner=0
awaitOwner=0
destroy=0
```

Each term also has 0 matching files over the same tree. The handoff surface
including the `hoff-owner` and `hoff-destroy` operations (`attachOwner`,
`awaitOwner`, `destroy`) is absent under any name, so their extension scenarios
carry the same `new surface` classification with no cut.

Detector-validity control (same search detector and same base tree, finding
retained public declarations):

```sh
( cd "$BASE" && grep -RInE 'def Episode|def startWithHooks|def subscribeWithHandler|def waitClosed' packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean )
```

Observed output (exit `0`):

```text
packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean:2331:def Episode : Type := (episodeSpec).ty
packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean:2515:def startWithHooks {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean:2579:def subscribeWithHandler (episode : Episode) (subject : String)
packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean:2703:def waitClosed (episode : Episode) : LeanIn.Task.EAsync Error ExitCause := do
```

The control finds `def Episode`, `def startWithHooks`,
`def subscribeWithHandler` and `def waitClosed` in `Dispatch.lean`, proving the
same detector sees retained code.

Equivalent-exposure check (same search detector and same base tree, over the
handoff names and verbs):

```sh
( cd "$BASE" && grep -RInE 'Handoff|takeDataBatch|takeControl|settleInFlight|drainSettled' packages/transport-leanin/NatsTransport || true )
```

Observed output (1 file, 2 lines):

```text
packages/transport-leanin/NatsTransport/LeanIn/Service.lean:323:private def holdHandoff (handoffHold : Bool) (clock : LeanIn.Runtime.Clock) :
packages/transport-leanin/NatsTransport/LeanIn/Service.lean:948:  holdHandoff handoffHold clock
```

The equivalent-exposure search finds no public handoff declaration or handoff
verb; the only hits are the private `holdHandoff` helper in `Service.lean` (its
definition at `:323` and call at `:948`; 1 file and 2 lines for
`grep -RIn -- holdHandoff`), which gates a service test seam on
`NATS_LEANIN_SERVICE_HANDOFF_TEST_GATE` and is not a public handoff route.

Base public surface facts (same search detector and same base tree):
`Dispatch.lean` at this base defines public `Episode` (`:2331`) and
`PullSubscription` (`:2377`) with `Episode.subscribeWithHandler` (`:2579`),
`Episode.subscribePull` (`:2593`), `Episode.unsubscribeWith` and
`Episode.unsubscribe` (`:2626`, `:2634`), `Episode.observeSubscription`
(`:2643`), `Episode.publish` (`:2661`), `Episode.flush` (`:2685`),
`Episode.close` (`:2693`), `Episode.waitClosed` (`:2703`), and
`PullSubscription.take` (`:2407`), `PullSubscription.ack` (`:2442`),
`PullSubscription.unsubscribe` (`:2714`). `SubscriptionObservation` (`:338`)
reports `sid`, `queued`, `blocked`, `received`, `delivered`, `dropped`,
`slowConsumer`, `slowConsumerReports`, `inFlight` (`:347`), `faults` and
`lastFault`; its `inFlight` is the subscription home's `Bool` flag for one
unacknowledged delivery, not an owner-taken lane count. This base surface has
no typed full/closed offer outcome, no owner-taken in-flight count, no
`drainSettled`, and no owner-route or `destroy` operation; the base
`Task.Sync.Channel` and mutex machinery is private, not a public boundary.
LeanIn v0.22.1's `LaneHandoff.Mpsc` exists in the pinned dependency at base,
but it is the upstream primitive rather than this dispatch surface. Every
absence term is zero and no equivalent public handoff boundary appears, so the
classification remains `new surface`.

### shared — a shared subscription delivers every sent message once and stays live through flush and close

The `shared` selector prints one `SHARED|<relation>|PASS|…` or
`SHARED|<relation>|FAIL|…` line per relation and ends with
`SHARED|result|PASS|<n> relations` or
`SHARED|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a setup failure before the scenario operations run). No
broker or external network is contacted: the driver pairs one dedicated
carrier-loop episode with an in-process scripted loopback TCP peer that greets
with `INFO`, answers the handshake `PING` with `PONG`, and on the observed
`SUB` line for the shared subject writes the six sequence-numbered `MSG`
frames for that sid.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch shared'
```

- **Actor:** a dispatch library consumer using
  `Episode.subscribeWithHandler` with `SubscriptionAffinity.shared` against a
  controlled scripted loopback TCP peer.
- **Boundary:** the public `Nats.Transport.LeanIn.Dispatch` startup and
  episode surface (`Dispatch.start`, `Episode.subscribeWithHandler` with
  `.shared`, `Episode.flush`, `Episode.observeSubscription`,
  `Episode.close`, `Episode.waitClosed`) and the handler invocation; never the
  connection engine's private handler or queue state.
- **Given:** a controlled in-process loopback TCP peer that records the shared
  subject's `SUB` sid and on that observed `SUB` event writes N = 6
  sequence-numbered `MSG` frames (`"shared-1"` through `"shared-6"`) for the
  sid; the caller starts one episode with `Config.recovery` disabling redial on
  an established loss, subscribes one subject with
  `SubscriptionAffinity.shared` and default `Nats.Options` using a test-owned
  recording handler that appends each delivered payload under a test-owned
  `Std.Mutex (List String)` and resolves a test-owned `Task.Join` completion
  cell at N; no broker or external system is contacted; the bounded delivery
  wait and observation re-read expiry leave the recorded and observed samples
  to be judged by the relations, never by a setup-only failure.
- **When:** the caller subscribes the shared subject with the recording
  handler, waits boundedly for the completion cell (expiry leaves the later
  final sample judged by the relation), issues a public `Episode.flush` and
  awaits it, re-reads `Episode.observeSubscription episode sid` boundedly for
  the subscribed sid until the observation shows
  `received = 6`, `delivered = 6`, `dropped = 0`, `queued = 0`, calls public
  `Episode.close` and `Episode.waitClosed`, and only after close reads the
  final recorded payload multiset.
- **Then:** the final recorded payload snapshot, taken after close and
  quiescence, equals the sent six payloads as an exact multiset — every sent
  payload occurs exactly once, with no duplicate, lost or unexpected payload,
  while delivery order is not promised for `.shared` and is not asserted
  (`shared-delivery-multiset-equals-sent`); `Episode.observeSubscription` for
  the subscribed sid reports `received = 6`, `delivered = 6`, `dropped = 0`,
  `queued = 0` with the observation bound to that sid
  (`shared-observation-counts`); the public `Episode.flush` completes
  (`shared-flush-completes`); and public `Episode.close` followed by
  `Episode.waitClosed` returns `ExitCause.bodyEnded`
  (`shared-close-body-ended`). Relations bind the final recorded payloads and
  observation fields to the sent set and the subscribed sid by value equality,
  not printed text.

**Why:** a shared-affinity subscription is stateless and served by a
non-blocking handler child over the connection's worker, which promises neither
per-subscription order nor a per-subscription mailbox; it must still deliver
every message once
without loss or duplication, keep the connection live for flush, report its
delivered accounting under the subscribed sid, and close with the clean body
end. Taking the final recorder snapshot only after flush, quiescent counts and
close binds the exact-once claim to the final delivered set rather than an
early sixth-entry sample; a shared delivery path that drops the head,
duplicates a delivery, leaves the delivery unacknowledged so the observation's
delivered count stays short, or breaks the connection would fail one of the
four relations at the public episode surface.

**Reachability (`red` via case-scoped reconstruction at
`bc9f8811d00932cc0d1dc45e64dbbb6d1a9b9ac3`).** The public `.shared` affinity
and the old shared mailbox delivery path both exist at
`bc9f8811d00932cc0d1dc45e64dbbb6d1a9b9ac3`, so an uncut run of the same
contract bytes at that revision passes and is vacuous rather than a red. The
red is taken from an isolated `git archive` copy of that revision in a
temporary directory outside the repository. Only the old `.shared` offer
branch in `offerOne` was cut — replacing the branch that offered through
`worker.slot` and `worker.mailbox` and dequeued the shared head with:

```lean
| .shared => pure (engine, false)
```

leaving every other mechanism intact. The reconstructed copy is evidence for
the red only and is not a live regression guard; no reconstructed cut exists in
the repository.

At `bc9f8811d00932cc0d1dc45e64dbbb6d1a9b9ac3` the uncut revision must pass
vacuously: the same `shared` selector bytes build and exit `0` with
`SHARED|result|PASS|4 relations`.

On the reconstructed cut copy the build must exit `0` and the `shared`
selector's own `Then` must fail deterministically with exit `1` (`2 of 4
relations failed`: the final recorded multiset snapshot after close is empty
and the observation's delivered count is 0 with queued 6, while the flush and
close relations still pass; no setup or watchdog failure line). On that
reconstructed copy every existing dispatch and service selector must exit `0`
with no `FAIL` row (no existing selector uses `.shared`), so the cut is inert
on the existing contracts.

### WC5 — the worker connection engine replaces the retired scaffolding in the owned sources

The `worker-source` selector reads the package-relative source files
`NatsTransport/LeanIn/Service.lean`, `NatsTransport/LeanIn/Connection.lean`,
`NatsTransport/LeanIn/Client.lean` and `NatsTransport/LeanIn/Dispatch.lean` as
UTF-8 text and checks literal
occurrence counts; it contacts no broker, network, peer, clock or runtime state.
It prints one `WORKER-SOURCE|<relation>|PASS|…` or
`WORKER-SOURCE|<relation>|FAIL|…` line per relation and ends with
`WORKER-SOURCE|result|PASS|9 relations` or
`WORKER-SOURCE|result|FAIL|<failed> of 9 relations failed`. It exits `0` when
every relation holds, `1` when a relation fails, and `2` when a required source
file cannot be read.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch worker-source'
```

- **Actor:** a source-conformance reader/test over the package source tree.
- **Boundary:** the four owned source files `NatsTransport/LeanIn/Service.lean`,
  `NatsTransport/LeanIn/Connection.lean`, `NatsTransport/LeanIn/Client.lean` and
  `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text relative to the package
  root (`packages/transport-leanin`); no runtime state, broker, peer, clock or
  network is used. No mock is needed: one literal-occurrence detector
  (`text.splitOn needle` occurrences, case-sensitive) runs over all four files
  in the same invocation.
- **Given:** the four source files exist at the package-relative paths; the
  absence token sets and retained-anchor sets are the fixed literals below.
- **When:** the selector reads all four files and computes every absence and
  retained-anchor count in one run.
- **Then (9 relations):** `Service.lean` has zero occurrences of each of
  `Sched.Executor.new`, `CarrierLoop.new`, `ServiceHandlerPool`,
  `ResponderTeardown`, `Dispatch.startWithHooks` and `Episode`
  (`service-route-scaffolding-absent`); `Client.lean` has zero occurrences of
  each of `Channel.connect`, `Mailbox`, `OwnerCommand`, `OwnerEvent`, `ReplayCell`
  and `private structure Engine` (`client-old-engine-absent`); `Client.lean`
  has zero occurrences of each of `def start (`, `def startWithFetchClock (config`
  and `def startWithRecoveryClock (config` (`client-start-retired`);
  `Dispatch.lean` has zero occurrences of each of `ExternalWorker`, `ParkedLane`,
  `SharedPool`, `ensureSharedPool`, `stopSharedPool`, `readyWorkerIndex`,
  `sharedTeardown`, `takeWorkerCleanupFailure`, `takeWorkerCleanupFaults` and
  `armWorkerCleanupFailure` (`dispatch-worker-pool-absent`); `Dispatch.lean` has
  zero occurrences of each of `HandlerMailbox`, `HandlerMailboxState`,
  `handlerMailboxWorkerLoop`, `Task.Sync.Channel`, `Std.Condvar`, `wakeOwnerSlot`,
  `wakeReturnOwner`, `slot : Std.Mutex (Option Nats.Msg)`,
  `slot : Std.Mutex (Option SharedOffer)`, `PinnedClient.transport` and
  `Channel.connect` (`dispatch-channel-mailbox-dial-absent`); every one of
  `namespace Nats.Transport.LeanIn.Dispatch`, `def Handoff`, `def Episode`,
  `namespace Episode`, `def waitClosed (episode : Episode)`, `def PullSubscription`
  and `namespace PullSubscription` occurs positively in `Dispatch.lean`
  (`retained-dispatch-facade-anchors-present`); every one of
  `namespace Service`, `Service.start` and
  `Nats.Service.Session.step` occurs positively in `Service.lean`
  (`retained-service-route-anchors-present`); every one of
  `namespace Nats.Transport.LeanIn`, `def close (client : Client)` and
  `def request (client : Client)` occurs positively in `Client.lean`
  (`retained-client-public-anchors-present`); every one of
  `namespace Nats.Transport.LeanIn`,
  `def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)`, `namespace Testing`,
  `def startWithFetchClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)`,
  `def startWithRecoveryClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)`,
  `def verifyWorker`, `def closeAll` and `def drainAll` occurs positively in
  `Connection.lean`, `def client (connection : Connection)` occurs positively
  in `Client.lean`, `namespace Nats.Transport.LeanIn.WorkerEngine`,
  `def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)`,
  `Runtime.connectPinned` and `currentOwnerLane?` occur positively in
  `Dispatch.lean`, together with `private structure LaneEntry`,
  `connection : Option Client`, `private def registerLaneConnection`,
  `private def selectLaneConnection`, `selectLaneConnection current` and
  `registerLaneConnection tableId client` — the lane table's stored connection
  handle, its current-lane selection lookup and both registration call sites —
  and the handler-batch publication veto literals
  `publicationAllowed : IO Bool := pure true` and
  `LeanIn.Task.Async.ofIO batch.publicationAllowed` occur positively in
  `Dispatch.lean` on the same literal-occurrence detector beside the retained
  anchors and the absence relations as the same-run affirmative and negative
  controls, and `Client.registerHandler` and `Client.unregisterHandler`
  occur positively in `Service.lean` (`engine-entry-anchors-present`). Each
  absence relation holds only when every named literal's count is zero in its
  named file; each retained-anchor relation holds only when every named
  literal's count is positive in its named file; relation detail reports the
  per-literal counts.

**Why:** the retired scaffolding must be absent from the four owned sources
while the retained facades, the new worker-connection entry surface and the
handler-batch publication veto field/check are visibly present under the same
detector in the same run; a source file deleting the module cannot satisfy an
absence relation because the retained controls fail, and a residual old route
or engine remains observable.

**Reachability (`red` at `3f69edd758174f200203a3a1977a2c51feb79821`).** The
intended boundary — the three source files as read from the package root —
exists at that base; the base files contain the retired scaffolding, so
relations 1–5 fail at their absence assertions and relation 9 fails because the
named worker-connection entry anchors are absent, while relations 6–8 pass as
common-anchor controls on the same base bytes:
`WORKER-SOURCE|result|FAIL|6 of 9 relations failed`. On the per-worker engine
all nine relations pass (`WORKER-SOURCE|result|PASS|9 relations`).

### cleanup-fault — retired

The bound-worker cleanup-fault accessor and its `S3Gate` worker-cleanup fixture
are not part of the dispatch `Episode` surface: the per-worker connection
engine exposes no post-close worker-cleanup fault ledger, and
`NatsTransport.S3Gate` retains only the publication/fault `Gate`/`arm`/`take`
internal test support for the service publication and fault fixtures. The
`cleanup-fault` selector is not a contract and is not invoked.

### pull-close — an accepted pull delivery remains readable after unsubscribe or episode close

The `pull-close` selector prints one `PULL-CLOSE|<relation>|PASS|…` or
`PULL-CLOSE|<relation>|FAIL|…` line per relation and ends with
`PULL-CLOSE|result|PASS|<n> relations` or
`PULL-CLOSE|result|FAIL|<failed> of <n> relations failed`. It exits `0` when
every relation holds, `1` when a relation fails, and `2` when the run could not
reach its observations (a setup failure before the scenario operations run). No
broker or external network is contacted: each case pairs one dedicated
carrier-loop episode with an in-process scripted loopback TCP peer that greets
with `INFO`, answers handshake and flush `PING` with `PONG`, records the pull
subscription's `SUB` sid and delivers one exact payload for that sid.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch pull-close'
```

- **Actor:** a dispatch library consumer driving the public pull subscription
  and episode surface.
- **Boundary:** public `Episode.subscribePull`,
  `Episode.observeSubscription`, `Episode.flush`, `PullSubscription.unsubscribe`,
  `PullSubscription.take`, `PullSubscription.ack`, `Episode.close`, and
  `Episode.waitClosed`, with an in-process scripted loopback TCP peer. No
  private dispatch queue or handoff internals are observed.
- **Given:** in each case a fresh episode and scripted loopback peer; the peer
  delivers one exact payload for the subscribed sid once the pull registration
  accepts the delivery through the worker connection engine (without a take
  having consumed it), and public
  `Episode.flush` plus bounded `Episode.observeSubscription` re-reads confirm
  the accepted delivery as `received = 1`, `delivered = 1`, `queued = 0`,
  `inFlight = true` bound to the subscribed sid; bounded wait expiry leaves the
  sampled observation and take outcomes judged by the relations, never as a
  setup-only failure.
- **When:** Case A calls public `PullSubscription.unsubscribe`, then public
  `PullSubscription.take`; after a successful take returning a payload it calls
  public `PullSubscription.ack` boundedly and, only after ack completes, calls
  `PullSubscription.take` once more. Case B on a fresh episode calls public
  `Episode.close` and `Episode.waitClosed`, then performs the same `take` ->
  `ack` -> `take` sequence.
- **Then:** Case A's accepted-delivery observation holds with flush completed
  and observation counts bound to the subscribed sid
  (`unsubscribe-delivery-accepted`), its first take returns `some` with payload
  bytes equal to the delivered payload
  (`unsubscribe-take-returns-payload`), the public `ack` call completes before
  the second take (`unsubscribe-ack-completes`), and the following take returns
  `none` (`unsubscribe-next-take-none`); Case B's accepted-delivery observation
  holds with close completed and `waitClosed` returning `ExitCause.bodyEnded`
  (`episode-close-delivery-accepted`), its first take returns `some` with the
  exact payload bytes (`episode-close-take-returns-payload`), the public `ack`
  call completes before the second take (`episode-close-ack-completes`), and the
  following take returns `none` (`episode-close-next-take-none`). Pulled
  payload bytes, `ack` completion and `Option` constructors are compared by
  value, never printed text.

**Why:** the supported pull protocol is `take` -> `ack` -> `take`: closing or
unsubscribing a pull subscription must seal admission so no new head is
accepted, an already accepted in-flight delivery must remain readable by `take`
before closure is observed, and the public `ack` call must complete before the
next `take` may observe `none`. `ack` completes the caller's acknowledgement
through the worker connection engine before the subscription admits its next
delivery, so ack completion proves that the public `ack` call completed before
the next take. A close that destroys residual data, drops the accepted item,
refuses the acknowledged close, or returns the item twice would strand or
duplicate an accepted payload; the two cases distinguish unsubscribe from
terminal episode close at the public pull surface.

**Reachability (`red` from isolated reconstruction).** The pull boundary
exists at the item base `9741d244888c7fb2ca4c12dcf5a937243497279c`, where the old
channel/slot pull path keeps an accepted buffered delivery readable after
unsubscribe or close, so an uncut item-base run is vacuous behavior
preservation rather than the red. The red classification comes from an
isolated reconstruction where close and unsubscribe destroy the pull handoff
and the first take returns `none` instead of the payload (so the payload and
dependent ack/following-take relations fail at their own `Then`); that
reconstruction observation is recorded externally, and no reconstructed cut
exists in the repository.

### WC9 — pull take and ack are worker-bound and refuse off-worker or unbound callers

The `pull-worker` selector prints one `PULL-WORKER|<relation>|PASS|…` or
`PULL-WORKER|<relation>|FAIL|…` line per relation and ends with
`PULL-WORKER|result|PASS|5 relations` or
`PULL-WORKER|result|FAIL|<failed> of 5 relations failed`. It exits `0` when
every relation holds, `1` when a relation fails, and `2` when the run could not
reach its observations (a setup failure before the relation operations run).
No broker or external network is contacted: each relation pairs a fresh
episode on worker A with a fresh in-process scripted loopback TCP peer served on
its own host lane from the existing pull peer fixture that greets with `INFO`,
answers handshake and flush `PING` with `PONG`, records the pull subscription's
`SUB` sid and delivers one exact payload (`pull-worker-accepted-payload`) for
that sid.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch pull-worker'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch pull-close'
```

- **Actor:** a dispatch library consumer driving the public `Episode` and
  `PullSubscription` surface across two distinct worker lanes A and B (each on
  its own single-worker executor, persistent carrier loop and dedicated OS
  thread, with a fresh peer-host lane per relation), plus a synthetic public
  `Task.Ctx.unbound cancel push` step carrying no worker lane identity.
- **Boundary:** public `Nats.Transport.LeanIn.Dispatch.start`,
  `Episode.subscribePull`, `Episode.observeSubscription`, `Episode.flush`,
  `PullSubscription.take`, `PullSubscription.ack`,
  `PullSubscription.unsubscribe`, `Episode.close` and `Episode.waitClosed`; no
  engine, mailbox or registration internals are observed.
- **Given:** in each relation a fresh episode and pull subscription on worker A
  and a fresh scripted loopback peer; the peer delivers one exact payload once
  the pull registration accepts the delivery through worker A's connection
  engine, and public `Episode.flush` plus bounded `Episode.observeSubscription`
  re-reads confirm the accepted delivery as `received = 1`, `delivered = 1`,
  `queued = 0`, `inFlight = true` bound to the peer-recorded sid. Bounded
  watches are setup and pacing bounds only; their expiry leaves the sampled
  operation outcome to the relation.
- **When:** each relation starts from its own fresh accepted delivery. Relation
  1 calls public `PullSubscription.take` from worker B, then calls
  `PullSubscription.take` on worker A. Relation 2 calls `pull take` on worker A,
  calls `PullSubscription.ack` from worker B, re-reads
  `Episode.observeSubscription` on worker A, then calls `ack` on worker A,
  withdraws with `PullSubscription.unsubscribe` on worker A and calls `take`
  once more on worker A. Relation 3 steps public `PullSubscription.take` under
  a public `Task.Ctx.unbound cancel push` context, then calls `take` on worker
  A. Relation 4 calls `take` on worker A, steps public `PullSubscription.ack`
  under the unbound context, re-reads `observeSubscription` on worker A, then
  calls `ack` on worker A, withdraws with `PullSubscription.unsubscribe` and
  calls `take` once more on worker A. Relation 5 runs on worker A alone: calls
  `take`, calls `ack`, withdraws with `unsubscribe` and calls `take` once more.
  Every relation closes and awaits its episode through public `Episode.close`
  and `Episode.waitClosed`.
- **Then:** the refusal relations bind the returned error constructor and the
  unchanged delivery state, never printed text:
  `pull-off-worker-take-refused` holds when the off-worker take from worker B
  returns typed `.error .wrongWorker`, the accepted delivery remains
  unconsumed, and the subsequent on-worker take on worker A returns
  `.ok (some message)` with payload bytes equal to the delivered payload;
  `pull-off-worker-ack-refused` holds when the on-worker take returns the exact
  payload, the off-worker ack from worker B returns typed `.error .wrongWorker`,
  the observation on worker A still reports `received = 1`, `delivered = 1`,
  `queued = 0`, `inFlight = true`, the on-worker ack returns `.ok ()`, the
  on-worker unsubscribe returns `.ok ()`, and the following on-worker take
  returns `.ok none`; `pull-unbound-take-refused` holds when the take stepped
  under `Task.Ctx.unbound` returns typed `.error .workerUnbound`, the accepted
  delivery remains unconsumed, and the subsequent on-worker take returns the
  exact payload; `pull-unbound-ack-refused` holds when the take on A returns
  the exact payload, the ack stepped under `Task.Ctx.unbound` returns typed
  `.error .workerUnbound`, the observation still reports `inFlight = true`
  with the accepted counts, the on-worker ack returns `.ok ()`, the on-worker
  unsubscribe returns `.ok ()`, and the following on-worker take returns
  `.ok none`; and the preservation control
  `pull-on-worker-take-ack-preserved` holds when the on-worker take returns
  `.ok (some message)` with payload bytes equal to the delivered payload, the
  on-worker ack returns `.ok ()`, the on-worker unsubscribe returns `.ok ()`,
  and the following on-worker take returns `.ok none`. Payload bytes, `ack`
  results, `Option` constructors and typed error constructors are compared by
  value.

**Why:** worker identity is read at the pull handle's use site through the
public `Task.Async.currentOwnerLane?` accessor, which reads `Ctx.currentOwnerLane?`
on the running step's context: a context with no worker lane fails loudly with the
typed `Dispatch.Error.workerUnbound`, and a handle used on another worker is
refused with typed `Dispatch.Error.wrongWorker` before the operation reads or
consumes the accepted mailbox, changes `inFlight`, or submits an owner command.
An unbound call that silently acted, or an off-worker call that returned the
payload or completed the ack, would let another worker drive a pull handle it
does not own; the on-worker control in the same selector pins the preserved
`take` -> `ack` -> withdraw protocol alongside the four refusals.

**Reachability (`red` at `3f69edd758174f200203a3a1977a2c51feb79821`).** The
public pull boundary exists at that base, where `PullSubscription.take` and
`ack` return plain `Task.Async` with no worker-lane check and no error channel.
On the isolated base archive the selector exits `1` with
`PULL-WORKER|result|FAIL|4 of 5 relations failed`: `pull-off-worker-take-refused`
and `pull-unbound-take-refused` fail at their own `Then` because the base take
returns `.ok (some message)` carrying the accepted payload instead of a typed
refusal and consumes the delivery; `pull-off-worker-ack-refused` and
`pull-unbound-ack-refused` fail at their own `Then` because the base ack
returns `.ok ()` and clears `inFlight` instead of returning the typed refusal;
`pull-on-worker-take-ack-preserved` passes as the on-worker control on the same
base bytes. On the per-worker engine all five relations pass
(`PULL-WORKER|result|PASS|5 relations`), and the `pull-close` selector remains
green at its eight relations on both the base archive and the per-worker
engine.

### return-queued — a second return is admitted while a batch is held and processed after release

The `return-queued` selector prints one `RETURN-QUEUED|<relation>|PASS|…` or
`RETURN-QUEUED|<relation>|FAIL|…` line per relation and ends with
`RETURN-QUEUED|result|PASS|<n> relations` or
`RETURN-QUEUED|result|FAIL|<failed> of <n> relations failed`. It exits `0` when
every relation holds, `1` when a relation fails, and `2` when the run could not
reach its observations (a setup failure before the scenario operations run). No
broker or external network is contacted: the driver pairs one dedicated
carrier-loop episode with an in-process scripted loopback TCP peer that
completes the handshake, answers flush `PING` with `PONG`, and ignores return
publications.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch return-queued'
```

- **Actor:** a dispatch library consumer driving the public `Episode` surface.
- **Boundary:** public `Nats.Transport.LeanIn.Dispatch.start`,
  `Episode.sendReturn`, `Episode.flush`, `Episode.close`, and
  `Episode.waitClosed`; the public `ReturnItem` fields (`correlation`,
  `publications`, `outcome` including the completion callback, `commit`,
  `fail`, `beforePublication`); no engine-internal queue or batch state.
- **Given:** an in-process scripted loopback peer completes the handshake,
  answers flush `PING` with `PONG` and ignores return publications; the first
  `ReturnItem` has one publication, an `.ack` outcome, a `commit` callback that
  resolves a test-owned first-commit cell and records `first`, and a
  `beforePublication` that resolves a test-owned `batchEntered` cell and then
  awaits a test-owned `releaseGate`; the driver admits it via public
  `Episode.sendReturn` and waits boundedly for `batchEntered`, so the active
  batch is held.
- **When:** while `releaseGate` is unresolved, the driver calls public
  `Episode.sendReturn` for a second `ReturnItem` whose `.completion` callback
  resolves a test-owned `secondDone` cell, records `second` and returns `none`;
  it checks the bounded second `sendReturn` call returns `.ok` before release,
  calls public `Episode.flush` boundedly and checks it completes before
  release, and samples the `secondDone` and first-commit cells as unresolved.
  The driver then resolves `releaseGate`, awaits the first-commit and
  second-completion cells boundedly, and reads the recorded callback order.
- **Then:** `second-return-admitted-before-release` holds when the public
  `Episode.sendReturn` for the second item completed `.ok` before release;
  `episode-controls-live-with-queued-return` holds when public `Episode.flush`
  completed `.ok` before release with the second return offered;
  `second-return-not-processed-before-release` holds when both the second
  completion cell and first commit cell were unresolved while releaseGate was
  held; and `queued-return-processed-after-release` holds when both were
  unresolved before release, both cells resolve after release, and the recorded
  callback order is `["first", "second"]`. Public outcomes, Join states and the
  recorded order are compared by value, never printed text.

**Why:** the return admission path accepts another return item while the
connection worker's ordered publication batch is held, and the worker keeps
processing controls and read events so a public flush completes and the
connection stays live; the active batch must still be the only processed batch,
so the queued second completion cannot run before the gate is released, and
release processes the first commit before the second completion. The
public-operation outcome distinguishes a typed `Dispatch.Error` refusal from a
bound-expiry watchdog result; a typed refusal is a wrong result, not a timeout,
and fails the liveness relation. A return path that refused admission while
held, a connection worker that blocked on the held publication seam, a
premature second completion, or a release that processed the queued return
before the active batch would fail one of the four relations at the public
episode surface.

**Reachability (behavior preservation at item base; assertion red via staged
cut).** The public Episode return boundary exists at the item base
`9741d244888c7fb2ca4c12dcf5a937243497279c`, and the base also admitted a second
return while a held batch ran, so the uncut base is a vacuous behavior
preservation point rather than the red. The assertion-level red classification
comes from an isolated staged-cut reconstruction that removes owner-liveness
for controls and reads while an active batch is held; its cut and observations
are recorded externally, and no reconstructed cut exists in the repository.

### compiled-loop — the connection loop is compiled `PinnedConn` and non-`PinnedConn` machines

The `compiled-loop` selector inspects the elaborated artifact of the
`NatsTransport.LeanIn.Dispatch` module. A compile-time command in the dispatch
contract driver reads the Lean environment through `getEnv` and evaluates ten
relations over the module's constant table, declaration kinds, types and
elaborated expression terms (including generated `St`/`step`/`run` families
and private helpers), emitting private literal relation records consumed by
the runtime selector. It reads no source file and contacts no broker, network,
peer, clock or runtime state. It prints one
`COMPILED-LOOP|<relation>|PASS|…` or `COMPILED-LOOP|<relation>|FAIL|…` line
per relation with per-member declaration/kind/value entries and structural
expression entries naming the checked member, the reference kind (type or
value) and the predicate, and ends with `COMPILED-LOOP|result|PASS|10
relations` or `COMPILED-LOOP|result|FAIL|<failed> of 10 relations failed`. It
exits `0` when every relation holds, `1` when a relation fails, and `2` when
the compile-time inspection reports a setup error (the elaborated module
cannot be inspected) or the literal relation data is absent or malformed.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch compiled-loop'
```

The six scenarios share one actor, boundary, instrument and mock shape:

- **Actor:** a build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment, run during elaboration
  of the dispatch contract driver built from the same module sources, with the
  driver reporting the inspection's literal relation records at runtime.
- **Boundary:** the elaborated module environment of
  `NatsTransport.LeanIn.Dispatch` — its constant table, declaration kinds,
  types and expression terms — plus the dispatch driver's test-only control
  declarations; no source file is read and no broker, network, peer, clock,
  runtime state or external system is used. No mock or fixture is needed: the
  control declarations are the instrument control. The compile-time command
  enumerates the environment constants whose module origin is
  `NatsTransport.LeanIn.Dispatch`, normalizes Lean's private-name mangling to
  each constant's user-visible declaration path (retaining the internal
  `Name` for environment lookup), and resolves each named member exactly by
  its user-visible component path rather than by a family union. Every
  declaration check asserts the member's observed kind and value presence
  separately: entries and `.run` are `defn` with a value, `.St` is an `induct`
  with non-empty constructors read from `inductInfo.ctors`, and `.step` is
  `defn` or `opaque` with a value and, when `opaque`, has the generated
  `.step._unsafe_rec` `defn` carrying the real body. Expression checks
  separate declaration type references from value references: a reference
  detail names `(type-ref)` or `(value-ref)` and the member or predicate that
  carries it, and no check passes on a reference found in another member or in
  a declaration's type when a value reference is required. Expression
  predicates flatten application nodes (stripping metadata, collecting explicit
  and implicit arguments in order, and normalizing structure projections to
  their field constant names) and test the named application head, direct
  argument head at a probed argument index, let-bound argument resolution,
  branch argument contents, and eliminator branch arguments against the
  inductive constructor order read from the environment. Comments and string
  literals are not environment declarations or expression nodes, so decoy text
  in comments or strings cannot satisfy a declaration or reference check. The
  affirmative controls R5 and R8 run on the same declaration-lookup and
  expression-reference functions in the same run, and R10 is the
  detector-validity control over the driver's `CompiledLoopControl` namespace:
  a real value-bearing declaration, a real value-bearing reference to a pinned
  LeanIn constant, and comments and a string literal carrying duplicate
  declaration/reference text plus decoy-only declaration and reference names
  that have no real declaration or expression reference. The inspection finds
  only the real declaration and real value reference and rejects the decoys in
  both type and value references.
- **Given:** `NatsTransport.LeanIn.Dispatch` is imported and elaborated in the
  dispatch driver's build environment, the test-only control declarations
  precede the compile-time inspection command, and the relation names, target
  declaration paths, target external constant names and retired names below
  are fixed.
- **When:** the compile-time command inspects the elaborated
  `NatsTransport.LeanIn.Dispatch` environment and the control namespace once
  during elaboration of the dispatch driver and evaluates all ten relations
  over that environment data, and the runtime selector emits the resulting
  literal relation records.

### CL1 — compiled `PinnedConn`-carried connection body and reader machines

- **Actor:** the build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment.
- **Boundary:** the elaborated `NatsTransport.LeanIn.Dispatch` module
  environment (constant table, kinds, types and expression terms).
- **Given:** the module is elaborated in the dispatch driver's build
  environment.
- **When:** the inspector evaluates `compiled-body-and-reader-present` (R1).
- **Then:** R1 checks each exact member of the tcp/tls `connectionBody` and
  `connectionReader` machines and the ws/wss non-`PinnedConn` `wsConnectionBody`
  and `wsConnectionReader` machines: each entry `defn` with a value, the `.St`
  `induct` with non-empty constructors whose user-visible components sit under
  `<name>.St`, the `.step` member (`defn` or `opaque` with a value) and, for
  the observed `opaque` `.step`, the generated `.step._unsafe_rec` `defn` with
  a value, and the `.run` `defn` with a value. It checks `runEpisode` as a
  `defn` with a value whose declaration type references
  `LeanIn.Runtime.Executor`, `LeanIn.Task.Async` and `EpisodeRun`
  (`(type-ref)` entries), and that `wsConnectionBody` and `wsConnectionReader`
  declaration types reference `DispatchRoute`. The value predicates check that
  `connectionBody.step._unsafe_rec` contains the flattened application head
  `connectionReader.spawnWithAbort` (the elaborated head behind the source
  `.spawn` call); that `wsConnectionBody.step._unsafe_rec` contains
  `wsConnectionReader.spawnWithAbort` and `Channel.setupWebSocketChannel`, and
  that `wsConnectionReader.step._unsafe_rec` contains
  `LeanIn.Async.Machine.awaitOp` and `readerTurn`; and that `runEpisode` contains an application head
  `LeanIn.Runtime.connectPinned` whose resolved body runs `connectionBody`,
  contains `LeanIn.Task.Async.spawn` applied to `wsConnectionBody` and
  `DispatchRoute.capture`, and has no `Runtime.connectPinned` body running
  `wsConnectionBody`. The detail line reports each member's observed kind and
  value status and each structural predicate with the member, the reference
  kind and the exact constant names.
- **Why:** the tcp/tls long-lived connection body and reader stay compiled
  `async def` machines carried on `PinnedConn`, while the ws/wss owner and
  reader are compiled non-`PinnedConn` machines spawned on the worker lane; the
  contract binds those relations on exact elaborated members and their
  expression structure rather than on source text or family-wide membership.
- **Reachability: `red`** at `7b79e9dc89ee9ce2567dbcae76f575fb602884a0` for the
  updated ws/wss relation (historical tcp/tls red at
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776`).
- **Base observation:** at base `7b79e9dc…` the elaborated module has the
  tcp/tls `connectionBody`/`connectionReader` families and `runEpisode`, but no
  `wsConnectionBody` or `wsConnectionReader` declarations; the updated
  compiled-loop driver build is compile-red on the absent ws/wss machine
  declarations required by the inspection (recorded in the C4 base run), while
  base source controls show the old `setupEpisodeChannel` bridge
  `WebSocket.connect` forms. Historically at
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776` the module had none of the
  `connectionBody`/`connectionReader` families and R1 failed at its own Then
  with missing declarations.

### CL2 — compiled pinned receive and send awaits through machine-await forms

- **Actor:** the build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment.
- **Boundary:** the elaborated `NatsTransport.LeanIn.Dispatch` module
  environment (constant table, kinds, types and expression terms).
- **Given:** the module is elaborated in the dispatch driver's build
  environment.
- **When:** the inspector evaluates `pinned-recv-send-compiled-await-present`
  (R2) and `bridge-transport-uses-compiled-carriers-present` (R3).
- **Then:** R2 checks each exact member of `carrierRecv` and `carrierSend`
  (entry `defn` with value, `.St` `induct` with constructors, `.step`
  `defn`/`opaque` with value and `.step._unsafe_rec` `defn` with value when
  `.step` is `opaque`, `.run` `defn` with value). On the body-carrying member,
  `carrierRecv.step` value must contain a flattened application head
  `LeanIn.Runtime.PinnedConn.awaitEagerRecvAsync`, the LeanIn v0.34 lowered
  carried eager-receive await form that replaces the v0.26.0
  `PinnedConnRoute.awaitOp`/`PinnedConn.recvAsync` shape in this compiled
  step, and `carrierSend.step._unsafe_rec` value must contain a
  `LeanIn.Runtime.PinnedConnRoute.awaitOp` application whose direct argument
  at index 3 has flattened head `LeanIn.Runtime.PinnedConn.sendAsync`. R3
  checks `bridgeTransport`,
  `bridgeSendAll`, `carrierRecvOp` and `carrierSendOp` each as a `defn` with a
  value; the `bridgeTransport` value's `LeanIn.Net.Transport.mk` literal field
  at argument index 1 (`recv`) is a closure whose body contains an application
  head `carrierRecvOp`, and field at argument index 2 (`sendAll`) is a closure
  whose body contains an application head `bridgeSendAll`; the `bridgeSendAll`
  value contains an application head `carrierSendOp`; the `carrierRecvOp`
  value contains an application head `carrierRecv`; and the `carrierSendOp`
  value contains an application head `carrierSend`. The detail line reports
  each member, reference kind, any checked argument index and predicate result.
- **Why:** reads and writes must travel through compiled machine-await forms of
  the pinned receive and send operations and through the bridge's compiled
  carrier wiring: the carried receive is the v0.34 lowered
  `PinnedConn.awaitEagerRecvAsync` form in the compiled `carrierRecv` step,
  while the compiled send retains the `PinnedConnRoute.awaitOp` application
  with `PinnedConn.sendAsync` as its direct op argument in the named body
  member, rather than each operation constant being a loose co-occurrence
  anywhere in a family.
- **Reachability: `red`** at `90c67fffcdb4622e55b7948d9eba7a08bb97b883` for
  the v0.34 lowered shape (historical family red at
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776`).
- **Base observation:** the isolated base `90c67fff…` tree built under the
  v0.26.0 pins with only the updated `ContractDispatch.lean` assertion bytes
  copied in (base pins unchanged) built `nats-transport-leanin-contract-dispatch`
  exit `0` (607 jobs, `/tmp/item2-logs/base-dispatch-build.log`) and ran
  `compiled-loop` exit `1`
  (`/tmp/item2-logs/base-dispatch-compiled-loop.log`):
  `pinned-recv-send-compiled-await-present` failed at its own Then with
  `carrierRecv.step(value-app)->PinnedConn.awaitEagerRecvAsync=missing` and
  `carrierSend.step._unsafe_rec(value-app)->PinnedConnRoute.awaitOp(op-arg=PinnedConn.sendAsync)=found`,
  `result` reported `1 of 10 relations failed`, and the other nine relations
  passed (no other regression). The base-pinned v0.26.0 `LeanIn/Async.lean`
  has zero `awaitEagerRecvAsync` occurrences and lowers pinned-body awaits via
  `(LeanIn.Runtime.PinnedConn.route c).awaitOp`. The worktree compiled-loop at
  `833018e…` exits `0` with 10/10 relations, including
  `carrierRecv.step(value-app)->PinnedConn.awaitEagerRecvAsync=found`.
  Historically at
  `b6c4fe…` the elaborated base module had no
  `carrierRecv` or `carrierSend` family declarations and no `bridgeSendAll`,
  `carrierRecvOp` or `carrierSendOp` definitions; its `bridgeTransport`
  existed but its `recv` field called `LeanIn.Runtime.PinnedConn.recvAsync`
  directly and its `sendAll` field called the old `Bridge.writeAll` path
  rather than the compiled carrier helpers, and its module expressions did
  not carry the compiled pinned receive/send await applications; R2 and R3
  failed at their own Then with missing declarations and structural predicates
  while R5, R8 and R10 passed; exit `1`.

### CL3 — retired writer child and custom owner-route awaitable are absent

- **Actor:** the build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment.
- **Boundary:** the elaborated `NatsTransport.LeanIn.Dispatch` module
  environment (constant table, kinds, types and expression terms) plus the
  driver's test-only control declarations.
- **Given:** the module is elaborated in the dispatch driver's build
  environment and the control declarations precede the compile-time command.
- **When:** the inspector evaluates `writer-child-and-owner-awaitable-absent`
  (R4) with same-run affirmative control `retained-artifact-controls-present`
  (R5) and detector-validity control
  `decoy-controls-reject-comments-and-strings-present` (R10).
- **Then:** R4 checks that no module declaration has a normalized user-visible
  name component in the retired local set `{bridgeWriter, WriterQueue,
  BridgeCommand, ownerIO, pinnedAsync, pinnedIO, bridgeEpisodeBody, ownerLoop,
  readLoop}` (including generated or private helpers whose normalized name
  component is in that set), reporting the count and distinct components; that
  the exact external constants `LeanIn.Runtime.PinnedConn.awaitLeaf` and
  `LeanIn.Runtime.PinnedConn.sendAll` are absent separately from all module
  declaration type references and from all module declaration value references,
  with separate type-reference and value-reference counts for each
  (`awaitLeaf(type-refs)=…`, `awaitLeaf(value-refs)=…`,
  `sendAll(type-refs)=…`, `sendAll(value-refs)=…`); and that no module type
  reference or value reference has a user component in the retired local set,
  with separate type-reference and value-reference counts and components when
  nonzero. R5 additionally requires (C4 update) whole-module value references
  to `setupWebSocketChannel`, `wsConnectionBody`,
  `wsConnectionReader.spawnWithAbort`, `Channel.abort`,
  `LeanIn.Task.Async.spawn`, `LeanIn.Async.Machine.awaitOp`,
  `readerTurn`, `readChannelChunk`, `Nats.Transport.LeanIn.WebSocket.readWith?`
  and `Nats.Transport.LeanIn.WebSocket.Config`, and a whole-module type
  reference to `DispatchRoute`. R5 checks that the module declares `Bridge` as an inductive type
  with constructors and declares `bridgeTransport`, `recoveryDriver` and
  `completeReplacement` as value-bearing `defn`/`opaque` members, and that
  whole-module **value** references (reported as `(value-ref)`, not type
  references) include `LeanIn.Runtime.connectPinned`,
  `Nats.Transport.LeanIn.Tls.readPrefaceOn`,
  `Nats.Transport.LeanIn.Tls.startOn`,
  `Nats.Transport.LeanIn.WebSocket.connect` and
  `Nats.Transport.LeanIn.Tls.Stream.transport`. R10 checks the
  `CompiledLoopControl` namespace with the same declaration-lookup and
  expression-reference functions: the real value-bearing declaration
  `compiledLoopControlDeclaration` is found exactly once, the decoy-only
  declaration `compiledLoopDecoyDeclaration` is found zero times, the real
  control declaration's **value** reference to
  `LeanIn.Runtime.PinnedConn.recvAsync` is found, the decoy-only external
  reference name `LeanIn.Runtime.PinnedConn.awaitLeaf` is absent from both
  control type references and control value references despite appearing in
  the control comments and string literal, and the duplicate-text declaration
  count is `1`; the detail labels include `real-declaration=present`,
  `decoy-declaration=rejected`, `real-reference(value-ref)=present`,
  `decoy-reference(type-refs=0,value-refs=0)` and
  `duplicate-text-declaration-count=1`.
- **Why:** the hand-built writer child and custom owner-route awaitable must be
  absent from the elaborated owned module while the retained facade, bridge,
  recovery and TLS/WebSocket artifacts remain visibly present under the same
  detector, and the detector-validity control establishes that comment and
  string text cannot manufacture declarations or references.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** the elaborated base module declares retired local
  declarations whose normalized names carry the retired components (including
  `bridgeWriter`, `WriterQueue`, `BridgeCommand`, `ownerIO`, `pinnedAsync`,
  `pinnedIO`, `bridgeEpisodeBody`, `ownerLoop` and `readLoop`) and its value
  expressions reference `LeanIn.Runtime.PinnedConn.awaitLeaf` and
  `LeanIn.Runtime.PinnedConn.sendAll` as well as retired local constants; R5
  and R10 pass on the same base environment, so R4 fails at its own Then with
  the found declaration and reference counts and names while R5 and R10 pass;
  exit `1`.

### CL4 — typed `PinnedBodyExit` is consumed by the outer retry loop

- **Actor:** the build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment.
- **Boundary:** the elaborated `NatsTransport.LeanIn.Dispatch` module
  environment (constant table, kinds, types and expression terms).
- **Given:** the module is elaborated in the dispatch driver's build
  environment.
- **When:** the inspector evaluates
  `typed-pinned-body-exit-consumed-by-retry-loop` (R6).
- **Then:** R6 checks `runEpisode` and `runReplacementEpisode` as `defn`
  members with values, and `clientDriverLoop` as an `opaque`/`defn` member
  with a value together with its generated `clientDriverLoop._unsafe_rec` as a
  `defn` with a value. The value predicates are per member. The `runEpisode`
  value must contain an application head `LeanIn.Runtime.connectPinned` and
  the generated `runEpisode.match_*` helper whose branch arguments at
  indices 2, 3 and 4 contain, respectively, an application head
  `EpisodeRun.setupFailed`, `EpisodeRun.bodyCompleted` applied to
  `Option.none`, and `EpisodeRun.bodyCompleted` applied to `Option.some` (the
  helper is discovered from `runEpisode`'s applied generated match constants
  rather than a fixed numeric suffix, because the ws/wss branch adds match
  helpers); that helper's value must contain `PinnedBodyExit.casesOn` whose
  branch arguments at indices 3 and 4 are the `done` and `lost` branches in
  `PinnedBodyExit` constructor order (`[done, lost]`), both present and
  distinct. The `runReplacementEpisode` value must contain application heads
  `runEpisode` and `recoveryDriver` and the generated match helper
  `runReplacementEpisode.match_6` whose branch arguments at indices 2 and 3
  contain, respectively, application heads `attemptFailedNow` and
  `completeTerminal`; the `runReplacementEpisode.match_6` value must contain
  `EpisodeRun.casesOn` whose branch arguments at indices 2 and 3 are the
  `setupFailed` and `bodyCompleted` branches in `EpisodeRun` constructor
  order (`[setupFailed, bodyCompleted]`), both present and distinct. The
  `clientDriverLoop._unsafe_rec` value must contain application heads
  `runReplacementEpisode` and `clientDriverLoop._unsafe_rec`. Detail lines
  name both the top member and the match helper or body member, and the
  member/reference kind.
- **Why:** the outer per-episode retry loop must consume the typed
  `.done`/`.lost` exit from `Runtime.connectPinned` and re-dial per episode
  through the replacement episode, with the eliminator branches bound in
  constructor order on the generated match helper values and the recursive
  partial definition body carrying the retry loop; the outer driver remains a
  plain `Task.Async` loop, and this scenario does not assert its absence.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** the elaborated base module has no `runEpisode`,
  `runReplacementEpisode`, `clientDriverLoop` or `clientDriverLoop._unsafe_rec`
  declarations, no `runEpisode.match_9` or `runReplacementEpisode.match_6`
  helpers and no `EpisodeRun.bodyCompleted` or `EpisodeRun.setupFailed` result
  constructors; its `recoveryDriver` and `completeReplacement` remain present
  as R5 controls, so R6 fails at its own Then with missing declarations and
  structural predicates while R5, R8 and R10 pass; exit `1`.

### CL5 — TLS carrier runs the compiled loop over its verified stream adapter

- **Actor:** the build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment.
- **Boundary:** the elaborated `NatsTransport.LeanIn.Dispatch` module
  environment (constant table, kinds, types and expression terms).
- **Given:** the module is elaborated in the dispatch driver's build
  environment.
- **When:** the inspector evaluates `tls-compiled-loop-adapter-present` (R7)
  and `channel-connect-and-pinned-client-transport-absent` (R8).
- **Then:** R7 checks `setupEpisodeChannel`, `setupWebSocketChannel`,
  `readTlsPreface`, `Channel.read?`, `Channel.write`, `Channel.close`,
  `Channel.mkTcp`, `Channel.mkTls`, `Channel.mkWs` and `Channel.mkWss` each
  as a `defn` with a value. The `connectionBody` and `wsConnectionBody` step
  values must contain application heads `Channel.setupEpisodeChannel` and
  `Channel.setupWebSocketChannel` respectively, and `wsConnectionBody` must
  contain `Channel.abort` and `Channel.close`. The `setupEpisodeChannel` value
  must contain an application head `Nats.Transport.LeanIn.Tls.startOn` with
  argument at index 1 whose flattened head is `bridgeTransport`, must contain
  `readTlsPreface`, `Channel.mkTcp` and `Channel.mkTls`, and must have no
  `WebSocket.connect`, `Tls.Stream.transport`, `Channel.mkWs` or
  `Channel.mkWss` application head: it handles only tcp/tls and refuses
  ws/wss. The `setupWebSocketChannel` value must contain
  `Nats.Transport.LeanIn.WebSocket.connect`, `Channel.mkWs` and
  `Channel.mkWss`, its value references must include
  `Nats.Transport.LeanIn.WebSocket.Config`, and it must have no
  `bridgeTransport`, `Tls.Stream.transport` or `Runtime.connectPinned`
  application head. The `readTlsPreface` value must contain an application
  head `Nats.Transport.LeanIn.Tls.readPrefaceOn` with argument at index 1
  whose flattened head is `bridgeTransport`. The `Channel.read?`,
  `Channel.write` and `Channel.close` values must each contain an
  application/subterm whose flattened head is
  `Nats.Transport.LeanIn.Tls.Stream.transport`; `Channel.read?` must also
  contain `Nats.Transport.LeanIn.WebSocket.readWith?`, and the reader chain
  `readerTurn` to `readChannelChunk` to `Channel.read?` must be present in
  those members' values. R8 checks that no module declaration has the
  normalized user-visible component suffix `Channel.connect` and that module
  type references and module value references separately contain zero
  occurrences of the exact constants `Nats.Transport.LeanIn.Channel.connect`
  and `LeanIn.Net.Tcp.PinnedClient.transport`, with details
  `channel-connect-declarations=0`,
  `channel-connect(type-refs=0,value-refs=0)` and
  `pinned-client-transport(type-refs=0,value-refs=0)`.
- **Why:** the tcp/tls carrier keeps the compiled setup loop over its verified
  `Tls.Stream.transport` adapter without falling back to `Channel.connect` or
  `PinnedClient.transport`; the ws/wss carrier dials the adapter's pinned
  `WebSocketLeanin` route through `setupWebSocketChannel` with no bridge or
  stream-transport argument, `setupEpisodeChannel` handles only tcp/tls, and
  the ws view read path reaches `WebSocket.readWith?` from the channel reader.
- **Reachability: `red`** at `7b79e9dc89ee9ce2567dbcae76f575fb602884a0` for the
  updated setup separation (historical red at
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776`).
- **Base observation:** at base `7b79e9dc…` the source archive has no
  `setupWebSocketChannel`, its `setupEpisodeChannel` carries the old
  `WebSocket.connect bridgeTransport` and `WebSocket.connect
  (Tls.Stream.transport stream)` branches with `Channel.mkWss`, while the
  retained tcp/tls `Tls.readPrefaceOn bridgeTransport bridge`/
  `Tls.startOn bridgeTransport bridge` anchors and R8's absence controls are
  present; the updated compiled-loop build is compile-red on the absent ws/wss
  machine declarations, so the updated runtime R7 is not reached from that
  base build, and the base source controls establish the old setup anchors.

### CL6 — compiled `async def` declarations elaborate with emitted state, step and run

- **Actor:** a builder of the dispatch contract driver from the package
  sources and the build-time artifact inspector over the elaborated
  `NatsTransport.LeanIn.Dispatch` module environment.
- **Boundary:** the elaborated `NatsTransport.LeanIn.Dispatch` module
  environment (constant table, declaration kinds, types and expression terms)
  produced by the driver build.
- **Given:** the module is elaborated in the dispatch driver's build
  environment at this revision.
- **When:** the compile-time inspector evaluates
  `compiled-async-def-declarations-present` (R9) over the elaborated constant
  table.
- **Then:** for each of `carrierRecv`, `carrierSend`, `connectionReader`,
  `connectionBody`, `wsConnectionReader` and `wsConnectionBody` under the
  module's declared namespace, R9 checks the exact
  entry member as a `defn` with a value; the `<name>.St` member as an `induct`
  with non-empty constructors whose user-visible components sit under
  `<name>.St`; the `<name>.step` member as `defn` or `opaque` with a value and,
  when `opaque`, requires `<name>.step._unsafe_rec` as a `defn` with a value
  and reports both members (the `opaque` `.step` value is only the placeholder
  body); the `<name>.run` member as a `defn` with a value; and the generated
  siblings `<name>.runWithAbort`, `<name>.spawnWithAbort`,
  `<name>.spawnAwaitWithAbort`, `<name>.spawn` and `<name>.spawnAwait` each as
  a `defn` with a value. The direct children of each family (matching the
  root component path or one further user-visible component) must be exactly
  the nine members — entry `<name>` plus `.St`, `.step`, `.run`,
  `.runWithAbort`, `.spawnWithAbort`, `.spawnAwaitWithAbort`, `.spawn` and
  `.spawnAwait` — with any extra direct child reported as
  `unexpected-direct-member=<name>` and any missing one as
  `missing-direct-member=<name>`; deeper compiler-derived members under
  `.St.*`, `.step._unsafe_rec` and match helpers are reported in the detail as
  their total count and kind breakdown. The generated chain is checked by
  direct application head on the member values: `<name>.run` and
  `<name>.runWithAbort` values call `<name>.step`; `<name>.spawnWithAbort`
  calls `<name>.runWithAbort`; `<name>.spawn` calls `<name>.spawnWithAbort`;
  `<name>.spawnAwait` calls `<name>.spawnAwaitWithAbort`; and entry `<name>`
  calls `<name>.run`. The detail line names every checked member with its kind
  and value status, each chain head, and the direct-member set and deep-member
  breakdown. Existence and kind are read from the elaborated constant table,
  never inferred from source text.
- **Why:** the compiled machines must be elaborated `async def` declarations
  — tcp/tls machines carried on `PinnedConn` and ws/wss non-`PinnedConn`
  owner/reader machines — with their generated state inductive type,
  value-bearing step and run, sibling entry points and call chain present as
  real environment declarations from the driver build, and with `.St` checked
  as an inductive kind rather than by name existence alone.
- **Reachability: `red`** at `7b79e9dc89ee9ce2567dbcae76f575fb602884a0` for the
  updated ws/wss families (historical red at
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776`).
- **Base observation:** the elaborated base module has none of the four
  compiled families (`carrierRecv`, `carrierSend`, `connectionReader`,
  `connectionBody` and their direct members all missing), and at base
  `7b79e9dc…` it likewise lacks the `wsConnectionReader` and `wsConnectionBody`
  families; the updated inspection makes that absence a compile-red build
  failure naming the missing machine declarations, while the historical
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776` base run failed R9 at its own
  Then with missing declarations and exited `1`.

**Shared base observation.** At base
`b6c4fe6a71c8af4a64e4014cac33d474fb234776` the elaborated
`NatsTransport.LeanIn.Dispatch` environment exists and the driver imports it,
so the artifact boundary is present. The selector exits `1` with
`COMPILED-LOOP|result|FAIL|7 of 10 relations failed`: R1, R2, R3, R4, R6, R7
and R9 fail at their own Then, while R5, R8 and the detector-validity control
R10 pass on the same declaration-lookup and expression-reference functions in
the same run. On the compiled connection loop all ten relations pass
(`COMPILED-LOOP|result|PASS|10 relations`).

### compiled-local — local dispatch runs as compiled machines without CPS owner-path loops

The `compiled-local` selector reads the package-relative source file
`NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text and checks literal occurrence
counts; it contacts no broker, network, peer, clock or runtime state. It prints
one `COMPILED-LOCAL|<relation>|PASS|…` or `COMPILED-LOCAL|<relation>|FAIL|…` line
per relation with per-literal occurrence counts (and, for the setup separation
relation, the scoped `setupEpisodeChannel` slice counts) and ends with
`COMPILED-LOCAL|result|PASS|8 relations` or
`COMPILED-LOCAL|result|FAIL|<failed> of 8 relations failed`. It exits `0` when
every relation holds, `1` when a relation fails, and `2` when the source file
cannot be read.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch compiled-local'
```

The eight scenarios share one actor, boundary, detector and mock shape:

- **Actor:** a source-conformance reader/test over the package-root source file
  `NatsTransport/LeanIn/Dispatch.lean`, run from the dispatch contract driver
  built from those same bytes.
- **Boundary:** package-root `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text
  plus successful elaboration of that module through the
  `nats-transport-leanin-contract-dispatch` build (the driver imports
  `Dispatch.lean`); no broker, network, peer, clock, runtime state or external
  system is used. No mock or fixture is needed: one literal-occurrence detector
  (`text.splitOn needle` occurrences, case-sensitive) runs in one selector
  invocation over one read of `Dispatch.lean`, with affirmative controls on the
  same detector in the same run.
- **Given:** `NatsTransport/LeanIn/Dispatch.lean` exists at the package-relative
  path, and the token sets and affirmative controls below are the fixed
  literals.
- **When:** the `compiled-local` selector reads `Dispatch.lean` and evaluates
  all eight relations over that one text in one run.

### CL7 — compiled establishment, effect-walk, finish and waiter machines present

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `compiled-establishment-effect-finish-machines-present`
  (R1).
- **Then:** R1 requires positive occurrences of each of these exact literals in
  `Dispatch.lean`: `private async def executeEffectsWith (c : Unit)`,
  `private async def awaitGreeting (channel : Channel)`,
  `private async def awaitPong (channel : Channel)`,
  `private async def replayReplacement (client : Client)`,
  `private async def finishOwner (client : Client)`,
  `private async def failRequestWaiters (c : Unit)`,
  `private async def failFlushWaiters (c : Unit)`,
  `private async def resolveFlushWaiters (c : Unit)` and
  `private async def closePullMailboxes (c : Unit)`.
- **Why:** establishment, effect walking, finish and waiter failure and
  resolution must be compiled `async def` machines rather than hand-written CPS
  loops.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** base `Dispatch.lean` has the hand-written CPS
  `partial def` forms and zero occurrences of these `async def` headers, so R1
  fails at its own Then with zero counts for the compiled literals and the
  selector exits `1`.

### CL8 — compiled handler-dispatch machines present

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `compiled-handler-dispatch-machines-present`
  (R2).
- **Then:** R2 requires positive occurrences of the exact literals
  `private async def writeHandlerPublications (client : Client)` and
  `private async def runHandlerDispatcher (client : Client)`.
- **Why:** the durable handler dispatcher and its ordered
  publication/completion batch must be compiled `async def` machines.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** base has `private partial def writeHandlerPublications`
  and `private partial def runHandlerDispatcher` and zero occurrences of the
  `async def` headers, so R2 fails at its own Then with zero counts and the
  selector exits `1`.

### CL9 — compiled fetch and pull dispatch machines present

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `compiled-fetch-pull-dispatch-machines-present`
  (R3).
- **Then:** R3 requires positive occurrences of the exact literals
  `private async def fetchDrain (subscription : Subscription)`,
  `private async def fetchReceive (client : Client)`,
  `private async def drainSid (client : Client)`,
  `private async def drainInterestsFrom (client : Client)` and
  `private async def pumpPullsFrom (client : Client)`.
- **Why:** fetch receive and drain and pull drain, interest pumping and pull
  pumping must be compiled `async def` machines.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** base has the hand-written CPS `partial def` forms and
  zero occurrences of these headers, so R3 fails at its own Then with zero
  counts and the selector exits `1`.

### CL10 — compiled local-dispatch call bindings present

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `compiled-local-machine-calls-present` (R4).
- **Then:** R4 requires positive occurrences of each of these exact literals:
  `unwrapTask (failRequestWaiters () push causeText settle.requests)`,
  `unwrapTask (failFlushWaiters () push failure settle.flushes)`,
  `unwrapTask (resolveFlushWaiters () push`,
  `unwrapTask (closePullMailboxes () push state.pulls)`,
  `await (executeEffectsWith.run () push .flushConnectionClosed (some client)`,
  `unwrapTyped (awaitGreeting channel push events state)`,
  `unwrapTyped (awaitPong channel push events state)`,
  `unwrapTask (replayReplacement client push channel engine plan)`,
  `await (drainSid.run client push engine interest.subscription.sid)`,
  `unwrapTask (drainInterestsFrom client push engine engine.session.interests)`,
  `unwrapTask (pumpPullsFrom client push engine engine.pulls)`,
  `unwrapTask (finishOwner client push engine)`,
  `await (fetchDrain.run subscription push state)`,
  `unwrapTask (fetchReceive client push subscription deadline state)`,
  `unwrapTask (writeHandlerPublications client route batch batch.publications)`
  and `unwrapTask (runHandlerDispatcher client push mailbox stopped handler)`.
- **Why:** the compiled local-dispatch machines must be reached through their
  compiled machine-await call bindings on the owner and dispatch paths, not only
  declared.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** base calls the CPS loops directly and has zero
  occurrences of these compiled call bindings, so R4 fails at its own Then with
  zero counts and the selector exits `1`.

### CL11 — retired owner-path CPS partial-def loops absent

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `owner-path-cps-partial-defs-absent` (R5).
- **Then:** R5 requires zero occurrences in `Dispatch.lean` of each:
  `private partial def executeEffectsWith`,
  `private partial def awaitGreeting`, `private partial def awaitPong`,
  `private partial def drainSid`, `private partial def drainInterestsFrom`,
  `private partial def pumpPullsFrom`, `private partial def finishOwner`,
  `private partial def fetchDrain`, `private partial def fetchReceive`,
  `private partial def writeHandlerPublications`,
  `private partial def runHandlerDispatcher`,
  `private partial def failRequestWaiters`,
  `private partial def failFlushWaiters`,
  `private partial def resolveFlushWaiters`,
  `private partial def closePullMailboxes`,
  `private partial def bridgeWriter`, `private partial def readLoop`,
  `private partial def ownerLoop` and `let rec replay`. It does not assert
  absence of `clientDriverLoop` or of the generic wait, pure and test-only
  tokens kept by R6.
- **Why:** the owner-path CPS loops must be retired from `Dispatch.lean`, while
  the retained generic wait primitives and documented controls keep the source
  live enough for the absence relation to mean something.
- **Reachability: `red`** at `b6c4fe6a71c8af4a64e4014cac33d474fb234776`.
- **Base observation:** base contains the CPS `partial def` loops and the
  `let rec replay` walk with positive counts for every R5 absence token, so R5
  fails at its own Then with the base counts shown and the selector exits `1`.

### CL12 — retained local-dispatch controls present

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `retained-local-dispatch-controls-present`
  (R6).
- **Then:** R6 requires positive occurrences of each retained literal in
  `Dispatch.lean`: `private partial def Mailbox.take {α : Type} (mailbox : Mailbox α)`,
  `private partial def ResultCell.await {α : Type} (cell : ResultCell α)`,
  `private partial def ReplayCell.await {α : Type} (cell : ReplayCell α)`,
  `private partial def recv {α : Type} (queue : OwnerQueue α)`,
  `private partial def releasePermits (ready : LeanIn.Task.Sync.Semaphore)`,
  `private partial def unresolvedRequests : List RequestWaiter → IO (List RequestWaiter)`,
  `private partial def countPingsFrom (bytes : ByteArray) (index count : Nat) : Nat`,
  `private partial def awaitReleased (clock : LeanIn.Runtime.Clock) (remaining : Nat)`,
  `private partial def holdLoop (clock : LeanIn.Runtime.Clock) (remaining : Nat)`,
  `private def recoveryDriver (client : Client) (attempt : Nat)`,
  `private def completeReplacement (client : Client) (engine : Engine)`,
  `Tls.readPrefaceOn bridgeTransport bridge`,
  `Tls.startOn bridgeTransport bridge`,
  `namespace Nats.Transport.LeanIn.WorkerEngine` and `def Episode`.
- **Why:** the retained generic wait primitives, recovery, tcp/tls bridge and
  facade anchors must remain visibly present on the same detector in the same
  run as the absence relation, so a deleted or truncated source cannot satisfy
  R5; the old wss bridge literal is no longer a control because the source
  must not contain it.
- **Reachability: `red`** for the scenario set through R1–R5; R6 is the
  same-detector affirmative control and passes at both revisions.
- **Base observation:** R6 passes at
  `b6c4fe6a71c8af4a64e4014cac33d474fb234776` with positive counts for every
  retained literal and passes on the compiled-local worktree, while R1–R5 fail
  at their own Then at base.

### CL13 — compiled ws/wss owner and reader machines present

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `compiled-ws-owner-reader-machines-present`
  (R7).
- **Then:** R7 requires positive occurrences of the exact literals
  `private async def wsConnectionReader (route : DispatchRoute) (client : Client)`,
  `private async def wsConnectionBody (push : LeanIn.Task.Item → BaseIO Unit)`,
  `private def setupWebSocketChannel (setup : EpisodeSetup) :`,
  `LeanIn.Task.Async.spawn`,
  `(wsConnectionBody push route client engineCell setup record)`,
  `await (LeanIn.Async.Machine.awaitOp route (Channel.setupWebSocketChannel setup))`,
  `await (wsConnectionReader.spawn push readerRoute client epoch channel)`,
  `await (LeanIn.Async.Machine.awaitOp route (readerTurn client epoch channel carried))`,
  `WebSocket.connect wsConfig setup.hooks setup.clock wireStop` and
  `WebSocket.Config`.
- **Why:** the ws/wss episode owner and reader must be non-`PinnedConn` compiled
  machines spawned on the worker lane, the owner must call the adapter setup on
  the worker route, the reader must park through the channel view read route,
  and the setup must pass the adapter `WebSocket.Config` and call
  `WebSocket.connect` without bridge or stream-transport injection.
- **Reachability: `red`** at `7b79e9dc89ee9ce2567dbcae76f575fb602884a0`.
- **Base observation:** at base `7b79e9dc…` the source archive lacks
  `setupWebSocketChannel`, `wsConnectionBody` and `wsConnectionReader` (zero
  counts for their headers, spawn and adapter setup literals), so R7 fails at
  its own Then with zero counts; the retained control literals in R6 still
  have positive counts as the same-detector affirmative control.

### CL14 — old bridge-based setup is absent from `setupEpisodeChannel`

- **Actor:** the source-conformance reader over `Dispatch.lean`.
- **Boundary:** `NatsTransport/LeanIn/Dispatch.lean` as UTF-8 text and the
  `setupEpisodeChannel` declaration slice between its declaration header and
  the `Map the WebSocket adapter's establishment stages` comment.
- **Given:** the source file exists at the package-relative path.
- **When:** the selector evaluates `ws-legacy-bridge-setup-absent` (R8).
- **Then:** R8 requires zero occurrences in `Dispatch.lean` of
  `WebSocket.connect bridgeTransport` and
  `WebSocket.connect (Tls.Stream.transport stream)`; requires the
  `setupEpisodeChannel` slice to be found and to contain zero
  `WebSocket.connect` occurrences while containing positive occurrences of
  `mkTcp`, `mkTls`, `Tls.startOn bridgeTransport bridge` and
  `readTlsPreface`. The detail line reports the global literal counts and the
  slice-found flag and per-literal slice counts.
- **Why:** `ws`/`wss` no longer establish through a `PinnedConn` bridge inside
  `setupEpisodeChannel`; that member handles only tcp/tls, while the adapter
  setup lives in `setupWebSocketChannel`.
- **Reachability: `red`** at `7b79e9dc89ee9ce2567dbcae76f575fb602884a0`.
- **Base observation:** at base `7b79e9dc…` `Dispatch.lean` contains
  `WebSocket.connect bridgeTransport` in the `ws` branch and
  `WebSocket.connect (Tls.Stream.transport stream)` in the `wss` branch, and
  its `setupEpisodeChannel` slice contains `WebSocket.connect`, so R8 fails at
  its own Then with positive counts while R6's retained tcp/tls anchors pass
  as the same-detector affirmative control.

**Shared base observation.** At base
`b6c4fe6a71c8af4a64e4014cac33d474fb234776` the source-text boundary exists and
the selector exits `1` with
`COMPILED-LOCAL|result|FAIL|5 of 6 relations failed`: R1–R5 fail at their own
Then, while R6 passes as the same-detector affirmative control. On the compiled
local-dispatch worktree all six relations pass
(`COMPILED-LOCAL|result|PASS|6 relations`).

At base `7b79e9dc89ee9ce2567dbcae76f575fb602884a0` the updated selector's
source-text boundary exists; R6 and the historical controls still hold while
the new R7 (missing ws/wss owner/reader anchors) and R8 (old bridge setup
present in `setupEpisodeChannel`) fail at their own Then, so the source
relations fail `2 of 8`. Because the updated dispatch driver itself is
compile-red on the missing ws/wss machine declarations at that base, the
source-relation observation against the base `Dispatch.lean` bytes is taken
with the built source-detector executable reading the base archive's source
file. On the final worktree all eight relations pass
(`COMPILED-LOCAL|result|PASS|8 relations`).
