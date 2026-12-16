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
  `Dispatch.lean:134`). The peer's bytes and the driver's calls are the only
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

### ar — the abandoned-read rule keeps a mid-stream delivery stream exact and ordered

The `ar` selector prints one `AR|<relation>|PASS|…` or `AR|<relation>|FAIL|…`
line per relation and ends with `AR|result|PASS|<n> relations` or
`AR|result|FAIL|<failed> of <n> relations failed`. It exits `0` when every
relation holds, `1` when a relation fails, and `2` when the run could not reach
its observations (a listener, a watchdog bound, a start, a subscribe, a
delivery observation, a flush, a close, or a runtime-loop failure).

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
- **Boundary:** the public delivery surface. The race composition
  (`Pinned.race2` of `PinnedConn.recv?` against the owner wake cell) and the home
  internals (cap-1 channel, one-slot handoff cell, homeDone events) are
  implementation sites and are never asserted directly. The composition relies
  on LeanIn v0.18's abandoned-read contract family: stop-raced `recv?`
  `leanin:LeanIn/Runtime/Net.lean:1210`, `race2` `:1086`, pinned-conn SC1–SC6,
  and the `lbc*` stop-ends-pending-read selectors.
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

**Why:** when an owner wake wins the read race while `PinnedConn.recv?` is
parked, LeanIn's abandoned-read rule delivers later bytes to the newest read
ticket. A delivery path that does not re-issue a fresh read after a wake, or
that drops or duplicates queued frames while offering them to a bound home,
loses or repeats sequence numbers across the wake boundary. Comparing the
handler's delivered sequence with the peer's sent sequence across a control
event that crosses that boundary makes lost, duplicated or reordered delivery
observable at the public surface without asserting the internal race state.
