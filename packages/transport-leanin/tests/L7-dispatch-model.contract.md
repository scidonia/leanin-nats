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
