# Roadmap: LeanIn v0.22 runtime transformation

## 1. Purpose

The LeanIn v0.22.1 release supplies the primitives the transport runtime was
waiting on: the lane-handoff family (`LaneHandoff.Mpsc` with its data and
control lanes, `Spsc`, the `MpscControl.turn` policy), `SharedWake` /
`ExternalWorker`, the parked-lane attach (`ParkedLane.Home` / `Lane`), the
generic `Drain` combinator, the heterogeneous `Runtime.select`, machine-await
composition with compiled `async def` machines (including `PinnedConn`-carried
pinned-body machines and `Runtime.connectPinned`), and the machine-form
cancelable pin receive (`PinnedConn.recvWith?`, `recvAsync`). sc-http-lean
v0.23.0 adds the `WebSocketLeanin.Socket` byte-stream view and its contracts.

This roadmap converges `packages/transport-leanin` onto those primitives:
- the dispatch model's handoffs move onto the lane-handoff family (proper
  multiplexing);
- the dispatch owner loop and the general client engine become compiled
  `async def` machines (machine-compiled defunctionalization);
- the WebSocket layer adopts the Socket-pattern view on our own carrier, and
  the service routes gain `ws`/`wss` carriers;
- handler machines gain true-during publish and awaited NATS/HTTP capabilities.

## 2. Items

| id | item | profile | outcome |
| --- | --- | --- | --- |
| B1 | Pin bump | Standard | LeanIn v0.22.1, sc-http-lean v0.23.0 and sc_tls v0.7.0 are pinned in every flake, lakefile, manifest and example, the toolchain pairing is consistent, and the gate is green on the migrated API. |
| H1 | Dispatch handoffs on the lane-handoff primitives | Assurance | The dispatch episode's handoffs run on `LaneHandoff.Mpsc`/`SharedWake`/`ParkedLane` with the hand-built mutex/condvar/Channel scaffolding deleted; dispatch and service selector unions stay green. |
| M1 | Compiled-machine dispatch owner loop | Assurance | `Dispatch.lean`'s owner loop, reader and handshake walk are compiled `async def` machines over `PinnedConn`/machine-await; the typed two-outcome exit feeds the existing retry loop; selectors stay green. |
| S1 | Machine handler capabilities | Assurance | A service handler machine can publish true-during, await a NATS request/reply and an HTTP exchange on its own carrier through a capability environment; delivery failures are typed and scoped. |
| W1 | WebSocket socket view on our carrier | Standard | The WebSocket layer exposes the sc-http Socket-pattern view over our own carrier, with retained suffix, close codes, stop/deadline composition and typed write-after-close; WS/WSS selectors stay green. |
| W2 | `ws`/`wss` service dispatch carriers | Assurance | All five service routes serve over `ws://` and `wss://` through the socket view and the episode transport abstraction; the scheme-refusal contract is re-derived red-first. |
| C1 | Client engine on compiled machines | Standard | `Client.lean`'s live owner loop and reader run as compiled `async def` machines with unchanged behaviour on the client selector suite. |

Dependency shape: B1 is the root. After B1, H1, W1 and C1 run concurrently.
M1 follows H1; W2 follows W1 and M1. S1 follows M1. S1 and W2 both touch the
service files and serialize (S1 before W2); all other overlap is advisory
(reader pages).

## 3. Interfaces

- `PINS` (owner B1): the LeanIn v0.22.1 / sc-http-lean v0.23.0 / sc_tls
  v0.7.0 pin set. Every other item consumes it.
- `HOFF` (owner H1): the dispatch handoff surface on the LeanIn lane-handoff
  primitives (`Dispatch.lean`). Consumed by M1, S1, W2.
- `DISPATCH` (owner M1): the compiled-machine dispatch episode loop
  (`Dispatch.lean`). Consumed by S1, W2.
- `SOCKET` (owner W1): the WebSocket socket-pattern byte-stream view over our
  carrier (`WebSocket.lean`). Consumed by W2.

## 4. Notes

- The gate is `nix flake check`. The workspace gate `scripts/check.sh` (with
  `scripts/check-slow.sh` for the slow selectors) and the item selectors are
  the runtime evidence; every item's final bytes carry both.
- `WebSocketLeanin` (the sc-http-leanin package) stays undepended: its package
  name collides with ours, its carrier is not injectable, and it would pull its
  own sc_tls. W1 adopts the Socket-pattern surface on our own carrier instead.
- LeanIn's `LeanIn.Async.Service` shell stays out; we keep the dispatch model.
- `Pinned.race2` is retired in LeanIn v0.20.0; B1 migrates any consumer and
  the next-wave items use the machine-await composition / `Runtime.select`.
- The proof-adoption issues (#112, #113, #114) and h2 remain outside this
  roadmap.

```json
{
  "version": 2,
  "collector": "dag/leanin-022",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix flake check",
  "interfaces": [
    {
      "id": "PINS",
      "name": "LeanIn v0.22.1 / sc-http-lean v0.23.0 / sc_tls v0.7.0 pin set",
      "owner": "B1",
      "surface": [
        "flake.nix",
        "flake.lock",
        "lakefile.toml",
        "lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json"
      ]
    },
    {
      "id": "HOFF",
      "name": "dispatch handoff surface on the LeanIn lane-handoff primitives",
      "owner": "H1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean"
      ]
    },
    {
      "id": "DISPATCH",
      "name": "compiled-machine dispatch episode loop",
      "owner": "M1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean"
      ]
    },
    {
      "id": "SOCKET",
      "name": "WebSocket socket-pattern byte-stream view over our carrier",
      "owner": "W1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/WebSocket.lean"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "B1",
      "title": "Bump LeanIn to v0.22.1, sc-http-lean to v0.23.0 and sc_tls to v0.7.0",
      "outcome": "The tree pins LeanIn v0.22.1 (cc6a4c3987580e1473dd51e3fe70974e92933d1b), sc-http-lean v0.23.0 (84b2c855746914d58543e95ca89f1c6f6847e543) and sc_tls v0.7.0 (bc212243774ad4bcb4fcc0b6ed8f3b85c75f2472) in every flake, lakefile, manifest and example manifest, with the Lean toolchain and flake leanPackages paired; the package compiles against the new API and the full gate is green.",
      "dependsOn": [],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "lean-toolchain",
        "lakefile.toml",
        "lake-manifest.json",
        "packages/transport-leanin",
        "examples",
        "scripts/check.sh",
        "scripts/check-slow.sh",
        "AGENTS.md",
        "README.md",
        "packages/README.md",
        "docs",
        "code_map"
      ],
      "overlap": "advisory",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "bump-leanin-0.22.1-sc-http-0.23.0",
      "evidence": [
        "every flake/lake manifest and lockfile resolves leanin to cc6a4c39..., sc-http-lean to 84b2c855... and sc_tls to bc212243..., and the lean-toolchain / flake leanPackages pairing is consistent",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0 on the final bytes",
        "the transport-leanin selector rows match the pre-bump counts: service 51, machine 13, drain 27, failure 21, wildcard 9, overlap 9; the channel and client selector sets; dispatch ar/ha/hc/hb/hw/hf/hq/hd/ec",
        "the migration's adopted-versus-preserved accounting names every reshaped LeanIn v0.18.0->v0.22.1 and sc-http-lean v0.20.0->v0.23.0 surface it adopts (including the retired Pinned.race2) and why any preserved surface stays"
      ],
      "commit": "deps: bump LeanIn to v0.22.1, sc-http-lean to v0.23.0 and sc_tls to v0.7.0"
    },
    {
      "id": "H1",
      "title": "Dispatch handoffs on LeanIn's lane-handoff primitives",
      "outcome": "The dispatch episode's owner-to-worker and worker-to-owner handoffs - the owner wake and control lane, the bounded return channel, per-home worker mailboxes, the shared handler pool and the pull home - run on LeanIn's lane-handoff family (LaneHandoff.Mpsc data and control lanes with attachOwner/awaitOwner/takeDataBatch/takeControl/settleInFlight/sealData/sealControl/drainSettled, SharedWake, and ParkedLane.Home/ExternalWorker where they fit), the hand-built Std.Mutex/Std.Condvar/Task.Sync.Channel scaffolding they replace is deleted, and the dispatch and service selector unions stay green.",
      "dependsOn": [
        "B1"
      ],
      "consumes": [
        "PINS"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/S3Gate.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/README.md",
        "docs/architecture.md",
        "code_map/boundaries.md"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/transport-leanin/README.md and the docs pages are shared with the other items as advisory reader-page edits",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the dispatch driver's ar/ha/hc/hb/hw/hf/hq/hd/ec selectors and the service driver's service, machine, drain, failure, wildcard and overlap selectors stay green at rows 51/13/27/21/9/9 on the final bytes",
        "a red-green contract pins the handoff behaviour: full and closed offers refuse (or park) with their typed outcome, takeDataBatch/takeControl charge in-flight, settleInFlight restores capacity, and drainSettled holds only with data, control and in-flight all empty",
        "the replaced hand-built machinery (per-home mutex/condvar mailboxes, the Task.Sync.Channel return channel and wake Join slot, the shared and pull Channel mailboxes) is absent from Dispatch.lean and Service.lean",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: dispatch handoffs on the LeanIn lane-handoff primitives"
    },
    {
      "id": "M1",
      "title": "Compiled-machine dispatch owner loop",
      "outcome": "Dispatch.lean's owner loop, live reader and handshake walk are compiled async def machines (per-function state type, step and run, awaited through the machine-await forms) instead of hand-written CPS partial def chains; the plain-TCP carrier dials through Runtime.connectPinned and runs the owner loop as a PinnedConn-carried pinned-body machine whose typed two-outcome exit feeds the existing retry loop, while the TLS carrier runs the same compiled loop over its verified stream adapter; the dispatch and service selector unions stay green.",
      "dependsOn": [
        "H1"
      ],
      "consumes": [
        "PINS",
        "HOFF"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
        "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
        "packages/transport-leanin/README.md",
        "docs/architecture.md",
        "code_map/boundaries.md"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/transport-leanin/README.md and the docs pages are shared as advisory reader-page edits",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "liveLoop, liveReader and the handshake walk are async def declarations whose emitted state type, step and run exist in Dispatch.lean, and no hand-written CPS partial def loop remains on the dispatch owner path",
        "the dispatch driver's ar/ha/hc/hb/hw/hf/hq/hd/ec selectors and the service driver's service, machine, drain, failure, wildcard and overlap selectors stay green at rows 51/13/27/21/9/9 on the final bytes",
        "the plain-TCP episode dials through Runtime.connectPinned with the owner loop as a PinnedConn-carried body, and its typed exit reaches the retry loop; the TLS episode runs the same compiled loop over its verified stream adapter",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: compile the dispatch owner loop as machines"
    },
    {
      "id": "S1",
      "title": "Machine handler capabilities: true-during publish and awaited operations",
      "outcome": "A service handler is an async def compiled machine that can await NATS operations on its own carrier while it runs: it can publish during execution so a peer observes the bytes before the reply (a local submit failure is visible to the handler and can condition its answer), await a NATS request/reply, and await a real HTTP exchange through a supplied capability environment carrying the client, pool, clock and handler-local push; the handler's continuation resumes on its carrier, a per-delivery failure is typed to the handler and the connection keeps serving; the deferred FIFO contract remains a compatibility fallback.",
      "dependsOn": [
        "M1"
      ],
      "consumes": [
        "PINS",
        "HOFF",
        "DISPATCH"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/MachineHandler.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md",
        "packages/transport-leanin/README.md",
        "AGENTS.md",
        "docs/architecture.md"
      ],
      "overlap": "serialize",
      "order": 20,
      "overlapNote": "Service.lean, Dispatch.lean, ContractService.lean and the service contract pages are shared with W2; S1 lands before W2",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a handler machine publishes during execution and a peer observes the published bytes before the reply in the handler's own interleaving; a local submit failure is visible to the handler and can condition its answer",
        "a handler machine awaits a NATS request/reply and a real sc-http-lean HTTP exchange on its own carrier and its continuation resumes on that carrier; two carriers' handlers both complete and drain settles",
        "the service, machine, drain, failure, wildcard and overlap selectors and the dispatch selector suite stay green on the final bytes",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: handler machine capabilities and true-during publish"
    },
    {
      "id": "W1",
      "title": "WebSocket socket view on our own carrier",
      "outcome": "The WebSocket layer exposes the sc-http-lean Socket-pattern byte-stream view over our own carrier - read?, readWith? (stop/deadline controls, retained suffix, message boundaries invisible), write (fragmenting at a stated bound), flush, ordered close, peerCloseInfo? (peer close code surfaced) and stream : ConnectedStream - and the Channel and client WS/WSS carriers run on that view; write-after-peer-close fails typed rather than parking, and the WS/WSS selector suites stay green.",
      "dependsOn": [
        "B1"
      ],
      "consumes": [
        "PINS"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/WebSocket.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
        "packages/transport-leanin/tests/L1-channel-ws.contract.md",
        "packages/transport-leanin/tests/L1-channel-wss.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws-extension-refusal.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws-fatal-refusal.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws-framing.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws-target-validation.contract.md",
        "packages/transport-leanin/tests/L1-ws-adapter-close-serialization.contract.md",
        "packages/transport-leanin/tests/L1-ws-adapter-fatal-release-failure.contract.md",
        "packages/transport-leanin/tests/L1-ws-adapter-head-suffix.contract.md",
        "packages/transport-leanin/tests/L1-ws-adapter-pong-cancellation.contract.md",
        "packages/transport-leanin/tests/L1-ws-adapter-upgrade-release-failure.contract.md",
        "packages/transport-leanin/tests/L3-ws-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
        "packages/transport-leanin/README.md",
        "docs/architecture.md"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/transport-leanin/README.md and docs/architecture.md are shared as advisory reader-page edits",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the WebSocket module exposes the socket-pattern operations on our carrier, and a red-green contract pins the retained-suffix and message-boundary behaviour: mixed message/view reads deliver contiguous non-duplicated octets",
        "peer close ends the stream as ordinary end with peerCloseInfo? returning the received code (1008 surfaced); write after peer close returns a typed failure and never hangs",
        "the channel and client ws/wss selectors (ws1, ws2, lbc1ws, lbc2ws, lbc4ws, wsf, slow wss1-wss3, client ws and wss) stay green on the final bytes",
        "no dependency on the websocket-leanin package is added (package-name collision, no carrier injection); the socket-pattern view is built on our carrier",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: WebSocket socket view on our carrier"
    },
    {
      "id": "W2",
      "title": "ws and wss service dispatch carriers",
      "outcome": "All five service routes start and serve over ws:// and wss:// endpoints as well as tcp:// and tls://: the typed unsupportedScheme refusal is replaced by a dispatched service route through the socket view and the episode's transport abstraction, with the scheme-refusal contract re-derived red-first and the dispatch and service selector unions plus new ws/wss route contracts green.",
      "dependsOn": [
        "W1",
        "M1"
      ],
      "consumes": [
        "PINS",
        "DISPATCH",
        "SOCKET"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
        "packages/transport-leanin/README.md",
        "README.md",
        "AGENTS.md",
        "docs/architecture.md"
      ],
      "overlap": "serialize",
      "order": 21,
      "overlapNote": "Service.lean, Dispatch.lean, ContractService.lean and the service contract pages are shared with S1; W2 lands after S1",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "C13's scheme-refusal red is replaced by a red-green ws/wss service route contract: a client on a loopback nats-server websocket listener starts a service over ws:// and over wss://, receives a request and answers it; no unsupportedScheme return remains for ws or wss",
        "the service selectors (service, machine, drain, failure, wildcard, overlap) and the dispatch selectors stay green at unchanged rows on the final bytes",
        "the ws/wss read path honours the read-slot stop/deadline contract so a parked connection closes without consuming a byte",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: serve ws and wss service routes"
    },
    {
      "id": "C1",
      "title": "Client engine on compiled machines",
      "outcome": "Client.lean's live engine (the owner loop, its drain/finish helpers and the fetch loops) is compiled async def machines over machine-await rather than hand-written CPS partial def chains; the client's observable behaviour is unchanged on the client selector suite.",
      "dependsOn": [
        "B1"
      ],
      "consumes": [
        "PINS"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
        "packages/transport-leanin/tests/L2-client-errors.contract.md",
        "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md",
        "packages/transport-leanin/tests/L2-client-tls.contract.md",
        "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
        "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md"
      ],
      "overlap": "advisory",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the client owner loop and its reader/drain helpers are async def declarations whose emitted state type, step and run exist in Client.lean, and no hand-written CPS partial def loop remains on the live engine path",
        "the client selectors stay green with unchanged rows: tcp, ws, lifecycle, errors, cross-call, released-loop, fetch, slow tls and wss, reconnect-replay and reconnect-controls",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: compile the client engine as machines"
    }
  ]
}
```
