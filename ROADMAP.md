# LeanIn transport for nats-lean

## Purpose

`packages/transport-leanin` adds a fifth optional package to this repository: a
LeanIn-backed implementation of all four NATS carriers (`nats://`, `tls://`,
`ws://`, `wss://`) and of the service responder over LeanIn's runtime. The
package owns no NATS protocol semantics. It drives `Nats.Client.Session`,
`Nats.Service.Session`, `Nats.Service.Contract` and `Nats.Service.Answer`
unchanged, and supplies only the socket, the runtime, the effect executor and
the service scheduling that the core deliberately leaves to a package.

LeanIn already provides the primitives:

- `LeanIn.Net.Transport` with the cancelable `recv?` whose stop or deadline
  consumes no byte;
- `LeanIn.Net.Tcp` with typed connect/DNS/deadline errors, IPv4 and IPv6, and
  the exclusive `claim` handoff;
- `LeanIn.Net.Tls` with verified TLS over an already-connected TCP client,
  `readPreface` for NATS direct TLS's plaintext `INFO`, `close_notify` and
  truncation detection;
- `LeanIn.Net.WebSocket`, generic over `Net.Transport`, with `ws://` and
  `wss://` composition;
- `LeanIn.Task.Sync`'s closeable channel, wait group, mutex and semaphore;
- `LeanIn.Async.Service` and `LeanIn.Async` compiled `async def` machines.

The package is one package, not four, because every carrier is LeanIn-backed
and shares one channel, one client engine and one service runtime. The core
never imports it, and it never imports `NatsTransport` or `NatsTransportWs`.

## Collector and delivery

| parameter | value |
|---|---|
| collector | `leanin-transports` |
| base | `origin/main` |
| merge | `merge` |
| delivery | `branch` |
| CI | `advisory` |
| final pull request | none; the user has not asked for one |

The collector is first brought to `origin/main` (the current worktree is an
earlier ancestor) before the first item is dispatched. The roadmap then stays
static; item branches are cut at the collector tip and merged back locally. No
item branch is pushed, and no pull request is opened.

## Decisions

1. **Native runtime surface.** The package's public API is LeanIn-native:
   `Task.EAsync`/`Task.Async` in, typed errors on the error channel. It does not
   own an executor, does not export an `IO` client facade, and never calls
   `Async.block` or the stock `Std.Async` socket reactor. A caller runs the
   client program with `LeanIn.Runtime.run`, as every LeanIn executable does.
2. **One channel over four carriers.** `Nats.Transport.LeanIn.Channel` is the
   package's only socket value. Its `Endpoint` selects the scheme; `nats://`
   and `ws://` connect TCP, `tls://` reads the plaintext `INFO` and upgrades
   that same socket with `Tls.start`, and `wss://` upgrades and then upgrades
   again with `WebSocket.connectOver`. No carrier has a second channel
   implementation.
3. **No second protocol or service semantics.** The client engine feeds bytes
   to `Nats.Client.Session.feed` and carries out the session's ordered effects.
   The service runtime admits requests through `Nats.Service.Session.step`,
   completes them through `Session.completeWith`, and publishes the answer the
   `Answer`'s proof covers. The package adds no transition of its own.
4. **Machine handlers are the handler surface.** A service handler is an
   external `async def` machine over the accepted payload and its acceptance
   proof; its `Completion` carries `Nats.Service.Answer contract payload`, so
   the answer's proof still travels in the value. The existing `IO` handler
   remains usable only through an explicitly documented compatibility bridge
   that runs as one carrier step; it is not the route the package recommends.
5. **Trust is LeanIn's.** OpenSSL in `LeanIn.Net.Tls` makes the chain, name and
   protocol decisions for `tls://` and `wss://`; `Config.caFile` is an
   additional PEM anchor, and there is no setting that skips verification. The
   package re-derives nothing and proves nothing about OpenSSL.
6. **Pinned source.** `scidonia/leanin` is pinned at
   `be15e0f69ca6d922a05db50e3168d77bb2f314ba` in the Lake manifest and as a
   source-only flake input. Lake builds LeanIn's transitive `netuv` and
   `leanintls` extern libraries into a dependent executable automatically; the
   package supplies `-luv -lssl -lcrypto` in its package link arguments.
7. **Exact-key service routing only.** The package serves the core's exact-key
   `Nats.Service`, as both existing transports do. Wildcard service routing is
   model-only in the core and is not part of this package.
8. **One carried inaccuracy is corrected here.** `docs/architecture.md:182-184`
   says LeanIn has no native client socket and `:638-640` says running the
   client on LeanIn's executor is deferred. Both predate LeanIn's client work
   and contradict this roadmap. L0 corrects exactly those two passages inside
   its expanded boundary, pointing at this roadmap and stating that the NATS
   transport over LeanIn is planned rather than delivered. No other
   documentation changes in L0; the wiki stage reports rather than edits beyond
   its owned paths.
9. **The package inventory is not left stale.** Adding the package makes
   `packages/README.md` say five packages exist while six do. L0 also owns that
   one file and corrects the count and inventory row, stating that the package
   is a bootstrap only and the four carriers and service runtime are planned.
   The package README and the gate wiring remain in L5.
10. **Link evidence is archive sensitivity, not flag removal.** Lean 4.35's
    `lean_get_linker_flags` already adds `-luv`, `-lssl` and `-lcrypto`, so
    removing a duplicate package flag proves nothing. L0 observes the effective
    final link command and the archive symbols; a controlled link with LeanIn's
    `netuv` archive omitted must fail with unresolved `np_uv_*` symbols.
    A live TLS reference and the `leanintls` proof belong to L1, where TLS is
    actually called, and are not a reason to broaden L0.
11. **Two inventory tables are L5's.** The `## Packages` table in
    `docs/architecture.md` and the root `README.md` layout/inventory still
    enumerate five packages and no `leanin`/libuv source input. L0 reports them
    as documentation gaps and does not expand C6; L5 reconciles both to the
    six-package tree and the pinned source input.

## Interfaces

| artifact | produced by | consumed by | shape |
|---|---|---|---|
| package build surface | L0 | L1–L5 | `lakefile.lean`, pinned manifest, `netuv`/`leanintls` link args, the non-default executable targets below |
| `Endpoint` and `Channel` | L1 | L2 | scheme, host, port, `ws` target, optional `caFile`, read size; `connect`, `read?`, `write`, `close`, and the recorded TLS failure |
| `ClientError` and `Client` | L2 | L3, L4 | `start`, `publish`, `subscribe`, `unsubscribe`, `request`, `flush`, `drain`, `close`, `nextEvent`, `waitClosedDetailed`, `Subscription.next` |
| WebSocket contracts | L3 | L5 | the `ws://`/`wss://` fixtures and the public-client observations |
| `MachineHandler` and `Service` | L4 | L5 | `start`, `Responder.drain`, `Responder.nextFault`, `Entry.cancel`, and the compiled-machine handler constructor |
| workspace gate and docs | L5 | users | `scripts/check.sh`, package README, `packages/README.md`, the echo example |

L1 declares the package library and these non-default executable targets so a
later item only creates its root module and does not edit the manifest:
`nats-transport-leanin-contract-channel`, `-contract-client`, `-contract-ws`,
`-contract-wss`, `-contract-service` and `-contract-service-ws`. L0 kept only
the smoke executable; the build surface belongs to the first carrier item.

```mermaid
graph TD
  L0["L0 · pin, build, link"] --> L1["L1 · four-carrier channel"]
  L1 --> L2["L2 · client engine"]
  L2 --> L3["L3 · WebSocket carriers"]
  L2 --> L4["L4 · service and machine handlers"]
  L3 --> L5["L5 · gate, docs, example"]
  L4 --> L5
```

## Items

| id | outcome | profile | workflow |
|---|---|---|---|
| L0 | the package builds and links LeanIn, and a LeanIn socket program runs from it | Standard | build-first |
| L1 | one byte channel carries all four schemes with typed failures and lossless cancellation | Assurance | build-first |
| L2 | the public client drives the core session over `nats://` and `tls://` | Assurance | build-first |
| L3 | `ws://` and `wss://` work end to end through the same public client | Assurance | build-first |
| L4 | the service model is served with compiled machine handlers and a counting drain | Assurance | build-first |
| L5 | the package joins the workspace gate, documentation and a worked example | Standard | build-first |

L3 and L4 are independent after L2: L3 owns only WebSocket contract fixtures,
and L4 owns the service modules and their direct-carrier contracts. L5 depends
on both.

## Verification

- Every behavior item writes its scenarios under
  `packages/transport-leanin/tests/`, with the actor, the public boundary, the
  observable outcome and the exact command, in the idiom of the existing
  packages.
- The contract gate is the Assurance floor's: each scenario's own `Then`
  assertion is observed failing before the implementation is accepted. Where a
  behavior is greenfield, the planner names an authorized staged cut (the
  public entry point wired to a refusing path that still has a caller on the
  scenario's boundary) and records that observation; a missing module,
  unresolved import or compile error is not accepted as a red.
- Carrier evidence uses loopback `nats-server` 2.15.3, test-controlled peers and
  generated certificates only. No scenario reaches a non-loopback address.
- The fast set is the package's channel, client and service contracts, run by
  `scripts/check.sh`. The `ws://`, `wss://`, direct-TLS and service-over-WebSocket
  contracts are the slow set under `NATS_LEAN_SLOW=1`, because they generate
  certificates or drive a real WebSocket listener.
- The final gate is `nix develop -c bash scripts/check.sh`, the slow set with
  `NATS_LEAN_SLOW=1`, `nix flake check`, and the example's own run against a
  local broker.

## Out of scope

Reconnect, subscription replay, connection pooling, JetStream client operations,
KV/object store, wildcard service routing, client certificates, proxies, HTTP/2
or QUIC, an `IO` client facade, and any change to the core's pure model or its
proofs. The package does not add a theorem; its evidence is behavior against the
carrier and the broker, and LeanIn's OpenSSL bridge remains trusted native code.

```json
{
  "version": 1,
  "collector": "leanin-transports",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "items": [
    {
      "id": "L0",
      "title": "Pin LeanIn and make the package build",
      "outcome": "`packages/transport-leanin` is a Lake package against the pinned `scidonia/leanin` source; it builds LeanIn's transitive `netuv` and `leanintls` extern libraries with libuv and OpenSSL, and a package executable connects and exchanges bytes through `LeanIn.Net.Tcp` from a LeanIn executor and scheduler.",
      "dependsOn": [],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/transport-leanin/lean-toolchain",
        "packages/transport-leanin/NatsTransportLeanInTest/Smoke.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/SmokePeer.lean",
        "docs/architecture.md",
        "packages/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l0-package-bootstrap",
      "evidence": [
        "`nix develop -c bash -c 'cd packages/transport-leanin && lake build && ./.lake/build/bin/nats-transport-leanin-smoke'` runs a LeanIn TCP exchange on loopback and observes the peer's exact bytes and clean close",
        "the effective final link command for the smoke executable names LeanIn's `netuv` archive and the built `leanintls` archive; the linked LeanIn module object (`LeanIn/Runtime/Io.c.o.export`) carries undefined `np_uv_*` symbols that `libnetuv.a` defines, and a controlled link with the `netuv` archive omitted fails with those unresolved symbols; duplicate `-luv`/`-lssl`/`-lcrypto` flags are not used as a sensitivity control because Lean 4.35's own linker flags already supply them",
        "`lake-manifest.json` records `leanin` at `be15e0f69ca6d922a05db50e3168d77bb2f314ba`, and `flake.nix` carries the same revision as a source-only input",
        "the package imports only `Nats` and `LeanIn`; the smoke program calls no `Std.Async` operation"
      ],
      "commit": "build: add the leanin transport package against the pinned runtime"
    },
    {
      "id": "L1",
      "title": "One byte channel over four carriers",
      "outcome": "`Nats.Transport.LeanIn.Channel` connects over `nats://`, `tls://`, `ws://` and `wss://` from LeanIn's TCP, verified TLS and generic WebSocket clients; it carries bytes one reader and one writer at a time, its stop and deadline lose no bytes, its close wakes parked work and is idempotent, and connect, TLS, WebSocket and transport failures stay typed and distinct. The package library and the non-default contract executable targets are declared here so later items add only their roots.",
      "dependsOn": ["L0"],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
        "packages/transport-leanin/tests/L1-channel-tcp.contract.md",
        "packages/transport-leanin/tests/L1-channel-tls.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws.contract.md",
        "packages/transport-leanin/tests/L1-channel-wss.contract.md",
        "packages/transport-leanin/tests/L1-channel-cancellation.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l1-byte-channel",
      "evidence": [
        "`lakefile.lean` declares the `NatsTransportLeanIn` library and the non-default contract targets; `lake build` still builds only the library and smoke, and the channel contract builds by target name",
        "`nix develop -c ./.lake/build/bin/nats-transport-leanin-contract-channel` passes one contract per scheme against loopback `nats-server` 2.15.3 and test-controlled peers",
        "`nats://` and `ws://` exchange exact bytes; `tls://` reads `INFO` in plaintext and upgrades the same socket; `wss://` verifies before the WebSocket upgrade and carries the same bytes",
        "a parked read stopped or expired leaves the later bytes for the next read, and a second concurrent read is a typed `busy`, with the same-run control that an unstoppped read receives them",
        "an untrusted chain, a name mismatch, a stalled handshake, a plaintext tail before TLS and a truncation without `close_notify` each produce their typed failure, each with a positive control that the same path succeeds when the cause is removed",
        "close is idempotent and wakes a parked read and write; the package source imports no `Std.Async` module and calls no `Async.block`"
      ],
      "commit": "leanin: add the four-carrier byte channel"
    },
    {
      "id": "L2",
      "title": "Client engine over the channel",
      "outcome": "`Nats.Transport.LeanIn.start` and the client commands drive the core `Nats.Client.Session` over the LeanIn channel for `nats://` and `tls://`: the greeting's `CONNECT` completes before `start` returns, effects run in the session's order, subscriptions deliver through their mailboxes, requests settle on answer, timeout, `noResponders` or close, flush waits for its `PONG`, drain ends cleanly and close is abrupt, with typed refusals and end causes.",
      "dependsOn": ["L1"],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md",
        "packages/transport-leanin/tests/L2-client-tls.contract.md",
        "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
        "packages/transport-leanin/tests/L2-client-errors.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l2-client-engine",
      "evidence": [
        "`nix develop -c ./.lake/build/bin/nats-transport-leanin-contract-client` drives `start`, publish/subscribe, request/reply, `noResponders`, timeout, flush, drain, close, `nextEvent` and `waitClosedDetailed` over `nats://` and `tls://` against a real broker",
        "the wire order is the session's effect order: a publish and its flush are observed by the server in that order, and no second writer can interleave between two effects of one transition",
        "a malformed frame, a peer close, a TLS truncation and a failed command each report their own typed `ClientError`; a command after close is refused and adds no wire command",
        "`start` returns only after `CONNECT` is written, and a server that accepts and never greets is ended within `connectTimeoutMs`",
        "a direct-TLS refusal is `ClientError.tls` carrying the shared LeanIn `Tls.Error`, never a plaintext fallback or a generic transport message"
      ],
      "commit": "leanin: add the client engine over the byte channel"
    },
    {
      "id": "L3",
      "title": "WebSocket carriers through the public client",
      "outcome": "The same public client carries `ws://` and `wss://` end to end: RFC 6455 binary messages reach the core unchanged, a text frame is refused rather than reinterpreted, fragmented messages and ping/pong behave, the close handshake is bounded, an upgrade refusal is `connect`, and a `wss://` chain, name, handshake or stream failure is the typed TLS cause.",
      "dependsOn": ["L2"],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransportLeanInTest/ContractWs.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractWss.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/WsPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/WssFixture.lean",
        "packages/transport-leanin/tests/L3-ws-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l3-websocket-carriers",
      "evidence": [
        "`nix develop -c ./.lake/build/bin/nats-transport-leanin-contract-ws` drives the public client against a real `nats-server` WebSocket listener and against test peers for the refused upgrade, fragmented message and bounded close",
        "`nix develop -c ./.lake/build/bin/nats-transport-leanin-contract-wss` drives verified `wss://` against a TLS WebSocket listener with a generated CA and observes the exact `CONNECT`, `PUB` and `PING`/`PONG` trace on that connection",
        "a text frame ends the client as a typed transport failure; the binary control on the same peer delivers the payload byte for byte",
        "an untrusted chain, a name mismatch, a stalled handshake and a cut without `close_notify` each report `ClientError.tls` with the matching constructor, and each is paired with a same-run accepted connection",
        "no scenario reaches outside loopback; certificates and the broker process do not outlive the run"
      ],
      "commit": "leanin: cover the WebSocket carriers through the public client"
    },
    {
      "id": "L4",
      "title": "Service runtime and machine handlers",
      "outcome": "`Nats.Transport.LeanIn.Service.start` serves the core responder model over the LeanIn client: requests are admitted through `Nats.Service.Session.step`, handlers are external compiled `async def` machines whose completion carries `Nats.Service.Answer contract payload`, accepted handler and publication work is counted and drained, cancellation settles an entry and publishes nothing, duplicate subjects answer once, and a handler or publication failure reaches the fault channel without stranding the accepted work.",
      "dependsOn": ["L2"],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/MachineHandler.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l4-service-handlers",
      "evidence": [
        "`nix develop -c ./.lake/build/bin/nats-transport-leanin-contract-service` serves requests over a real broker and observes the handler's bytes on the request's exact reply subject",
        "a slow machine handler does not block an unrelated request: the fast request is answered while the slow handler is still held, and the same run controls that the slow answer arrives after release",
        "drain stays pending while an accepted handler runs, stays pending while its publication runs, and returns only after both finish; closing the client directly remains the abrupt route",
        "a failing handler is reported on `nextFault` and its accepted unit is released; a non-failing handler on the same service publishes through the same detector",
        "`Entry.cancel` retires a running entry, publishes nothing and leaves drain unblocked, with a non-cancelled control entry on the same service that does publish",
        "a wildcard subject is refused at start before a `SUB`, a repeated exact key creates one responder, and a failed setup or flush withdraws what it subscribed",
        "`NatsTransportLeanInTest/MachineHandler.lean` declares its handler in that module, awaits a timer and a pending operation across suspensions, and returns a proof-carrying `Answer`; an `IO` bridge handler is exercised only through the documented compatibility path"
      ],
      "commit": "leanin: serve the service model with machine handlers"
    },
    {
      "id": "L5",
      "title": "Workspace gate, WebSocket service contracts and example",
      "outcome": "The package is part of the repository's gate and documentation: `scripts/check.sh` builds it and runs its fast contracts, the slow `ws`/`wss` and TLS contracts run under `NATS_LEAN_SLOW=1`, the service is exercised over `ws://` and `wss://`, `packages/transport-leanin/README.md` and `packages/README.md` state its interfaces and trust boundary, `examples/leanin-echo/` is a worked server and client on the public surface, and the architecture `## Packages` table and root `README.md` layout table are reconciled to the six-package tree and the `leanin`/libuv source input.",
      "dependsOn": ["L3", "L4"],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/transport-leanin/README.md",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractServiceWs.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServiceWsFixture.lean",
        "packages/transport-leanin/tests/L5-service-ws.contract.md",
        "packages/transport-leanin/tests/L5-service-wss.contract.md",
        "packages/README.md",
        "README.md",
        "docs/architecture.md",
        "AGENTS.md",
        "scripts/check.sh",
        "scripts/packages-build.sh",
        "examples/leanin-echo",
        "code_map/modules.md",
        "code_map/boundaries.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l5-integration",
      "evidence": [
        "`nix develop -c bash scripts/check.sh` builds the package and runs its fast channel, client and service contracts with the core and the existing transports",
        "`NATS_LEAN_SLOW=1 nix develop -c bash scripts/check.sh` runs the `ws://`, `wss://`, direct-TLS and service-over-WebSocket contracts",
        "`nix flake check` passes with the `leanin` source placed by the sandbox override and with `libuv` and OpenSSL present",
        "`nix develop -c bash -c 'cd examples/leanin-echo && lake build && <the example server and client commands>'` answers a request through a compiled machine handler and shows the client's typed surface",
        "a service over `ws://` and over `wss://` answers on the exact reply subject and drains cleanly, with the same observation over both carriers",
        "the package README names the pinned LeanIn revision, the four carriers, the machine-handler surface, the trusted OpenSSL bridge and the contract commands; `packages/README.md` and `AGENTS.md` list the package and its gate step",
        "`docs/architecture.md`'s `## Packages` table and `README.md`'s layout/inventory table list the sixth package and the `leanin`/libuv source input, with no five-package enumeration or LeanWS-only input claim remaining",
        "`packages/README.md`'s “Adding a package” guidance covers the `lakefile.lean` link-argument case this package uses, not only the native-C-target exception"
      ],
      "commit": "docs: integrate the leanin transport package"
    }
  ]
}
```
