# LeanIn transport for leanin-nats

> **Historical record.** This page records the package's roadmap and decisions
> as they were written; it is not a current-state description. The repository
> now pins LeanIn v0.34.0 at `49e73fd50da0d53ab2f9dbf07b659b24ef84397d` and
> `sc-http-lean` v0.29.0 at `b3e08795ea06af0ec02ef3d3d0487270b57b829f`, with
> the directly required `sc_tls` v0.9.0 at
> `d6496a88f9a08288b9fb418a40144095175deb86`; the package's own `Tls.lean`
> drives that session's OpenSSL bridge, and its current adopted-versus-preserved
> accounting is in `packages/transport-leanin/README.md`. The pin moves are compile-cone source-compatible with no source migration; sc-http-lean v0.29.0's H2 non-retaining client streaming (#240, `retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend (#241) and server-side TLS (#238, `packages/http-server-leanin`), and sc_tls v0.9.0's `Tls.Server` server-mode record session, are available and not adopted, deferred migrations. The earlier pins (`v0.9.2` at
> `10f532be87525381cd681fff1012ebaab7b8757b`, `v0.9.1`, `b365502`, `be15e0f`,
> `a8e1252`) and the `leanintls` wording below are the earlier record.
> Current interface,
> selectors, service topology, TLS coverage, and the passing channel WSS2/C11
> refusal `the server's certificate chain did not verify` with no untrusted
> Upgrade are in `packages/transport-leanin/README.md`. The current public API is
> `Connection` (the worker-bound connection owner and program-level registry),
> the short-lived `Client` and `Service` handles created by `Connection.client`
> and `Connection.service`, the shared typed `ConnectionError`, and the core
> `Nats.Headers.Builder`; the dated record below uses `Client` for the
> connection owner and `ClientError` for the shared error, and its service
> routes take a client, all of which those names supersede. The historical
> entries below are kept as history. The current WebSocket connection layer is
> sc-http-lean's `WebSocketLeanin` (`packages/websocket-leanin` over
> `packages/transport-leanin`) at pinned rev
> `b3e08795ea06af0ec02ef3d3d0487270b57b829f`; it owns the dial through
> `TransportLeanin`, the HTTP Upgrade, the RFC 6455 frame/message pump and the
> Socket-pattern view, with its contracts in `Http/WebSocket/*`,
> `packages/websocket-leanin/check/*` and `tests/websocket/*`. The package's thin
> adapter, Channel/Dispatch read and write surfaces, and Dispatch ws/wss
> invariant are stated in `packages/transport-leanin/README.md`; the
> `Http.WebSocket` codec wording in the purpose list, decisions and JSON record
> below records the earlier state and is superseded by that layer.

## Purpose

`packages/transport-leanin` adds the optional LeanIn-backed transport package to this repository: a
LeanIn-backed implementation of all four NATS carriers (`nats://`, `tls://`,
`ws://`, `wss://`) and of the service responder over LeanIn's runtime. The
package owns no NATS protocol semantics. It drives `Nats.Client.Session`,
`Nats.Service.Session`, `Nats.Service.Contract` and `Nats.Service.Answer`
unchanged, and supplies only the socket, the runtime, the effect executor and
the service scheduling that the core deliberately leaves to a package.

LeanIn already provides the carriers and runtime; `sc-http-lean` supplied the
WebSocket codecs recorded at the time (the current connection layer is
`WebSocketLeanin`; see the note above):

- `LeanIn.Net.Transport` with the cancelable `recv?` whose stop or deadline
  consumes no byte;
- `LeanIn.Net.Tcp` with typed connect/DNS/deadline errors, IPv4 and IPv6, and
  the exclusive `claim` handoff;
- `LeanIn.Net.Tls` with verified TLS over an already-connected TCP client,
  `readPreface` for NATS direct TLS's plaintext `INFO`, `close_notify` and
  truncation detection;
- `Http.WebSocket`'s handshake, frame and message codecs from `sc-http-lean` as
  recorded then (superseded by `WebSocketLeanin` from `packages/websocket-leanin`
  over `packages/transport-leanin`), layered over those TCP and TLS clients for
  `ws://` and `wss://`;
- `LeanIn.Task.Sync`'s closeable channel, wait group, mutex and semaphore;
- `LeanIn.Async.Service` and `LeanIn.Async` compiled `async def` machines.

The package is one package, not four, because every carrier is LeanIn-backed
and shares one channel, one client engine and one service runtime. The core
never imports it, and it did not import `NatsTransport` or `NatsTransportWs`.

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
   that same socket with `Tls.start`, and `wss://` runs the shared WebSocket
   upgrade over that verified stream as written then (superseded: the current
   `ws`/`wss` dial goes through `WebSocketLeanin`, which verifies TLS before
   sending any Upgrade). No carrier has a second channel implementation.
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
6. **Pinned source, split at the lower-layer boundary.** The package's base
   stays `be15e0f69ca6d922a05db50e3168d77bb2f314ba`; L0a pins the
   `a8e1252cf2` lower-layer read-size/pong revision in the Lake manifest, the
   package lakefile require and the flake source input, conditional on that
   commit being published/landed. The tracked pin moves only with L0a; the
   ignored test-only overlay is not the shipped pin. L1b and L1c consume that
   revision, which LeanIn merged as `a4381a9` (PR #31). L1c is narrowed to the
   supported stop/deadline read release; explicit `Task.cancel`/carrier-settle
   is out of scope per LeanIn's recorded decision, so it is no longer
   prerequisite-blocked.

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
12. **JetStream is in scope.** The core's JetStream client runtime and service
    composition — `Nats.JetStream.Submit`, `Runtime/{Flow,Pull,Push}`,
    KV/object/admin, and the `JetStreamServiceCaller`/JS1–JS4 composition — run
    over the LeanIn carriers. The core models and `Submit` decisions are reused
    unchanged; the package adds only the transport adapter, the LeanIn service
    wiring and their contracts. This supersedes the earlier JetStream exclusion.

## Interfaces

| artifact | produced by | consumed by | shape |
|---|---|---|---|
| package build surface | L0 | L0a, L1a, L2–L5 | `lakefile.lean`, pinned manifest, `netuv`/`leanintls` link args, the non-default executable targets |
| lower-layer pin | L0a | L1b, L1c | the `a8e1252cf2` manifest/flake/require revision, published/landed as LeanIn `a4381a9` |
| `Endpoint` and channel core | L1a | L1b–L1d, L2 | scheme, host, port, `ws` target, optional `caFile`, read size; `connect`, `read?`, `write`, `close`, and the recorded TLS failure |
| cancelable read | L1b | L1c, L5 | `readCancelable?` with stop/deadline, `readSize` and the bounded pong path |
| overlapping-read admission | L1c | L5 | route-typed `.busy`, release on stop/deadline; explicit `Task.cancel`/carrier-settle out |
| idempotent close | L1d | L5 | repeated `close` returns `.ok ()`, one peer close exchange |
| `ConnectionError` and `Connection` (recorded as `ClientError` and `Client`; see the note above) | L2 | L3, L4, L5 | `Connection.startOn` and lifecycle/registry operations; current `Client` and `Service` handles are created by `Connection.client`/`Connection.service` |
| WebSocket contracts | L3 | L5 | the `ws://`/`wss://` fixtures and the public-client observations |
| `MachineHandler` and `Service` | L4 | L5 | `start`, `Responder.drain`, `Responder.nextFault`, `Entry.cancel`, and the compiled-machine handler constructor |
| JetStream adapter, runtime and service | L6a–L6c | L5 | `publishWithAck`/`submit`, `Runtime/{Flow,Pull,Push}`, KV/object/admin, and the JS1–JS4 service composition over the LeanIn carriers |
| workspace gate and docs | L5 | users | `scripts/check.sh`, package README, `packages/README.md`, the echo example |

L0 owns the initial build surface. L1a declares the `NatsTransportLeanIn` library and the `nats-transport-leanin-contract-channel` target in the shared package lakefile, while the later carrier items add only their roots. L0a shares the lakefile only for the dependency pin; it does not add carrier targets. The lakefile is an advisory shared surface between L1a and L0a.

```mermaid
graph TD
  L0["L0 · pin, build, link"] --> L0a["L0a · lower-layer pin"]
  L0 --> L1a["L1a · four-carrier channel"]
  L1a --> L1b["L1b · cancelable reads"]
  L0a --> L1b
  L1b --> L1c["L1c · read admission (stop/deadline)"]
  L0a --> L1c
  L1a --> L1d["L1d · idempotent close"]
  L1a --> L2["L2 · client engine"]
  L2 --> L3["L3 · WebSocket carriers"]
  L2 --> L4["L4 · service and machine handlers"]
  L2 --> L6a["L6a · JetStream submit"]
  L3 --> L6a
  L6a --> L6b2["L6b2 · JetStream runtime"]
  L2 --> L6b1["L6b1 · KV/object/admin"]
  L3 --> L6b1
  L1b --> L6b1
  L6a --> L6c["L6c · JetStream service"]
  L4 --> L6c
  L3 --> L5b["L5b · gate, docs, example"]
  L4 --> L5b
  L6a --> L5b
  L6b1 --> L5b
  L6b2 --> L5b
  L6c --> L5b
  L1b --> L5b
  L1c --> L5b
  L1d --> L5b
  L5a["L5a · docs"]
```

## Items

| id | outcome | profile | workflow |
|---|---|---|---|
| L0 | the package builds and links LeanIn, and a LeanIn socket program runs from it | Standard | build-first |
| L0a | the package pins the size-aware lower-layer `a8e1252cf2` revision, conditional on its publication | Standard | build-first |
| L1a | the four-carrier byte channel carries bytes and keeps connect, TLS, WebSocket and transport failures typed | Assurance | build-first |
| L1b | stop and deadline cancelable reads lose no bytes and respect `readSize` across all four carriers | Assurance | build-first |
| L1c | a second overlapping read is typed `busy`, and stop/deadline cancellation releases the admission; explicit `Task.cancel`/carrier-settle is out per LeanIn's decision | Assurance | build-first |
| L1d | two sequential closes succeed while the peer observes one normal close exchange on every carrier | Assurance | build-first |
| L2 | the public client drives the core session over `nats://` and `tls://` | Assurance | build-first |
| L3 | `ws://` and `wss://` work end to end through the same public client | Assurance | build-first |
| L4 | the service model is served with compiled machine handlers and a counting drain | Assurance | build-first |
| L6a | the core `publishWithAck`/`submit` decisions run over the LeanIn public client | Assurance | build-first |
| L6b1 | the core KV/object/admin surfaces run over the LeanIn carriers | Assurance | build-first |
| L6b2 | the core `Runtime/{Flow,Pull,Push}` loops run over the LeanIn carriers | Assurance | build-first |
| L6c | the `JetStreamServiceCaller`/JS1–JS4 service composition runs over the L4 LeanIn service | Assurance | build-first |
| L5a | the package README and inventory/code-map documentation | Standard | build-first |
| L5b | the package joins the workspace gate and a worked example | Standard | build-first |

L0a and L1a are independent after L0. L1b depends on L1a and L0a; L1c depends on L1b and L0a; L1d depends on L1a. L2 depends on L1a. L3 and L4 are independent after L2. L6a depends on L2 and L3; L6b depends on L6a; L6c depends on L4 and L6a. L5 depends on L3, L4, L6a, L6b, L6c, L1b, L1c and L1d.

## Verification

- Every behavior item writes its scenarios under
  `packages/transport-leanin/tests/`, with the actor, the public boundary, the
  observable outcome and the exact command, in the idiom of the existing
  packages.
- The contract gate is the Assurance floor's: each scenario's own `Then`
  assertion is observed failing before the implementation is accepted. A
  greenfield behavior's red is observed through the public entry point wired to
  a refusing path that still has a caller on the scenario's boundary; a missing
  module, unresolved import or compile error is not a red.
- Carrier evidence uses loopback `nats-server` 2.15.3, test-controlled peers and
  generated certificates only. No scenario reaches a non-loopback address.
- The default set is the package's channel, client, service and JetStream
  contracts: the plain TCP and WebSocket channel selectors, the client selectors
  including `connection-handle` and `client-handle` plus the fetch run, the
  service, machine, drain, failure and `service-handle` selectors, the dispatch
  `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec` selectors, and the
  broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`, `c8`,
  `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`), run by
  `scripts/check.sh`. The
  channel and client TLS and `wss://` selectors are the slow set under
  `NATS_LEAN_SLOW=1`, because they generate certificates or drive a real
  WebSocket listener.
- The final gate is `nix develop -c bash scripts/check.sh`, the slow set with
  `NATS_LEAN_SLOW=1`, `nix flake check`, and the example's own run against a
  local broker.

- L0a's tracked pin is conditional on the lower-layer `a8e1252cf2` commit being published/landed; L1b's evidence may use the ignored test-only overlay in disposable roots, never as the shipped pin.
- L1c uses LeanIn's supported stop/deadline cancellation only; explicit `Task.cancel`/carrier-settle is out of scope per LeanIn `a8e1252`'s decision, so no red is claimed for that path.

## Out of scope

Connection pooling, wildcard service routing, client certificates, proxies,
HTTP/2 or QUIC, an `IO` client facade, and any change to the core's pure model
or its proofs. The package does not add a theorem; its evidence is behavior
against the carrier and the broker, and LeanIn's OpenSSL bridge remains trusted
native code.

Reconnect and subscription replay stood on this list when the roadmap was
written. The client now retries an established carrier loss and replays its
retained subscriptions before the publications accepted while offline, on all
four carriers; `packages/transport-leanin/README.md` states that behavior and
its contract, and the amendment below records the change in the roadmap's own
record.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "The first carrier item owns the package build surface: L1a declares the NatsTransportLeanIn library and channel target; L0a shares the lakefile only for the dependency pin.",
      "changes": [
        {
          "item": "L1a",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
            "packages/transport-leanin/tests/L1-channel-tcp.contract.md",
            "packages/transport-leanin/tests/L1-channel-tls.contract.md",
            "packages/transport-leanin/tests/L1-channel-ws.contract.md",
            "packages/transport-leanin/tests/L1-channel-wss.contract.md"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
            "packages/transport-leanin/tests/L1-channel-tcp.contract.md",
            "packages/transport-leanin/tests/L1-channel-tls.contract.md",
            "packages/transport-leanin/tests/L1-channel-ws.contract.md",
            "packages/transport-leanin/tests/L1-channel-wss.contract.md",
            "packages/transport-leanin/lakefile.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#out-of-scope",
      "reason": "The LeanIn client retries an established carrier loss and replays its retained subscriptions before the publications accepted while offline, on all four carriers, so reconnect and subscription replay leave the out-of-scope list.",
      "changes": [
        {
          "item": "out-of-scope",
          "field": "entries",
          "kind": "removal",
          "from": [
            "reconnect",
            "subscription replay"
          ],
          "to": []
        }
      ]
    }
  ],
  "collector": "leanin-transports",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop -c bash scripts/check.sh",
  "interfaces": [
    {
      "id": "PKG0",
      "name": "package build surface",
      "owner": "L0",
      "surface": [
        "flake.nix",
        "flake.lock",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/transport-leanin/lean-toolchain"
      ]
    },
    {
      "id": "LOW1",
      "name": "lower-layer size-aware revision",
      "owner": "L0a",
      "surface": [
        "flake.nix",
        "flake.lock",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json"
      ]
    },
    {
      "id": "CHAN1",
      "name": "Endpoint and channel core",
      "owner": "L1a",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
        "packages/transport-leanin/tests/L1-channel-tcp.contract.md",
        "packages/transport-leanin/tests/L1-channel-tls.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws.contract.md",
        "packages/transport-leanin/tests/L1-channel-wss.contract.md"
      ]
    },
    {
      "id": "CANC2",
      "name": "cancelable read surface",
      "owner": "L1b",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
        "packages/transport-leanin/tests/L1-channel-cancellation.contract.md"
      ]
    },
    {
      "id": "ADM3",
      "name": "overlapping-read admission surface",
      "owner": "L1c",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/tests/L1-channel-read-admission.contract.md"
      ]
    },
    {
      "id": "CLOS4",
      "name": "idempotent close surface",
      "owner": "L1d",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/tests/L1-channel-close.contract.md"
      ]
    },
    {
      "id": "CLI5",
      "name": "ClientError and Client",
      "owner": "L2",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md",
        "packages/transport-leanin/tests/L2-client-tls.contract.md",
        "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
        "packages/transport-leanin/tests/L2-client-errors.contract.md"
      ]
    },
    {
      "id": "WS6",
      "name": "WebSocket contracts",
      "owner": "L3",
      "surface": [
        "packages/transport-leanin/NatsTransportLeanInTest/ContractWs.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractWss.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/WsPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/WssFixture.lean",
        "packages/transport-leanin/tests/L3-ws-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md"
      ]
    },
    {
      "id": "SERV7",
      "name": "MachineHandler and Service",
      "owner": "L4",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/MachineHandler.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md"
      ]
    },
    {
      "id": "GATE8",
      "name": "workspace gate and docs",
      "owner": "L5",
      "surface": [
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/transport-leanin/README.md",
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
      ]
    },
    {
      "id": "JSA",
      "name": "JetStream submit adapter",
      "owner": "L6a",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
        "packages/transport-leanin/tests/L6-jetstream-submit.contract.md"
      ]
    },
    {
      "id": "JSB",
      "name": "JetStream runtime, KV, object and admin",
      "owner": "L6b",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
        "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-kv-object-admin.contract.md"
      ]
    },
    {
      "id": "JSC",
      "name": "JetStream service composition",
      "owner": "L6c",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamService.lean",
        "packages/transport-leanin/tests/L6-jetstream-service.contract.md"
      ]
    }
  ],
  "settlements": [],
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
      "id": "L0a",
      "title": "Pin the size-aware lower-layer revision",
      "outcome": "The package pins LeanIn `a8e1252cf2` in the Lake manifest, the package lakefile require and the flake source input; the package and the channel contract build against it; the change is limited to the dependency revision; that commit is now published/landed as LeanIn `a4381a9` (PR #31).",
      "dependsOn": [
        "L0"
      ],
      "consumes": [
        "PKG0"
      ],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l0a-lower-layer-pin",
      "evidence": [
        "`a8e1252cf2` is published/landed; the Lake manifest, package `require leanin` and flake source input all name that revision",
        "`lake-manifest.json` records the revision, the lakefile's base-relative delta is preserved except the require revision, and the package plus channel contract build against it",
        "the lower-layer size-aware `recvSized?` and bounded WebSocket pong controls pass on the pinned revision",
        "if the revision is not published, the item is blocked; no unpublished revision is pinned"
      ],
      "commit": "build: pin the size-aware leanin revision"
    },
    {
      "id": "L1a",
      "title": "Four-carrier byte channel",
      "outcome": "`Nats.Transport.LeanIn.Channel` connects over `nats://`, `tls://`, `ws://` and `wss://` from LeanIn's TCP and verified TLS carriers with the `Http.WebSocket` codecs recorded then (superseded: the current WebSocket connection layer is `WebSocketLeanin` from `packages/websocket-leanin` over `packages/transport-leanin` at rev `efa698e8…`); it carries bytes one reader and one writer at a time, and connect, TLS, WebSocket and transport failures stay typed and distinct. Cancelable reads, overlapping-read admission and repeated-close idempotence are separate items.",
      "dependsOn": [
        "L0"
      ],
      "consumes": [
        "PKG0"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean",
        "packages/transport-leanin/tests/L1-channel-tcp.contract.md",
        "packages/transport-leanin/tests/L1-channel-tls.contract.md",
        "packages/transport-leanin/tests/L1-channel-ws.contract.md",
        "packages/transport-leanin/tests/L1-channel-wss.contract.md",
        "packages/transport-leanin/lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l1a-channel-core",
      "evidence": [
        "`lakefile.lean` declares the `NatsTransportLeanIn` library and the non-default contract targets; `lake build` still builds only the library and smoke, and the channel contract builds by target name",
        "`nix develop -c ./.lake/build/bin/nats-transport-leanin-contract-channel` passes one contract per scheme against loopback `nats-server` 2.15.3 and test-controlled peers",
        "`nats://` and `ws://` exchange exact bytes; `tls://` reads `INFO` in plaintext and upgrades the same socket; `wss://` verifies before the WebSocket upgrade and carries the same bytes",
        "an untrusted chain, a name mismatch, a stalled handshake, a plaintext tail before TLS and a truncation without `close_notify` each produce their typed failure, each with a positive control that the same path succeeds when the cause is removed",
        "the package source imports no `Std.Async` module and calls no `Async.block`"
      ],
      "commit": "leanin: add the four-carrier byte channel"
    },
    {
      "id": "L1b",
      "title": "Cancelable reads",
      "outcome": "A public `readCancelable?` returns the caller's stop and an optional deadline without consuming bytes, respects `readSize` across TCP/TLS/WS/WSS, and bounds WebSocket pong handling; the next public read returns the exact withheld bytes.",
      "dependsOn": [
        "L1a",
        "L0a"
      ],
      "consumes": [
        "CHAN1",
        "LOW1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/tests/L1-channel-cancellation.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l1b-cancelable-read",
      "evidence": [
        "the public `readCancelable?` returns outer `none` on stop and the typed `.transport .deadline` (or `.websocket (.transport .deadline)`) on expiry, with an exact 3-byte withheld payload and `readSize` 3; the next public read returns the exact bytes",
        "CAN1 stop and CAN2 deadline each run over TCP/TLS/WS/WSS; intact relations are green ×3 and each of the eight route/scenario-local cuts reds only its named after-stop/after-deadline bytes relation ×3",
        "the test-only `a8e1252cf2` archive overlay supplies the size-aware lower layer and the bounded pong path; no tracked pin is claimed here",
        "all C1–C6 and L0 controls stay green in every cut root",
        "the WS/WSS internal `readSize` chunk bound is not observable through the public channel API and is waived by the user (`scidonia/nats-lean#73`); the public whole-message behavior is tested and the internal chunk wiring is source-audited"
      ],
      "commit": "leanin: add stop and deadline cancelable reads"
    },
    {
      "id": "L1c",
      "title": "Overlapping read admission",
      "outcome": "A second concurrent public read is typed `busy`; the first reader receives the bytes, and a stop/deadline cancellation releases the admission without leaving the guard permanently busy. Explicit `Task.cancel`/carrier-settle is out of scope per LeanIn `a8e1252`'s decision.",
      "dependsOn": [
        "L1a",
        "L1b",
        "L0a"
      ],
      "consumes": [
        "CHAN1",
        "CANC2",
        "LOW1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/tests/L1-channel-read-admission.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l1c-read-admission",
      "evidence": [
        "two callers on one public channel: the second overlapping read returns the route-typed `.busy` and the first receives the exact peer bytes; a sequential control reads distinct bytes",
        "cancelling a pending read releases the admission only after the carrier read settles; the guard is not left permanently busy",
        "the supported cancellation is stop/deadline; explicit `Task.cancel`/carrier-settle is out of scope per LeanIn `a8e1252`'s decision; no red is claimed for the explicit-cancel path",
        "the per-channel guard releases on success, EOF and error, with no byte loss or second consumer"
      ],
      "commit": "leanin: type overlapping reads as busy"
    },
    {
      "id": "L1d",
      "title": "Idempotent close",
      "outcome": "Two sequential public closes both return `.ok ()` and the peer observes exactly one normal close exchange across TCP/TLS/WS/WSS.",
      "dependsOn": [
        "L1a"
      ],
      "consumes": [
        "CHAN1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/tests/L1-channel-close.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l1d-idempotent-close",
      "evidence": [
        "CAN5 is success-only: both sequential closes return `.ok ()` and the peer observes exactly one normal close exchange; a failed first close is setup, not the scenario",
        "a route-local cut at the selected `Channel.close` `.ws` or `.wss` arm forces only the second close to a typed failure; only that route's CAN5 relation reds ×3, while the non-target route and C1–C6/L0 stay green",
        "close wakes a parked read/write and is idempotent; the cut is route-local at the separate close dispatch arms"
      ],
      "commit": "leanin: make repeated close idempotent"
    },
    {
      "id": "L2",
      "title": "Client engine over the channel",
      "outcome": "`Nats.Transport.LeanIn.start` and the client commands drive the core `Nats.Client.Session` over the LeanIn channel for `nats://` and `tls://`: the greeting's `CONNECT` completes before `start` returns, effects run in the session's order, subscriptions deliver through their mailboxes, requests settle on answer, timeout, `noResponders` or close, flush waits for its `PONG`, drain ends cleanly and close is abrupt, with typed refusals and end causes.",
      "dependsOn": [
        "L1a"
      ],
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
      "commit": "leanin: add the client engine over the byte channel",
      "consumes": [
        "CHAN1"
      ]
    },
    {
      "id": "L3",
      "title": "WebSocket carriers through the public client",
      "outcome": "The same public client carries `ws://` and `wss://` end to end: RFC 6455 binary messages reach the core unchanged, a text frame is refused rather than reinterpreted, fragmented messages and ping/pong behave, public `Client.close` releases the socket within the observed 2250 ms bound (the documented 2000 ms WebSocket close bound plus a 250 ms scheduling allowance) with peer-observed end and no Close-frame promise, a `ws://` Upgrade refusal is `connect`, WSS chain, name, TLS-handshake or WebSocket-Upgrade establishment failures are `ClientError.tls`, and post-handshake WSS stream truncation retains `ClientError.transport (.websocket (.transport (.io _)))`.",
      "dependsOn": [
        "L2"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md",
        "packages/transport-leanin/tests/L3-ws-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l3-websocket-carriers",
      "evidence": [
        "`nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'` builds the non-default selector the `ws` and `wss` runs below drive",
        "`nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client ws'` drives the public client against a loopback NATS WebSocket listener and controlled peers for frames, Upgrade refusal, greeting timeout, and bounded socket release",
        "`nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client wss'` drives verified `wss://` against a loopback TLS WebSocket listener with a generated CA and observes the NATS trace on that connection",
        "a text frame ends the client as a typed transport failure; the binary control on the same peer delivers the payload byte for byte",
        "an untrusted chain, a name mismatch, an immediate TLS handshake failure, and a refused WSS Upgrade each report `ClientError.tls`; a post-handshake cut without `close_notify` retains `ClientError.transport (.websocket (.transport (.io _)))`, and each establishment fault is paired with a same-run accepted connection",
        "no scenario reaches outside loopback; certificates and the broker process do not outlive the run"
      ],
      "commit": "leanin: cover the WebSocket carriers through the public client",
      "consumes": [
        "CLI5"
      ]
    },
    {
      "id": "L4",
      "title": "Service runtime and machine handlers",
      "outcome": "`Nats.Transport.LeanIn.Service.start` serves the core responder model over the LeanIn client: requests are admitted through `Nats.Service.Session.step`, handlers are external compiled `async def` machines whose completion carries `Nats.Service.Answer contract payload`, accepted handler and publication work is counted and drained, cancellation settles an entry and publishes nothing, duplicate subjects answer once, and a handler or publication failure reaches the fault channel without stranding the accepted work.",
      "dependsOn": [
        "L2"
      ],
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
      "commit": "leanin: serve the service model with machine handlers",
      "consumes": [
        "CLI5"
      ]
    },
    {
      "id": "L5a",
      "title": "Package documentation and inventory reconciliation",
      "outcome": "`packages/transport-leanin/README.md` states the package's interfaces, pinned LeanIn revision, four carriers, machine-handler surface, trusted OpenSSL bridge and contract commands; `packages/README.md`, `docs/architecture.md`, the root `README.md`, `AGENTS.md` and the code-map are reconciled to the LeanIn package and its source input.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/README.md",
        "packages/README.md",
        "README.md",
        "docs/architecture.md",
        "AGENTS.md",
        "code_map/modules.md",
        "code_map/boundaries.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l5a-docs",
      "evidence": [
        "the package README names the pinned LeanIn revision, the four carriers, the machine-handler surface, the trusted OpenSSL bridge and the contract commands; `packages/README.md` and `AGENTS.md` list the package and its gate step",
        "no five-package enumeration or LeanWS-only input claim remains in the architecture/root inventory; the code-map includes the package's modules"
      ]
    },
    {
      "id": "L5b",
      "title": "Workspace gate, WebSocket service contracts and example",
      "outcome": "`scripts/check.sh` builds the package and runs its fast contracts, the slow `ws`/`wss` and TLS contracts run under `NATS_LEAN_SLOW=1`, the service is exercised over `ws://` and `wss://`, `examples/leanin-echo/` is a worked server and client on the public surface, and `nix flake check` passes.",
      "dependsOn": [
        "L3",
        "L4",
        "L6a",
        "L6b1",
        "L6b2",
        "L6c",
        "L1b",
        "L1c",
        "L1d"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractServiceWs.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServiceWsFixture.lean",
        "packages/transport-leanin/tests/L5-service-ws.contract.md",
        "packages/transport-leanin/tests/L5-service-wss.contract.md",
        "scripts/check.sh",
        "scripts/packages-build.sh",
        "examples/leanin-echo"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l5b-gate",
      "evidence": [
        "`nix develop -c bash scripts/check.sh` builds the package and runs its fast channel, client and service contracts with the core and the existing transports",
        "`NATS_LEAN_SLOW=1 nix develop -c bash scripts/check.sh` runs the `ws://`, `wss://`, direct-TLS and service-over-WebSocket contracts",
        "`nix flake check` passes with the `leanin` source placed by the sandbox override and with `libuv` and OpenSSL present",
        "`nix develop -c bash -c 'cd examples/leanin-echo && lake build && <the example server and client commands>'` answers a request through a compiled machine handler and shows the client's typed surface",
        "a service over `ws://` and over `wss://` answers on the exact reply subject and drains cleanly, with the same observation over both carriers"
      ],
      "commit": "docs: integrate the leanin transport package",
      "consumes": [
        "CHAN1",
        "CLI5",
        "WS6",
        "SERV7",
        "JSA",
        "JSB",
        "JSC",
        "CANC2",
        "ADM3",
        "CLOS4"
      ]
    },
    {
      "id": "L6a",
      "title": "JetStream acknowledged publish and submit over LeanIn",
      "outcome": "The core `Nats.JetStream.Submit` and the TCP/WS adapter's `publishWithAck`/`submit` decisions run over the LeanIn public client: the pinned reply inbox and `Nats-Msg-Id` header, the stream acknowledgement, the application-inbox delivery and the joined `SubmitResult`. The package adds the transport adapter only; no second correlation, duplicate-window or retry model.",
      "dependsOn": [
        "L2",
        "L3"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
        "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
        "packages/transport-leanin/lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l6a-jetstream-submit",
      "evidence": [
        "against a loopback `nats-server` 2.15.3, `publishWithAck` settles with the stream's classified acknowledgement and the exact `Nats-Msg-Id` header the caller supplied, or with the typed deadline/no-responders/close outcome at or after it",
        "a `submit` observes the application delivery and the stream acknowledgement on their two inboxes under one absolute deadline, and a late delivery or acknowledgement never settles the route",
        "the core `Nats.JetStream.Submit` decisions are reused unchanged; the adapter's own red and green are observed against the reconstructed baseline before acceptance"
      ],
      "consumes": [
        "CLI5",
        "WS6"
      ]
    },
    {
      "id": "L6b1",
      "title": "JetStream KV, object and admin over LeanIn",
      "outcome": "The core `Nats.JetStream.Kv`, `Object` and `Admin` surfaces run over the LeanIn carriers: the KV watch and key enumeration and bucket lifecycle, object store meta watch/link/seal/status/metadata, and the stream and consumer administration calls, with the same loopback broker observations as the TCP/WS examples.",
      "dependsOn": [
        "L1b",
        "L2",
        "L3"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamKvObjectAdmin.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamKvObjectAdmin.lean",
        "packages/transport-leanin/tests/L6-jetstream-kv-object-admin.contract.md",
        "packages/transport-leanin/lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l6b1-jetstream-kv-object-admin",
      "evidence": [
        "the KV, object-store and administration clients answer against a loopback `nats-server` 2.15.3 with JetStream enabled, with the same contracts' observations as `examples/jetstream-kv`, `jetstream-object` and `jetstream-admin`",
        "no transport or server-version claim is widened beyond the observed loopback broker"
      ],
      "consumes": [
        "CLI5",
        "WS6"
      ]
    },
    {
      "id": "L6b2",
      "title": "JetStream runtime Flow/Pull/Push over LeanIn",
      "outcome": "The core `Nats.JetStream.Runtime/{Flow,Pull,Push}` loops run over the LeanIn carriers with the same ordered flow and delivery relations as the TCP examples.",
      "dependsOn": [
        "L6a"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
        "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
        "packages/transport-leanin/lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l6b2-jetstream-runtime",
      "evidence": [
        "the core `Runtime/Flow`, `Pull` and `Push` loops run over the LeanIn carrier and observe the same ordered flow and delivery relations as the TCP examples",
        "no transport or server-version claim is widened beyond the observed loopback broker"
      ],
      "consumes": [
        "CLI5",
        "WS6",
        "JSA"
      ]
    },
    {
      "id": "L6c",
      "title": "JetStream service composition over LeanIn",
      "outcome": "The core `JetStreamServiceCaller` and the `Flow`-over-`Push`/`Pull` service loop run over the L4 LeanIn service: JS1 push completion and acknowledgement, JS2 bounded pull window, JS3 failed-handler redelivery and JS4 pull failure exit, with the compiled `async def` handlers of L4 and no second service model.",
      "dependsOn": [
        "L4",
        "L6a"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamService.lean",
        "packages/transport-leanin/tests/L6-jetstream-service.contract.md",
        "packages/transport-leanin/lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l6c-jetstream-service",
      "evidence": [
        "JS1–JS4 against an isolated loopback `nats-server` 2.15.3 with JetStream enabled, with the handlers compiled as L4 `async def` machines and the service's own `Service.Session`/`Answer` proof unchanged",
        "JS3's redelivery and JS4's pull-failure exit are the service caller's observations, not a new service transition"
      ],
      "consumes": [
        "SERV7",
        "JSA"
      ]
    }
  ]
}
```
