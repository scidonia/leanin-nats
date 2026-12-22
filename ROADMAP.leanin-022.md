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
  multiplexing) - retained as a reusable primitive, not the default service
  dispatch path under the per-worker connection model below;
- **one born-pinned connection per NATS-using worker** (N connections for N
  workers, typically cores; a localhost leaf node): each worker's connection is
  owned by a long-lived pinned body dialled through `Runtime.connectPinned`
  and carries both that worker's client work and its durable service
  registrations, with its own session, reconnect policy and owner-lane loop;
  the single-owner dispatch engine and the separate client live engine are
  retired in favour of this per-worker connection engine;
- ordinary messages need no cross-worker handoff: read, protocol parse,
  session state, pending request/reply state, subscription queues and handler
  execution run on the connection's worker; worker identity is read at the
  use site from `Task.Async.currentOwnerLane?` (public since LeanIn v0.26.0,
  B3) and a program-owned table keyed by it selects the worker's connection;
- services across workers are per-worker subscription instances in a shared
  NATS queue group (the server load-balances deliveries), with separate
  subscriptions for fan-out and one connection for ordered/stateful services;
  JetStream consumers are server-side and shared across connections;
- each worker's connection engine loop is compiled `async def` machines
  (machine-compiled defunctionalization), inside the `connectPinned` body on
  its worker;
- client and service work are short-lived non-owning, worker-bound handles
  over that worker's connection: a `Client` handle carries defaults (checked
  default headers, request timeout, subscription options, optional subject
  prefix) and a `Service` handle registers durable handler subscriptions with
  its own defaults; closing either releases only its own work, never the
  connection;
- the WebSocket layer adopts the Socket-pattern view on our own carrier, and
  the service handles gain `ws`/`wss` carriers;
- handler machines gain true-during publish and awaited NATS/HTTP capabilities
  through its worker's `Client` handle.

## 2. Items

| id | item | profile | outcome |
| --- | --- | --- | --- |
| B1 | Pin bump | Standard | LeanIn v0.22.1, sc-http-lean v0.23.0 and sc_tls v0.7.0 are pinned in every flake, lakefile, manifest and example, the toolchain pairing is consistent, and the gate is green on the migrated API. |
| B2 | Pin bump | Standard | LeanIn v0.23.0 (machine-awaitable pinned send) and sc-http-lean v0.24.0 are pinned in every flake, lakefile, manifest and example, `sc_tls` stays v0.7.0, the toolchain pairing is consistent, and the gate is green on the migrated API. |
| B3 | Pin bump | Standard | LeanIn v0.26.0 (public `Task.Async.currentOwnerLane?`/`worker?`, `Runtime.servePinned`) and sc-http-lean v0.25.0 (released pure `Http.Client` policy modules) are pinned in every flake, lakefile, manifest and example, `sc_tls` stays v0.7.0, the toolchain pairing is consistent, the downstream lane accessor is replaced by the public accessor, and the gate is green on the migrated API. |
| H1 | Dispatch handoffs on the lane-handoff primitives | Assurance | The dispatch episode's handoffs run on `LaneHandoff.Mpsc`/`SharedWake`/`ParkedLane` with the hand-built mutex/condvar/Channel scaffolding deleted; dispatch and service selector unions stay green. |
| U1 | One connection engine per worker: client and service work on the worker's connection | Assurance | Each NATS-using worker owns one born-pinned connection (`Runtime.connectPinned`, long-lived body, per-episode retry) carrying both its client operations and durable service registrations; service instances across workers register in shared queue groups; worker identity is read at use from `Ctx.currentOwnerLane?`; the single-owner dispatch engine and the separate client live engine are retired. |
| M1 | Compiled-machine per-worker connection engine loop | Assurance | The per-worker connection engine's owner/connection loop and local dispatch run as compiled `async def` machines inside the `connectPinned` body over `PinnedConn`/machine-await; the typed two-outcome exit feeds the retry loop; selectors stay green. |
| F1 | Worker-bound Connection, Client and Service handles | Assurance | `Connection` is the worker-bound long-lived connection owner (one per NATS-using worker, with a program-level registry for lifecycle); short-lived worker-bound `Client` and `Service` handles over it carry checked default headers, request timeout, subscription options, subject prefix and service-registration defaults; defaults merge per exact header name and apply to handler-issued operations; closing a handle releases only its own work and a handle used off its worker is refused. |
| S1 | Machine handler capabilities | Assurance | A service handler machine can publish true-during, await a NATS request/reply on its worker's connection and an HTTP exchange on its own carrier through a capability environment; delivery failures are typed and scoped. |
| W1 | WebSocket socket view on our carrier | Standard | The WebSocket layer exposes the sc-http Socket-pattern view over our own carrier, with retained suffix, close codes, stop/deadline composition and typed write-after-close; WS/WSS selectors stay green. |
| W2 | `ws`/`wss` service carriers | Assurance | All five service routes serve over `ws://` and `wss://` through the socket view and the per-worker connection engine; the scheme-refusal contract is re-derived red-first. |

Dependency shape: B1 is the root. After B1, H1 and W1 run concurrently. U1
shares the dispatch/service source and contract files with H1 and serializes
after it (H1 order 10, U1 order 11). After U1, B2 bumps the pins to LeanIn
v0.23.0 (machine-awaitable pinned send) and sc-http-lean v0.24.0; M1 depends
on B2 (order 12) and consumes the bumped pin's `PinnedConn.sendAsync`. B3,
the aligned bump to LeanIn v0.26.0 and sc-http-lean v0.25.0, lands after M1
(order 13) and before F1, which depends on B3 (order 14) and consumes the
bumped pin set plus the released pure `Http.Client` policy modules; B3's
compile cone covers M1's compiled `Dispatch.lean` and backfills the public
lane accessor. W2 consumes W1's SOCKET and M1's COMPILED surfaces; S1
consumes M1's COMPILED and F1's ENGINE surfaces; F1 consumes U1's ENGINE
surface. H1, U1, M1, B3, F1, S1 and W2 serialize as one component (orders 10,
11, 12, 13, 14, 20, 21), with W1 in that component only through its shared
reader pages; all other overlap is advisory (distinct reader-page edits).

H1 predates the per-worker connection decision: its lane-handoff result is
retained as a reusable primitive (for any shared-connection or offload
boundary), but under the per-worker model the core service path no longer
needs the cross-lane dispatch it was built for; U1 reshapes the engine around
per-worker connections and records what remains of H1's surface; H1 and U1
share the same Dispatch/Service files and serialize, H1 first (not a
consumption edge).

## 3. Interfaces

- `PINS` (owner B1, revised by B2 and B3): the pin set. B1 pins LeanIn v0.22.1,
  sc-http-lean v0.23.0 and sc_tls v0.7.0; B2 supersedes it with LeanIn v0.23.0
  and sc-http-lean v0.24.0; B3 supersedes it with LeanIn v0.26.0 and
  sc-http-lean v0.25.0 (sc_tls v0.7.0 unchanged), and F1 consumes the bumped
  pin set. Every item depending on a pin consumes it.
- `ENGINE` (owner U1): the per-worker connection engine surface - the
  worker-bound connection, client operations and durable registrations
  (`Client.lean`, `Dispatch.lean`). Consumed by M1, F1, S1, W2.
- `COMPILED` (owner M1): the compiled-machine per-worker connection engine
  loop (`Dispatch.lean`). Consumed by S1, W2.
- `SOCKET` (owner W1): the WebSocket socket-pattern byte-stream view over our
  carrier (`WebSocket.lean`). Consumed by W2.

## 4. Notes

- Post-kickoff user decision (after U1 landed and M1 began): add B2, a pin
  bump to LeanIn v0.23.0 and sc-http-lean v0.24.0, before M1/F1. LeanIn
  v0.23.0 adds machine-awaitable pinned send (`PinnedConn.sendAsync`), which
  M1's compiled pinned-body loop needs; M1 was paused at plan revision 1 with
  no commits and restarts on the post-B2 collector, dropping its hand-built
  pinned writer child and custom owner-route await plumbing.
- Post-kickoff user decision (after B2 landed, while M1 was in Slice 1):
  sc-http-lean v0.25.0 released (published 2026-12-19T14:06:02Z, tag object
  `386d9739` peels to merge commit `efa698e8`), pinning LeanIn v0.26.0
  (`8e75510b`; `sc_tls` stays v0.7.0, toolchain v4.35.0 unchanged). Add B3 for
  that aligned bump; it serializes after M1 (which is moving well and whose
  used LeanIn surfaces - `PinnedConn.recvAsync`/`sendAsync`, `connectPinned`,
  `Task.Sync` - are unchanged between v0.23.0 and v0.26.0) and before F1, so
  M1 finishes on v0.23.0 and B3's compile cone covers M1's new `Dispatch.lean`.
  B3 also backfills the public `Task.Async.currentOwnerLane?`/`worker?`
  accessors (leanin#249) for the downstream accessor. sc-http-lean v0.25.0
  carries the released client facade (`Http/Client/*` pure policy modules:
  Config, Request, HeaderPolicy, Profile, Signer; and the LeanIn
  Client/OriginPool/Standalone/StreamHandle facade, #165/#166/#168), which F1
  should use as its design reference; root `Http/WebSocket/*` and
  `Http/Wire.lean` are unchanged in v0.25.0, while `Http/H1.lean` and
  `Http/Session/*` changed (the test drivers import `Http.H1`). Also in
  LeanIn v0.24.0-v0.26.0: public `Runtime.servePinned` and pinned-lane entry
  from unpinned tasks (v0.25.0), ordinary `serveShared` direct delivery,
  compiled async allocation reductions, and lock/executor reductions.

- The gate is `nix flake check`. The workspace gate `scripts/check.sh` (with
  `scripts/check-slow.sh` for the slow selectors) and the item selectors are
  the runtime evidence; every item's final bytes carry both.
- Repository/project name: the repository is `scidonia/leanin-nats` and the
  Lake packages are `leanin-nats`, `leanin-nats-auth`, `leanin-nats-auth-nkey`
  and `leanin-nats-transport` (directories and Lean namespaces unchanged).
- Per-worker connection model (decided after discussion with sc-http-lean and
  the LeanIn agent): NATS server is connection-agnostic, so the server is the
  multiplexer. Each NATS-using worker owns one born-pinned connection
  (`Runtime.connectPinned`, one long-lived pinned body per worker, an outer
  retry loop re-dialing per episode and consuming the typed `.done`/`.lost`
  `PinnedBodyExit`); `connectPinned` is called from a pinned task/body after
  carriers are running, never from `startCarriersWith`'s `onStart` hook (which
  runs before loop registration and has no owner-lane identity). Handlers are
  non-blocking, so a parked handler yields its worker and the connection loop
  keeps reading. A worker's table of connections is keyed by
  `Ctx.currentOwnerLane?` (executor token + normalized worker; a plain
  worker-index array suffices for a single executor), read at the step where
  the connection is selected, never captured across awaits/rebinds; an unbound
  context fails loudly; request/reply and subscribed tasks are pinned to their
  worker, while fire-and-forget publish may use the current worker's
  connection. `Ctx.worker?` is scheduling metadata only; `connectPinned` and
  owner-lane guards compare `currentOwnerLane?`. LeanIn has no per-worker
  ambient environment slot today; the public machine-awaitable accessor pair
  `Async.worker?`/`Async.currentOwnerLane?` is `leanin#249`, which has landed
  in LeanIn v0.25.0 (the tag is released), but our aligned-pin policy bumps
  LeanIn only together with sc-http-lean's release, so the pair is not on our
  pin yet; a downstream `Task.Async` accessor over the public `Ctx` works now
  and B3 backfills the public accessor pair.
- Upstream LeanIn prerequisite: the public machine-awaitable
  current-worker/current-lane accessor pair (`Async.worker?`,
  `Async.currentOwnerLane?`) is `leanin#249` (O249, landed in LeanIn v0.25.0).
  Decision: U1/F1 do not wait for it - they use a downstream `Task.Async`
  accessor over the public `Ctx` (isolated in one small module) and backfill
  to the public accessors in B3. It is an external dependency, not an item in
  this DAG.
- Version alignment: sc-http-lean v0.25.0 (`efa698e8`) pins LeanIn v0.26.0
  (`8e75510b`) as verified from its `websocket-leanin`, `http-server-leanin`
  and `transport-leanin` manifests. We consume only sc-http-lean's root `http`
  package (whose `Http/Client/*` policy modules land in v0.25.0), so the pins
  were not hard-coupled, but we keep LeanIn and sc-http aligned by bumping
  LeanIn together with the sc-http release that pins it: B3 takes that pair
  after M1 and before F1. LeanIn v0.24.0-v0.26.0 add `PinnedConn`
  machine-awaitable receive/send (v0.23.0, already on B2), public
  `Task.Async.currentOwnerLane?`/`worker?` and public pinned-lane entry
  (v0.25.0), `Runtime.servePinned` (v0.26.0), and allocation/lock reductions.
- Service topology under per-worker connections: a logical service across
  workers is one local registration per worker's connection sharing a NATS
  queue group (the server picks exactly one worker per message; no per-subject
  ordering across group members); separate subscriptions give fan-out to every
  worker; ordered/stateful services stay on one worker's connection or
  partition by subject; JetStream durable consumer state is server-side and
  shared across worker connections (ack/redelivery per connection audited).
- Terminology and model: `Connection` is the worker-bound owning handle for one
  born-pinned connection (reconnects under the same handle for its worker's
  lifetime; a program-level set/registry drains/closes all worker connections);
  `Client` and `Service` are short-lived, cheap, non-owning, worker-bound
  handles over that worker's Connection for client work and durable handler
  work. Before U1 the connection-level handle was named `Client` (with
  `Service.start*` taking it only as a config/lifetime source and dialing a
  second episode connection); U1 replaced the single-owner engine with the
  per-worker connection engine, and F1 renames the owner to `Connection`,
  frees `Client` for the short-lived handle, adds `Service`
  (effectful `Connection.client : ... -> Task.EAsync ConnectionError Client`
  and `Connection.service`), and settles the shared error type's name as
  `ConnectionError`. Defaults live on the Client/Service handles and apply to
  handler-issued operations through the Service's Client.
- `WebSocketLeanin` (the sc-http-leanin package) stays undepended: the
  package-name collision was removed by the `leanin-nats-transport` rename,
  but its carrier is the sc-http-leanin `transport-leanin` package (not
  injectable) and would pull its own sc_tls. W1 adopts the Socket-pattern
  surface on our own carrier instead.
- Superseded after the roadmap's items landed (out-of-band user decision,
  `WsScHttp`, not an item in this roadmap): sc-http-lean owns the WebSocket
  connection (dial, upgrade, frame pump) and we run the NATS protocol over
  it. The follow-up adds sc-http-lean's `websocket-leanin` and
  `transport-leanin` packages at the v0.25.0 pin, replaces the hand-written
  RFC 6455 pump in `WebSocket.lean` with an adapter over
  `WebSocketLeanin.Client.connect` / `Socket`, and prunes the
  implementation-specific contracts from W1's ownedPaths as listed below:
  `packages/transport-leanin/tests/L1-channel-ws-extension-refusal.contract.md`,
  `L1-ws-adapter-close-serialization.contract.md`,
  `L1-ws-adapter-fatal-release-failure.contract.md`,
  `L1-ws-adapter-head-suffix.contract.md`,
  `L1-ws-adapter-pong-cancellation.contract.md` and
  `L1-ws-adapter-upgrade-release-failure.contract.md` are deleted, replaced
  by `L1-ws-adapter-contracts.contract.md`. W1's ownedPaths above remain the
  record of the scope W1 was authorized against at the time; it is not a
  current file list.
- LeanIn's `LeanIn.Async.Service` shell stays out; we keep our own service
  model over the per-worker connections.
- `Pinned.race2` is retired in LeanIn v0.20.0; B1 migrates any consumer and
  the next-wave items use the machine-await composition / `Runtime.select`.
- The proof-adoption issues (#112, #113, #114) and h2 remain outside this
  roadmap.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "U1's per-worker connection engine dials through Runtime.connectPinned, whose PinnedConn has no public PinnedClient conversion; the verified TLS adapter (owned by landed B1) must accept a generic LeanIn.Net.Transport so TLS/WSS run over that pinned connection, via a narrow additive Tls.startOn/readPrefaceOn with existing Tls.start/readPreface unchanged",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "examples"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "U1 replaces Client.start with the executor-taking Client.startOn; L3-ws-client.contract.md's public-wording references to the start call must be updated (wording only, no scenario/relation change) or the contract would name a removed start signature",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "U1 replaces Client.start with Client.startOn; the wss counterparts L3-wss-client and L3-wss-tls-errors cite the removed start call and must be updated in wording (plus a WC8b pointer in L3-wss-client), with no scenario/relation change",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#proposal",
      "reason": "U1 replaces Client.start with Client.startOn; the auth-nkey README's LeanIn startup-refusal note names the removed Client.start signature and must be corrected (one reference, doc-only)",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "code_map/boundaries.md",
            "docs/architecture.md",
            "examples",
            "packages/README.md",
            "packages/auth-nkey/README.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ]
        }
      ]
    },
    {
      "revision": 6,
      "source": "#proposal",
      "reason": "M1 imports LeanIn.Async for compiled async def machines, which reserves the callback keyword globally; Client.lean's WorkerEngine.HandlerCallback binder (declaration, one use, docstring) needs a minimal source-compatible rename, so M1 owns Client.lean for it (F1 lands after M1 and renames the file)",
      "changes": [
        {
          "item": "M1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "code_map/boundaries.md"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 7,
      "source": "#proposal",
      "reason": "M1's compiled connection engine and new focused dispatch selectors (compiled-loop, compiled-local) make the root reader pages' focused-selector lists and engine descriptions stale; the three pages are M1-owned for the factual update",
      "changes": [
        {
          "item": "M1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "AGENTS.md",
            "README.md",
            "packages/README.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 8,
      "source": "#proposal",
      "reason": "F1 renames the public Client (today's connection owner) to Connection and frees Client for the short-lived handle; the compiled drivers, contract pages and docs that name the old public Client surface outside F1's initial scope must move with the rename",
      "changes": [
        {
          "item": "F1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "Nats/Headers/Builder.lean",
            "Nats.lean",
            "NatsTest/Client/Headers.lean",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/overview.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "Nats/Headers/Builder.lean",
            "Nats.lean",
            "NatsTest/Client/Headers.lean",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/overview.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples",
            "code_map/modules.md",
            "docs/leanin-transport-roadmap.md",
            "packages/auth-nkey/README.md",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 9,
      "source": "#steering",
      "reason": "F1 handle creation must allocate per-handle state and check the calling lane, so Connection.client/Connection.service return Task.EAsync ConnectionError Client/Service; and LeanIn v0.26.0 (via B3) now exports the public machine-awaitable Task.Async.currentOwnerLane? accessor",
      "changes": [
        {
          "item": "F1",
          "field": "outcome",
          "kind": "criterion",
          "from": "A Connection is the worker-bound long-lived connection owner for one born-pinned connection (today's Client, renamed): it is created on its worker from that worker's Runtime.connectPinned body, carries the endpoint, credential, signer, inbox id, connect deadline and reconnect configuration, reconnects under the same handle, and is selected at the use site by Ctx.currentOwnerLane? (a downstream Task.Async accessor over the public Ctx until LeanIn exports a public machine-awaitable accessor); a program-owned registry of worker connections provides program-level drain/close across all worker connections. Connection.client : Connection -> Client.Config -> Client returns a cheap short-lived worker-bound Client handle whose defaults - checked default headers, default request timeout, default subscription Nats.Options and an optional subject prefix - layer over per-call arguments and are independent per Client; Connection.service : Connection -> Service.Config -> Service returns a cheap short-lived worker-bound Service handle registering durable handler subscriptions (exact, wildcard, queue-group, IO or machine route) on the same worker connection with its defaults (subscription options, queue group, and the Client defaults its handlers' outbound operations use). Client handles publish/request/subscribe/fetch/JetStream; Service handles serve and drain their registrations; passing a Client or Service handle to another worker is refused, closing a Client or Service releases only its own subscriptions, registrations and in-flight work and never closes the Connection, while Connection.close ends that worker connection and its registrations and a program-level close/drain ends all worker connections; default headers merge per exact byte name (the call's entries win; remaining defaults keep declared order; duplicates preserved) and apply to messages published through that Client, including a service handler's queued respondWithPublish publications. A checked header-block from-pairs builder (keyValid/valueValid, duplicates kept) lives in the new core module Nats/Headers/Builder.lean.",
          "to": "A Connection is the worker-bound long-lived connection owner for one born-pinned connection (today's Client, renamed): it is created on its worker from that worker's Runtime.connectPinned body, carries the endpoint, credential, signer, inbox id, connect deadline and reconnect configuration, reconnects under the same handle, and is selected at the use site by Ctx.currentOwnerLane? through the public machine-awaitable Task.Async.currentOwnerLane? accessor (leanin#249); a program-owned registry of worker connections provides program-level drain/close across all worker connections. Connection.client (connection : Connection) (config : Client.Config) : LeanIn.Task.EAsync ConnectionError Client returns a cheap short-lived worker-bound Client handle whose defaults - checked default headers, default request timeout, default subscription Nats.Options and an optional subject prefix - layer over per-call arguments and are independent per Client; Connection.service (connection : Connection) (config : Service.Config) : LeanIn.Task.EAsync ConnectionError Service returns a cheap short-lived worker-bound Service handle registering durable handler subscriptions (exact, wildcard, queue-group, IO or machine route) on the same worker connection with its defaults (subscription options, queue group, and the Client defaults its handlers' outbound operations use). Client handles publish/request/subscribe/fetch/JetStream; Service handles serve and drain their registrations; passing a Client or Service handle to another worker is refused, closing a Client or Service releases only its own subscriptions, registrations and in-flight work and never closes the Connection, while Connection.close ends that worker connection and its registrations and a program-level close/drain ends all worker connections; default headers merge per exact byte name (the call's entries win; remaining defaults keep declared order; duplicates preserved) and apply to messages published through that Client, including a service handler's queued respondWithPublish publications. A checked header-block from-pairs builder (keyValid/valueValid, duplicates kept) lives in the new core module Nats/Headers/Builder.lean."
        }
      ]
    },
    {
      "revision": 10,
      "source": "#proposal",
      "reason": "F1's Service-close race fix needs a minimal owner-write veto in Dispatch.lean (HandlerBatch publication-allowed predicate checked before each queued publication write), so F1 owns Dispatch.lean",
      "changes": [
        {
          "item": "F1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "Nats/Headers/Builder.lean",
            "Nats.lean",
            "NatsTest/Client/Headers.lean",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/overview.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples",
            "code_map/modules.md",
            "docs/leanin-transport-roadmap.md",
            "packages/auth-nkey/README.md",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "Nats/Headers/Builder.lean",
            "Nats.lean",
            "NatsTest/Client/Headers.lean",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/overview.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples",
            "code_map/modules.md",
            "docs/leanin-transport-roadmap.md",
            "packages/auth-nkey/README.md",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 11,
      "source": "#proposal",
      "reason": "F1's Nats.lean import addition shifts the code_map/proofs.md:480-481 gate-module line anchors (also pre-existing off-by-one); F1 owns the locator-only correction",
      "changes": [
        {
          "item": "F1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "Nats/Headers/Builder.lean",
            "Nats.lean",
            "NatsTest/Client/Headers.lean",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/overview.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples",
            "code_map/modules.md",
            "docs/leanin-transport-roadmap.md",
            "packages/auth-nkey/README.md",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
            "packages/transport-leanin/tests/L2-client-errors.contract.md",
            "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L2-client-tls.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
            "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
            "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
            "Nats/Headers/Builder.lean",
            "Nats.lean",
            "NatsTest/Client/Headers.lean",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/overview.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples",
            "code_map/modules.md",
            "docs/leanin-transport-roadmap.md",
            "packages/auth-nkey/README.md",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
            "packages/transport-leanin/tests/L3-ws-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-client.contract.md",
            "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
            "code_map/proofs.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 12,
      "source": "#proposal",
      "reason": "W2 replaces the ws/wss service-route refusal, which makes three reader-facing claims outside its path list false: the NatsTransportLeanIn umbrella docstring, packages/README.md and code_map/boundaries.md; W2's wiki stage corrects them in place",
      "changes": [
        {
          "item": "W2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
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
          "to": [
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
            "docs/architecture.md",
            "packages/transport-leanin/NatsTransportLeanIn.lean",
            "packages/README.md",
            "code_map/boundaries.md"
          ],
          "basis": "shared-surface"
        }
      ]
    }
  ],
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
      "id": "ENGINE",
      "name": "per-worker connection engine surface: worker-bound connection, client operations and durable registrations",
      "owner": "U1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean"
      ]
    },
    {
      "id": "COMPILED",
      "name": "compiled-machine per-worker connection engine loop",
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
      "id": "B2",
      "title": "Bump LeanIn to v0.23.0 and sc-http-lean to v0.24.0",
      "outcome": "The tree pins LeanIn v0.23.0 (60324d8bd10a4fc0bfa0fd84263dd098b84b6a16) and sc-http-lean v0.24.0 (a6cb37c7632ac31d9278ff6fa378f139bd5b5f66) in every flake, lakefile, manifest and example manifest, with the Lean toolchain and flake leanPackages pairing consistent and sc_tls v0.7.0 unchanged; the package compiles against the bumped API and the full gate is green.",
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
      "evidence": [
        "every flake/lake manifest and lockfile resolves leanin to 60324d8b... and sc-http-lean to a6cb37c7..., with sc_tls v0.7.0 unchanged and the lean-toolchain / flake leanPackages pairing consistent",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0 on the final bytes",
        "the transport-leanin selector rows match the pre-bump counts: service 51, machine 13, drain 27, failure 21, wildcard 9, overlap 9; the channel and client selector sets; dispatch ar/ha/hc/hb/hw/hf/hq/hd/ec",
        "the migration's adopted-versus-preserved accounting names every reshaped LeanIn v0.22.1->v0.23.0 and sc-http-lean v0.23.0->v0.24.0 surface it adopts (including machine-awaitable pinned send) and why any preserved surface stays"
      ],
      "commit": "deps: bump LeanIn to v0.23.0 and sc-http-lean to v0.24.0"
    },
    {
      "id": "B3",
      "title": "Bump LeanIn to v0.26.0 and sc-http-lean to v0.25.0",
      "outcome": "The tree pins LeanIn v0.26.0 (8e75510b78165c89c7d1f1207c4e1de42dc093f8) and sc-http-lean v0.25.0 (efa698e8a5fb8b757a9ee7c09100e88311d090e6) in every flake, lakefile, manifest and example manifest, with the Lean toolchain and flake leanPackages pairing consistent and sc_tls v0.7.0 unchanged; the package compiles against the bumped API (including the released pure Http.Client policy modules and the Http.H1 changes the test drivers consume), the worker-connection selection uses the public machine-awaitable Task.Async.currentOwnerLane? accessor (leanin#249) in place of the downstream Task.Async accessor, and the full gate is green.",
      "dependsOn": [
        "B2"
      ],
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
      "overlap": "serialize",
      "order": 13,
      "overlapNote": "B3 shares the pin files and packages/transport-leanin (including Dispatch.lean, Client.lean and README.md), docs/architecture.md, code_map/boundaries.md, AGENTS.md, README.md and packages/README.md with M1 and F1; B3 lands after M1 (order 12) and before F1 (order 14): the bump's compile cone covers M1's newly compiled Dispatch.lean (and its accessor backfill edits Dispatch.lean), and F1 consumes the v0.25.0/v0.26.0 pins plus the released Http.Client policy modules; splitting the pin move from the items that compile or consume its surface would leave half-migrated manifests, and concurrent landing would collide on the same manifest and Dispatch.lean lines, so serialize rather than split or land concurrently",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "every flake/lake manifest and lockfile resolves leanin to 8e75510b... and sc-http-lean to efa698e8..., with sc_tls v0.7.0 unchanged and the lean-toolchain / flake leanPackages pairing consistent",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0 on the final bytes",
        "the transport-leanin selector rows match the pre-bump counts: service 51, machine 13, drain 27, failure 21, wildcard 9, overlap 9; the channel and client selector sets; dispatch ar/ha/hc/hb/hw/hf/hq/hd/ec",
        "the migration's adopted-versus-preserved accounting names every reshaped LeanIn v0.23.0->v0.26.0 and sc-http-lean v0.24.0->v0.25.0 surface it adopts (including public Task.Async.currentOwnerLane?/worker?, Runtime.servePinned, the pure Http.Client policy modules and the Http.H1 changes) and why any preserved surface stays"
      ],
      "commit": "deps: bump LeanIn to v0.26.0 and sc-http-lean to v0.25.0"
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
      "overlap": "serialize",
      "order": 10,
      "overlapNote": "H1 shares Dispatch.lean, Service.lean, S3Gate.lean, ContractDispatch.lean, DispatchPeers.lean, ContractService.lean, ServicePeers.lean, L7-dispatch-model.contract.md, L4-service*.contract.md, packages/transport-leanin/README.md, docs/architecture.md and code_map/boundaries.md with U1, F1, S1 and W2 (and the two reader pages with W1); H1 lands first (order 10; U1 11, M1 12, B3 13, F1 14, S1 20, W2 21). The same Dispatch/Service handoff and route constructs are rewritten by U1, F1, S1 and W2 and cannot be split without stranding the existing single-module dispatch code; concurrent landing would collide semantically, so serialize rather than split or land concurrently",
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
      "id": "U1",
      "title": "One connection engine per worker: client and service work on the worker's connection",
      "outcome": "Each NATS-using worker owns one born-pinned connection with its own Nats.Client.Session, reconnect policy and owner-lane loop, dialled by a long-lived pinned body on that worker through Runtime.connectPinned (an outer retry loop re-dials per episode and consumes the typed .done/.lost PinnedBodyExit). The worker's connection serves both client operations (publish, request/reply, pull subscriptions, fetch, JetStream, flush, events) and durable handler registrations; service registrations are per-worker instances, load-balanced across worker connections by NATS queue groups (separate subscriptions for fan-out), with ordered/stateful services on one worker's connection. Ordinary messages need no cross-worker handoff: read, protocol parse, session state, pending request/reply state, subscription queues and handler execution run on the connection's worker; worker identity is read at the use site from Ctx.currentOwnerLane? (executor token + normalized worker; a downstream Task.Async accessor over the public Ctx until LeanIn exports a public machine-awaitable accessor), a program-owned table keyed by it selects the worker's connection, unbound contexts fail loudly, request/subscription tasks are pinned to their worker, and fire-and-forget publish may use the current worker's connection. The single-owner dispatch engine (Dispatch.lean homes/return channel/blocking pools) and the separate Client.lean live engine are retired in favour of this per-worker connection engine; worker/executor stop surfaces as .lost/closed on that worker's connection, and reconnect is per worker connection.",
      "dependsOn": [
        "B1"
      ],
      "consumes": [
        "PINS"
      ],
      "ownedPaths": [
        "AGENTS.md",
        "README.md",
        "code_map/boundaries.md",
        "docs/architecture.md",
        "examples",
        "packages/README.md",
        "packages/auth-nkey/README.md",
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
        "packages/transport-leanin/NatsTransport/S3Gate.lean",
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/README.md",
        "packages/transport-leanin/tests/L2-client-errors.contract.md",
        "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md",
        "packages/transport-leanin/tests/L2-client-tls.contract.md",
        "packages/transport-leanin/tests/L3-ws-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
        "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
        "packages/transport-leanin/tests/L7-dispatch-model.contract.md"
      ],
      "overlap": "serialize",
      "order": 11,
      "overlapNote": "U1 shares Dispatch.lean, Service.lean, S3Gate.lean, ContractDispatch.lean, DispatchPeers.lean, ContractService.lean, ServicePeers.lean, L7-dispatch-model.contract.md, L4-service*.contract.md, packages/transport-leanin/README.md, docs/architecture.md, code_map/boundaries.md, README.md, AGENTS.md, packages/README.md and examples with H1, F1, S1 and W2 (and reader pages with W1/M1); U1 lands after H1 (order 10 -> 11) and before M1 (12), B3 (13), F1 (14), S1 (20), W2 (21). The per-worker engine replaces the same Dispatch/Service constructs H1/F1/S1/W2 rewrite; those files cannot be split while both changes are in flight and concurrent landing would collide semantically, so serialize rather than split or land concurrently",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "N connections for N NATS-using workers: each worker dials its own born-pinned connection from a long-lived Runtime.connectPinned body started on that worker after carriers run (server connection audit shows one connection per worker, owned by it), where the base dials a separate responder episode connection from the client's config",
        "worker-local client and service work runs on the worker's connection: a request/reply's inbox and pending state live on the requester's connection and a handler on the same worker serves without a cross-worker handoff; worker identity is read at the use site from Ctx.currentOwnerLane? (a downstream Task.Async accessor over the public Ctx until LeanIn exports a public machine-awaitable accessor), an unbound context fails loudly, and a handle used off its worker is refused",
        "services across workers are per-worker subscriptions on each worker's connection in one NATS queue group, and the server distributes one delivery per message; separate subscriptions fan out to every worker; an ordered/stateful service stays on one worker's connection; reconnect is per worker connection through the typed .done/.lost exit and a stopped worker closes its connection",
        "the client, service and dispatch selector unions stay green on the per-worker engine: service 51, machine 13, drain 27, failure 21, wildcard 9, overlap 9; client tcp/ws/lifecycle/errors/cross-call/released-loop/fetch and slow tls/wss; reconnect-replay/reconnect-controls; dispatch ar/ha/hc/hb/hw/hf/hq/hd/ec",
        "no single-owner dispatch homes/return-channel or per-responder dedicated executor/carrier loop remains in Service.lean's route start; the old Client.lean live engine is retired",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: one connection engine per worker"
    },
    {
      "id": "M1",
      "title": "Compiled-machine per-worker connection engine loop",
      "outcome": "Each worker's connection engine runs its owner/connection loop and local dispatch as compiled async def machines (per-function state type, step and run, awaited through the machine-await forms) instead of hand-written CPS partial def chains: the long-lived Runtime.connectPinned body is a PinnedConn-carried pinned-body machine that owns the worker's connection for its lifetime and drives session reads, subscriptions, pending request/reply state and local handler dispatch; an outer retry loop consumes the typed .done/.lost PinnedBodyExit and re-dials per episode; the TLS carrier runs the same compiled loop over its verified stream adapter; the client, service and dispatch selector unions stay green. The compiled loop awaits pinned receive and pinned send through the machine-awaitable forms (PinnedConn.recvAsync/sendAsync), with no hand-built pinned writer child.",
      "dependsOn": [
        "U1",
        "B2"
      ],
      "consumes": [
        "PINS",
        "ENGINE"
      ],
      "order": 12,
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/DispatchPeers.lean",
        "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
        "packages/transport-leanin/README.md",
        "docs/architecture.md",
        "code_map/boundaries.md",
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "AGENTS.md",
        "README.md",
        "packages/README.md"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/transport-leanin/README.md, docs/architecture.md and code_map/boundaries.md are shared with F1 and W1 as distinct reader-page edits (advisory: no shared construct and different paragraphs); Dispatch.lean is shared only with U1 (dependsOn U1) and S1/W2 (which depend on M1), so no serialize class is needed",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the per-worker connection engine's owner/connection loop and local dispatch are async def declarations whose emitted state type, step and run exist in Dispatch.lean, and no hand-written CPS partial def loop remains on the owner path",
        "the client selectors (tcp, ws, lifecycle, errors, cross-call, released-loop, fetch, slow tls/wss, reconnect-replay, reconnect-controls), the dispatch driver's ar/ha/hc/hb/hw/hf/hq/hd/ec and the service driver's service, machine, drain, failure, wildcard and overlap selectors stay green at rows 51/13/27/21/9/9 on the final bytes",
        "each worker's long-lived Runtime.connectPinned body is a PinnedConn-carried machine, and its typed exit reaches the retry loop; the TLS carrier runs the same compiled loop over its verified stream adapter",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0",
        "the compiled connection body awaits pinned receive and pinned send via PinnedConn.recvAsync/sendAsync; no hand-built pinned writer child or custom owner-route awaitable remains on the owner path"
      ],
      "commit": "transport-leanin: compile the per-worker connection engine loop as machines"
    },
    {
      "id": "F1",
      "title": "Worker-bound Connection, Client and Service handles",
      "outcome": "A Connection is the worker-bound long-lived connection owner for one born-pinned connection (today's Client, renamed): it is created on its worker from that worker's Runtime.connectPinned body, carries the endpoint, credential, signer, inbox id, connect deadline and reconnect configuration, reconnects under the same handle, and is selected at the use site by Ctx.currentOwnerLane? through the public machine-awaitable Task.Async.currentOwnerLane? accessor (leanin#249); a program-owned registry of worker connections provides program-level drain/close across all worker connections. Connection.client (connection : Connection) (config : Client.Config) : LeanIn.Task.EAsync ConnectionError Client returns a cheap short-lived worker-bound Client handle whose defaults - checked default headers, default request timeout, default subscription Nats.Options and an optional subject prefix - layer over per-call arguments and are independent per Client; Connection.service (connection : Connection) (config : Service.Config) : LeanIn.Task.EAsync ConnectionError Service returns a cheap short-lived worker-bound Service handle registering durable handler subscriptions (exact, wildcard, queue-group, IO or machine route) on the same worker connection with its defaults (subscription options, queue group, and the Client defaults its handlers' outbound operations use). Client handles publish/request/subscribe/fetch/JetStream; Service handles serve and drain their registrations; passing a Client or Service handle to another worker is refused, closing a Client or Service releases only its own subscriptions, registrations and in-flight work and never closes the Connection, while Connection.close ends that worker connection and its registrations and a program-level close/drain ends all worker connections; default headers merge per exact byte name (the call's entries win; remaining defaults keep declared order; duplicates preserved) and apply to messages published through that Client, including a service handler's queued respondWithPublish publications. A checked header-block from-pairs builder (keyValid/valueValid, duplicates kept) lives in the new core module Nats/Headers/Builder.lean.",
      "dependsOn": [
        "U1",
        "B3"
      ],
      "consumes": [
        "PINS",
        "ENGINE"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Connection.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectPolicies.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractReconnectReplay.lean",
        "packages/transport-leanin/tests/L2-client-errors.contract.md",
        "packages/transport-leanin/tests/L2-client-lifecycle.contract.md",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md",
        "packages/transport-leanin/tests/L2-client-tls.contract.md",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md",
        "packages/transport-leanin/tests/L5-client-reconnect-replay.contract.md",
        "packages/transport-leanin/tests/L6-client-reconnect-controls.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-submit.contract.md",
        "Nats/Headers/Builder.lean",
        "Nats.lean",
        "NatsTest/Client/Headers.lean",
        "packages/transport-leanin/README.md",
        "README.md",
        "AGENTS.md",
        "packages/README.md",
        "docs/architecture.md",
        "code_map/overview.md",
        "code_map/boundaries.md",
        "scripts/check.sh",
        "examples",
        "code_map/modules.md",
        "docs/leanin-transport-roadmap.md",
        "packages/auth-nkey/README.md",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractDispatch.lean",
        "packages/transport-leanin/tests/L3-ws-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-client.contract.md",
        "packages/transport-leanin/tests/L3-wss-tls-errors.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L7-dispatch-model.contract.md",
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean",
        "code_map/proofs.md"
      ],
      "overlap": "serialize",
      "order": 14,
      "overlapNote": "F1 shares Service.lean, ContractService.lean, ServicePeers.lean, L4-service*.contract.md, packages/transport-leanin/README.md, README.md, AGENTS.md, docs/architecture.md, code_map/overview.md, code_map/boundaries.md and examples with H1, U1, S1 and W2, and shares Client.lean and the reader pages with M1 and B3; F1 lands after U1 (11), M1 (12) and B3 (13) and before S1 (20) and W2 (21). The service route and handle-registration constructs cannot be split while those changes are in flight and concurrent landing would collide semantically (S1's handler capabilities and W2's ws/wss routes use F1's worker-bound handles), so serialize rather than split or land concurrently",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a published message carries the Client handle's default headers merged with the call's headers: an exact-name entry in the call wins, other default names survive in declared order, duplicates are preserved; a request and a handler's queued respondWithPublish publication use the same merge",
        "two Client handles over one worker-bound Connection keep independent defaults; a Client or Service handle used on another worker (including a rebound task) is refused and an unbound context has no connection; neither handle can close or drain the Connection, and closing one releases only its own subscriptions, registrations and in-flight work while the worker's Connection keeps serving",
        "a program opens one Connection per NATS-using worker on that worker; a Client handle issues a request and a Service handle serves on the same worker's connection; reconnect-replay and reconnect-controls stay green under the same Connection handle",
        "the core checked header builder accepts valid pairs and refuses invalid key/value bytes with the existing validation rules, preserving duplicates and order",
        "the client, service and JetStream selector unions stay green on the final bytes; nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: worker-bound Connection, Client and Service handles"
    },
    {
      "id": "S1",
      "title": "Machine handler capabilities: true-during publish and awaited operations",
      "outcome": "A service handler is an async def compiled machine that can await NATS operations on its worker's connection while it runs: it can publish during execution so a peer observes the bytes before the reply (a local submit failure is visible to the handler and can condition its answer), await a NATS request/reply on its worker's connection (no cross-worker hop), and await a real HTTP exchange through a supplied capability environment carrying the worker-bound NATS Client handle (the Service's client), HTTP pool, clock and handler-local push; the handler's continuation resumes on its worker, a per-delivery failure is typed to the handler and the worker's connection keeps serving; the deferred FIFO contract remains a compatibility fallback.",
      "dependsOn": [
        "M1",
        "F1"
      ],
      "consumes": [
        "PINS",
        "ENGINE",
        "COMPILED"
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
      "overlapNote": "S1 shares Service.lean, Dispatch.lean, ContractService.lean, ServicePeers.lean, L4-service*.contract.md, packages/transport-leanin/README.md, AGENTS.md and docs/architecture.md with H1, U1, F1 and W2, and README/architecture with W1; S1 lands at order 20 after H1 (10), U1 (11), M1 (12), B3 (13) and F1 (14), and before W2 (21). The service route and dispatch files hold the same handler-execution and route-dispatch constructs, so they cannot be split without duplicating that wiring, and concurrent landing with W2 would collide semantically (W2's ws/wss path uses S1's handler capability path), so serialize rather than split or land concurrently",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a handler machine publishes during execution and a peer observes the published bytes before the reply in the handler's own interleaving; a local submit failure is visible to the handler and can condition its answer",
        "a handler machine awaits a NATS request/reply on its worker's connection and a real sc-http-lean HTTP exchange on its own carrier and its continuation resumes on its worker/that carrier; two workers' handlers both complete and drain settles",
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
      "overlapNote": "packages/transport-leanin/README.md and docs/architecture.md are shared with H1, U1, M1, F1 and S1 as distinct reader-page edits; W1's own class is advisory (no shared construct), but its pair with S1 takes serialize from S1's service-file overlap, and the component orders W1 (order 0) before S1 (20). No source file is shared; no further split is useful, and W1 landed first so concurrent landing is not at issue",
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
      "title": "ws and wss service carriers",
      "outcome": "All five service routes start and serve over ws:// and wss:// endpoints as well as tcp:// and tls://: the typed unsupportedScheme refusal is replaced by a service registration on the worker's connection through the socket view and the per-worker connection engine, with the scheme-refusal contract re-derived red-first and the dispatch and service selector unions plus new ws/wss route contracts green.",
      "dependsOn": [
        "W1",
        "M1"
      ],
      "consumes": [
        "PINS",
        "ENGINE",
        "COMPILED",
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
        "docs/architecture.md",
        "packages/transport-leanin/NatsTransportLeanIn.lean",
        "packages/README.md",
        "code_map/boundaries.md"
      ],
      "overlap": "serialize",
      "order": 21,
      "overlapNote": "W2 shares Service.lean, Dispatch.lean, ContractService.lean, ServicePeers.lean, ContractDispatch.lean, DispatchPeers.lean, L4-service*.contract.md, L7-dispatch-model.contract.md, packages/transport-leanin/README.md, README.md, AGENTS.md and docs/architecture.md with H1, U1, F1 and S1; W2 lands at order 21 after H1 (10), U1 (11), M1 (12), B3 (13), F1 (14) and S1 (20). The scheme-refusal and dispatch-route sections are the same lines F1's worker-bound handles and S1's handler capabilities rewrite; splitting out the ws/wss glue would strand the scheme code, and concurrent landing would collide semantically (W2 depends on F1's handles and S1's handler path), so serialize rather than split or land concurrently",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "C13's scheme-refusal red is replaced by a red-green ws/wss service route contract: a client on a loopback nats-server websocket listener starts a service over ws:// and over wss://, receives a request and answers it; no unsupportedScheme return remains for ws or wss",
        "the service selectors (service, machine, drain, failure, wildcard, overlap) and the dispatch selectors stay green at unchanged rows on the final bytes",
        "the ws/wss read path honours the read-slot stop/deadline contract so a parked connection closes without consuming a byte",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: serve ws and wss service routes"
    }
  ]
}
```
