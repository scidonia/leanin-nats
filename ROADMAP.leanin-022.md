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
- the runtime has one long-lived connection: a `Connection` owns one socket,
  one `Nats.Client.Session`, one reconnect policy and one owner loop, serving
  both client work and durable handler registrations; the separate client live
  engine is retired in favour of the dispatch episode engine;
- that one connection engine's owner loop is compiled `async def` machines
  (machine-compiled defunctionalization);
- client and service work are short-lived non-owning handles over the
  connection: a `Client` handle carries deterministic defaults (checked default
  headers, request timeout, subscription options, optional subject prefix) and
  a `Service` handle registers durable handler subscriptions with its own
  defaults; closing either releases only its own work, never the connection;
- the WebSocket layer adopts the Socket-pattern view on our own carrier, and
  the service handles gain `ws`/`wss` carriers;
- handler machines gain true-during publish and awaited NATS/HTTP capabilities
  through the same connection's `Client` handle.

## 2. Items

| id | item | profile | outcome |
| --- | --- | --- | --- |
| B1 | Pin bump | Standard | LeanIn v0.22.1, sc-http-lean v0.23.0 and sc_tls v0.7.0 are pinned in every flake, lakefile, manifest and example, the toolchain pairing is consistent, and the gate is green on the migrated API. |
| H1 | Dispatch handoffs on the lane-handoff primitives | Assurance | The dispatch episode's handoffs run on `LaneHandoff.Mpsc`/`SharedWake`/`ParkedLane` with the hand-built mutex/condvar/Channel scaffolding deleted; dispatch and service selector unions stay green. |
| U1 | One connection engine: client and service work over one connection | Assurance | A long-lived `Connection` owns one socket, session, reconnect policy and owner loop; client operations and durable service registrations run over it; service routes register on the connection instead of dialing their own; the separate client live engine is retired. |
| M1 | Compiled-machine connection engine loop | Assurance | The unified connection engine's owner loop, reader and handshake walk are compiled `async def` machines over `PinnedConn`/machine-await; the typed two-outcome exit feeds the existing retry loop; selectors stay green. |
| F1 | Connection, Client and Service handles | Assurance | The owning handle is `Connection` (long-lived, reconnects under the same handle); short-lived `Client` and `Service` handles over it carry checked default headers, request timeout, subscription options, subject prefix and service-registration defaults; defaults merge per exact header name and apply to handler-issued operations; closing a handle releases only its own work. |
| S1 | Machine handler capabilities | Assurance | A service handler machine can publish true-during, await a NATS request/reply and an HTTP exchange on its own carrier through a capability environment; delivery failures are typed and scoped. |
| W1 | WebSocket socket view on our carrier | Standard | The WebSocket layer exposes the sc-http Socket-pattern view over our own carrier, with retained suffix, close codes, stop/deadline composition and typed write-after-close; WS/WSS selectors stay green. |
| W2 | `ws`/`wss` service carriers | Assurance | All five service routes serve over `ws://` and `wss://` through the socket view and the unified connection engine; the scheme-refusal contract is re-derived red-first. |

Dependency shape: B1 is the root. After B1, H1 and W1 run concurrently. U1
follows H1. After U1, F1 and M1 run concurrently. W2 follows W1 and M1; S1
follows M1 and F1. S1 and W2 both touch the service files and serialize (S1
before W2), with F1 ordered before both; all other overlap is advisory
(reader pages).

## 3. Interfaces

- `PINS` (owner B1): the LeanIn v0.22.1 / sc-http-lean v0.23.0 / sc_tls
  v0.7.0 pin set. Every other item consumes it.
- `HOFF` (owner H1): the dispatch handoff surface on the LeanIn lane-handoff
  primitives (`Dispatch.lean`). Consumed by U1, S1, W2.
- `ENGINE` (owner U1): the one connection engine surface - connection, client
  operations and durable registrations (`Client.lean`, `Dispatch.lean`).
  Consumed by M1, F1, S1, W2.
- `COMPILED` (owner M1): the compiled-machine connection engine loop
  (`Dispatch.lean`). Consumed by S1, W2.
- `SOCKET` (owner W1): the WebSocket socket-pattern byte-stream view over our
  carrier (`WebSocket.lean`). Consumed by W2.

## 4. Notes

- The gate is `nix flake check`. The workspace gate `scripts/check.sh` (with
  `scripts/check-slow.sh` for the slow selectors) and the item selectors are
  the runtime evidence; every item's final bytes carry both.
- Terminology and model: `Connection` is the long-lived owning handle (opened
  once, reconnects under the same handle for the program's lifetime); `Client`
  and `Service` are short-lived, cheap, non-owning handles over it for client
  work and durable handler work. Today the connection-level handle is named
  `Client` (with `Service.start*` taking it only as a config/lifetime source
  and dialing a second episode connection); U1 removes the second connection
  and F1 renames the owner to `Connection`, frees `Client` for the short-lived
  handle, adds `Service` (`Connection.client` / `Connection.service`), and
  settles the shared error type's name (`ClientError` today). Defaults live on
  the Client/Service handles and apply to handler-issued operations through the
  Service's Client.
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
      "id": "ENGINE",
      "name": "one connection engine surface: connection, client operations and durable registrations",
      "owner": "U1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Dispatch.lean"
      ]
    },
    {
      "id": "COMPILED",
      "name": "compiled-machine connection engine loop",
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
      "id": "U1",
      "title": "One connection engine: client and service work over one connection",
      "outcome": "A long-lived Connection owns one connection episode and serves both the general client operations (publish, request/reply, pull subscriptions, fetch, JetStream, flush, events/reconnect) and durable handler registrations on that same connection: the service routes register their subscriptions on the connection's engine instead of dialing a separate connection from the caller's config, one Nats.Client.Session and one reconnect policy cover everything, closing the Connection ends every registration, and draining a responder leaves the Connection serving. The separate Client.lean live engine is retired in favour of the dispatch episode engine.",
      "dependsOn": [
        "H1"
      ],
      "consumes": [
        "PINS",
        "HOFF"
      ],
      "ownedPaths": [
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
      "overlap": "advisory",
      "overlapNote": "reader pages, docs and examples are shared with the other items as advisory edits",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "one server connection: a program opens one Connection and both a client request and a started service route run over it, holding exactly one nats-server connection (server log/trace audit), where the base holds two (the client connection plus the responder episode)",
        "the client, service and dispatch selector unions stay green on the single engine: service 51, machine 13, drain 27, failure 21, wildcard 9, overlap 9; client tcp/ws/lifecycle/errors/cross-call/released-loop/fetch and slow tls/wss; reconnect-replay/reconnect-controls; dispatch ar/ha/hc/hb/hw/hf/hq/hd/ec",
        "a handler-issued request on the service's own Connection completes while the handler is off the owner lane, and a handler's request/reply does not hold the connection's dispatch loop",
        "Responder.drain stops only that registration while the Connection keeps serving requests, and Connection.close ends the connection and all its registrations",
        "no per-responder dedicated executor/carrier loop remains in Service.lean's route start",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: one connection engine for client work and services"
    },
    {
      "id": "M1",
      "title": "Compiled-machine connection engine loop",
      "outcome": "The unified connection engine's owner loop, live reader and handshake walk in Dispatch.lean are compiled async def machines (per-function state type, step and run, awaited through the machine-await forms) instead of hand-written CPS partial def chains; the plain-TCP carrier dials through Runtime.connectPinned and runs the owner loop as a PinnedConn-carried pinned-body machine whose typed two-outcome exit feeds the existing retry loop, while the TLS carrier runs the same compiled loop over its verified stream adapter; the client, service and dispatch selector unions stay green.",
      "dependsOn": [
        "U1"
      ],
      "consumes": [
        "PINS",
        "ENGINE"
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
        "the engine's owner loop, live reader and handshake walk are async def declarations whose emitted state type, step and run exist in Dispatch.lean, and no hand-written CPS partial def loop remains on the owner path",
        "the client selectors (tcp, ws, lifecycle, errors, cross-call, released-loop, fetch, slow tls/wss, reconnect-replay, reconnect-controls), the dispatch driver's ar/ha/hc/hb/hw/hf/hq/hd/ec and the service driver's service, machine, drain, failure, wildcard and overlap selectors stay green at rows 51/13/27/21/9/9 on the final bytes",
        "the plain-TCP episode dials through Runtime.connectPinned with the owner loop as a PinnedConn-carried body, and its typed exit reaches the retry loop; the TLS episode runs the same compiled loop over its verified stream adapter",
        "nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: compile the connection engine loop as machines"
    },
    {
      "id": "F1",
      "title": "Connection, Client and Service handles",
      "outcome": "A Connection remains the long-lived sealed connection owner (today's Client, renamed): it is opened once for the program's lifetime, carries the endpoint, credential, signer, inbox id, connect deadline and reconnect configuration, and reconnects under the same handle. Connection.client : Connection -> Client.Config -> Client returns a cheap short-lived Client handle whose defaults - checked default headers, default request timeout, default subscription Nats.Options and an optional subject prefix - layer over per-call arguments and are independent per Client; Connection.service : Connection -> Service.Config -> Service returns a cheap short-lived Service handle registering durable handler subscriptions (exact, wildcard, queue-group, IO or machine route) on the same Connection with its defaults (subscription options, queue group, and the Client defaults its handlers' outbound operations use). Client handles publish/request/subscribe/fetch/JetStream; Service handles serve and drain their registrations; closing a Client or Service releases only its own subscriptions, registrations and in-flight work and never closes the Connection, while Connection.close ends everything; default headers merge per exact byte name (the call's entries win; remaining defaults keep declared order; duplicates preserved) and apply to messages published through that Client, including a service handler's queued respondWithPublish publications. A checked header-block from-pairs builder (keyValid/valueValid, duplicates kept) lives in the new core module Nats/Headers/Builder.lean.",
      "dependsOn": [
        "U1"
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
        "examples"
      ],
      "overlap": "advisory",
      "overlapNote": "reader pages, docs and examples are shared with the other items as advisory edits",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a published message carries the Client handle's default headers merged with the call's headers: an exact-name entry in the call wins, other default names survive in declared order, duplicates are preserved; a request and a handler's queued respondWithPublish publication use the same merge",
        "two Client handles over one Connection keep independent defaults; passing a Client or Service handle to another task carries its defaults; neither handle can close or drain the Connection, and closing one releases only its own subscriptions, registrations and in-flight work while the Connection keeps serving",
        "a program opens one Connection; a Client handle issues a request and a Service handle serves on the same server connection; reconnect-replay and reconnect-controls stay green under the same Connection handle",
        "the core checked header builder accepts valid pairs and refuses invalid key/value bytes with the existing validation rules, preserving duplicates and order",
        "the client, service and JetStream selector unions stay green on the final bytes; nix flake check, scripts/check.sh (env -u CI) and scripts/check-slow.sh exit 0"
      ],
      "commit": "transport-leanin: Connection, Client and Service handles"
    },
    {
      "id": "S1",
      "title": "Machine handler capabilities: true-during publish and awaited operations",
      "outcome": "A service handler is an async def compiled machine that can await NATS operations on its own carrier while it runs: it can publish during execution so a peer observes the bytes before the reply (a local submit failure is visible to the handler and can condition its answer), await a NATS request/reply, and await a real HTTP exchange through a supplied capability environment carrying the NATS Client handle (the Service's client), HTTP pool, clock and handler-local push; the handler's continuation resumes on its carrier, a per-delivery failure is typed to the handler and the connection keeps serving; the deferred FIFO contract remains a compatibility fallback.",
      "dependsOn": [
        "M1",
        "F1"
      ],
      "consumes": [
        "PINS",
        "HOFF",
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
      "title": "ws and wss service carriers",
      "outcome": "All five service routes start and serve over ws:// and wss:// endpoints as well as tcp:// and tls://: the typed unsupportedScheme refusal is replaced by a dispatched service registration through the socket view and the unified connection engine, with the scheme-refusal contract re-derived red-first and the dispatch and service selector unions plus new ws/wss route contracts green.",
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
        "docs/architecture.md"
      ],
      "overlap": "serialize",
      "order": 21,
      "overlapNote": "Service.lean, Dispatch.lean, ContractService.lean and the service contract pages are shared with F1 and S1; W2 lands after F1 and S1",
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
