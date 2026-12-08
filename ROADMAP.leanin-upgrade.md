# LeanIn transport upgrade

`packages/transport-leanin` carries the NATS client on the LeanIn runtime. It
was pinned at `c1f95f08` (v0.6.1); this work moves it to v0.9.1 (`b365502`). The
pure core is unchanged: the work restores the package's contract evidence and
then adopts the runtime's owner-local execution and multi-carrier serving model.

## Landing order

The first landing is the pin and carrier conformance. Everything else consumes
the package as it builds on v0.9.1, so this level is deliberately one item wide:
a second item at this level would only rebase against the pin's API drift.

After that:

- the workspace gate and the service/JetStream conformance are independent of
  each other;
- the executor-local client and the TLS-boundary decision both edit
  `Channel.lean`, so they land in that order;
- multi-carrier service placement consumes the service runtime and the
  owner-local client;
- the documentation sweep consumes the gate, the service placement and the TLS
  decision.

Four levels follow. Three are one item wide, and that is deliberate: the first
is the pin prerequisite every later item builds on, the third is the join of the
service runtime and the owner-local client, and the fourth is the final
documentation sweep. The four independent items at the second level are the
concurrent work; the one-wide levels are joins rather than serialized slices.

L1 also records the stale LeanIn pin and `leanintls` claims in `README.md`,
`docs/architecture.md`, `packages/README.md` and the guidance line in
`AGENTS.md` with a one-line inaccuracy note or direct correction. Those pages
are otherwise unchanged until the documentation item; L6 owns the full
correction and removes the note. The shared surface exists only for that record.

L2 also corrects the package README's flake-input line references and
sandbox-staging sentence, because its new source input invalidates them. The
root README's flake-input inventory stays with L6.

L3's wiki findings are the service API's final documentation corrections: the
package README's `Responder.client` and sealed construction, the root interface
and `Service.lean` line citations, and the two L4 contract anchors. They land
with L6 rather than in an L3 documentation loop; the code review accepted the
API and the union gate is green.

L5 also proves the handler-local await route: a machine handler's own awaits
resume through the capability environment's local push, while the service shell
keeps the shared push for cross-thread acceptance, publication and cancellation.
A test-defined `runOn` operation stands in for the under-construction LeanIn
HTTP client, which plugs into the same capability later.

L6 also corrects the package README's retired engine-gate claim, its
`.unsupportedScheme` anchor, its selector table (`fetch` and `cross-call`) and
the `AGENTS.md` pointer, and states the sealed `Client`/`Subscription` contract.
The `cross-call` selector's gate registration remains the conductor's at L4
landing.

## The runtime facts this plan rests on

- v0.8.1 added `Runtime.withCarrierLoop` and `Runtime.runOn`: a carrier loop can
  outlive one driven call, so a connected `Tcp.Client` stays usable across
  operations. A scoped `Runtime.run` releases its loop, and the next operation
  on that handle reports `.closed`.
- v0.9.0 published a connection's delivery route once behind a native atomic
  (`RouteCell`). That is the accepted-connection path; the shared typed client
  still keeps its state and admission locks.
- v0.9.1 pins `sc_tls` v0.6.0 and adds its client-identity error mapping.
- `sc-tls-lean` is a runtime-free session: no socket, no pump. `LeanIn.Net.Tls`
  is LeanIn's pump over that session, not a second TLS implementation. The
  transport currently uses `sc_tls` through it, not directly.

## Evidence

Each item names the package selectors or gate command it runs. The workspace
gate is `nix develop -c bash scripts/check.sh`; the slow TLS set stays an
explicit selector run where an item changes the TLS boundary. A result belongs
to the revision it observed, so an item that lands after another item touching
its paths re-runs its selectors on the settled tree.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "L1 corrects the package README it owns; L6 keeps the root documentation corrections and names the stale claims",
      "changes": [
        {
          "item": "L6",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "packages/README.md",
            "packages/transport-leanin/README.md",
            "code_map/boundaries.md",
            "ROADMAP.websocket.md"
          ],
          "to": [
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "packages/README.md",
            "code_map/boundaries.md",
            "ROADMAP.websocket.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "L6",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ],
          "to": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#user",
      "reason": "The user authorized L1 to record the stale root-doc claims in place; L6 keeps the full correction",
      "changes": [
        {
          "item": "L1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin"
          ],
          "to": [
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md",
            "packages/README.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#user",
      "reason": "The user's standing doc approval extends L1 to the stale AGENTS.md guidance line; L6 keeps the full correction",
      "changes": [
        {
          "item": "L1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md",
            "packages/README.md"
          ],
          "to": [
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "AGENTS.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#user",
      "reason": "L2's flake input insertion invalidates the package README's flake line references and sandbox staging sentence; L2 corrects them, and L6's root-doc evidence covers the fourth input",
      "changes": [
        {
          "item": "L2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "flake.nix",
            "flake.lock",
            "scripts/check.sh",
            ".github/workflows/check.yml"
          ],
          "to": [
            "flake.nix",
            "flake.lock",
            "scripts/check.sh",
            ".github/workflows/check.yml",
            "packages/transport-leanin/README.md"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "L6",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ],
          "to": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "README.md:438 names all four flake inputs, including the separate sc-tls-lean-v06 source used by transport-leanin",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ]
        }
      ]
    },
    {
      "revision": 6,
      "source": "#user",
      "reason": "The L3 wiki findings are the service API's final documentation corrections; L6 owns the final docs sweep, so they land there rather than in an L3 docs loop",
      "changes": [
        {
          "item": "L6",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "packages/README.md",
            "code_map/boundaries.md",
            "ROADMAP.websocket.md"
          ],
          "to": [
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "packages/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "code_map/boundaries.md",
            "ROADMAP.websocket.md"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "L6",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "README.md:438 names all four flake inputs, including the separate sc-tls-lean-v06 source used by transport-leanin",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ],
          "to": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "README.md:438 names all four flake inputs, including the separate sc-tls-lean-v06 source used by transport-leanin",
            "packages/transport-leanin/README.md names Responder.client and the sealed construction, and its Service.lean anchors match the tip",
            "README.md:254 and docs/leanin-transport-roadmap.md:134 use the tip's Service.lean start/startMachine anchors and the opaque Responder interface",
            "packages/transport-leanin/tests/L4-service.contract.md and L4-machine-handler.contract.md cite the tip's public Responder/spec and machineHandler/machineAdmit lines",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ]
        }
      ]
    },
    {
      "revision": 7,
      "source": "#user",
      "reason": "L5 must prove the handler-local await route and capability environment; the HTTP client is under construction and plugs into a generic runOn capability later",
      "changes": [
        {
          "item": "L5",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/tests/L4-service-failure.contract.md"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "L5",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "a placement contract observes handler thread ids on at least two carriers",
            "service drain and failure selectors pass",
            "the chosen placement route is recorded where the service runtime lives"
          ],
          "to": [
            "a placement contract observes handler thread ids on at least two carriers",
            "a handler machine's awaitOp resumes on its carrier through a handler-local push in the capability Env, not the service shell's shared push",
            "a test-defined runOn operation (not the under-construction sc-http-lean client) is awaited from the handler and its continuation carrier is observed unchanged",
            "the handler's own NATS sends use the L4 owner-local client; the service shell keeps the shared push for cross-thread acceptance/publication/cancel",
            "per-carrier service shape: one NATS connection/queue group and one service shell per carrier; the one-connection/cross-carrier shape is documented",
            "service drain and failure selectors pass",
            "the chosen placement route is recorded in the package README"
          ]
        },
        {
          "item": "L5",
          "field": "outcome",
          "kind": "criterion",
          "from": "Independent accepted requests run handlers on more than one carrier, observed by a placement contract, while drain still waits for accepted handlers and their replies.",
          "to": "Independent accepted requests run handlers on more than one carrier, while a handler machine's own awaits stay on its carrier through a capability environment; drain still waits for accepted handlers and their replies. The LeanIn HTTP client is under construction and plugs into the generic runOn capability later."
        }
      ]
    },
    {
      "revision": 8,
      "source": "#user",
      "reason": "L4's post-sign-off wiki findings are package README/AGENTS corrections owned by the final documentation sweep; the cross-call gate registration stays with the conductor at L4 landing",
      "changes": [
        {
          "item": "L6",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "README.md:438 names all four flake inputs, including the separate sc-tls-lean-v06 source used by transport-leanin",
            "packages/transport-leanin/README.md names Responder.client and the sealed construction, and its Service.lean anchors match the tip",
            "README.md:254 and docs/leanin-transport-roadmap.md:134 use the tip's Service.lean start/startMachine anchors and the opaque Responder interface",
            "packages/transport-leanin/tests/L4-service.contract.md and L4-machine-handler.contract.md cite the tip's public Responder/spec and machineHandler/machineAdmit lines",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ],
          "to": [
            "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
            "README.md:438 names all four flake inputs, including the separate sc-tls-lean-v06 source used by transport-leanin",
            "packages/transport-leanin/README.md names Responder.client and the sealed construction, and its Service.lean anchors match the tip",
            "README.md:254 and docs/leanin-transport-roadmap.md:134 use the tip's Service.lean start/startMachine anchors and the opaque Responder interface",
            "packages/transport-leanin/tests/L4-service.contract.md and L4-machine-handler.contract.md cite the tip's public Responder/spec and machineHandler/machineAdmit lines",
            "packages/transport-leanin/README.md describes the owner-carrier client (no engine gate), the .unsupportedScheme lines 162/164, and the complete client selector list including fetch and cross-call; AGENTS.md points at the corrected table, and the sealed Client/Subscription contract is stated",
            "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
            "the prose lint report is clean for the changed pages"
          ]
        }
      ]
    },
    {
      "revision": 9,
      "source": "#user",
      "reason": "L4 never changed Channel.lean; remove it from L4's owned paths so L7 owns the Channel slice",
      "changes": [
        {
          "item": "L4",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean"
          ],
          "to": [
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 10,
      "source": "#user",
      "reason": "L8's released-loop C4 client scenario belongs in the client TCP contract, not the service contract",
      "changes": [
        {
          "item": "L8",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "flake.nix",
            "flake.lock",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md"
          ],
          "to": [
            "flake.nix",
            "flake.lock",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md"
          ],
          "basis": "shared-surface"
        }
      ]
    }
  ],
  "collector": "leanin-upgrade",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop -c bash scripts/check.sh",
  "interfaces": [
    {
      "id": "PIN",
      "name": "the LeanIn v0.9.1 and sc_tls v0.6.0 revision pair",
      "owner": "L1",
      "surface": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "flake.nix",
        "flake.lock"
      ]
    },
    {
      "id": "CHANNEL",
      "name": "Nats.Transport.LeanIn.Channel and Endpoint",
      "owner": "L1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean"
      ]
    },
    {
      "id": "CLIENT",
      "name": "Nats.Transport.LeanIn.Client",
      "owner": "L1",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean"
      ]
    },
    {
      "id": "SERVICE",
      "name": "Nats.Transport.LeanIn.Service",
      "owner": "L3",
      "surface": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean"
      ]
    }
  ],
  "settlements": [
    {
      "interface": "PIN",
      "commit": "04a4763"
    },
    {
      "interface": "CHANNEL",
      "commit": "04a4763"
    },
    {
      "interface": "CLIENT",
      "commit": "04a4763"
    },
    {
      "interface": "SERVICE",
      "commit": "7180605"
    }
  ],
  "items": [
    {
      "id": "L1",
      "title": "Pin LeanIn v0.9.1 and restore carrier conformance",
      "outcome": "packages/transport-leanin builds against LeanIn v0.9.1 and sc_tls v0.6.0, and the channel and client contract assertions pass after only fixture-level corrections for the harness clock unit and loop lifetime.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin",
        "README.md",
        "docs/architecture.md",
        "packages/README.md",
        "AGENTS.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l1-pin-v091",
      "evidence": [
        "the package's lake build and the four contract driver builds",
        "channel selectors: tcp1 tcp2 ws1 ws2 lbc1tcp lbc1ws lbc2tcp lbc2ws lbc4ws l1c1 l1c2 l1c3 l1c4 can5",
        "client selectors: tcp ws lifecycle errors fetch",
        "the resolved lake-manifest records LeanIn b365502 and sc_tls v0.6.0"
      ],
      "commit": "leanin: pin v0.9.1 and restore carrier conformance"
    },
    {
      "id": "L2",
      "title": "Pin the flake and workspace gate",
      "outcome": "The flake places the LeanIn v0.9.1 and sc_tls v0.6.0 sources the package resolves, the sandbox builds transport-leanin without a network fetch, and the workspace gate runs its selectors.",
      "dependsOn": [
        "L1"
      ],
      "consumes": [
        "PIN"
      ],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "scripts/check.sh",
        ".github/workflows/check.yml",
        "packages/transport-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l2-flake-v091",
      "evidence": [
        "nix flake check",
        "scripts/check.sh builds and runs the transport-leanin selectors",
        "the sandbox places sc_tls v0.6.0 at the revision the package's manifest names"
      ],
      "commit": "flake: pin LeanIn v0.9.1 and sc_tls v0.6.0"
    },
    {
      "id": "L3",
      "title": "Restore service and JetStream conformance",
      "outcome": "The service and JetStream selectors pass on the v0.9.1 pin, with any drift fixed in the package rather than in the core.",
      "dependsOn": [
        "L1"
      ],
      "consumes": [
        "CHANNEL",
        "CLIENT"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/JetStreamRuntime.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/JetStreamPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/MachineHandler.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStream.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractJetStreamRuntime.lean",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-kv.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-object.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-runtime.contract.md",
        "packages/transport-leanin/tests/L6-jetstream-submit.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l3-service-jetstream",
      "evidence": [
        "service selectors: service machine drain failure",
        "JetStream selectors: c1 c2 c3 c4 c5 c6 c7a c7b c8 c9 kv object flow try-next pull push broker",
        "the package's default build"
      ],
      "commit": "leanin: restore service and JetStream conformance on v0.9.1"
    },
    {
      "id": "L4",
      "title": "Own the client session on its carrier",
      "outcome": "A client's session is owned by one carrier and commands reach it without the engine mutex or the transition gate, while a client opened under one carrier loop stays usable across separate driven operations.",
      "dependsOn": [
        "L1"
      ],
      "consumes": [
        "CHANNEL",
        "CLIENT"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean"
      ],
      "overlap": "serialize",
      "order": 4,
      "overlapNote": "Channel.lean is shared with the TLS-boundary item; both land in order.",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l4-executor-local-client",
      "evidence": [
        "client selectors pass",
        "a client opened under Runtime.withCarrierLoop and used by two Runtime.runOn calls returns the second exchange",
        "Client.lean contains no Std.Mutex Engine or Task.Sync.Mutex gate",
        "the remaining Tcp.Client internal lock is recorded as the P5 boundary"
      ],
      "commit": "leanin: own the client session on its carrier"
    },
    {
      "id": "L4b",
      "title": "Queue-group subscription on the client",
      "outcome": "The public transport client accepts an optional NATS queue group on subscribe and the service can place per-carrier subscriptions in one group; existing no-queue subscriptions are unchanged.",
      "dependsOn": [
        "L4"
      ],
      "consumes": [
        "CLIENT"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l4b-queue-group",
      "evidence": [
        "Client.subscribe accepts an optional queue argument and passes it to Nats.Client.Session.subscribe",
        "the existing no-queue client selectors, including cross-call, pass",
        "a queue-group test observes two subscribers in one group receiving one request between them"
      ],
      "commit": "leanin: add the queue-group subscription edge"
    },
    {
      "id": "L5",
      "title": "Run service handlers on several carriers",
      "outcome": "Independent accepted requests run handlers on more than one carrier, while a handler machine's own awaits stay on its carrier through a capability environment; drain still waits for accepted handlers and their replies. The LeanIn HTTP client is under construction and plugs into the generic runOn capability later.",
      "dependsOn": [
        "L3",
        "L4",
        "L4b",
        "L8"
      ],
      "consumes": [
        "SERVICE",
        "CLIENT"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l5-multi-carrier-service",
      "evidence": [
        "a placement contract observes handler thread ids on at least two carriers",
        "a handler machine's awaitOp resumes on its carrier through a handler-local push in the capability Env, not the service shell's shared push",
        "a test-defined runOn operation (not the under-construction sc-http-lean client) is awaited from the handler and its continuation carrier is observed unchanged",
        "the handler's own NATS sends use the L4 owner-local client; the service shell keeps the shared push for cross-thread acceptance/publication/cancel",
        "per-carrier service shape: one NATS connection/queue group and one service shell per carrier; the one-connection/cross-carrier shape is documented",
        "service drain and failure selectors pass",
        "the chosen placement route is recorded in the package README"
      ],
      "commit": "leanin: run service handlers on several carriers"
    },
    {
      "id": "L6",
      "title": "Record the pin and architecture",
      "outcome": "The repository's documentation names LeanIn v0.9.2, sc_tls v0.6.0 and the current TLS boundary, and contains no stale v0.6.1 or leanintls claims in the named files.",
      "dependsOn": [
        "L2",
        "L5",
        "L7",
        "L8",
        "L9"
      ],
      "ownedPaths": [
        "README.md",
        "AGENTS.md",
        "docs/architecture.md",
        "docs/leanin-transport-roadmap.md",
        "packages/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md",
        "code_map/boundaries.md",
        "ROADMAP.websocket.md"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l6-docs-v091",
      "evidence": [
        "README.md, docs/architecture.md and packages/README.md no longer carry the LeanIn v0.6.1/c1f95f08 pin, the leanintls bridge claim, or the claim that the Lake and flake pins move together",
        "README.md:438 names all four flake inputs, including the separate sc-tls-lean-v06 source used by transport-leanin",
        "packages/transport-leanin/README.md names Responder.client and the sealed construction, and its Service.lean anchors match the tip",
        "README.md:254 and docs/leanin-transport-roadmap.md:134 use the tip's Service.lean start/startMachine anchors and the opaque Responder interface",
        "packages/transport-leanin/tests/L4-service.contract.md and L4-machine-handler.contract.md cite the tip's public Responder/spec and machineHandler/machineAdmit lines",
        "packages/transport-leanin/README.md describes the owner-carrier client (no engine gate), the .unsupportedScheme lines 162/164, and the complete client selector list including fetch and cross-call; AGENTS.md points at the corrected table, and the sealed Client/Subscription contract is stated",
        "a repository search no longer finds c1f95f08 or the stale leanintls claims in the named files",
        "the prose lint report is clean for the changed pages"
      ],
      "commit": "docs: record the LeanIn v0.9.1 transport pin"
    },
    {
      "id": "L7",
      "title": "Settle the verified TLS boundary",
      "outcome": "The transport's verified TLS boundary is explicitly recorded: LeanIn.Net.Tls remains the pump over sc_tls v0.6.0 with that decision justified, or transport-leanin supplies the pump directly over sc_tls's session; the TLS and wss contracts pass on the chosen boundary.",
      "dependsOn": [
        "L1"
      ],
      "consumes": [
        "CHANNEL"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Tls.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractChannel.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ChannelPeers.lean"
      ],
      "overlap": "serialize",
      "order": 7,
      "overlapNote": "Channel.lean is shared with the executor-local client item; both land in order.",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l7-tls-boundary",
      "evidence": [
        "the decision and its reason are recorded where the TLS boundary lives",
        "channel TLS1 through TLS8, channel WSS1/WSS3 and public-client WSS1 through WSS4 pass on the chosen boundary; channel WSS2's exact-message assertion is the L6/upstream C11 gap; TLS9 is transport-tcp, cross-package",
        "the package does not gain a second OpenSSL bridge"
      ],
      "commit": "leanin: settle the verified TLS boundary"
    },
    {
      "id": "L8",
      "title": "Pin LeanIn v0.9.2 and close the deferred follow-ups",
      "outcome": "LeanIn is pinned to v0.9.2; the L4 client C4 reports the typed .closed on a released owning loop and is asserted; the L3 machine test no longer uses its local harness-clock adapter and exercises the #71 path; the tests use Runtime.runFresh where a pre-bound listener is involved; the union gate is green.",
      "dependsOn": [
        "L2",
        "L3",
        "L4",
        "L4b"
      ],
      "consumes": [
        "CLIENT"
      ],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ClientPeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L2-client-tcp.contract.md"
      ],
      "overlap": "serialize",
      "order": 8,
      "overlapNote": "The flake/package pins and the L3/L4 test files are shared with landed items; L8 is the follow-up.",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l8-leanin-092",
      "evidence": [
        "the flake input, package require and manifest all name the v0.9.2 commit and the flake check builds",
        "the L4 released-loop write/close C4 scenario is red on v0.9.1 and green as the typed .closed on v0.9.2",
        "the L3 machine test no longer uses the test-local harness-clock adapter; the connected-connect-then-harness path passes",
        "the test setup uses Runtime.runFresh where a pre-bound listener is involved",
        "the client, service and full flake union gates pass"
      ],
      "commit": "leanin: pin v0.9.2 and close the deferred follow-ups"
    },
    {
      "id": "L9",
      "title": "Run the L5 service topology on the v0.9.2 collector",
      "outcome": "Several carriers accept independent service requests without serialising through one executor; a handler's own same-carrier runOn continuation stays on its carrier; drain waits for accepted handlers and their replies; the per-carrier connection and queue-group shape is recorded.",
      "dependsOn": [
        "L4b",
        "L5",
        "L8"
      ],
      "consumes": [
        "SERVICE",
        "CLIENT"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/tests/L4-service-failure.contract.md"
      ],
      "overlap": "serialize",
      "order": 9,
      "overlapNote": "The L5 structural Handler/Service slice and tests are the starting point; the collector is cfc68e72 with the L4b queue and the L8 v0.9.2 pin.",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/l9-l5-topology",
      "evidence": [
        "several carriers accept independent service requests and handlers run concurrently",
        "a handler's own same-carrier runOn continuation is observed on its carrier; the capability is application-supplied, not a shell-supplied push",
        "drain waits for accepted handlers and their replies",
        "the per-carrier connection and queue-group shape is recorded",
        "the service selectors and the topology test pass"
      ],
      "commit": "leanin: run the L5 service topology"
    }
  ]
}
```
