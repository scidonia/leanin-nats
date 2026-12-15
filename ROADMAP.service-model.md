# Roadmap: service model, unfiled-by-LeanIn work

## 1. Purpose

Continue nats-lean's service-model work with the items that do not wait on LeanIn. The
target model is one connection of any supported scheme (tcp/tls/ws/wss), handlers
registered on subjects (optionally wildcarded) or JetStream consumers, work fanned across
executors, handlers that reply and/or send, and uniform reconnect. This roadmap covers
the parts of that model that are actionable today; the fan-out dispatch and handler
request/reply wait on `leanin#117` and `leanin#73` and are not items here.

## 2. Items

| id | item | profile | outcome |
| --- | --- | --- | --- |
| S1 | Unified reconnect | Standard | `transport-tcp` imports `Nats.Client.Recovery`; its duplicate loss/retry/replay policy is gone; the existing TCP/TLS reconnect selectors stay green on the base and after the migration (a behavior-preserving refactor with no valid pre-fix red), and ws/wss are already on the shared layer. |
| S2 | Wildcard responder | Assurance | wildcard subject handlers are served by the same responder runtime as exact subjects, with the wildcard pure model unchanged and routing observed. |
| S3 | Handler-issued messages | Assurance | a handler can publish its own messages on the connection before completing its answer; handler request/reply stays out until `leanin#73`. |

S2 and S3 share the service core and serialize; S1 is independent.

## 3. Interfaces

None declared: S1 shares no identifier with S2/S3, and S2/S3 take the serialize class for
their overlap rather than consuming an interface.

## 4. Notes

- Evidence is a red before the change and green after, on the owned surfaces; a test that
  passes before the change is not evidence.
- The dispatch implementation (`nats-lean#116`, gated on `leanin#117`), handler
  request/reply (`leanin#73`), mailbox ordering (`leanin#115`), and the proof-adoption
  pairs (`leanin#112`-`#114`) are deliberately out of scope.
- The gate is `nix flake check`.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "S2 owns only the service files it edits; its whole-directory claim made S1's existing Nats/Service/Runtime import look like a missing edge",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "The refactor makes the TCP-keeps-its-own-policy claims in the architecture and boundaries docs false; correct them with the change",
      "changes": [
        {
          "item": "S1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-tcp"
          ],
          "to": [
            "packages/transport-tcp",
            "docs/architecture.md",
            "code_map/boundaries.md"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#steering",
      "reason": "The wiki audit found the same stale TCP-owns-its-own-policy claims in the README, architecture and boundaries docs; the refactor invalidates them",
      "changes": [
        {
          "item": "S1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-tcp",
            "docs/architecture.md",
            "code_map/boundaries.md"
          ],
          "to": [
            "packages/transport-tcp",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "README.md"
          ]
        }
      ]
    },
    {
      "revision": 5,
      "source": "#steering",
      "reason": "S1 is a behavior-preserving refactor; the accepted evidence is same-base green and green after, not a red",
      "changes": [
        {
          "item": "S1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the existing TCP/TLS reconnect selectors green on the base and green after the migration (focused alternative; no valid pre-fix red)",
            "the duplicate policy's call sites (handleLoss, waitRetryDelay, replay) are gone from the TCP client and the shared Recovery decisions are used instead",
            "a per-scheme reconnect selector table for tcp, tls, ws, wss naming the shared layer each uses"
          ],
          "to": [
            "the existing TCP/TLS reconnect selectors green on base 5998595 and green after the migration (focused alternative; no valid pre-fix red exists)",
            "the duplicate policy's call sites (handleLoss, waitRetryDelay, replay) are gone from the TCP client and Nats.Client.Recovery is used for retry eligibility, attempt accounting, jitter/deadline and replay",
            "a per-scheme reconnect selector table for tcp, tls, ws, wss naming the shared layer each uses"
          ]
        }
      ]
    },
    {
      "revision": 6,
      "source": "#steering",
      "reason": "S2's wildcard route needs its own contract and current-state docs; the LeanIn responder is the runtime scope",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 7,
      "source": "#steering",
      "reason": "The wildcard runtime route falsifies the architecture's no-runtime-route claim; S2 corrects it with the change",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 8,
      "source": "#steering",
      "reason": "The L4 service contract lives under the LeanIn package, not a root tests directory; correct the authorized path",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 9,
      "source": "#steering",
      "reason": "The new wildcard route makes the advertised route lists incomplete; S2 corrects them with the change",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "packages/README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 10,
      "source": "#steering",
      "reason": "The wildcard-delivery contract needs a pattern-aware peer helper; the exact-subscription shortcut does not prove it",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "packages/README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "packages/README.md"
          ]
        }
      ]
    },
    {
      "revision": 11,
      "source": "#steering",
      "reason": "The wildcard route falsifies the current-state code-map claim in modules.md; S2 corrects it with the change",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "packages/README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "packages/README.md"
          ]
        }
      ]
    },
    {
      "revision": 12,
      "source": "#steering",
      "reason": "The wildcard route falsifies the current-state route-set/model-only claims in the proofs code-map; S2 corrects them",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "packages/README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "Nats/Service/Session.lean",
            "Nats/Service/Invariants.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "docs/architecture.md",
            "AGENTS.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "code_map/proofs.md",
            "packages/README.md"
          ]
        }
      ]
    },
    {
      "revision": 13,
      "source": "#steering",
      "reason": "The new handler-publish scenario needs its contract document alongside the driver",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 14,
      "source": "#steering",
      "reason": "The public handler route page must document the new publisher capability with the change",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 15,
      "source": "#steering",
      "reason": "The additive IO callback falsifies the root README's only-respond statement; S3 corrects the core API page",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 16,
      "source": "#steering",
      "reason": "The IO-route publish contract covers start and startQueueGroup; the AGENTS broad statement needs a narrow qualification",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 17,
      "source": "#steering",
      "reason": "The S3Gate migration removes the env seam the existing drain fixture consumes; the gate module and the drain contract page are in S3's scope",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean"
          ]
        }
      ]
    },
    {
      "revision": 18,
      "source": "#steering",
      "reason": "The IO handler-route change makes the pre-existing failure-contract opening stale; S3 corrects that one sentence",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/tests/L4-service-failure.contract.md"
          ]
        }
      ]
    },
    {
      "revision": 19,
      "source": "#steering",
      "reason": "The IO-callback change leaves stale reader-facing claims in the code-map overview and the machine-handler contract; S3 corrects them",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/tests/L4-service-failure.contract.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "code_map/overview.md",
            "packages/README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 20,
      "source": "#steering",
      "reason": "S3 shifts Handler.lean lines and adds a second IO field plus a selector, so the code-map pages, the architecture/boundaries wildcard range, and the leanin source docstrings carry the same S3-induced drift",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "code_map/overview.md",
            "packages/README.md"
          ],
          "to": [
            "Nats/Service/Handler.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L4-service.contract.md",
            "packages/transport-leanin/README.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/tests/L4-service-drain.contract.md",
            "packages/transport-leanin/NatsTransport/S3Gate.lean",
            "packages/transport-leanin/tests/L4-service-failure.contract.md",
            "packages/transport-leanin/tests/L4-machine-handler.contract.md",
            "code_map/overview.md",
            "packages/README.md",
            "code_map/modules.md",
            "code_map/proofs.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/service-model",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix flake check",
  "interfaces": [],
  "settlements": [],
  "items": [
    {
      "id": "S1",
      "title": "Unify the TCP reconnect on the shared recovery layer",
      "outcome": "transport-tcp imports Nats.Client.Recovery and its duplicate loss/retry/replay policy is deleted; the existing TCP/TLS reconnect selectors stay green on the base and after the migration (focused alternative; no valid pre-fix red exists), with ws/wss already on the shared layer.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-tcp",
        "docs/architecture.md",
        "code_map/boundaries.md",
        "README.md"
      ],
      "overlap": "advisory",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the existing TCP/TLS reconnect selectors green on base 5998595 and green after the migration (focused alternative; no valid pre-fix red exists)",
        "the duplicate policy's call sites (handleLoss, waitRetryDelay, replay) are gone from the TCP client and Nats.Client.Recovery is used for retry eligibility, attempt accounting, jitter/deadline and replay",
        "a per-scheme reconnect selector table for tcp, tls, ws, wss naming the shared layer each uses"
      ],
      "commit": "transport-tcp: use the shared reconnect recovery layer"
    },
    {
      "id": "S2",
      "title": "Wildcard service responder",
      "outcome": "A client can register wildcard subject handlers and receive matching messages through the same responder runtime as exact subjects; the wildcard pure model is unchanged and the runtime routes a message to the matching handlers.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/Service/Handler.lean",
        "Nats/Service/Session.lean",
        "Nats/Service/Invariants.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "README.md",
        "packages/transport-leanin/README.md",
        "docs/architecture.md",
        "AGENTS.md",
        "code_map/boundaries.md",
        "code_map/modules.md",
        "code_map/proofs.md",
        "packages/README.md"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "S2 and S3 both edit Nats/Service/Handler.lean and the LeanIn Service.lean; S2 lands first.",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a wildcard registration contract red before and green after",
        "a message matching a wildcard pattern is delivered to the matching handler and not to a non-matching one",
        "the exact-subject service contracts remain green"
      ],
      "commit": "service: serve wildcard subject handlers"
    },
    {
      "id": "S3",
      "title": "Handler-issued messages",
      "outcome": "A service handler can publish its own messages on the same connection before completing its answer; request/reply from a handler stays out of scope until leanin#73.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/Service/Handler.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
        "packages/transport-leanin/tests/L4-service.contract.md",
        "packages/transport-leanin/README.md",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/tests/L4-service-drain.contract.md",
        "packages/transport-leanin/NatsTransport/S3Gate.lean",
        "packages/transport-leanin/tests/L4-service-failure.contract.md",
        "packages/transport-leanin/tests/L4-machine-handler.contract.md",
        "code_map/overview.md",
        "packages/README.md",
        "code_map/modules.md",
        "code_map/proofs.md",
        "docs/architecture.md",
        "code_map/boundaries.md",
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean"
      ],
      "overlap": "serialize",
      "order": 2,
      "overlapNote": "Shares Nats/Service/Handler.lean and the LeanIn Service.lean with S2; lands after it.",
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "a handler publishes an arbitrary subject during its execution and the peer observes those bytes before the reply",
        "the handler contract still returns exactly one answer",
        "the existing service contracts remain green"
      ],
      "commit": "service: let handlers publish their own messages"
    }
  ]
}
```
