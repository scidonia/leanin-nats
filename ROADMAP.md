# Roadmap — JetStream runtime phase

This phase builds the runtime the previous layers left out: a delivery and
acknowledgement engine, push and pull consumption with completion-paced
settlement, the client's publish-with-ack and submit-and-wait composition, and
an end-to-end service example. It sits on the merged pure base (configuration,
administration, ack protocol, pull fetch, message get), the KV and object
clients, and the one-shot transport primitives.

This is one phase and one collector. The phase ends when every item is merged,
the full gate is green, and one pull request lands on `main`; the next phase is
cut from that new `main`, not from this collector. There is no separate program
file: the phase boundary is the final pull request, recorded in the run state.

The library root stays `IO`-free. The runtime modules are `IO` modules that live
beside `Nats/Service/Runtime.lean`, are imported by the example and the checks,
and are not added to `Nats.lean`'s import graph.

## Interfaces

| Id | Owner | Surface | Consumed by |
| --- | --- | --- | --- |
| `DELIVERY` | R1 | the delivery and acknowledgement engine: pending delivery, ack wait, max deliver, redelivery, settlement outcomes | R2, R4, R5, R6, R7 |
| `PUSH` | R2 | the push delivery runtime: subscribe to a delivery subject, hand each delivery to a handler, settle on completion | R3, R6, R7 |
| `FLOW` | R3 | flow-control acknowledgement and idle-heartbeat monitoring for the push loop | R6, R7 |
| `PULL` | R4 | the pull service runtime: a completion-paced fetch loop with an in-flight window | R6, R7 |
| `ACKEDPUB` | R5 | publish-with-ack and submit-and-wait: the correlation and retry state machine and its transport adapters | R6, R7 |

The flow layer wraps the push runtime's `Ops` instead of changing them: it counts a
delivery as in flight when the wrapped `next` returns it (so a handler the runtime has
spawned but not yet started is still counted) and clears it when the settlement returns,
delays a flow-control reply until nothing is in flight, treats an idle heartbeat as
liveness, and refuses a sequence gap in ordered mode. The push runtime's checks are
re-run in that item so the wrapper is proven non-regressive.

## Delivery

Items land on `dag/jetstream-runtime` by pull request, each cut from the current
collector tip and merged immediately. The roadmap's `gate` is the workspace gate
run at each acceptance and again on the whole collector before the final pull
request. The example's broker observations are scoped to the `nats-server`
version it prints.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "R1's theorem must be registered in the central axiom gate after the invariant module lands; R7 owns the public surface and the gate files, so it takes the central registration too",
      "changes": [
        {
          "item": "R7",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats.lean",
            "NatsTest/JetStream.lean",
            "scripts/check.sh"
          ],
          "to": [
            "Nats.lean",
            "NatsTest/JetStream.lean",
            "scripts/check.sh",
            "Nats/JetStream/Invariants.lean"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "R5's wiki stage found the transport package READMEs naming the adapter surface and asserting the route's absence; the documentation item must own those two files to update them",
      "changes": [
        {
          "item": "R8",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#user",
      "reason": "The user chose broker floor semantics: ACK, TERM and max-deliver exhaustion advance the contiguous floor, while NAK and working leave the delivery pending",
      "changes": [
        {
          "item": "R1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "literal transitions for ack, nak, working, term, ack-wait expiry and max-deliver exhaustion",
            "the pending count stays within the bound and the floor advances only on ack",
            "the delivery invariant is audited on the allowed axioms"
          ],
          "to": [
            "literal transitions for ack, nak, working, term, ack-wait expiry and max-deliver exhaustion",
            "the pending count stays within the bound and the floor advances on ack, term and max-deliver exhaustion while nak and working leave the delivery pending",
            "the delivery invariant is audited on the allowed axioms"
          ]
        }
      ]
    },
    {
      "revision": 5,
      "source": "#proposal",
      "reason": "Flow control, heartbeat liveness and ordered delivery need publish, timer and handler-lifecycle hooks that the push runtime's Ops does not expose; the flow item extends that surface and reruns the push checks",
      "changes": [
        {
          "item": "R3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/JetStream/Runtime/Flow.lean",
            "NatsTest/JetStream/RuntimeFlow.lean"
          ],
          "to": [
            "Nats/JetStream/Runtime/Flow.lean",
            "NatsTest/JetStream/RuntimeFlow.lean",
            "Nats/JetStream/Runtime/Push.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 6,
      "source": "#proposal",
      "reason": "The flow layer can count admitted deliveries at next-return and settlements at settle-return, so a spawned-but-not-started handler is still counted; no Push Ops change is needed and the surface stays with R2",
      "changes": [
        {
          "item": "R3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/JetStream/Runtime/Flow.lean",
            "NatsTest/JetStream/RuntimeFlow.lean",
            "Nats/JetStream/Runtime/Push.lean"
          ],
          "to": [
            "Nats/JetStream/Runtime/Flow.lean",
            "NatsTest/JetStream/RuntimeFlow.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 7,
      "source": "#proposal",
      "reason": "Registering the push runtime's checks in the default suite exposes its RP8 concurrency assertion failing at execution; the fix belongs with the push runtime and its check module, so the wiring item takes those two files for one bounded correction",
      "changes": [
        {
          "item": "R7",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats.lean",
            "NatsTest/JetStream.lean",
            "scripts/check.sh",
            "Nats/JetStream/Invariants.lean"
          ],
          "to": [
            "Nats.lean",
            "NatsTest/JetStream.lean",
            "scripts/check.sh",
            "Nats/JetStream/Invariants.lean",
            "Nats/JetStream/Runtime/Push.lean",
            "NatsTest/JetStream/RuntimePush.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 8,
      "source": "#proposal",
      "reason": "R7 landed the gate steps with JS2/JS3/JS4 labels that name different scenarios than their contracts; the labels are user-visible in the gate output, so the documentation item corrects those four label lines",
      "changes": [
        {
          "item": "R8",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "code_map",
            "scripts/check.sh"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 9,
      "source": "#proposal",
      "reason": "Restore the documentation item's full documentation surface and add the gate-label file: the previous amendment replaced the nine documentation paths instead of extending them",
      "changes": [
        {
          "item": "R8",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "docs/architecture.md",
            "code_map",
            "scripts/check.sh"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md",
            "scripts/check.sh"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 10,
      "source": "#proposal",
      "reason": "The invariants bundle's header docstring still lists only the Consumer and FetchReceive claims and omits the Delivery result; the documentation item corrects the comment without touching the audit or the registered names",
      "changes": [
        {
          "item": "R8",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md",
            "scripts/check.sh"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md",
            "scripts/check.sh",
            "Nats/JetStream/Invariants.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 11,
      "source": "#proposal",
      "reason": "The TCP JetStream adapter's source comment repeats the overbroad no-broker-contract claim; the documentation item corrects the comment to the observed service-composition coverage, with no behavior change",
      "changes": [
        {
          "item": "R8",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md",
            "scripts/check.sh",
            "Nats/JetStream/Invariants.lean"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "flake.nix",
            "examples/jetstream-service/README.md",
            "packages/transport-tcp/README.md",
            "packages/transport-ws/README.md",
            "scripts/check.sh",
            "Nats/JetStream/Invariants.lean",
            "packages/transport-tcp/NatsTransport/JetStream.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    }
  ],
  "collector": "dag/jetstream-runtime",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop -c bash scripts/check.sh",
  "interfaces": [
    {
      "id": "DELIVERY",
      "name": "delivery and acknowledgement engine",
      "owner": "R1",
      "surface": [
        "Nats/JetStream/Delivery.lean"
      ]
    },
    {
      "id": "PUSH",
      "name": "push delivery runtime",
      "owner": "R2",
      "surface": [
        "Nats/JetStream/Runtime/Push.lean"
      ]
    },
    {
      "id": "FLOW",
      "name": "flow control and idle heartbeat",
      "owner": "R3",
      "surface": [
        "Nats/JetStream/Runtime/Flow.lean"
      ]
    },
    {
      "id": "PULL",
      "name": "pull service runtime",
      "owner": "R4",
      "surface": [
        "Nats/JetStream/Runtime/Pull.lean"
      ]
    },
    {
      "id": "ACKEDPUB",
      "name": "publish-with-ack and submit-and-wait",
      "owner": "R5",
      "surface": [
        "Nats/JetStream/Submit.lean",
        "packages/transport-tcp/NatsTransport/JetStream.lean",
        "packages/transport-ws/NatsTransport/WS/JetStream.lean"
      ]
    }
  ],
  "settlements": [
    {
      "interface": "ACKEDPUB",
      "commit": "3dbb336",
      "reason": "publish-with-ack and submit-and-wait landed; adapters compile with focused edge checks, R6 owns the broker end-to-end"
    },
    {
      "interface": "DELIVERY",
      "commit": "563910f",
      "reason": "delivery and acknowledgement engine landed; theorem audited, 13 focused checks"
    },
    {
      "interface": "PULL",
      "commit": "92a54eb",
      "reason": "pull service runtime landed with 19 scripted checks; real-broker route owned by the example item"
    },
    {
      "interface": "PUSH",
      "commit": "a963895",
      "reason": "push delivery runtime landed with nine grouped checks; two red-isolation residuals recorded"
    },
    {
      "interface": "FLOW",
      "commit": "1b4422b",
      "reason": "flow control, heartbeats and ordered delivery landed with ten Flow checks plus R2's nine; two residuals recorded"
    }
  ],
  "items": [
    {
      "id": "R1",
      "title": "Delivery and acknowledgement engine",
      "outcome": "A pure engine for one consumer's deliveries: a delivery is taken with its acknowledgement address, settles as ack, nak, working or term, is redelivered after its acknowledgement wait or its maximum delivery count, and reports the pending set and the acknowledged floor; a theorem states that a settlement removes exactly its delivery and that the pending count never exceeds the configured bound.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Delivery.lean",
        "Nats/JetStream/Invariants/Delivery.lean",
        "NatsTest/JetStream/Delivery.lean"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r1",
      "evidence": [
        "literal transitions for ack, nak, working, term, ack-wait expiry and max-deliver exhaustion",
        "the pending count stays within the bound and the floor advances on ack, term and max-deliver exhaustion while nak and working leave the delivery pending",
        "the delivery invariant is audited on the allowed axioms"
      ],
      "commit": "jetstream: add the delivery and acknowledgement engine"
    },
    {
      "id": "R2",
      "title": "Push delivery runtime",
      "outcome": "A runtime that subscribes to a push consumer's delivery subject, feeds each delivery to a caller-supplied handler, and settles it after the handler completes: ack on success, nak on failure, term on an explicit refusal, and nothing before completion; the loop carries the caller's transport operations and is transport-neutral.",
      "dependsOn": [
        "R1"
      ],
      "consumes": [
        "DELIVERY"
      ],
      "ownedPaths": [
        "Nats/JetStream/Runtime/Push.lean",
        "NatsTest/JetStream/RuntimePush.lean"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r2",
      "evidence": [
        "a scripted transport shows no settlement before the handler returns and ack on success",
        "a failing handler produces nak and a refusing handler produces term",
        "a concurrent redelivery is settled once, not twice"
      ],
      "commit": "jetstream: add the push delivery runtime"
    },
    {
      "id": "R3",
      "title": "Flow control, heartbeats and ordered delivery",
      "outcome": "The push loop answers a flow-control request on its reply subject after draining, monitors idle heartbeats and reports a missing heartbeat as a typed stall, and an ordered mode refuses a sequence gap instead of delivering out of order.",
      "dependsOn": [
        "R2"
      ],
      "consumes": [
        "PUSH"
      ],
      "ownedPaths": [
        "Nats/JetStream/Runtime/Flow.lean",
        "NatsTest/JetStream/RuntimeFlow.lean"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r3",
      "evidence": [
        "a flow-control request is answered only after the in-flight handler returns",
        "a missing idle heartbeat is reported as a typed stall after the configured interval",
        "an ordered delivery refuses a sequence gap while accepting the next in-order delivery"
      ],
      "commit": "jetstream: add flow control, heartbeats and ordered delivery"
    },
    {
      "id": "R4",
      "title": "Pull service runtime",
      "outcome": "A completion-paced pull loop over the fetch primitive: it keeps an in-flight window filled, hands each delivery to a handler, settles each after completion, and stops cleanly at a caller-supplied deadline or close, without pulling a new batch while the window is full.",
      "dependsOn": [
        "R1"
      ],
      "consumes": [
        "DELIVERY"
      ],
      "ownedPaths": [
        "Nats/JetStream/Runtime/Pull.lean",
        "NatsTest/JetStream/RuntimePull.lean"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r4",
      "evidence": [
        "the in-flight window is respected: no new fetch while it is full",
        "settlements happen only after the handler completes",
        "a deadline or close ends the loop with its typed cause and no unsettled delivery"
      ],
      "commit": "jetstream: add the pull service runtime"
    },
    {
      "id": "R5",
      "title": "Publish-with-ack and submit-and-wait",
      "outcome": "A pure correlation machine and its two transport adapters: a publish that returns the stream acknowledgement, a submit that carries a reply inbox and settles when the caller's result or a bounded deadline arrives, and a retry path that reuses the message id within the stream's duplicate window instead of storing a second copy.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Submit.lean",
        "NatsTest/JetStream/Submit.lean",
        "packages/transport-tcp/NatsTransport/JetStream.lean",
        "packages/transport-ws/NatsTransport/WS/JetStream.lean"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r5",
      "evidence": [
        "a publish acknowledgement is classified into stored, duplicate and refused",
        "a submit settles on its reply inbox and times out with a typed outcome",
        "a retry reuses the message id and the duplicate window reports one stored message"
      ],
      "commit": "jetstream: add publish-with-ack and submit-and-wait"
    },
    {
      "id": "R6",
      "title": "JetStream service example",
      "outcome": "An example package with a caller, a push service and a pull service over one stream: the caller submits work with a reply inbox and receives the service's result; the push and pull services settle each delivery after their handler returns; real-broker contracts observe the round trip, the ack after completion, and the retry of a failed handler.",
      "dependsOn": [
        "R2",
        "R3",
        "R4",
        "R5"
      ],
      "consumes": [
        "PUSH",
        "FLOW",
        "PULL",
        "ACKEDPUB"
      ],
      "ownedPaths": [
        "examples/jetstream-service/"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r6",
      "evidence": [
        "a real-broker contract for the push service round trip with the ack after completion",
        "a real-broker contract for the pull service with a bounded in-flight window",
        "a failing handler is redelivered and the retry is what the caller receives",
        "each scenario fails at its own assertion on an isolated cut"
      ],
      "commit": "jetstream: add the jetstream service example"
    },
    {
      "id": "R7",
      "title": "Public surface and gate wiring",
      "outcome": "The pure modules are imported by the library root and the checks are registered in the suite; the example's selectors are separate gate steps; the IO runtime modules stay out of `Nats.lean`'s import graph and are imported directly by the example and the checks; a missing selected driver is a nonzero failure.",
      "dependsOn": [
        "R1",
        "R2",
        "R3",
        "R4",
        "R5",
        "R6"
      ],
      "overlap": "advisory",
      "overlapNote": "Nats.lean, NatsTest/JetStream.lean and scripts/check.sh are shared registration files; the conductor merges at acceptance and re-gates",
      "ownedPaths": [
        "Nats.lean",
        "NatsTest/JetStream.lean",
        "scripts/check.sh",
        "Nats/JetStream/Invariants.lean",
        "Nats/JetStream/Runtime/Push.lean",
        "NatsTest/JetStream/RuntimePush.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r7",
      "evidence": [
        "the default build compiles the pure modules and leaves the IO runtime out of the root import graph",
        "the suite runs the new checks",
        "the gate runs each example contract and fails on an absent selected driver"
      ],
      "commit": "jetstream: expose the runtime surfaces"
    },
    {
      "id": "R8",
      "title": "Runtime documentation",
      "outcome": "The repository's README, architecture page, package boundary, code map and the example README describe the runtime layers, their call paths, their evidence and the phase boundary, with counts re-derived from the tree and broker claims scoped to the observed version.",
      "dependsOn": [
        "R7"
      ],
      "ownedPaths": [
        "README.md",
        "docs/architecture.md",
        "packages/README.md",
        "code_map",
        "AGENTS.md",
        "flake.nix",
        "examples/jetstream-service/README.md",
        "packages/transport-tcp/README.md",
        "packages/transport-ws/README.md",
        "scripts/check.sh",
        "Nats/JetStream/Invariants.lean",
        "packages/transport-tcp/NatsTransport/JetStream.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "documentation surfaces only; no other item writes them in this phase",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/r8",
      "evidence": [
        "every added statement traces to the source or a contract",
        "counts re-derived from the build and suite",
        "broker claims name the observed server version",
        "the phase boundary and the absent runtime pieces are stated"
      ],
      "commit": "docs: describe the jetstream runtime"
    }
  ]
}
```
