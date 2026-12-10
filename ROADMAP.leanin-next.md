# LeanIn next: service and 0.10 migration

This roadmap carries the work still open after the v0.9.2 transport release. The
service items are independent of the LeanIn 0.10 release; the 0.10 items are
prepared now and dispatched once the external release lands.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "S1 owns the service core, not the transport README; the policy rows belong in the owned source and tests",
      "changes": [
        {
          "item": "S1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the service policy selectors pass",
            "the policy rows are named in the package README"
          ],
          "to": [
            "the service policy selectors pass",
            "the policy rows are named in the Nats/Service source docs and exercised by the NatsTest service checks"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "S2 owns the service core and NatsTest; the transport ContractService driver is a boundary, not an editable row",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the service contract driver selects the new rows",
            "the existing service scenarios remain green"
          ],
          "to": [
            "the NatsTest service checks exercise the new ADR-32 rows",
            "the existing service scenarios remain green"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#steering",
      "reason": "S2 owns the counter/error timing subset of ADR-32; the example SM4 path and the wider ADR additions are separate",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the NatsTest service checks exercise the new ADR-32 rows",
            "the existing service scenarios remain green"
          ],
          "to": [
            "the NatsTest service checks exercise the counter/error timing",
            "the existing NatsTest service scenarios remain green",
            "the example SM4 conflict is reported, not edited"
          ]
        },
        {
          "item": "S2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The service package implements the deferred ADR-32 semantics, observed by its service contract driver.",
          "to": "The service core counts requests on handler return and reports num_errors/last_error for service-error responses, observed by the NatsTest service checks."
        }
      ]
    },
    {
      "revision": 5,
      "source": "#steering",
      "reason": "S2's determinate pure-core ADR-32 behavior is the error-response convention; the stats timing and group surfaces are separate",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the NatsTest service checks exercise the counter/error timing",
            "the existing NatsTest service scenarios remain green",
            "the example SM4 conflict is reported, not edited"
          ],
          "to": [
            "the NatsTest service checks exercise the error headers and formatter",
            "the existing NatsTest service scenarios remain green",
            "the example SM4 timing conflict and the wider ADR additions are reported, not edited"
          ]
        },
        {
          "item": "S2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The service core counts requests on handler return and reports num_errors/last_error for service-error responses, observed by the NatsTest service checks.",
          "to": "The service core provides the ADR-32 error-response convention: the Nats-Service-Error and decimal Nats-Service-Error-Code headers and the service-side formatter, observed by the NatsTest service checks."
        }
      ]
    },
    {
      "revision": 6,
      "source": "#steering",
      "reason": "S1's grouped ACK/working settlement lives on the JetStream service, not the request/reply service core; the project's service-stack S2 states the semantics",
      "changes": [
        {
          "item": "S1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Nats/Service",
            "NatsTest"
          ],
          "to": [
            "Nats/JetStream/Service.lean",
            "NatsTest"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "S1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the service policy selectors pass",
            "the policy rows are named in the Nats/Service source docs and exercised by the NatsTest service checks"
          ],
          "to": [
            "the JetStream service checks exercise explicit-only group settle-once",
            "grouped all/none remain unsupported and are reported",
            "the existing JetStream service scenarios remain green"
          ]
        },
        {
          "item": "S1",
          "field": "outcome",
          "kind": "criterion",
          "from": "The service package applies the grouped ACK policy and settlement rules, with the policy rows recorded and exercised by the existing service selectors.",
          "to": "The JetStream service applies the explicit-only group ACK policy and working settlements (settle-once; grouped all/none unsupported), observed by its service checks."
        }
      ]
    },
    {
      "revision": 7,
      "source": "#steering",
      "reason": "S2's formatter is additive with a focused check; the runtime exception-to-error mapping is a separate boundary",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the NatsTest service checks exercise the error headers and formatter",
            "the existing NatsTest service scenarios remain green",
            "the example SM4 timing conflict and the wider ADR additions are reported, not edited"
          ],
          "to": [
            "the NatsTest service checks exercise the formatter's exact headers and decimal code",
            "the existing NatsTest service scenarios remain green",
            "the runtime exception-to-error-response mapping is recorded as a deferred boundary, not implemented"
          ]
        }
      ]
    },
    {
      "revision": 8,
      "source": "#steering",
      "reason": "The repo convention refreshes line citations and the check tally in the same commit; those doc paths join S2",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Nats/Service",
            "NatsTest"
          ],
          "to": [
            "Nats/Service",
            "NatsTest",
            "code_map",
            "docs/architecture.md",
            "README.md"
          ]
        },
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the NatsTest service checks exercise the formatter's exact headers and decimal code",
            "the existing NatsTest service scenarios remain green",
            "the runtime exception-to-error-response mapping is recorded as a deferred boundary, not implemented"
          ],
          "to": [
            "the NatsTest service checks exercise the formatter's exact headers and decimal code",
            "the code_map and README citations and the 433-check tally are refreshed in the same commit",
            "the runtime exception-to-error-response mapping is recorded as a deferred boundary, not implemented"
          ]
        }
      ]
    },
    {
      "revision": 9,
      "source": "#steering",
      "reason": "The dependency replacement makes the repository-level dependency-map docs stale; the two bump items own those sentences",
      "changes": [
        {
          "item": "T1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "T2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-tls",
            "packages/transport-tcp",
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock"
          ],
          "to": [
            "packages/transport-tls",
            "packages/transport-tcp",
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 10,
      "source": "#steering",
      "reason": "The architecture page repeats the dependency map; the bump items own its dependency sentences",
      "changes": [
        {
          "item": "T1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md",
            "docs/architecture.md"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "T2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-tls",
            "packages/transport-tcp",
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-tls",
            "packages/transport-tcp",
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md",
            "docs/architecture.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 11,
      "source": "#steering",
      "reason": "T2 owns the example manifests, not the whole examples tree (S3 owns its example)",
      "changes": [
        {
          "item": "T2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-tls",
            "packages/transport-tcp",
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md",
            "docs/architecture.md"
          ],
          "to": [
            "packages/transport-tls",
            "packages/transport-tcp",
            "packages/transport-ws",
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "packages/README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "scripts/check.sh",
            "examples/*/lake-manifest.json"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 12,
      "source": "#steering",
      "reason": "T3 changes the reconnect behaviour and the README/architecture claims are stale; those docs join T3",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 13,
      "source": "#steering",
      "reason": "The reconnect/replay claims are the behaviour T3 changes; T3 owns those doc surfaces",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 14,
      "source": "#steering",
      "reason": "The pure recovery layer is core-adjacent and both carriers depend on nats; T3 owns that module and its check",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "Nats.lean",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 15,
      "source": "#steering",
      "reason": "The new core check needs both NatsTest/ and the top-level NatsTest.lean aggregator",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "Nats.lean",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md"
          ]
        }
      ]
    },
    {
      "revision": 16,
      "source": "#steering",
      "reason": "The NatsTest tally on code_map/modules.md must move with the suite count; count-only",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md",
            "code_map/modules.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 17,
      "source": "#steering",
      "reason": "C5's selector/count correction includes AGENTS.md; it joins T3",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md",
            "code_map/modules.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md",
            "code_map/modules.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 18,
      "source": "#steering",
      "reason": "The new core recovery module belongs in the code-map layer inventory",
      "changes": [
        {
          "item": "T3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md",
            "code_map/modules.md"
          ],
          "to": [
            "packages/transport-ws",
            "packages/transport-leanin",
            "Nats/Client/Recovery.lean",
            "NatsTest",
            "NatsTest.lean",
            "Nats.lean",
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "docs/leanin-transport-roadmap.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "code_map/overview.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 19,
      "source": "#user",
      "reason": "v0.10.0 released: X1 met; X2 runnable; D1 blocked on #77 (0.11); #68 not needed",
      "changes": [
        {
          "item": "X1",
          "field": "outcome",
          "kind": "criterion",
          "from": "LeanIn 0.10 releases with the owner-loop `PinnedClient`, the cancellation/finalizer timer fix, and the service-supplied local await; the release tag and the three upstream issues are recorded.",
          "to": "The LeanIn 0.10.0 release is resolved and the repository pins it; the deferred D1 (#77) is not claimed."
        },
        {
          "item": "X2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The transport uses the owner-loop pinned client, the mailbox fan-out, and the one-shot request/reply, with TLS owned by this package and the WS/HTTP routes downstream.",
          "to": "The NATS transport runs on LeanIn v0.10.0's pinned TCP/mailbox/one-shot with TLS and WebSocket downstream, observed by its contracts."
        },
        {
          "item": "D1",
          "field": "outcome",
          "kind": "criterion",
          "from": "The service-supplied local await is implemented through the LeanIn capability, and the C1/C2/C3/C5/C6/C9 standing outcomes have a recorded disposition.",
          "to": "The service-supplied capability route is blocked on LeanIn #77 (service handler affinity), deferred to 0.11; no partial is claimed."
        }
      ]
    },
    {
      "revision": 20,
      "source": "#steering",
      "reason": "X2 needs the example manifests that resolve LeanIn, not the whole examples tree",
      "changes": [
        {
          "item": "X2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/NatsTransport/LeanIn/Client.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Channel.lean",
            "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractClient.lean",
            "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean",
            "packages/transport-leanin/tests/L2-client-tcp.contract.md",
            "packages/transport-leanin/tests/L4-service.contract.md"
          ],
          "to": [
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "examples/*/lake-manifest.json"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 21,
      "source": "#steering",
      "reason": "The LeanIn pin prose reaches AGENTS.md and packages/README.md; X2 owns those current-state claims",
      "changes": [
        {
          "item": "X2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "AGENTS.md",
            "docs/architecture.md",
            "examples/*/lake-manifest.json"
          ],
          "to": [
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "examples/*/lake-manifest.json"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 22,
      "source": "#steering",
      "reason": "The LeanIn TLS/pin boundary claim lives in code_map/boundaries.md; X2 owns it",
      "changes": [
        {
          "item": "X2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "examples/*/lake-manifest.json"
          ],
          "to": [
            "packages/transport-leanin",
            "flake.nix",
            "flake.lock",
            "README.md",
            "AGENTS.md",
            "packages/README.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "examples/*/lake-manifest.json"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "leanin-upgrade",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix flake check",
  "items": [
    {
      "id": "S1",
      "title": "Service policy: grouped ACK policies and working settlements",
      "outcome": "The JetStream service applies the explicit-only group ACK policy and working settlements (settle-once; grouped all/none unsupported), observed by its service checks.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Service.lean",
        "NatsTest"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/s1-service-policy",
      "evidence": [
        "the JetStream service checks exercise explicit-only group settle-once",
        "grouped all/none remain unsupported and are reported",
        "the existing JetStream service scenarios remain green"
      ],
      "commit": "service: apply grouped ACK policies and settlements"
    },
    {
      "id": "S2",
      "title": "Service: close the deferred ADR-32 semantics",
      "outcome": "The service core provides the ADR-32 error-response convention: the Nats-Service-Error and decimal Nats-Service-Error-Code headers and the service-side formatter, observed by the NatsTest service checks.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/Service",
        "NatsTest",
        "code_map",
        "docs/architecture.md",
        "README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/s2-service-adr32",
      "evidence": [
        "the NatsTest service checks exercise the formatter's exact headers and decimal code",
        "the code_map and README citations and the 433-check tally are refreshed in the same commit",
        "the runtime exception-to-error-response mapping is recorded as a deferred boundary, not implemented"
      ],
      "commit": "service: implement the deferred ADR-32 semantics"
    },
    {
      "id": "X1",
      "title": "LeanIn 0.10 release prerequisite",
      "outcome": "The LeanIn 0.10.0 release is resolved and the repository pins it; the deferred D1 (#77) is not claimed.",
      "dependsOn": [],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/x1-leanin-010",
      "evidence": [
        "the 0.10 tag is resolved in the flake and the package require",
        "the release notes list the three issues"
      ],
      "commit": "leanin: pin the 0.10 runtime release"
    },
    {
      "id": "X2",
      "title": "NATS transport on the 0.10 pinned model",
      "outcome": "The NATS transport runs on LeanIn v0.10.0's pinned TCP/mailbox/one-shot with TLS and WebSocket downstream, observed by its contracts.",
      "dependsOn": [
        "X1"
      ],
      "ownedPaths": [
        "packages/transport-leanin",
        "flake.nix",
        "flake.lock",
        "README.md",
        "AGENTS.md",
        "packages/README.md",
        "docs/architecture.md",
        "code_map/boundaries.md",
        "examples/*/lake-manifest.json"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/x2-pinned-transport",
      "evidence": [
        "the client selector union passes on the pinned model",
        "the service per-carrier topology passes",
        "the TLS8/WSS contracts pass"
      ],
      "commit": "leanin: adopt the 0.10 pinned transport"
    },
    {
      "id": "D1",
      "title": "Service-supplied capability and topology standing records",
      "outcome": "The service-supplied capability route is blocked on LeanIn #77 (service handler affinity), deferred to 0.11; no partial is claimed.",
      "dependsOn": [
        "X1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/NatsTransport/LeanIn/Handler.lean",
        "packages/transport-leanin/NatsTransport/LeanIn/Service.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ServicePeers.lean",
        "packages/transport-leanin/NatsTransportLeanInTest/ContractService.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/d1-service-capability",
      "evidence": [
        "the service-supplied capability route passes",
        "the standing outcomes are recorded as verified or deferred"
      ],
      "commit": "service: take the capability from the shell"
    },
    {
      "id": "S3",
      "title": "JetStream example: stabilize the JSB2 group trace",
      "outcome": "The JSB2 example-harness group trace is deterministic: the expected delivery body appears exactly once in each phase, observed across repeated runs.",
      "dependsOn": [],
      "consumes": [],
      "ownedPaths": [
        "examples/jetstream-service/"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/s3-jsb2-trace",
      "evidence": [
        "repeated JSB2 runs show the expected body exactly once per phase",
        "JS1-JS4 and JSB1 remain green",
        "the harness change is confined to examples/jetstream-service"
      ],
      "commit": "jetstream: stabilize the example group trace"
    },
    {
      "id": "T1",
      "title": "WebSocket codecs on sc-http-lean v0.9.0",
      "outcome": "Both WebSocket carriers (`transport-ws` and `transport-leanin`) build and pass their contracts on sc-http-lean v0.9.0, with the API drift resolved.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-ws",
        "packages/transport-leanin",
        "flake.nix",
        "flake.lock",
        "README.md",
        "packages/README.md",
        "AGENTS.md",
        "docs/architecture.md"
      ],
      "overlap": "advisory",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/t1-sc-http-090",
      "evidence": [
        "the transport-ws and transport-leanin lake manifests resolve sc-http-lean v0.9.0",
        "both WS contract suites pass against the v0.9.0 codecs",
        "the full flake check is green"
      ],
      "commit": "ws: move the codecs to sc-http-lean v0.9.0"
    },
    {
      "id": "T2",
      "title": "TLS on sc-tls-lean v0.6.0 for every carrier",
      "outcome": "The std.async TCP, WebSocket and leanin carriers all use the shared sc-tls-lean v0.6.0 session, replacing the repo's own transport-tls and the transport-ws v0.1.0 pin.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-tls",
        "packages/transport-tcp",
        "packages/transport-ws",
        "packages/transport-leanin",
        "flake.nix",
        "flake.lock",
        "README.md",
        "packages/README.md",
        "AGENTS.md",
        "docs/architecture.md",
        "code_map/boundaries.md",
        "scripts/check.sh",
        "examples/*/lake-manifest.json"
      ],
      "overlap": "serialize",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/t2-sc-tls-060",
      "evidence": [
        "the transport-ws and transport-leanin manifests resolve sc-tls-lean v0.6.0",
        "the transport-tcp TLS path uses sc-tls-lean rather than the repo-local stream",
        "the TCP/WS/leanin TLS and wss contracts pass",
        "the full flake check is green"
      ],
      "commit": "tls: use sc-tls-lean v0.6.0 on every carrier"
    },
    {
      "id": "T3",
      "title": "Shared reconnect lifecycle for the WebSocket and leanin carriers",
      "outcome": "The WebSocket and leanin channels reconnect, retry and replay with the same lifecycle as the std.async TCP client, without duplicating the TCP logic.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-ws",
        "packages/transport-leanin",
        "Nats/Client/Recovery.lean",
        "NatsTest",
        "NatsTest.lean",
        "Nats.lean",
        "README.md",
        "AGENTS.md",
        "docs/architecture.md",
        "docs/leanin-transport-roadmap.md",
        "code_map/boundaries.md",
        "code_map/modules.md",
        "code_map/overview.md"
      ],
      "overlap": "serialize",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "branch",
      "branch": "wi/t3-reconnect",
      "evidence": [
        "a dropped WebSocket and a dropped leanin connection re-establish with buffered replay like the TCP client",
        "the existing carrier contracts remain green",
        "the reconnect behaviour is shared, not copied per carrier"
      ],
      "commit": "client: share the reconnect lifecycle across carriers"
    }
  ]
}
```
