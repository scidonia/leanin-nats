# Service stack — roadmap

Collector: `dag/service-stack`, cut from `origin/main`. Each item is an isolated
lead; this roadmap is the plan of record, and the item plans, ledgers and journals
live outside the repository. Items merge into the collector with merge commits;
the item pull requests target the collector; the final pull request to `main` is
opened only when the user asks.

## Goal

Bind the existing JetStream delivery runtimes into a service a caller can use
directly, give the push runtime queue-group workers and a bounded in-flight
window, expose the core service over the NATS micro protocol, and add an
idempotency, retry and dead-letter policy. Every surface states its observable
outcome in a live contract against `nats-server` 2.15.3; no transport,
server-version, reconnect or storage claim is widened.

## In scope

- `Nats.JetStream.Service`: a consumer spec and a handler, push or pull, with the
  handler outcome mapped to its settlement and an optional result publication to
  the caller's inbox. The JetStream service example is re-expressed on it, JS1–JS4
  unchanged, and the module stays outside `Nats.lean`'s import graph.
- Push queue groups: the push subscription uses the consumer's `deliver_group`,
  with a two-worker contract proving each delivery reaches exactly one handler and
  is settled once; its interaction with the ordered and flow-control modes is
  stated.
- A bounded in-flight handler count for the push runtime, with the default stated
  so existing callers see no surprise; settlement and acknowledgement ordering
  preserved.
- The core service's NATS micro surface: `$SRV.PING`, `$SRV.INFO` and
  `$SRV.STATS` with the protocol's exact JSON, and the request, error,
  processing-time and in-flight counters fed by the service runtime.
- A service delivery policy: a bounded dedupe key that settles a duplicate without
  a second handler invocation, a bounded retry with a delay, and a dead-letter
  publication carrying the failure and attempt count.
- Registration of the new scenarios in the gate, and documentation of the new
  surfaces and the code-map boundaries.

## Out of scope

- The consumer-config `backoff` field (#61): the retry delay is the policy's, and
  the server's backoff remains unmodeled.
- The 2.11 server features (#70): consumer pause, priority groups, per-message
  TTL, subject transforms.
- Reconnect and subscription replay (#59), the transport packages (the postponed
  LeanIn 0.7 bump included), and any server version other than 2.15.3.
- Direct get and the JetStream administration and configuration surfaces tracked
  by their own issues.

## Interfaces

| Interface | Owner | Surface | Consumed by |
| --- | --- | --- | --- |
| JSSERVICE | S1 | `Nats/JetStream/Service.lean` | S5 |

S2 and S3 both change `Nats/JetStream/Runtime/Push.lean`; they are independent of
each other and land in the declared order (S2 then S3). S1 depends on both: the service
binding.s push mode uses the queue group and the bounded window the runtime gains. S5
depends on S1 and edits the binding it landed, so it is not an independent overlap. The
serial tail S1 2192 S5 2192 R1 2192 D1 is intentional: the policy extends the binding, and the
registration and docs follow the surfaces.

## Items

| Id | Title | Depends | Profile | Workflow | Size |
| --- | --- | --- | --- | --- | --- |
| S1 | JetStream service binding | S2, S3 | Assurance | build-first | M |
| S2 | Push queue-group workers | — | Assurance | build-first | M |
| S3 | Bounded push in-flight window | — | Assurance | build-first | M |
| S4 | Service micro protocol | — | Standard | build-first | L |
| S5 | Idempotency, retry and dead letter | S1 | Assurance | build-first | M |
| R1 | Gate registration | S1–S5 | Standard | build-first | S |
| D1 | Documentation | R1 | Standard | build-first | S |

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "D1's code-map and architecture outcome must carry the module inventory and the anchor sweep; S4's Session docstring adds two lines and shifts every Session citation",
      "changes": [
        {
          "item": "D1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "AGENTS.md",
            "README.md",
            "packages/README.md",
            "code_map/boundaries.md",
            "code_map/overview.md"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "packages/README.md",
            "code_map/boundaries.md",
            "code_map/overview.md",
            "code_map/modules.md",
            "code_map/proofs.md",
            "docs/architecture.md"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "Steering #steering:2026-12-04T21:14:52Z: user chose the transport prerequisite item and limited grouped settle-once to ack_policy=explicit; grouped all/none are unsupported for this slice",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "two workers in one queue group receive each delivery exactly once and settle it once, observed by a live contract",
            "a consumer without a named group keeps the existing single-worker deliveries",
            "the ordered and flow-control modes state how the group interacts with them"
          ],
          "to": [
            "two workers in one queue group with ack_policy=explicit receive each delivery exactly once and settle it once, observed by a live contract",
            "a consumer without a named group keeps the existing single-worker deliveries",
            "grouped ack_policy=all and ack_policy=none are stated as unsupported for now, and the ordered/flow-control interaction is stated in the plan"
          ]
        },
        {
          "item": "S2",
          "field": "outcome",
          "kind": "criterion",
          "from": "A push subscription with a consumer that names deliver_group joins that queue group, so two workers receive each delivery exactly once and settle it once, while a consumer without a group keeps the single-worker behaviour.",
          "to": "A push subscription with a consumer that names deliver_group and ack_policy=explicit joins that queue group, so two workers receive each delivery exactly once and settle it once, while a consumer without a group keeps the single-worker behaviour; grouped ack_policy=all and ack_policy=none stay unsupported and unpromised."
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "D1's documentation outcome carries the new public surfaces and their reader-facing pages, including the transport package README and the suite-count claims; S0 stays within its code/test paths",
      "changes": [
        {
          "item": "D1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "AGENTS.md",
            "README.md",
            "packages/README.md",
            "code_map/boundaries.md",
            "code_map/overview.md",
            "code_map/modules.md",
            "code_map/proofs.md",
            "docs/architecture.md"
          ],
          "to": [
            "AGENTS.md",
            "README.md",
            "packages/README.md",
            "code_map/boundaries.md",
            "code_map/overview.md",
            "code_map/modules.md",
            "code_map/proofs.md",
            "docs/architecture.md",
            "packages/transport-tcp/README.md"
          ]
        }
      ]
    }
  ],
  "collector": "dag/service-stack",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop -c bash scripts/check.sh",
  "interfaces": [
    {
      "id": "JSSERVICE",
      "name": "JetStream service binding",
      "owner": "S1",
      "surface": [
        "Nats/JetStream/Service.lean"
      ]
    },
    {
      "id": "TRANSPORT_QUEUE",
      "name": "TCP queue-group subscription",
      "owner": "S0",
      "surface": [
        "packages/transport-tcp/NatsTransport/Client.lean"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "S0",
      "title": "TCP queue-group subscription",
      "outcome": "The TCP transport client subscribes to a subject together with a queue group, so the wire SUB carries the group and the core session's queue-aware delivery is reachable over the network transport; the existing subject-only subscription is unchanged.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-tcp/NatsTransport/Client.lean",
        "packages/transport-tcp/NatsTransportTest/"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/tcp-queue",
      "evidence": [
        "a live contract observes the SUB command carrying the queue group on the test peer, and the queued delivery round-trips",
        "the subject-only subscribe keeps its existing wire form"
      ],
      "commit": "transport-tcp: subscribe with a queue group"
    },
    {
      "id": "S1",
      "title": "JetStream service binding",
      "outcome": "A caller binds a handler to a JetStream consumer through one service value — the consumer spec, push or pull mode, the outcome mapped to the settlement, and an optional result published to the caller.s inbox — the push mode using the consumer.s queue group and the bounded in-flight window, and the JetStream service example runs on it with its four live scenarios unchanged.",
      "dependsOn": [
        "S2",
        "S3"
      ],
      "ownedPaths": [
        "Nats/JetStream/Service.lean",
        "examples/jetstream-service/"
      ],
      "overlap": "exclusive",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/service-binding",
      "evidence": [
        "the JetStream service example's JS1 push completion, JS2 pull bounded window, JS3 failed-handler redelivery and JS4 pull failure exit remain green on the binding",
        "a library caller binds a handler to a push consumer and to a pull consumer and observes each settlement and the optional result on its inbox",
        "the push mode.s subscription joins the consumer.s queue group and holds at most the configured in-flight count, observed by the service.s live contract",
        "the service module stays outside Nats.lean's import graph; the core build that imports it elaborates"
      ],
      "commit": "jetstream: add the push and pull service binding"
    },
    {
      "id": "S2",
      "title": "Push queue-group workers",
      "outcome": "A push subscription with a consumer that names deliver_group and ack_policy=explicit joins that queue group, so two workers receive each delivery exactly once and settle it once, while a consumer without a group keeps the single-worker behaviour; grouped ack_policy=all and ack_policy=none stay unsupported and unpromised.",
      "dependsOn": [
        "S0"
      ],
      "consumes": [
        "TRANSPORT_QUEUE"
      ],
      "ownedPaths": [
        "Nats/JetStream/Runtime/Push.lean",
        "Nats/JetStream/Config/Consumer.lean",
        "examples/jetstream-queue/"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "shares Nats/JetStream/Runtime/Push.lean with S3; lands first",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/push-queue",
      "evidence": [
        "two workers in one queue group with ack_policy=explicit receive each delivery exactly once and settle it once, observed by a live contract",
        "a consumer without a named group keeps the existing single-worker deliveries",
        "grouped ack_policy=all and ack_policy=none are stated as unsupported for now, and the ordered/flow-control interaction is stated in the plan"
      ],
      "commit": "jetstream: deliver push work through a queue group"
    },
    {
      "id": "S3",
      "title": "Bounded push in-flight window",
      "outcome": "The push runtime holds deliveries beyond a configurable maximum in-flight handler count until a slot frees, settles and acknowledges in order, and states its default (unbounded) so existing callers see no surprise.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Runtime/Push.lean",
        "examples/jetstream-push-window/"
      ],
      "overlap": "serialize",
      "order": 2,
      "overlapNote": "shares Nats/JetStream/Runtime/Push.lean with S2; lands second",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/push-window",
      "evidence": [
        "a burst against a slow handler never exceeds the configured in-flight cap, observed by the focused fake-Ops harness `PW1-CAP`; the live `PW1` selector covers order/default/zero",
        "every delivery is settled and acknowledged once, in order (explicit ACK and failure NAK under a finite cap)",
        "the default is stated as unbounded and a run without the cap behaves as before"
      ],
      "commit": "jetstream: bound the push handler concurrency"
    },
    {
      "id": "S4",
      "title": "Service micro protocol",
      "outcome": "A service definition — name, version, description, metadata and endpoints — answers $SRV.PING, $SRV.INFO and $SRV.STATS with the protocol's exact JSON, and the counters report requests, errors, processing time and in-flight work, observed by a second connection acting as the discovering client.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/Service/",
        "examples/service-micro/"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/service-micro",
      "evidence": [
        "a second connection's $SRV.PING and $SRV.INFO report the service name, version and endpoints as the protocol's JSON",
        "$SRV.STATS reports request, error, processing-time and in-flight counters fed by the service runtime",
        "the definition and the responder accept the specified metadata and endpoint set"
      ],
      "commit": "service: answer the micro discovery subjects"
    },
    {
      "id": "S5",
      "title": "Idempotency, retry and dead letter",
      "outcome": "A service delivery with a dedupe key that was already handled is settled without invoking the handler again; a failed delivery is retried a bounded number of times with a delay and then published as a dead letter carrying the failure and attempt count.",
      "dependsOn": [
        "S1"
      ],
      "consumes": [
        "JSSERVICE"
      ],
      "ownedPaths": [
        "Nats/JetStream/Service.lean",
        "Nats/JetStream/Service/",
        "examples/jetstream-dlq/"
      ],
      "overlap": "exclusive",
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/service-policy",
      "evidence": [
        "a duplicate delivery with the same key is settled without a second handler invocation, observed by a live contract",
        "an exhausted retry publishes a dead letter with the failure and the attempt count, observed by a live contract",
        "the dedupe store is bounded and evicts without changing a settled delivery's meaning"
      ],
      "commit": "jetstream: add the service delivery policy"
    },
    {
      "id": "R1",
      "title": "Gate registration",
      "outcome": "The workspace gate builds and runs the new queue-group, push-window, micro-discovery and dead-letter scenarios, and the sandboxed flake check still passes with the live scenarios skipped there.",
      "dependsOn": [
        "S1",
        "S2",
        "S3",
        "S4",
        "S5"
      ],
      "ownedPaths": [
        "scripts/check.sh"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/service-register",
      "evidence": [
        "scripts/check.sh builds each new example and runs its scenarios as live steps",
        "the sandboxed check skips those live steps and still passes; the workspace gate runs them",
        "the existing JetStream service example's JS1–JS4 steps remain"
      ],
      "commit": "ci: gate the service stack scenarios"
    },
    {
      "id": "D1",
      "title": "Documentation",
      "outcome": "The docs and code map name the service binding, the queue-group workers, the bounded push window, the micro discovery and the delivery policy, and their example boundaries and gate steps.",
      "dependsOn": [
        "R1"
      ],
      "ownedPaths": [
        "AGENTS.md",
        "README.md",
        "packages/README.md",
        "code_map/boundaries.md",
        "code_map/overview.md",
        "code_map/modules.md",
        "code_map/proofs.md",
        "docs/architecture.md",
        "packages/transport-tcp/README.md"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/service-docs",
      "evidence": [
        "the docs name the new surfaces and the gate's new steps",
        "the code map states the new example boundaries"
      ],
      "commit": "docs: record the service stack surfaces"
    }
  ]
}
```
