# Roadmap — JetStream KV and object store

This roadmap adds two client layers over the existing JetStream base: a key-value
store and an object (blob) store. Both sit on the one-shot transport primitives
already in the tree — `Client.publishWithReply`, `Client.fetch`, `Client.request`
and the acknowledgement model — plus one new broker verb, the stream-message get,
which reads one stored message by sequence or by subject.

The KV layer is additive: a bucket is a stream whose subjects are `$KV.<bucket>.>`
with one message per subject, so a put is a publish whose acknowledgement is the
store's error channel and a get is a stream-message get by subject. The object
layer is a metadata subject per object and a sequence of chunk subjects, each
chunk a stored message.

Each item below is independently deliverable; the router below names the
interfaces that cross item boundaries.

## Interfaces

- **Stream-message get (G1).** `$JS.API.STREAM.MSG.GET.<stream>` request and
  response: read one message by sequence, by last subject, or by next subject
  after a given sequence. Its response carries the stored message's subject,
  sequence, payload and headers, or a typed terminal status. K2, B2 and K3
  consume this read path.
- **KV bucket and key mapping (K1).** The `KV_<bucket>` stream configuration,
  `$KV.<bucket>.<key>` subject mapping, key validity, and the operation and
  expected-sequence headers a mutation carries. K2 and K3 consume it.
- **Object metadata and chunking (B1).** The metadata JSON, the `$O.<bucket>.M.<name>`
  and `$O.<bucket>.C.<nuid>` subject scheme, the chunk size and the digest rule.
  B2 consumes it.
- **Transport primitives (existing).** Both layers are callers of the one-shot
  publish, request and fetch paths; neither adds a transport.
- **Public surface and gate wiring (I1).** The library root imports, the check
  registration, and the example gate steps that make the new modules and their
  contracts part of the default build and suite.

## Delivery

Items land on `dag/kv-blob` by pull request, each cut from the current collector
tip and merged immediately, so the merged tree is the tested tree. `main` is
touched only by the final pull request. The KV and object routes carry
behavior contracts against a local `nats-server` with JetStream enabled; the
broker observations are scoped to that version and build.

The documentation item also owns one source docstring: the digest note in
`Nats/JetStream/Object/Chunk.lean` said the digest checks chunk boundaries and
count, but SHA-256 covers the assembled content, and re-splitting identical
bytes preserves it. The documentation item corrects that statement; chunk
count and size are asserted separately by the object contract.

```json
{
  "version": 1,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "I1's wiki stage exposed two documentation surfaces with no owner: the flake gate-summary comment and the object example README; D1 owns the documentation surface and re-derives the gate inventories",
      "changes": [
        {
          "item": "D1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "examples/jetstream-echo/README.md"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "examples/jetstream-echo/README.md",
            "examples/jetstream-object/README.md",
            "flake.nix"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "D1's drift check found Object/Chunk.lean overstates what the digest proves; the inaccuracy lives in source, so the documentation item corrects that docstring while D1 is its owner",
      "changes": [
        {
          "item": "D1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "examples/jetstream-echo/README.md",
            "examples/jetstream-object/README.md",
            "flake.nix"
          ],
          "to": [
            "README.md",
            "docs/architecture.md",
            "packages/README.md",
            "code_map",
            "AGENTS.md",
            "examples/jetstream-echo/README.md",
            "examples/jetstream-object/README.md",
            "flake.nix",
            "Nats/JetStream/Object/Chunk.lean"
          ],
          "basis": "shared-surface"
        }
      ]
    }
  ],
  "collector": "dag/kv-blob",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "items": [
    {
      "id": "G1",
      "title": "Stream-message get model",
      "outcome": "The pure model of the `$JS.API.STREAM.MSG.GET.<stream>` request and response: read one stored message by sequence, by last subject, or by next subject after a sequence, with the stored subject, sequence, payload and headers, or a typed terminal status; checked JSON on both directions and literal-byte checks.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Get.lean",
        "NatsTest/JetStream/Get.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/g1",
      "evidence": [
        "checked request encoder and response decoder over literal JSON for each selector shape",
        "a mixed-selector request is refused",
        "terminal statuses decode to their typed outcome",
        "the focused core check runs green"
      ],
      "commit": "jetstream: add the stream message get model"
    },
    {
      "id": "K1",
      "title": "KV bucket and key model",
      "outcome": "The pure KV mapping: a bucket is the `KV_<bucket>` stream over `$KV.<bucket>.>` with one message per subject, allow-rollup, discard-new and the requested history/age/storage; keys are validated and mapped to subjects; mutations carry the delete/purge operation header and the expected-last-subject-sequence header for create and update. Backed by literal checks.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Kv.lean",
        "Nats/JetStream/Kv/Key.lean",
        "Nats/JetStream/Kv/Bucket.lean",
        "NatsTest/JetStream/Kv.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "literal key-to-subject mapping and the rejected key shapes",
        "the bucket stream configuration's literal fields",
        "the operation and expected-sequence headers are built and read back",
        "the focused core check runs green"
      ],
      "commit": "jetstream: add the kv bucket and key model"
    },
    {
      "id": "B1",
      "title": "Object metadata and chunk model",
      "outcome": "The pure object-store mapping: metadata JSON per object (name, bucket, description, size, chunk count, digest, modification time, deletion), the `$O.<bucket>.M.<name>` and `$O.<bucket>.C.<nuid>` subjects, and the chunking rule at a fixed chunk size with a content digest. Backed by literal checks.",
      "dependsOn": [],
      "ownedPaths": [
        "Nats/JetStream/Object.lean",
        "Nats/JetStream/Object/Meta.lean",
        "Nats/JetStream/Object/Chunk.lean",
        "NatsTest/JetStream/Object.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "metadata JSON round-trips its literal fields",
        "the chunk/meta subject scheme and chunk boundaries",
        "the digest covers the assembled content",
        "the focused core check runs green"
      ],
      "commit": "jetstream: add the object store metadata model"
    },
    {
      "id": "K2",
      "title": "KV operations over a broker",
      "outcome": "A caller can create a bucket, put, get, create-if-absent, compare-and-update and delete a key through the public client against a real broker, with the acknowledgement and the stream-message get as the only channels; the contract observes the typed conflicting-sequence and missing-key outcomes on a local JetStream broker.",
      "dependsOn": [
        "G1",
        "K1"
      ],
      "ownedPaths": [
        "Nats/JetStream/Kv/Client.lean",
        "examples/jetstream-kv/"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/k2",
      "evidence": [
        "a real-broker contract for put/get/delete",
        "create-if-absent over an existing key is refused with the typed conflict",
        "compare-and-update refuses a stale sequence",
        "the contract fails at its own assertion on the pre-fix route cut"
      ],
      "commit": "jetstream: add kv operations over a broker"
    },
    {
      "id": "B2",
      "title": "Object operations over a broker",
      "outcome": "A caller can create a bucket, put an object of several chunks, get it back byte for byte, list the bucket and delete an object through the public client against a real broker; the contract observes whole-object integrity and the chunk layout on a local JetStream broker.",
      "dependsOn": [
        "G1",
        "B1"
      ],
      "ownedPaths": [
        "Nats/JetStream/Object/Client.lean",
        "examples/jetstream-object/"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/b2",
      "evidence": [
        "a real-broker contract for multi-chunk put and get",
        "the assembled bytes and digest match the submitted object",
        "the listing names the stored object",
        "the contract fails at its own assertion on the pre-fix route cut"
      ],
      "commit": "jetstream: add object store operations over a broker"
    },
    {
      "id": "K3",
      "title": "KV watch, history and purge",
      "outcome": "A caller can read a key's history and purge a key's history, and can watch a bucket's keys from an initial position through an ordered pull consumer that reports updates and delete markers in sequence order; the contract observes a watch that sees a put and its delete.",
      "dependsOn": [
        "K2"
      ],
      "ownedPaths": [
        "Nats/JetStream/Kv/Watch.lean",
        "Nats/JetStream/Kv/Client.lean",
        "examples/jetstream-kv/"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/k3",
      "evidence": [
        "a real-broker watch contract observing a put and its delete marker in sequence order",
        "history returns the key's stored revisions",
        "purge removes the key's revisions",
        "the contract fails at its own assertion on the pre-fix route cut"
      ],
      "commit": "jetstream: add kv watch, history and purge"
    },
    {
      "id": "I1",
      "title": "Public surface and gate wiring",
      "outcome": "The library root imports the new modules, the check suite registers their checks, and the workspace gate builds the KV and object example packages and runs their contracts as separate live steps; a missing selected driver is a nonzero failure.",
      "dependsOn": [
        "K1",
        "B1",
        "K2",
        "B2",
        "K3"
      ],
      "ownedPaths": [
        "Nats.lean",
        "NatsTest/JetStream.lean",
        "scripts/check.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the default build imports every new module",
        "the suite runs the new checks",
        "the gate runs each example contract and fails on an absent selected driver"
      ],
      "commit": "jetstream: expose the kv and object surfaces"
    },
    {
      "id": "D1",
      "title": "KV and object documentation",
      "outcome": "The repository's README, architecture page, package boundary and code map describe the KV and object layers, their call paths and their evidence, with counts re-derived from the tree and broker claims scoped to the observed version.",
      "dependsOn": [
        "I1"
      ],
      "ownedPaths": [
        "README.md",
        "docs/architecture.md",
        "packages/README.md",
        "code_map",
        "AGENTS.md",
        "examples/jetstream-echo/README.md",
        "examples/jetstream-object/README.md",
        "flake.nix",
        "Nats/JetStream/Object/Chunk.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "every added statement traces to the source or a contract",
        "counts re-derived from the build and suite",
        "broker claims name the observed server version",
        "taxonomy and citations are current"
      ],
      "commit": "docs: describe the jetstream kv and object layers"
    }
  ]
}
```
