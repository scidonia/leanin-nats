# JetStream completion phase — roadmap

Base: `origin/main` at `a711ee1` (the runtime phase, PR #49). One collector
`feat/jetstream-completion`, one pull request to `main` at the end, each item cut
from the collector tip and merged immediately.

## Goal

Close the remaining generic JetStream client surfaces on top of the merged layer:
continuous watches, KV enumeration and bucket lifecycle, a general stream and
consumer administration client, and object-store parity (meta watch, link, seal,
status, metadata update). Every new API states its observable outcome in a live
broker contract; no transport or server-version claim is widened.

## In scope

- KV: a live watch demo that receives updates while another client writes; key
  enumeration; bucket info, update and delete.
- Object store: a meta watch over `$O.<bucket>.M.>`; bucket status/update/delete;
  object link, bucket link, seal and metadata update.
- A transport-neutral administration client over the existing request/reply
  shapes: stream and consumer create, info, update, delete, list and names, with
  one example and its contracts.
- Registration and documentation for everything above.

## Out of scope

- **wss/TLS** — in progress elsewhere.
- **Newer server features** — consumer priority groups and pause, per-message
  TTL, subject transforms.
- **Direct get** — excluded with the newer-feature set for this phase; it can be
  a later small item.
- Formal/invariant work beyond shape checks: the new clients are `IO`; the pure
  request builders already carry checks, and no new theorem is claimed.
- Reconnect/replay, streaming/resumable object transfer, and cross-host
  placement APIs.

## Interfaces

| Interface | Owner | Surface | Consumed by |
| --- | --- | --- | --- |
| `KVKEYS` | K2 | `Kv.keys`, `Kv.bucketInfo`, `Kv.updateBucket`, `Kv.deleteBucket` | T1, D1 |
| `OBJWATCH` | O1 | `Object.watch` (meta consumer handle, `next`, `stop`), `Object.bucketStatus`, `Object.deleteBucket`, `Object.updateBucket` | T1, D1 |
| `OBJLINK` | O2 | `Object.link`, `Object.bucketLink`, `Object.seal`, `Object.update` (metadata) | T1, D1 |
| `ADMIN` | A1 | `Admin.createStream/infoStream/updateStream/deleteStream/listStreams/streamNames`, `Admin.createConsumer/infoConsumer/deleteConsumer/listConsumers/consumerNames`, plus the list/names builders in `Api/Stream` and `Api/Consumer` | T1, D1 |

K1 adds no interface: it is the live demo over the existing
`Kv.watch`/`watchNext`/`stopWatch`.

## Items

| Id | Title | Depends | Size |
| --- | --- | --- | --- |
| K1 | KV live watch demo | — | S |
| K2 | KV keys and bucket lifecycle | K1 | M |
| O1 | Object meta watch and bucket lifecycle | — | M |
| O2 | Object link, seal and metadata update | O1 | M |
| A1 | Stream and consumer administration client | — | L |
| T1 | Register the new surfaces and gate steps | K2, O1, O2, A1 | S |
| D1 | Document the completion surfaces | T1 | M |

```mermaid
flowchart LR
  K1[K1 KV live watch] --> K2[K2 keys + bucket lifecycle]
  O1[O1 object meta watch] --> O2[O2 link/seal/update]
  A1[A1 admin client]
  K2 --> T1[T1 wiring]
  O1 --> T1
  O2 --> T1
  A1 --> T1
  T1 --> D1[D1 docs]
```

### K1 — KV live watch demo

Outcome: one driver watches a bucket from a chosen sequence while a second
connection puts, deletes and purges keys; it prints each event in stream order
until a sentinel key arrives, stops cleanly, and leaves no consumer behind. A
second variant watches one key and shows another key's publish filtered out.
The demo is deterministic: the writer runs only after the watch consumer exists,
and the loop ends on the sentinel rather than a timer.

Owned: `examples/jetstream-kv` (driver, support, contract KV8).
Evidence: KV8 live, the seven existing KV contracts still green.
No core change expected; if the loop needs an additive helper, the planner adds
`Nats/JetStream/Kv/Client.lean` to this item and states why.

### K2 — KV keys and bucket lifecycle

Outcome: `keys` lists a bucket's live keys from a filtered consumer (deleted keys
excluded, tombstones named as the contract decides); `bucketInfo` reports the
stream settings, message counts and subjects; `updateBucket` changes history,
max age and storage; `deleteBucket` removes the stream and its consumers. The
client keeps its typed error per operation.

Owned: `Nats/JetStream/Kv/Client.lean`, `Nats/JetStream/Kv/Bucket.lean`,
`examples/jetstream-kv`.
Contracts: KV9 keys enumeration; KV10 bucket status/update/delete.
Decision for the planner: whether keys reports deleted keys and how a key with a
live delete marker is represented; the choice is stated and demonstrated.

### O1 — Object meta watch and bucket lifecycle

Outcome: `watch` follows `$O.<bucket>.M.>` and yields each metadata change as
put or delete with its name; the demo writes, reads and deletes objects and the
watch reports them in order. `bucketStatus` reports the bucket stream;
`updateBucket` changes max bytes; `deleteBucket` removes the bucket stream.

Owned: `Nats/JetStream/Object/Client.lean`, `Nats/JetStream/Object/Meta.lean`,
`examples/jetstream-object`.
Contracts: JO3 meta watch; JO4 bucket status/update/delete.

### O2 — Object link, seal and metadata update

Outcome: a link is a metadata document that names another object or bucket and
is created and read back through the client; a sealed bucket refuses new puts
with a typed error; `update` edits an object's description/metadata without
re-uploading chunks. The protocol details (link member shape, seal marker) are
read from the upstream documentation and the observed 2.15.3 server before the
contract is fixed; the contract states what was observed.

Owned: `Nats/JetStream/Object/Client.lean`, `Nats/JetStream/Object/Meta.lean`,
`examples/jetstream-object`.
Contracts: JO5 link create/read; JO6 seal refuses a put; JO7 metadata update
preserves chunks and digest.

### A1 — Stream and consumer administration client

Outcome: a transport-neutral `Admin.Client` over one exchange operation drives
the existing `Api/Stream` and `Api/Consumer` request shapes and classifies their
responses: create, info, update, delete, list and names for streams; create,
info, delete, list and names for consumers. It adds the missing list/names
builders to the two `Api` modules, with their exact subjects and response
shapes, and one example (`examples/jetstream-admin`) demonstrates a stream
lifecycle, a consumer lifecycle and the listings against a local broker.

Owned: `Nats/JetStream/Admin/Client.lean` (new), `Nats/JetStream/Api/Stream.lean`,
`Nats/JetStream/Api/Consumer.lean`, `examples/jetstream-admin` (new).
Contracts: AD1 stream create/info/update/delete; AD2 consumer
create/info/delete; AD3 stream and consumer list/names.
Decision for the planner: a closed operation set (no request passthrough) and
typed errors per operation; the client does not grow a generic "call".

### T1 — Register the new surfaces and gate steps

Outcome: the pure additions are reachable from the root where they are pure,
the new check modules run in `nats-test`, and `scripts/check.sh` builds and runs
the new example contracts. Shared files are owned here only.

Owned: `Nats.lean`, `NatsTest/JetStream.lean`, `scripts/check.sh`.
Evidence: the default build compiles the new pure modules; the suite runs the
new checks; each contract runs from the gate; a selected driver that is absent
fails the gate.

### D1 — Document the completion surfaces

Outcome: README, architecture, package boundary, code map, AGENTS and the three
example READMEs describe the watch, enumeration, administration and object
parity surfaces, with counts and line anchors re-derived from the tree, the live
and scripted evidence separated, and the out-of-scope list stated (wss/TLS, the
2.11 features, direct get). Stale absence claims are corrected, not deferred.

Owned: `README.md`, `docs/architecture.md`, `packages/README.md`, `code_map`,
`AGENTS.md`, `flake.nix`, `examples/jetstream-kv/README.md`,
`examples/jetstream-object/README.md`, `examples/jetstream-admin/README.md`,
`scripts/check.sh`.
Evidence: a stale-literal scan over the changed pages; counts re-derived from
the build and suite; the observed broker version named.

## Gate

`nix develop -c bash scripts/check.sh` runs at every item acceptance and on the
whole collector before the final pull request; a clean clone of the branch runs
it once more before the pull request opens.

## Risks and decisions

- **Non-terminating watch.** Every watch contract ends on a sentinel the writer
  publishes after the consumer exists, never on a clock; the writer is driven by
  the same script that proves the watch received the earlier events.
- **Object link and seal protocol shape** is not modeled today; O2's planner
  reads the upstream documents and observes the 2.15.3 server before fixing the
  contract, and states any version dependence.
- **Keys semantics** (deleted keys, delete markers, filters) are decided in K2
  and demonstrated rather than inferred.
- **Admin surface growth** is contained by the closed operation set; a new
  operation is a new contract, not an untyped passthrough.
- **Example-only demos** stay in `examples/`; the core clients stay transport
  neutral, and the socket stays in the example adapter.

## JSON worklist

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#user",
      "reason": "The user accepted the v2.15.3 limitation: a non-destructive storage change is impossible, so the criterion is history and max-age updates, with a storage change a typed refusal that leaves data intact",
      "changes": [
        {
          "item": "K2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The KV client enumerates a bucket's keys, reports a bucket's stream settings and state, updates its history, age and storage, and deletes the bucket and its consumers, each with its own typed error.",
          "to": "The KV client enumerates a bucket's keys, reports a bucket's stream settings, state and per-key retained message counts, updates its history and max age, and deletes the bucket and its consumers, each with its own typed error; a storage-type change is a typed refusal that leaves the bucket unchanged on nats-server v2.15.3."
        }
      ]
    }
  ],
  "gate": "nix develop -c bash scripts/check.sh",
  "collector": "feat/jetstream-completion",
  "interfaces": [
    {
      "id": "KVKEYS",
      "name": "KV enumeration and bucket lifecycle",
      "owner": "K2",
      "surface": [
        "Nats/JetStream/Kv/Client.lean"
      ]
    },
    {
      "id": "OBJWATCH",
      "name": "object meta watch and bucket lifecycle",
      "owner": "O1",
      "surface": [
        "Nats/JetStream/Object/Client.lean"
      ]
    },
    {
      "id": "OBJLINK",
      "name": "object link, seal and metadata update",
      "owner": "O2",
      "surface": [
        "Nats/JetStream/Object/Client.lean"
      ]
    },
    {
      "id": "ADMIN",
      "name": "stream and consumer administration client",
      "owner": "A1",
      "surface": [
        "Nats/JetStream/Admin/Client.lean"
      ]
    }
  ],
  "items": [
    {
      "id": "K1",
      "title": "KV live watch demo",
      "outcome": "One driver watches a bucket from a chosen sequence while a second connection puts, deletes and purges keys; every event is reported in stream order until a sentinel key arrives, the watch and its consumer stop cleanly, and a single-key watch filters another key's publish.",
      "dependsOn": [],
      "ownedPaths": [
        "examples/jetstream-kv"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/kv-watch",
      "evidence": [
        "a live watch receives put, delete and purge events in order while another connection writes",
        "the watch stops on the sentinel and leaves no consumer",
        "a key watch sees its key and not another key's publish"
      ],
      "commit": "jetstream: add the live kv watch example"
    },
    {
      "id": "K2",
      "title": "KV keys and bucket lifecycle",
      "outcome": "The KV client enumerates a bucket's keys, reports a bucket's stream settings, state and per-key retained message counts, updates its history and max age, and deletes the bucket and its consumers, each with its own typed error; a storage-type change is a typed refusal that leaves the bucket unchanged on nats-server v2.15.3.",
      "dependsOn": [
        "K1"
      ],
      "consumes": [
        "KVKEYS"
      ],
      "ownedPaths": [
        "Nats/JetStream/Kv/Client.lean",
        "Nats/JetStream/Kv/Bucket.lean",
        "examples/jetstream-kv"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/kv-keys",
      "evidence": [
        "keys lists the live keys and the contract states how deleted keys appear",
        "bucket info reports the created settings and state",
        "update changes the settings and delete removes the stream"
      ],
      "commit": "jetstream: add kv keys and bucket lifecycle"
    },
    {
      "id": "O1",
      "title": "Object meta watch and bucket lifecycle",
      "outcome": "The object client watches a bucket's metadata subject and yields each metadata change as a put or delete with its name; it reports bucket status, updates the bucket's max bytes and deletes the bucket.",
      "dependsOn": [],
      "consumes": [
        "OBJWATCH"
      ],
      "ownedPaths": [
        "Nats/JetStream/Object/Client.lean",
        "Nats/JetStream/Object/Meta.lean",
        "examples/jetstream-object"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/object-watch",
      "evidence": [
        "the watch reports a put and a delete in order",
        "bucket status reflects the settings and state",
        "update changes max bytes and delete removes the bucket"
      ],
      "commit": "jetstream: add the object meta watch and bucket lifecycle"
    },
    {
      "id": "O2",
      "title": "Object link, seal and metadata update",
      "outcome": "The object client creates and reads a link to an object or a bucket, seals a bucket so later puts are refused with a typed error, and updates an object's description and metadata without re-uploading its chunks.",
      "dependsOn": [
        "O1"
      ],
      "consumes": [
        "OBJLINK"
      ],
      "ownedPaths": [
        "Nats/JetStream/Object/Client.lean",
        "Nats/JetStream/Object/Meta.lean",
        "examples/jetstream-object"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/object-link",
      "evidence": [
        "a link is created and read back naming its target",
        "a sealed bucket refuses a put with the typed error",
        "metadata update keeps the stored chunks and digest"
      ],
      "commit": "jetstream: add object links, sealing and metadata update"
    },
    {
      "id": "A1",
      "title": "Stream and consumer administration client",
      "outcome": "A transport-neutral administration client drives create, info, update, delete, list and names for streams and create, info, delete, list and names for consumers over the existing request shapes, adding the missing list and names builders, with one example demonstrating the lifecycles and listings.",
      "dependsOn": [],
      "consumes": [
        "ADMIN"
      ],
      "ownedPaths": [
        "Nats/JetStream/Admin/Client.lean",
        "Nats/JetStream/Api/Stream.lean",
        "Nats/JetStream/Api/Consumer.lean",
        "examples/jetstream-admin"
      ],
      "overlap": "exclusive",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/admin",
      "evidence": [
        "a stream is created, inspected, updated and deleted",
        "a consumer is created, inspected and deleted",
        "list and names report the created objects and a deleted one is gone"
      ],
      "commit": "jetstream: add the stream and consumer administration client"
    },
    {
      "id": "T1",
      "title": "Register the new surfaces and gate steps",
      "outcome": "The pure additions are imported where they are pure, the new check modules run in the default suite, and the gate builds and runs the new example contracts, failing when a selected driver is absent.",
      "dependsOn": [
        "K2",
        "O1",
        "O2",
        "A1"
      ],
      "consumes": [
        "KVKEYS",
        "OBJWATCH",
        "OBJLINK",
        "ADMIN"
      ],
      "ownedPaths": [
        "Nats.lean",
        "NatsTest/JetStream.lean",
        "scripts/check.sh"
      ],
      "overlap": "advisory",
      "overlapNote": "Nats.lean, NatsTest/JetStream.lean and scripts/check.sh are shared registration files; the conductor merges at acceptance and re-gates",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/wiring",
      "evidence": [
        "the default build compiles the new pure modules and leaves the IO clients out of the root",
        "the suite runs the new checks",
        "the gate runs every new contract and fails on an absent selected driver"
      ],
      "commit": "jetstream: register the completion surfaces"
    },
    {
      "id": "D1",
      "title": "Document the completion surfaces",
      "outcome": "The repository pages and the three example READMEs describe the watch, enumeration, administration and object parity surfaces with re-derived counts, separated live and scripted evidence, the observed broker version, and the explicit out-of-scope list.",
      "dependsOn": [
        "T1"
      ],
      "consumes": [
        "KVKEYS",
        "OBJWATCH",
        "OBJLINK",
        "ADMIN"
      ],
      "ownedPaths": [
        "README.md",
        "docs/architecture.md",
        "packages/README.md",
        "code_map",
        "AGENTS.md",
        "flake.nix",
        "examples/jetstream-kv/README.md",
        "examples/jetstream-object/README.md",
        "examples/jetstream-admin/README.md",
        "scripts/check.sh"
      ],
      "overlap": "advisory",
      "overlapNote": "documentation surfaces only; scripts/check.sh follows T1's registration edit",
      "profile": "Standard",
      "workflow": "build-first",
      "delivery": "pr",
      "branch": "wi/docs",
      "evidence": [
        "every added statement traces to the source or a contract",
        "counts re-derived from the build and suite",
        "a stale-literal scan over the changed pages passes"
      ],
      "commit": "docs: document the completion surfaces"
    }
  ]
}
```
