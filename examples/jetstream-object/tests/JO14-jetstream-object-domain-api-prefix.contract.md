## JO14 — A domain-configured LeanIn bridge and object client address their JetStream API and fetch requests under `$JS.JO14DOM.API`, `watchNext` returns the stored put metadata, a same-run default-prefix control addresses `$JS.API` on its own connection, and `$O` object data subjects, payloads, digests and headers stay unchanged

- **Actor:** a Lean application invoking the example's bridge and public
  object-store client operations — `TransportBridge.start` with `apiPrefix`
  configured from `ApiPrefix.ofDomain? "JO14DOM"` and
  `JetStreamObjectTcp.clientFor transport bucket 5000 domainPrefix` (public
  `Nats.JetStream.Object.Client` operations `createBucket`, `bucketStatus`,
  `updateBucket`, `watch`, `put`, `get`, `metadata`, `info`, `list`,
  `watchNext`, `stopWatch`, `update`, `link`, `delete`, `seal` and
  `deleteBucket`), then a same-run default-prefix bridge/client
  (`TransportBridge.start` with no `apiPrefix` field, so `ApiPrefix.default`,
  and `JetStreamObjectTcp.clientFor transport bucket`) — through the public
  route `bash examples/jetstream-object/scripts/test.sh JO14`.
- **Boundary:** the live broker's `-DV` protocol trace and the public object
  store and transport outcomes. The configured client and the default-prefix
  control each open their own LeanIn connection to the script-started,
  isolated, loopback-only `nats-server v2.15.3` (fresh kernel-chosen port,
  temporary store, `jetstream { domain: JO14DOM }` configuration, and
  temporary trace log under the script's exit trap). The trace records the
  exact inbound `PUB`/`HPUB` request subjects, reply inboxes, declared sizes
  and headers, the server's domain mapping lines, and the outbound `MSG`/`HMSG`
  deliveries on each connection. No other network, mock broker, clock, or
  filesystem outside the temporary run directory is used.
- **Given:** the domain-configured broker with `-DV`, whose log path the
  script passes in `NATS_JETSTREAM_OBJECT_BROKER_LOG`; a configured bridge
  client with `inboxId := "jo14domain"` and `apiPrefix :=
  "$JS.JO14DOM.API"`, whose `JetStreamObjectTcp.clientFor transport "JO14B"
  5000 domainPrefix` carries the same domain prefix; a default-prefix bridge
  client with `inboxId := "jo14default"` and its
  `JetStreamObjectTcp.clientFor transport "JO14B"` using the default
  `$JS.API` root; bucket `JO14B` and its stream `OBJ_JO14B` over
  `$O.JO14B.C.>` and `$O.JO14B.M.>`; the configured object `jo14-object` with
  UTF-8 payload `payloadText := "JO14 payload bytes"` (`payload :=
  payloadText.toUTF8`, 18 bytes, one chunk), metadata subject
  `$O.JO14B.M.am8xNC1vYmplY3Q=` and chunk subject `$O.JO14B.C.<nuid>` for the
  put metadata's `nuid`; the configured link `jo14-link` with metadata subject
  `$O.JO14B.M.am8xNC1saW5r` targeting bucket `JO14B` and object
  `jo14-object`; the metadata update description `"JO14 updated description"`
  and user metadata `[("owner", "jo14"), ("kind", "object")]`; the configured
  metadata watch consumer `JO14WATCH`; the default control object
  `jo14-default` with metadata subject `$O.JO14B.M.am8xNC1kZWZhdWx0` on the
  same payload bytes and default watch consumer `JO14WATCHD`; the configured
  client's fetch reply inbox `FETCH.jo14domain.0` and the default control's
  `FETCH.jo14default.0`; exact expected fetch subject
  `$JS.JO14DOM.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH` (configured) and
  `$JS.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCHD` (default control), each
  carrying the `watchNext` request body for one message with `no_wait: true`
  and no `expires` (`batch := 1, expires := none, no_wait := true`); exact
  configured API subjects
  `$JS.JO14DOM.API.STREAM.CREATE.OBJ_JO14B`,
  `$JS.JO14DOM.API.STREAM.INFO.OBJ_JO14B`,
  `$JS.JO14DOM.API.STREAM.UPDATE.OBJ_JO14B`,
  `$JS.JO14DOM.API.STREAM.DELETE.OBJ_JO14B`,
  `$JS.JO14DOM.API.STREAM.PURGE.OBJ_JO14B`,
  `$JS.JO14DOM.API.STREAM.MSG.GET.OBJ_JO14B`,
  `$JS.JO14DOM.API.CONSUMER.CREATE.OBJ_JO14B.JO14WATCH`,
  `$JS.JO14DOM.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH` and
  `$JS.JO14DOM.API.CONSUMER.DELETE.OBJ_JO14B.JO14WATCH`; exact default control
  API subjects `$JS.API.STREAM.INFO.OBJ_JO14B`,
  `$JS.API.STREAM.MSG.GET.OBJ_JO14B`, `$JS.API.STREAM.PURGE.OBJ_JO14B`,
  `$JS.API.CONSUMER.CREATE.OBJ_JO14B.JO14WATCHD`,
  `$JS.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCHD` and
  `$JS.API.CONSUMER.DELETE.OBJ_JO14B.JO14WATCHD`.
- **When:** (1) The configured client creates bucket `JO14B`, reads
  `bucketStatus`, updates `max_bytes` to `1048576`, starts the `JO14WATCH`
  metadata watch, puts `jo14-object`, reads it back with `get`, reads
  `metadata` and `info`, lists the bucket, performs `watchNext` and
  `stopWatch`, updates the metadata, and creates the `jo14-link` object link.
  (2) While that bucket is open, the default-prefix control on its own
  connection reads `bucketStatus`, `metadata` and `get` of the same
  `jo14-object`, starts the `JO14WATCHD` watch, puts `jo14-default`, performs
  `watchNext` and `stopWatch`, reads it back with `get`, and deletes it. (3)
  The configured client deletes `jo14-object`, reads its tombstone metadata,
  seals the bucket and deletes it. (4) Both connections are closed and the
  driver reads the broker's `-DV` trace from
  `NATS_JETSTREAM_OBJECT_BROKER_LOG`.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  JO14 property. Every live outcome is matched on the typed constructors and
  their structured fields, and every trace relation parses connection ids,
  `PUB`/`HPUB` and `MSG`/`HMSG` frames, subjects, reply subjects, declared
  sizes, header blocks and paired payload lines rather than searching free
  text.

  1. **Configured bucket lifecycle and object outcomes.** `createBucket`
     returns `.ok ()`; `bucketStatus` returns `.ok status` with
     `status.config.name == "OBJ_JO14B"`, `status.config.subjects` containing
     exactly `$O.JO14B.C.>` and `$O.JO14B.M.>` (order-independent), retention
     `limits`, storage `file` and discard `new`; `updateBucket client 1048576`
     returns `.ok response` with `response.config.max_bytes == 1048576`. The
     configured object client's `apiPrefix.prefix == "$JS.JO14DOM.API"`.
     `put client "jo14-object" payload` returns `.ok meta` with
     `meta.name == "jo14-object"`, `meta.bucket == "JO14B"`,
     `meta.size == 18`, `meta.chunks == 1`, `meta.digest == digest payload`,
     `meta.description == ""`, `meta.deleted == false` and a nonempty `nuid`.
     `get client "jo14-object"` returns `.ok stored` with `stored.metadata ==
     meta` and `stored.data == payload` byte-for-byte. `metadata client
     "jo14-object"` returns `.ok document` with `document.objectMeta == meta`,
     `document.link == none` and `document.userMetadata == []`. `info client
     "jo14-object"` returns `.ok objectInfo` with
     `objectInfo.document.objectMeta == meta`, one chunk entry whose `index ==
     0`, `subject == $O.JO14B.C.<meta.nuid>`, `size == 18`,
     `digest == chunkDigest payload` and positive `seq`. `list client` returns
     `.ok metas` whose names are exactly `#["jo14-object"]` and whose sole
     record equals `meta`.

  2. **Configured watch, metadata update and link.** `watch client
     "JO14WATCH"` returns `.ok handle` with `handle.stream == "OBJ_JO14B"` and
     `handle.consumer == "JO14WATCH"`. `watchNext client handle` returns `.ok
     (some entry)` — never `.error` and never `.ok none` — with `entry.kind ==
     Watch.Kind.put`, `entry.name == "jo14-object"` and `entry.metadata ==
     meta`; `stopWatch client handle` returns `.ok ()`. `update client
     "jo14-object" (description := some "JO14 updated description")
     (userMetadata := some [("owner", "jo14"), ("kind", "object")])` returns
     `.ok updatedDocument` whose `objectMeta == { meta with description :=
     "JO14 updated description" }`, `userMetadata` equals `[("owner", "jo14"),
     ("kind", "object")]` as a map in key order, and `link == none`; a reread
     `metadata` returns the
     same record and annotations while `nuid`, `size`, `chunks` and `digest`
     stay unchanged. `link client "jo14-link" "JO14B" "jo14-object"` returns
     `.ok linkDocument` with `objectMeta.name == "jo14-link"`, `bucket ==
     "JO14B"`, `size == 0`, `chunks == 0`, `digest == ""`, `deleted == false`
     and `link == some { bucket := "JO14B", name := some "jo14-object" }`;
     rereading `metadata client "jo14-link"` returns the same record and
     target.

  3. **Configured connection trace subjects, mapping and bodies.** The trace
     contains exactly one inbound publication on the configured fetch's
     connection `configuredCid` with subject
     `$JS.JO14DOM.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH`, reply
     `FETCH.jo14domain.0`, no header block and a parsed body equal to `{ batch
     := 1, expires := none, no_wait := true }`. Every publication on
     `configuredCid` whose subject starts `$JS.` starts with
     `$JS.JO14DOM.API.` (none bypasses the configured root). Exactly one
     publication each appears on `$JS.JO14DOM.API.STREAM.CREATE.OBJ_JO14B`,
     `$JS.JO14DOM.API.STREAM.DELETE.OBJ_JO14B`,
     `$JS.JO14DOM.API.STREAM.PURGE.OBJ_JO14B`,
     `$JS.JO14DOM.API.CONSUMER.CREATE.OBJ_JO14B.JO14WATCH`,
     `$JS.JO14DOM.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH` and
     `$JS.JO14DOM.API.CONSUMER.DELETE.OBJ_JO14B.JO14WATCH`; at least four
     publications on `$JS.JO14DOM.API.STREAM.INFO.OBJ_JO14B`, at least two on
     `$JS.JO14DOM.API.STREAM.UPDATE.OBJ_JO14B`, and at least one on
     `$JS.JO14DOM.API.STREAM.MSG.GET.OBJ_JO14B`. The trace contains exactly one
     server mapping line on `configuredCid`: `<<- [MAPPING
     $JS.JO14DOM.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH ->
     $JS.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCH]`. The configured first
     `STREAM.INFO.OBJ_JO14B` publication is headerless with body `{}`, and the
     configured first `STREAM.MSG.GET.OBJ_JO14B` publication is headerless with
     body equal to the compressed `GetRequest` `last_by_subj :=
     "$O.JO14B.M.am8xNC1vYmplY3Q="` for stream `OBJ_JO14B`. The configured
     purge publication's parsed body filters `$O.JO14B.C.<meta.nuid>`.

  4. **Configured object data subjects, payload bytes, digests and headers.**
     The configured object metadata subject is
     `$O.JO14B.M.am8xNC1vYmplY3Q=` (derived as `$O.<bucket>.M.<base64url
     name>`), the link metadata subject is `$O.JO14B.M.am8xNC1saW5r`, and the
     chunk subject is `$O.JO14B.C.<meta.nuid>` (derived from the parsed put
     metadata's `nuid`). Every `$O.` publication on `configuredCid` is on one
     of those three subjects (none carries the API prefix). `configuredCid`
     has exactly three publications on the configured object metadata subject:
     - the put metadata publication (reply under `INBOX.jo14domain.`, parsed
       document `objectMeta == meta`, `link == none`, `userMetadata == []`);
     - the update metadata publication (reply under `INBOX.jo14domain.`,
       parsed document `objectMeta == { meta with description := "JO14
       updated description" }`, `userMetadata` equal as a key-ordered map to
       `[("owner", "jo14"), ("kind", "object")]`);
     - the delete tombstone publication (no reply, parsed document with
       `deleted == true`, `name == "jo14-object"`, `bucket == "JO14B"`, `nuid
       == meta.nuid`, `size == 0`, `chunks == 0`, `digest == ""`).
     Each carries a `NATS/1.0` header block whose field list is exactly
     `["Nats-Rollup: sub"]`, and each traced payload's declared total size
     agrees with its traced bytes. `configuredCid` has exactly one link
     metadata publication on `$O.JO14B.M.am8xNC1saW5r` (reply under
     `INBOX.jo14domain.`, same exact rollup header, parsed document `name ==
     "jo14-link"`, `bucket == "JO14B"`, `size == 0`, `chunks == 0`, `digest ==
     ""` and `link == some { bucket := "JO14B", name := some "jo14-object"
     }`). `configuredCid` has exactly one headerless chunk publication on
     `$O.JO14B.C.<meta.nuid>` (reply under `INBOX.jo14domain.`, declared size
     18 and body `"JO14 payload bytes"`). The object's content digest in the
     metadata equals `digest payload`, and the chunk's per-chunk digest in
     `info` equals `chunkDigest payload`.

  5. **Configured watch delivery and sequence.** The trace contains exactly one
     outbound delivery on `configuredCid` with message subject
     `$O.JO14B.M.am8xNC1vYmplY3Q=` whose body decodes to an object metadata
     document with `objectMeta == meta`. The configured put metadata
     publication's reply inbox receives one outbound publish acknowledgement
     whose decoded `PubAckResult` is success with stream `"OBJ_JO14B"` and a
     positive sequence `configuredSeq`; the delivery's reply subject parses
     with `AckAddress.parse` to stream `"OBJ_JO14B"`, consumer `"JO14WATCH"`
     and stream sequence `configuredSeq`.

  6. **Default-prefix control on its own connection.** The default control's
     `ApiPrefix` is `ApiPrefix.default` (`$JS.API`), its connection id
     `defaultCid` is distinct from `configuredCid`, and every publication on
     `defaultCid` whose subject starts `$JS.` starts with `$JS.API.` (none
     carries the domain prefix). Its `bucketStatus` reads `OBJ_JO14B` with
     `max_bytes == 1048576`; its `metadata` and `get` of `jo14-object` return
     the updated metadata record (including `nuid`, `size`, `chunks`, `digest`
     and description), the updated user-metadata annotations, and the exact
     payload bytes. Its watch `JO14WATCHD` returns `.ok handle`,
     `watchNext` returns the put metadata of `jo14-default` (never an error or
     `.ok none`), and `stopWatch` returns `.ok ()`. Its put of `jo14-default`
     on the same payload has `size == 18`, `chunks == 1` and `digest ==
     meta.digest`; its `get` returns that metadata and the same payload bytes;
     its `delete` succeeds. The trace has exactly one default control fetch
     publication on `$JS.API.CONSUMER.MSG.NEXT.OBJ_JO14B.JO14WATCHD`, reply
     `FETCH.jo14default.0`, headerless, with parsed body equal to the
     configured fetch request and to `{ batch := 1, expires := none, no_wait :=
     true }`; exactly one publication each on
     `$JS.API.CONSUMER.CREATE.OBJ_JO14B.JO14WATCHD`,
     `$JS.API.CONSUMER.DELETE.OBJ_JO14B.JO14WATCHD` and
     `$JS.API.STREAM.PURGE.OBJ_JO14B`, at least one each on
     `$JS.API.STREAM.INFO.OBJ_JO14B` and
     `$JS.API.STREAM.MSG.GET.OBJ_JO14B`. The default control's first
     `STREAM.INFO.OBJ_JO14B` body equals the configured client's first
     `STREAM.INFO.OBJ_JO14B` body (`{}`), and its first
     `STREAM.MSG.GET.OBJ_JO14B` body equals the configured client's first
     `STREAM.MSG.GET.OBJ_JO14B` body. Its purge request body filters
     `$O.JO14B.C.<defaultMeta.nuid>`. Its `$O.` publications are on
     `$O.JO14B.M.am8xNC1kZWZhdWx0` and `$O.JO14B.C.<defaultMeta.nuid>` only:
     the put metadata publication (reply under `INBOX.jo14default.`, exact
     `Nats-Rollup: sub` header, parsed `objectMeta == defaultMeta`), the
     tombstone publication (no reply, exact rollup header, deleted record with
     `nuid == defaultMeta.nuid`, `size == 0`, `chunks == 0`, `digest == ""`)
     and one headerless chunk publication (reply under `INBOX.jo14default.`,
     declared size 18, body `"JO14 payload bytes"`). Its watch delivery's
     `$JS.ACK` reply parses to stream `"OBJ_JO14B"`, consumer `"JO14WATCHD"`
     and the positive sequence `defaultSeq` acknowledged for its put metadata
     publication.

  7. **Configured teardown.** `delete client "jo14-object"` returns `.ok ()`;
     rereading `metadata` returns a tombstone with `deleted == true`, `nuid ==
     meta.nuid`, `size == 0`, `chunks == 0`, `digest == ""`. `seal client`
     returns `.ok response` with `response.config.name == "OBJ_JO14B"`, and
     `deleteBucket client` returns `.ok ()`.

**Why:** A domain-configured JetStream serves `$JS.<domain>.API...` while the
server's default account also accepts `$JS.API...`, so asserting only that the
operations succeed would pass even if the configured prefix were ignored. The
contract therefore binds the exact configured request, fetch and mapping
subjects to the configured client's connection, and compares them in the same
run against a default-prefix control on a separate connection whose requests
are exactly the unchanged `$JS.API...` forms with equal request payloads and
the same stored object. Parsing the metadata publication headers, the
metadata document and its `nuid`, the chunk subject and payload, the publish
acknowledgement's sequence and the delivery's `$JS.ACK` reply to the same
stored write proves the object's data subjects, payloads, digests and rollup
headers did not move while only the JetStream API and fetch routes did.

## Fixture

`JetStreamObjectJO14Contract.lean` is the scenario driver, run from the
`examples/jetstream-object` package. It starts two LeanIn bridge clients
against the same isolated broker: the configured one uses
`ApiPrefix.ofDomain? "JO14DOM"` (`$JS.JO14DOM.API`) and inbox namespace
`jo14domain`, and the default-prefix control omits `apiPrefix` (so `$JS.API`)
with inbox namespace `jo14default`. The configured client runs its bucket and
object operations, updates the metadata, links `jo14-link`, then drives
`delete`, `seal` and `deleteBucket` after the nested default control has run
on the same bucket and stored object. Expected subjects are explicit wire
strings for the fixed `JO14DOM` domain, `JO14B`/`OBJ_JO14B` bucket and stream,
`jo14-object`/`jo14-link`/`jo14-default` objects, `JO14WATCH`/`JO14WATCHD`
consumers and `JO14B` chunk subjects derived from each put metadata's parsed
`nuid`; metadata subjects are derived as `$O.<bucket>.M.<base64url name>`
(shown in Given as their fixed literal values); payloads are compared
byte-for-byte; digests compare against the production `digest` and
`chunkDigest` of the payload; headers compare as absent for chunks and exactly
`Nats-Rollup: sub` for metadata publications. No fake host or broker is used,
and no sleep or clock is an assertion input (the broker's readiness loop is
the script's setup wait).

The trace is read from the broker's `-DV` log at
`NATS_JETSTREAM_OBJECT_BROKER_LOG`. Lines are parsed into a trace position,
connection id and protocol text; client tags are dropped; inbound `PUB`/`HPUB`
and outbound `MSG`/`HMSG` frames are parsed into structures, with payload
lines paired to the immediately following payload marker on the same
connection and direction (skipping a domain `MAPPING` line when present). A
traced payload is accepted only when its byte size matches the declared size
and, for a header frame, its `NATS/1.0` header block precedes the body; the
header block's field list is compared exactly for metadata publications.

`scripts/test.sh` starts the isolated broker itself for `JO14` with a temporary
`jetstream { domain: JO14DOM }` configuration, `-DV`, and `-sd <temporary
store>`, passes the kernel-selected port as the first argument and in
`NATS_JETSTREAM_OBJECT_PORT`, and passes the broker log path in
`NATS_JETSTREAM_OBJECT_BROKER_LOG`. The store directory, configuration and
broker are removed by the script's exit trap. The `JO14` selector is present
in the script's dispatch and the `jetstream-object-jo14-contract` executable
target is present in `lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated
domain-configured broker with tracing and runs the driver with that broker's
port and trace path:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO14

The scenario's domain addressing, fetch route, object data-subject, header and
digest claims are scoped to `nats-server v2.15.3` as provided by the flake's
shell. A passing run prints one `PASS` line and exits `0`. A first failed
relation prints `FAIL` with the expected and observed values and exits `1`.
