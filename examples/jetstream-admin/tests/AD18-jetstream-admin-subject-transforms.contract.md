# AD18: Stream subject transforms round-trip through config JSON and the administration client, transform matching storage and survive on sourced streams

### AD18 — stream subject transforms config and live transformed storage

- **Actor:** a Lean application using the public
  `Nats.JetStream.StreamConfig` JSON boundary (`ofJsonString?`,
  `Lean.toJson`), the public `Nats.JetStream.Admin.Client` operations
  (`createStream`, `infoStream`, `getMessage`), and the public acknowledged
  publish path `TransportBridge.JetStream.publishWithAck` through the scenario
  driver `examples/jetstream-admin/JetStreamAdminAD18Contract.lean`.
- **Boundary:** the public stream config JSON decode/encode
  (`Nats/JetStream/Config/Stream.lean`), driven with literal server-shaped
  JSON and inspected through `Json.parse` and object/array member access of the
  emitted JSON; and the public live administration exchanges over the loopback
  broker's `$JS.API.STREAM.CREATE.<stream>` / `$JS.API.STREAM.INFO.<stream>` /
  `$JS.API.STREAM.MSG.GET.<stream>` routes plus acknowledged publishes over
  stream subjects, reached through `examples/jetstream-admin/JetStreamAdminSupport.lean`
  and `TransportBridge.lean`. The state observers are `infoStream` with its
  configuration viewed through the public `Lean.toJson info.config` JSON
  boundary, and `getMessage` stored subject/sequence/payload. No fake broker,
  no external network, no clock, and no cluster/meta plane.
- **Given:** literal server-shaped config JSON documents:
  - a full config carrying `name`/`subjects` (`AD18_FULL`,
    `["orders.raw.>"]`), existing controls `retention: "limits"`,
    `storage: "file"`, `max_msgs: 1000`, `discard: "old"`,
    `allow_direct: true`, `mirror_direct: true`, `allow_msg_ttl: true`,
    `republish: {"src":"orders.republish.src","dest":"orders.republish.dest","headers_only":false}`,
    `metadata: {"owner":"ad18"}`,
    `placement: {"cluster":"cluster-a","tags":["t1"]}`, `compression: "s2"`,
    unknown `description: "ignored"`, top-level transform
    `{"src":"orders.raw.>","dest":"orders.cooked.>"}`, mirror
    `{"name":"ORDERS_MIRROR","subject_transforms":[{"src":"orders.src","dest":"orders.mirror"}]}`
    and source
    `{"name":"ORDERS_SOURCE","subject_transforms":[{"src":"orders.archive.src","dest":"orders.archive.dest"}]}`;
  - a same-run control config carrying the existing members and `description`
    with no transform members; a minimal config `{"name":"AD18_MIN"}`; a
    source without transforms; a config with ordered source transforms; a
    config with a top-level transform; and wrong-typed, `null` or
    incompletely-shaped top-level and source transform forms;
  - an isolated loopback broker; live stream `AD18_STREAM` over
    `subjects:["in.>"]` with input transform
    `{"src":"in.raw.>","dest":"out.cooked.>"}`; ordinary upstream
    `AD18_UPSTREAM` over `subjects:["ad18.raw.>"]`; sourced stream
    `AD18_SOURCED` carrying
    `sources:[{"name":"AD18_UPSTREAM","subject_transforms":[{"src":"ad18.raw.>","dest":"ad18.copy.>"}]}]`;
    and fixed publishes `in.raw.a` with payload `raw`/message id `ad18-raw`
    and `in.other` with payload `other`/message id `ad18-other`.
- **When:** one config round-trip invocation decodes and re-encodes the JSON
  documents through `StreamConfig.ofJsonString?` and `Lean.toJson`; after that
  passes, one live invocation creates `AD18_STREAM`, publishes the two
  acknowledged messages through `TransportBridge.JetStream.publishWithAck`,
  reads both stored messages through `Admin.Client.getMessage` and the stored
  count through `Admin.Client.infoStream`, then creates `AD18_UPSTREAM` and
  `AD18_SOURCED` through `Admin.Client.createStream` and reads
  `AD18_SOURCED`'s configuration through `Admin.Client.infoStream` and
  `Lean.toJson info.config`.
- **Then:** the re-encoded full config binds the top-level transform to the
  exact parsed JSON object `{"src":"orders.raw.>","dest":"orders.cooked.>"}`,
  the mirror transform to the exact parsed array
  `[{"src":"orders.src","dest":"orders.mirror"}]` and the source transform to
  the exact parsed array
  `[{"src":"orders.archive.src","dest":"orders.archive.dest"}]`, while the
  existing controls round-trip unchanged and the unknown `description` member
  is absent from the re-encoding. The minimal config re-encodes with no
  top-level transform member and no `sources` member; a source without
  transforms re-encodes without its `subject_transforms` member; ordered source
  transforms re-encode in their exact order; and a config with a top-level
  transform re-encodes it under that key. The wrong-typed, `null` or
  incompletely-shaped top-level transform forms (`null`, string, number, array,
  `{}`, missing `src`, missing `dest`, non-string `src`, non-string `dest`)
  and source transform forms (`null`, string, number, object, non-object
  element, missing `src`, missing `dest`, non-string `src`, non-string
  `dest`, and a target sources array with a malformed transform element) are
  each refused by the decoder with an error naming the transform member/shape,
  beside accepted counterparts decoded by the same decoder in the same run.
  The same-run control decodes and re-encodes the existing members unchanged
  and ignores `description`; a failed relation reports
  `same-run control passed: true` with the expected and observed values. Live,
  the stored message for `in.raw.a` carries subject `out.cooked.a`,
  sequence `seqRaw` and payload bytes `raw`; the stored message for `in.other`
  carries subject `in.other` (unmatched source unchanged), sequence `seqOther`
  and payload bytes `other`; and `infoStream "AD18_STREAM"` reports
  `state.messages == 2`. `infoStream "AD18_SOURCED"` re-encodes
  `sources[0].name == "AD18_UPSTREAM"`,
  `sources[0].subject_transforms == [{"src":"ad18.raw.>","dest":"ad18.copy.>"}]`
  and an empty `subjects` array as existing sourced-stream behavior. A
  malformed reply, transport failure, non-answer or wrong-typed error is a
  setup failure or failed relation, not a claim of the stated outcome. A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1; a passing run prints one `PASS` line and exits 0.

**Why:** A stream's input subject transform and a source stream's subject
transforms are configuration members that the public model must preserve,
omit when absent/empty and validate strictly; the loopback broker applies the
input transform to stored subjects while leaving unmatched subjects unchanged,
and a sourced stream's transform array must survive create and info through
the administration client.

## Reachability

`red` at the pre-change revision
`b482a31d9299f8aa197360857197609affe760f6`.

## Base observation at b482a31

At `b482a31d9299f8aa197360857197609affe760f6`,
`Nats/JetStream/Config/Stream.lean` documents the transform members as
unmodeled (base lines 42, 55 and 141), the `StreamSource` structure (base line
143) has no source-transform field, and the `StreamConfig` structure (base
line 271) has no top-level transform field; `ofJson?`/`toJson` skip and omit
both keys. A symbol/member read-back on the base file:

    git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Config/Stream.lean | grep -nE 'subject_transform[[:space:]]*:|subject_transforms[[:space:]]*:|optionalObject.*subject_transform|subject_transforms :=|"subject_transform"|"subject_transforms"'
    # exit 1, no output

The public boundaries this scenario uses exist at the same revision under the
same names: `StreamConfig.ofJsonString?` (base line 587), `toJson` (base line
594), `Admin.Client.createStream`/`infoStream`/`getMessage` (base lines 193,
209, 638) and `TransportBridge.JetStream.publishWithAck` (base lines 442–446,
four-argument form). The driver names no new Lean config field, never names
`SubjectTransform` or the transform members as Lean identifiers, and calls the
four-argument `publishWithAck` form, so it compiles unchanged against the base
tree and reaches its own config round-trip assertion: the same-run control
passes (existing members round-trip and `description` is ignored), and the
first re-encoded transform member assertion fails because the top-level
transform member is absent from the re-encoded JSON. At base the live path
would also fail for the same dropped config members: the stream creates
without the transform, so `in.raw.a` stores as `in.raw.a` rather than
`out.cooked.a`, and the sourced stream's transform is dropped.

## Expected failure

Exit status 1, one `FAIL` line from the driver's own assertion naming the
expected parsed transform value and the observed re-encoded config, with
`same-run control passed: true` in the failure detail. There is no compile,
connection or setup failure: the driver builds and runs against an isolated
archive of the pre-change revision and the failure is an assertion red rather
than a scaffolding error.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD18

To observe the pre-change failure on an isolated archive of the base revision:

    git archive b482a31d9299f8aa197360857197609affe760f6 | tar -x -C <fresh temp dir outside the repository>
    # copy the AD18 driver, contract document and script/target wiring into that copy

then run the same script from that archive copy. The scenario is verified
against `nats-server v2.15.3` as provided by the flake's shell; the script
prints the observed broker version, and the broker-behavior claims — including
the stored transformed subject, the unchanged unmatched subject and the
sourced stream's transform round trip — are scoped to that observed version.
A passing invocation prints one `PASS` line and exits `0`; a failed relation
prints `FAIL` with the expected and observed values and exits `1`.
