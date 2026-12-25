# AD4: Stream configuration breadth round-trips through the public config JSON and the administration client

- **Actor:** a Lean application using the public
  `Nats.JetStream.StreamConfig` JSON surface (`ofJsonString?`,
  `Lean.toJson`) and the public `Nats.JetStream.Admin.Client` through the AD4
  scenario driver.
- **Boundary:** the public config JSON decode/encode, and the public
  `createStream` and `infoStream` operations over the loopback JetStream
  broker. The broker's own `STREAM.INFO` answer, read through the leaf
  `Api.Stream.InfoRequest` builder on the same loopback connection, is the
  state observer for the created streams; the creation and inspection actions
  stay the public administration client's.
- **Given:** a server-shaped config JSON carrying every modeled #60 member
  (`mirror` with `name`/`filter_subject`/`opt_start_seq`/`opt_start_time`,
  `sources` with two entries and optional members, `republish` with
  `src`/`dest`/`headers_only`, `allow_direct`, `mirror_direct`,
  `allow_msg_ttl`, `metadata`, `placement` with `cluster`/`tags`, and
  `compression: "s2"`) plus the existing controls `name`, `subjects` and
  `max_msgs`; a server-shaped mirror config and a sourced config with omitted
  `subjects`; an ordinary stream config with omitted `subjects`; and a fresh
  broker where the upstream stream `AD4_UPSTREAM` (subjects
  `["ad4.orders.>"]`, `max_msgs: 100`, `allow_direct: true`,
  `allow_msg_ttl: true`, `compression: "s2"`, `metadata: {"owner":
  "team-a", "tier": "gold"}`, placement `{"cluster": "c1", "tags":
  ["az-a"]}`, republish `{"src": "ad4.orders.>", "dest":
  "ad4.republication.>", "headers_only": true}`), the mirror
  `AD4_MIRROR` (`{"name":"AD4_MIRROR","mirror":{"name":"AD4_UPSTREAM"},
  "metadata":{"role":"mirror"},"compression":"s2"}`, no `subjects`) and the
  sourced stream `AD4_SOURCED` (`{"name":"AD4_SOURCED","sources":[
  {"name":"AD4_UPSTREAM","filter_subject":"ad4.orders.created",
  "opt_start_seq":1}],"metadata":{"role":"source"}}`, no `subjects`) are the
  live fixtures.
- **When:** one config round-trip invocation decodes each JSON document
  through `StreamConfig.ofJsonString?` and re-encodes it through
  `Lean.toJson`; after that passes, one live invocation creates the upstream,
  mirror and sourced streams through `Admin.Client.createStream` and reads
  each through `Admin.Client.infoStream` and the leaf `STREAM.INFO` observer.
- **Then:** the re-encoded full config is a JSON object whose parsed members
  bind each key to its exact parsed input value — the `mirror` object, the
  `sources` array in its input order and values, the `republish` object, the
  three booleans `allow_direct`/`mirror_direct`/`allow_msg_ttl`, the
  `metadata` object, the `placement` object and the `compression` string —
  while the same-run controls `name`, `subjects` and `max_msgs` are
  preserved. The mirror and sourced configs with omitted `subjects` decode
  and re-encode `subjects: []`, while the ordinary stream with omitted
  `subjects` still decodes and re-encodes `subjects: ["AD4_ORDINARY"]`. On
  the broker, both the leaf `STREAM.INFO` answer and `infoStream` for
  `AD4_UPSTREAM` report a config binding `name`, `subjects`, `max_msgs`,
  `allow_direct`, `allow_msg_ttl`, `compression`, `metadata`, `placement` and
  `republish` to those exact submitted values (the server also annotates the
  returned `metadata` with its internal `_nats.*` keys, so the metadata check
  binds every submitted pair to its exact value and admits only those
  server-internal extra keys, refusing any other member); for `AD4_MIRROR` both report
  `mirror.name == "AD4_UPSTREAM"`, `mirror_direct == true` (inherited from the
  upstream stream's `allow_direct`), the metadata and compression values, and
  empty subjects (re-encoded `"subjects": []`); for `AD4_SOURCED` both report
  the source entry bound to `AD4_UPSTREAM` with its `filter_subject` and
  `opt_start_seq` members, the metadata, and empty subjects. The create
  responses name the submitted streams. A first failed relation prints one
  `FAIL` line naming the member and printing the expected value and the
  observed re-encoded config; the parsed members, not printed tokens, decide
  every relation.

**Why:** This covers the stream configuration members the model added for
#60 end to end: the public JSON round trip through the typed record, the
mirror/source subjects rule that lets the broker accept mirrored and sourced
configurations, and a live create/inspect round trip through the
transport-neutral administration client on a real broker.

## Fixture

`JetStreamAdminAD4Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It builds the fixture configs only through
the public JSON boundary (`StreamConfig.ofJsonString?` and `Lean.toJson`) and
sends the live fixtures through the public `Admin.Client.createStream`; it
never names a #60 record field, so the same driver compiles against the
pre-change API. The config round-trip assertions run before the driver
connects to any broker: they parse the emitted JSON text and compare its
members structurally with the parsed input values, so a missing or changed
member fails on the driver's own assertion rather than on a broker reply. The
live phase then reads each created stream through the leaf `Api.Stream.Info`
request on the same connection and through `Admin.Client.infoStream`, checking
the parsed config's typed existing fields (`name`, `max_msgs`, `subjects`) and
the parsed JSON members for the #60 fields.

The live metadata fixtures are submitted as in the Given; the broker adds its
own `_nats.*` annotation keys to the returned metadata object, which the live
metadata check admits while still refusing any other extra or changed member.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_ADMIN_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process, and every
broker-behavior claim above is scoped to the version reported under
**Running**.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD4

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the stream configuration claims are scoped to that observed
server version. A passing invocation prints one `PASS` line and exits `0`. A
first failed relation prints `FAIL` with the expected and observed values and
exits `1`.
