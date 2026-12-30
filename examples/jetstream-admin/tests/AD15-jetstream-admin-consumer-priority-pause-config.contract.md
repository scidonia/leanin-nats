# AD15: Consumer priority-group configuration and pause_until round-trip through the config JSON and administration client

### AD15 — consumer priority-group configuration and pause_until round-trip

- **Actor:** a Lean application using the public
  `Nats.JetStream.ConsumerConfig` JSON boundary (`ofJsonString?`,
  `Lean.toJson`) and the public `Nats.JetStream.Admin.Client` operations
  (`createStream`, `createConsumer`, `infoConsumer`, `pauseConsumer`,
  `resumeConsumer`) through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD15Contract.lean`.
- **Boundary:** the public pure config JSON boundary in
  `Nats/JetStream/Config/Consumer.lean`, driven with literal server-shaped
  JSON and inspected by parsing the emitted JSON, and the public live
  administration client operations in `Nats/JetStream/Admin/Client.lean` over
  the loopback broker's `$JS.API.STREAM.CREATE.AD15_STREAM`,
  `$JS.API.CONSUMER.CREATE.AD15_STREAM.<consumer>`,
  `$JS.API.CONSUMER.INFO.AD15_STREAM.<consumer>` and
  `$JS.API.CONSUMER.PAUSE.AD15_STREAM.<consumer>` exchanges, reached through
  the example's LeanIn host (`JetStreamAdmin.withClient` /
  `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`). The state observer
  is `Admin.Client.infoConsumer`, with the returned configuration inspected
  through the public `Lean.toJson info.config` JSON boundary. No fake broker,
  no external network, and no clock-derived expectation beyond positivity of
  the server-reported `pause_remaining` nanoseconds.
- **Given:** literal server-shaped config JSON documents:
  - a full config carrying `name`/`durable_name` `AD15_FULL`,
    `ack_policy: "explicit"`, `deliver_policy: "all"`,
    `replay_policy: "instant"`, `flow_control: true`, `max_batch: 50`, the
    unknown member `description: "ignored"`, `pause_until:
    "2099-01-01T00:00:00Z"`, `priority_groups: ["workers","auditors"]`,
    `priority_policy: "pinned_client"` and `priority_timeout: 120000000000`;
  - minimal configs carrying each priority-policy spelling (`none`,
    `overflow`, `pinned_client`, `prioritized`) and an unknown spelling;
  - minimal configs carrying absent, zero and wrong-typed forms of
    `priority_timeout`; absent and wrong-typed forms of `pause_until`,
    `priority_groups` and `priority_policy`; and a minimal config carrying
    only a name;
  - a fresh loopback broker started by
    `examples/jetstream-admin/scripts/test.sh AD15` with the default
    invocation `nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store"`, stream
    `AD15_STREAM` over `subjects: ["ad15.>"]` created through
    `Admin.Client.createStream`, and consumers `AD15_PIN`, `AD15_OVER`,
    `AD15_PLAIN`, `AD15_NONE`, `AD15_PUSH`, `AD15_GROUP` and `AD15_NOGROUP`
    submitted through `Admin.Client.createConsumer` from the literal configs
    below. `AD15_PIN` carries `pause_until:
    "2099-01-01T00:00:00Z"`, `priority_groups: ["workers"]`,
    `priority_policy: "pinned_client"`; `AD15_OVER` carries
    `priority_groups: ["overflow-group"]`, `priority_policy: "overflow"` and
    no `priority_timeout`; `AD15_PLAIN` is an ordinary explicit-ack pull
    consumer (no priority or pause fields); `AD15_NONE` carries
    `priority_groups: ["workers"]` with `priority_policy: "none"`;
    `AD15_PUSH` carries `deliver_subject: "deliver.ad15.push"`,
    `priority_groups: ["workers"]` with `priority_policy: "overflow"`;
    `AD15_GROUP` carries `priority_groups: ["bad group!"]` with
    `priority_policy: "overflow"`; `AD15_NOGROUP` carries
    `priority_policy: "overflow"` with no groups. Fixed timestamps only:
    `"2099-01-01T00:00:00Z"` is the pause deadline and is read back from the
    config JSON.
- **When:** one config round-trip invocation decodes each JSON document
  through `ConsumerConfig.ofJsonString?` and re-encodes it through
  `Lean.toJson`; after that passes, one live invocation creates the stream and
  the three success consumers through `Admin.Client.createStream` and
  `Admin.Client.createConsumer`, reads each through `Admin.Client.infoConsumer`
  and `Lean.toJson info.config`, pauses and resumes `AD15_PLAIN` through
  `Admin.Client.pauseConsumer` and `Admin.Client.resumeConsumer`, and runs
  the four create refusals through `Admin.Client.createConsumer` beside the
  same-run success controls.
- **Then:** the re-encoded full config is a JSON object whose parsed members
  bind `pause_until` to `"2099-01-01T00:00:00Z"`, `priority_groups` to
  `["workers","auditors"]`, `priority_policy` to `"pinned_client"` and
  `priority_timeout` to `120000000000`, while the existing controls (`name`,
  `durable_name`, `ack_policy`, `deliver_policy`, `replay_policy`,
  `flow_control`, `max_batch`) stay unchanged and the unknown `description`
  member is absent from the re-encoding. Each of the four accepted
  `priority_policy` spellings decodes and re-encodes under its exact spelling;
  an unknown spelling is refused. Absent or zero `priority_timeout`
  re-encodes with `priority_timeout` absent; a minimal config writes
  `priority_policy: "none"` and omits `pause_until`, `priority_groups` and
  `priority_timeout`. The non-string and `null` `pause_until` forms, the
  non-array/`null`/non-string-element/`null`-element `priority_groups` forms,
  the non-string/`null`/unknown `priority_policy` forms, and the
  negative/fractional/non-number/`null` `priority_timeout` forms are each
  refused by the decoder beside accepted counterparts decoded by the same
  decoder in the same run. The same-run control decodes and re-encodes the
  existing config members unchanged and ignores `description`; a failed
  relation reports the control result (`same-run control passed: true`) with
  the expected and observed values. Live, `infoConsumer` for `AD15_PIN` is
  `.ok info` with `info.paused == true`, `info.pause_remaining = some ns`
  (`ns > 0`), and parsed `Lean.toJson info.config` binding `pause_until ==
  "2099-01-01T00:00:00Z"`, `priority_groups == ["workers"]`,
  `priority_policy == "pinned_client"` and `priority_timeout == 120000000000`
  (the server's two-minute default for `pinned_client`). `infoConsumer` for
  `AD15_OVER` binds `priority_groups == ["overflow-group"]`,
  `priority_policy == "overflow"` and no `priority_timeout` member.
  `pauseConsumer client "AD15_STREAM" "AD15_PLAIN" "2099-01-01T00:00:00Z"`
  returns `.ok response` with `paused == true` and `pause_until ==
  "2099-01-01T00:00:00Z"`, and the following `infoConsumer` has `paused ==
  true` and parsed config `pause_until == "2099-01-01T00:00:00Z"`;
  `resumeConsumer` returns `.ok` with `paused == false`, and the following
  `infoConsumer` has `paused == false`, `pause_remaining == none` and no
  `pause_until` member. The four refusal controls are each `.error
  (.apiError err)` beside the same-run success controls: `AD15_NONE` binds
  `code == 400`, `err_code == some 10196`, `description == some "consumer can
  not have priority groups when policy is none"`; `AD15_PUSH` binds `400`,
  `10178`, `"priority groups can not be used with push consumers"`;
  `AD15_GROUP` binds `400`, `10162`, `"Valid priority group name must match
  A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters"`; `AD15_NOGROUP`
  binds `400`, `10159`, `"Setting PriorityPolicy requires at least one
  PriorityGroup to be set"`. A malformed reply, transport failure, non-answer,
  wrong-typed member or any other API error is a setup failure or failed
  relation, not a claim of the stated outcome. A failed relation prints one
  `FAIL` line with expected and observed values and exits 1; a passing run
  prints one `PASS` line and exits 0.

**Why:** Consumer priority groups and `pause_until` are configuration members
that the public config model must preserve and normalize, and the broker's
contextual rules (group names, policy/group presence, push refusal) must
surface as typed API errors rather than being silently dropped or accepted;
the driver names no new Lean config field, inspects the members through the
public JSON boundary, and exercises create, info, pause and resume against the
loopback broker.

## Reachability

`red` at the pre-change revision `b482a31d9299f8aa197360857197609affe760f6`.

## Base observation at b482a31

At `b482a31d9299f8aa197360857197609affe760f6`,
`Nats/JetStream/Config/Consumer.lean` decodes only through `idle_heartbeat`:
`pause_until`, `priority_groups`, `priority_policy` and `priority_timeout` are
not modeled members and its `toJson` omits all four. The decoder skips those
unknown keys, so an unknown `priority_policy` spelling and wrong-typed or
`null` values for the four members are accepted instead of refused. The
public JSON and administration boundary exists at the same revision under the
same names (`ConsumerConfig.ofJsonString?`, `Lean.toJson`,
`Admin.Client.createStream`/`createConsumer`/`infoConsumer`/`pauseConsumer`/
`resumeConsumer`), so the driver compiles unchanged against an isolated
archive of that revision (`git archive
b482a31d9299f8aa197360857197609affe760f6 | tar -x -C <fresh temp dir outside
the repository>`) and reaches its own assertions: the same-run control passes
(existing members round-trip and `description` is ignored), and the first
re-encoded member assertion fails because `pause_until` (and the other three
members) is absent from the re-encoded JSON. The live assertions would fail
for the same dropped members and missing broker refusals; the refusal
controls are reached only after the pure and live success assertions.

## Expected failure

Exit status 1, one `FAIL` line from the driver's own assertion naming the
expected re-encoded member value, the observed re-encoded config and the
passing same-run control. There is no compile or connection/setup failure: the
driver builds and runs against the isolated base archive, the broker starts,
and the failure is an assertion red rather than a scaffolding error.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD15

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the pinned-client default timeout, the
pause/resume config round-trip and the four typed refusal codes and
descriptions — are scoped to that observed version. A passing invocation
prints one `PASS` line and exits `0`; a failed relation prints `FAIL` with the
expected and observed values and exits `1`.
