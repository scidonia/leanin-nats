# AD16: Typed consumer priority-group info state decodes and round-trips through the administration client

### AD16 — typed consumer priority-group info state

- **Actor:** a Lean application using the public
  `Nats.JetStream.Api.Consumer` typed surface (`PriorityGroupState`,
  `ConsumerInfo`, `ConsumerInfo.ofJson?`, `InfoResult.ofJsonString?`) and the
  public `Nats.JetStream.Admin.Client` operations (`createStream`,
  `createConsumer`, `infoConsumer`) through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD16Contract.lean`.
- **Boundary:** the typed `ConsumerInfo` decoder in
  `Nats/JetStream/Api/Consumer.lean` through `InfoResult.ofJsonString?` /
  `ConsumerInfo.ofJson?` and `PriorityGroupState.ofJson?`, driven with
  literal server-shaped `CONSUMER.INFO` JSON, and the public live
  `Admin.Client.infoConsumer` over the loopback broker's
  `$JS.API.CONSUMER.INFO.AD16_STREAM.AD16_CONSUMER` exchange reached through
  `examples/jetstream-admin/JetStreamAdminSupport.lean`; `createStream` and
  `createConsumer` are fixture setup only. The state observer is the typed
  `info.priority_groups` value on the returned `ConsumerInfo`. No fake broker,
  no external network, and no wall-clock assertion: the unpinned group's zero
  time is the fixed server serialization `"0001-01-01T00:00:00Z"`.
- **Given:** literal server-shaped `consumer_info_response` JSON documents:
  - a three-entry response carrying
    `priority_groups:[{"group":"g1","pinned_ts":"0001-01-01T00:00:00Z"},{"group":"g2","pinned_client_id":"client-9","pinned_ts":"2026-11-29T13:00:02Z"},{"group":"g3"}]`,
    with `paused: true` and `pause_remaining: 5000000000` and the existing
    `stream_name`/`name`/`created`/`config`/`delivered`/`ack_floor`/
    `num_ack_pending`/`num_redelivered`/`num_waiting`/`num_pending`/`ts`
    members;
  - the same response with `priority_groups` absent and with an empty
    `priority_groups: []`;
  - the same response with each wrong-typed or malformed `priority_groups`
    form: `null`, `"workers"`, `42`, `[1]`, `[{}]`,
    `[{"group":1}]`,
    `[{"group":"g1","pinned_client_id":1}]`,
    `[{"group":"g1","pinned_client_id":null}]`,
    `[{"group":"g1","pinned_ts":1}]` and
    `[{"group":"g1","pinned_ts":null}]`;
  - a fresh loopback broker started by
    `examples/jetstream-admin/scripts/test.sh AD16` with the default
    invocation `nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store"`, stream
    `AD16_STREAM` over `subjects: ["ad16.>"]`, and consumer `AD16_CONSUMER`
    created from config JSON `{"name":"AD16_CONSUMER","durable_name":
    "AD16_CONSUMER","ack_policy":"explicit","deliver_policy":"all",
    "priority_groups":["AD16_GROUP"],"priority_policy":"overflow"}` (no
    `deliver_subject`).
- **When:** one pure invocation decodes the literal `CONSUMER.INFO` JSON
  through `InfoResult.ofJsonString?` / `ConsumerInfo.ofJson?` (which decodes
  each group through `PriorityGroupState.ofJson?`) and inspects
  `priority_groups` and the preserved fields; then one live invocation creates
  the stream and consumer through `Admin.Client.createStream` and
  `Admin.Client.createConsumer` and reads the consumer through
  `Admin.Client.infoConsumer`.
- **Then:** the three-entry response decodes to the exact `Array
  PriorityGroupState`
  `#[{ group := "g1", pinned_client_id := none, pinned_ts := some "0001-01-01T00:00:00Z" }, { group := "g2", pinned_client_id := some "client-9", pinned_ts := some "2026-11-29T13:00:02Z" }, { group := "g3", pinned_client_id := none, pinned_ts := none }]`,
  while the existing `ConsumerInfo` fields bind unchanged (`stream_name ==
  "AD16_STREAM"`, `name == "AD16_CONSUMER"`, `ts == "2026-11-29T13:00:01Z"`,
  `num_pending == 0`, `paused == true`, `pause_remaining == some
  5000000000`). An absent `priority_groups` member decodes to `#[]` and a
  present `[]` decodes to `#[]`. Each wrong-typed or malformed form is refused
  as a decoder error (returning `Except.error`, not a default) beside a valid
  counterpart accepted by the same decoder in the same run (one group with
  `pinned_client_id: "client-9"` and `pinned_ts: "2026-11-29T13:00:02Z"`).
  The same-run detector control decodes its known-present fields
  (`stream_name`, `name`, `paused: true`, `pause_remaining: 5000000000`)
  through the same decoder path; a failed relation reports the control result
  (`same-run detector control passed: true`) with the expected and observed
  values. Live, `infoConsumer client "AD16_STREAM" "AD16_CONSUMER"` returns
  `.ok info` whose `info.priority_groups` is exactly `#[{ group :=
  "AD16_GROUP", pinned_client_id := none, pinned_ts := some
  "0001-01-01T00:00:00Z" }]`, with `info.paused == false` and
  `info.pause_remaining == none` controlling the same info decoder. Other
  modeled fields of the live response are setup state and not asserted beyond
  these. A malformed reply, transport failure or non-answer on a success read
  is a setup failure, not a claim of the stated outcome. A failed relation
  prints one `FAIL` line with expected and observed values and exits 1; a
  passing run prints one `PASS` line and exits 0.

**Why:** The server reports consumer priority-group state as a typed array on
`CONSUMER.INFO`; the public typed surface must expose it as
`Array PriorityGroupState` with strict decoding, absent-as-empty
normalization and refusal of malformed entries, and the live administration
client must surface the server's unpinned-group state unchanged.

## Reachability

`new surface` at the pre-change revision
`b482a31d9299f8aa197360857197609affe760f6`.

## Base observation at b482a31

No pre-fix assertion run exists and no reconstructed cut or waiver is staged:
the intended external boundary is the typed
`ConsumerInfo.priority_groups` / `PriorityGroupState` surface, which is
genuinely absent at `b482a31d9299f8aa197360857197609affe760f6` under any
name.

- **Absence evidence.** On the base tree:
  - `Nats/JetStream/Api/Consumer.lean` has no typed `priority_groups` field on
    `ConsumerInfo` (its structure at base lines 478–508 ends at `paused` and
    `pause_remaining`) and no `PriorityGroupState` structure or decoder;
    `ConsumerInfo.ofJson?` at base lines 512–543 explicitly ignores
    `priority_groups` and accepts a wrong-typed `priority_groups` rather than
    refusing it:

        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Api/Consumer.lean | grep -nE 'priority_groups[[:space:]]*:'
        # exit 1, no output
        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Api/Consumer.lean | grep -nE 'structure PriorityGroupState'
        # exit 1, no output

  - The base module documentation (lines 45–52, including lines 49–50) states
    that the configuration's own `pause_until` member stays unmodeled and
    lists `priority_groups` among the unmodeled consumer-description members.
  - A Lean source naming `info.priority_groups` or `PriorityGroupState` cannot
    elaborate at that revision; a base build attempt fails at elaboration, not
    as an assertion red, and no red is recorded.
- **Equivalent-exposure check under another name.** The public
  `Nats.JetStream.Api.Consumer` surface at base has no priority-group field,
  type, accessor or raw JSON escape hatch: `ConsumerInfo` carries no extra or
  raw JSON member, and `Admin.Client.infoConsumer` returns only `ConsumerInfo`
  (`Nats/JetStream/Admin/Client.lean:419–431` at base). The intended typed
  external boundary is genuinely absent under any name, not merely renamed.
- **Detector-validity control (same detector, separate role).** The same
  declaration/field search over the same base file finds known-present sibling
  fields and structures:

        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Api/Consumer.lean | grep -nE 'paused[[:space:]]*:'
        # 503:  paused : Bool := false
        # 792:  paused : Bool
        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Api/Consumer.lean | grep -nE 'structure SequenceInfo'
        # 449:structure SequenceInfo where

  The same decoder accepts a `paused: true` / `pause_remaining: 5000000000`
  response in the driver's same-run detector control, and the same search
  detector matches the present `paused` field and `SequenceInfo` structure in
  the same file. These controls are distinct from the absence evidence and the
  equivalent-exposure check, and the run uses no cut and no waiver.

## Expected failure

Not applicable: this is a `new surface` contract with no assertion-level
pre-fix run; the base observation above replaces it. The driver compiles and
runs on the tree that models `PriorityGroupState` and must be pinned passing
with one `PASS` line and exit `0` against the final bytes.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD16

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claim — the unpinned consumer reporting its group with
`pinned_ts: "0001-01-01T00:00:00Z"` and no `pinned_client_id` — is scoped to
that observed version. A passing invocation prints one `PASS` line and exits
`0`; a failed relation prints `FAIL` with the expected and observed values and
exits `1`.
