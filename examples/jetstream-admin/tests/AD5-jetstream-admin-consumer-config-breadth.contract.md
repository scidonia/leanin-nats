# AD5: Consumer configuration breadth round-trips through the public config JSON and the administration client

- **Actor:** a Lean application using the public
  `Nats.JetStream.ConsumerConfig` JSON surface (`ofJsonString?`,
  `Lean.toJson`) and the public `Nats.JetStream.Admin.Client` through the AD5
  scenario driver.
- **Boundary:** the public consumer (and prerequisite stream) config JSON
  decode/encode, and the public `createConsumer` and `infoConsumer` operations
  (with `createStream` for the prerequisite stream) over the loopback
  JetStream broker. The broker's own `CONSUMER.INFO` answer, read through the
  leaf `Api.Consumer.InfoRequest` builder on the same loopback connection, is
  the state observer for the created consumers; the creation and inspection
  actions stay the public administration client's.
- **Given:** a server-shaped consumer config JSON carrying every modeled #61
  member — `backoff: [1000000000, 2000000000]`,
  `filter_subjects: ["ad5.orders.created", "ad5.orders.updated"]`,
  `max_batch: 50`, `flow_control: true`, `idle_heartbeat: 1000000000` —
  alongside the existing controls `name`/`durable_name` (`AD5_FULL`),
  `ack_policy: "explicit"`, `deliver_policy: "all"`,
  `replay_policy: "instant"` and `max_ack_pending: 10`; a minimal config
  carrying `ack_policy: "flow_control"`; a minimal config carrying
  `deliver_policy: "last_per_subject"`; the server's compatibility
  `deliver_policy: "undefined"` spelling as a refusal control; a default
  config carrying only `name: "AD5_DEFAULT"`; and a fresh broker where the
  stream `AD5_STREAM` (`subjects: ["ad5.>"]`) is created through
  `createStream` and the three live consumers are created through
  `createConsumer`:
  - `AD5_MULTI` (pull):
    `{"name":"AD5_MULTI","durable_name":"AD5_MULTI","ack_policy":"explicit","deliver_policy":"all","replay_policy":"instant","filter_subjects":["ad5.orders.created","ad5.orders.updated"],"backoff":[1000000000,2000000000],"max_batch":50}`;
  - `AD5_LAST` (pull):
    `{"name":"AD5_LAST","durable_name":"AD5_LAST","ack_policy":"explicit","deliver_policy":"last_per_subject","replay_policy":"instant","filter_subject":"ad5.keep.>"}`
    (no `opt_start_seq`/`opt_start_time`, which the server requires for
    `last_per_subject`);
  - `AD5_FLOW` (push):
    `{"name":"AD5_FLOW","durable_name":"AD5_FLOW","ack_policy":"flow_control","deliver_policy":"all","replay_policy":"instant","filter_subject":"ad5.fc.>","deliver_subject":"deliver.ad5.fc","flow_control":true,"idle_heartbeat":1000000000,"max_ack_pending":10}`
    (the server requires the push deliver subject, `flow_control: true`, a
    1 s heartbeat, a positive `max_ack_pending`, zero `ack_wait`, no backoff
    and `max_deliver <= 0` for the flow-control acknowledgement policy; the
    deliver subject is outside the stream's `ad5.>` subjects because the
    server refuses a deliver subject that matches the stream as a cycle).
- **When:** one config round-trip invocation decodes each JSON document
  through `ConsumerConfig.ofJsonString?` and re-encodes it through
  `Lean.toJson`; after that passes, one live invocation creates the stream
  and the three consumers through `Admin.Client.createStream` and
  `Admin.Client.createConsumer`, and reads each consumer through the leaf
  `CONSUMER.INFO` observer and `Admin.Client.infoConsumer`.
- **Then:** the re-encoded full config is a JSON object whose parsed members
  bind each #61 key to its exact parsed input value — `backoff`,
  `filter_subjects`, `max_batch`, `flow_control` and `idle_heartbeat` — while
  the same-run controls `name`, `durable_name`, `ack_policy`, `deliver_policy`,
  `replay_policy` and `max_ack_pending` are preserved, the nonempty array
  members are emitted, the absent optional members (`opt_start_seq`,
  `opt_start_time`, `ack_wait`, `max_deliver`, `filter_subject`,
  `deliver_subject`, `deliver_group`, `max_waiting`) are omitted, and
  `flow_control` is written as a parsed JSON boolean. The `flow_control`
  policy config decodes and re-encodes `ack_policy: "flow_control"` with the
  default `deliver_policy: "all"`, `replay_policy: "instant"` and
  `flow_control: false`; the `last_per_subject` config decodes and re-encodes
  `deliver_policy: "last_per_subject"` with the default `ack_policy: "none"`,
  `replay_policy: "instant"` and `flow_control: false`; the `undefined`
  delivery policy remains refused. The default config encodes
  `flow_control: false` and omits `backoff`, `filter_subjects`, `max_batch`
  and `idle_heartbeat`. On the broker, both the leaf `CONSUMER.INFO` answer
  and `infoConsumer` report a config binding `AD5_MULTI`'s
  `name`/`durable_name`, `ack_policy`, `deliver_policy`, `replay_policy`,
  `backoff` as the exact two-element schedule, `filter_subjects` as the exact
  two-element array and `max_batch` as `50`; `AD5_LAST`'s
  `name`/`durable_name`, `ack_policy`, `deliver_policy: "last_per_subject"`
  and `filter_subject: "ad5.keep.>"`; and `AD5_FLOW`'s
  `name`/`durable_name`, `ack_policy: "flow_control"`, `deliver_policy`,
  `replay_policy`, `filter_subject`, `deliver_subject`, `flow_control: true`,
  `idle_heartbeat: 1000000000` and `max_ack_pending: 10`, to those exact
  submitted values. Each failed relation prints one `FAIL` line naming the
  member and printing the expected value and the observed re-encoded config;
  the parsed members, not printed tokens, decide every relation.

**Why:** This covers the consumer configuration members and policy spellings
added for #61 end to end: the public JSON round trip through the typed
record, the new policy values with their defaults and the preserved refusal of
`undefined`, and live create/inspect round trips through the transport-neutral
administration client on a real broker for multiple filter subjects with a
backoff schedule and batch limit, `last_per_subject`, and a flow-control push
consumer.

## Fixture

`JetStreamAdminAD5Contract.lean` is the scenario driver, run from the
`examples/jetstream-admin` package. It builds every fixture config only
through the public JSON boundary (`ConsumerConfig.ofJsonString?`,
`StreamConfig.ofJsonString?` and `Lean.toJson`) and sends the live fixtures
through the public `Admin.Client`; it names no #61 config field, so the same
driver compiles against the pre-change API. The JSON round-trip assertions
run before the driver connects to any broker: they parse the emitted JSON text
and compare its members structurally with the parsed input values, so a
missing, changed, or refused member fails on the driver's own assertion
rather than on a broker reply. The full round trip checks the existing
controls first and then the #61 members, and the policy and default-config
checks bind their parsed members to the expected JSON with the policy
defaults; the `undefined` spelling is asserted refused.

The live phase reads each created consumer through the leaf
`Api.Consumer.Info` request on the same connection and through
`Admin.Client.infoConsumer`, then re-encodes the decoded `ConsumerConfig`
through `Lean.toJson` and binds only the #61 members that consumer exists to
exercise and their controls to the submitted fixture values. The server
derives and defaults other config members (for example `ack_wait` from
`backoff[0]`, and the other limits) and may annotate the returned config with
its own members; those are not the #61 members under test, the decoder skips
unmodeled members, and the re-encoded config contains only the modeled
members, so only the named #61 members and controls are asserted.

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

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD5

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the consumer configuration claims are scoped to that observed
server version. A passing invocation prints one `PASS` line and exits `0`. A
first failed relation prints `FAIL` with the expected and observed values and
exits `1`.
