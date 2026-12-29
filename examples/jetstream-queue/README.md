# JetStream queue

A worker over a durable, explicit-acknowledgement JetStream push consumer, and
a live scenario showing that a consumer's `deliver_group` reaches the
subscription which serves it.

The example ships one executable, `jetstream-queue-worker`, and no client
program. The grouped workers and the publisher are supplied by the JQ1 driver,
[`JetStreamQueueJQ1Contract.lean`](JetStreamQueueJQ1Contract.lean), which drives
the public `Nats.JetStream.Runtime.Push.run` directly. The advertised worker run
is ungrouped: it takes a port and subscribes on the delivery subject without a
queue group.

## The executable

| executable | what it does |
| --- | --- |
| `jetstream-queue-worker [port]` | ensures the `QUEUE` stream and its durable push consumer, then serves push deliveries until stopped |

The port defaults to `4222` and the broker is reached over the LeanIn transport
at `127.0.0.1`. The startup line names the stream, the consumer, the delivery
subject and the subscription mode; a connection, administration or push-loop
failure is reported on stderr and exits `1`.

The package is its own Lake package, requiring the core at `../..` and the
LeanIn transport at `../../packages/transport-leanin`
([`lakefile.toml`](lakefile.toml)). Its default target is the
`jetstream-queue-worker` executable; the scenario driver is a native non-default
target built by its script.

## One stream, one durable push consumer

The stream is `QUEUE`, with subject `queue.work`, limits retention, file
storage, one replica, and no count, size, age or message-size limit
(`queueStream` in [`JetStreamQueueWorker.lean`](JetStreamQueueWorker.lean)). The
durable consumer `queue-worker` filters `queue.work`, names the delivery subject
`queue.deliver`, uses the `all` delivery policy and explicit acknowledgements,
and names the server's 30-second default acknowledgement wait. The delivery
subject is outside the stream's subjects, so a delivery is not stored as new
work.

Acknowledging a delivery settles the consumer's pending and redelivery state;
it does not delete the stored message, which remains in the stream and subject
to the stream's limits. The stream and the consumer are file-backed, so they
live as long as the broker's store directory.

The worker ensures both before serving: `STREAM.INFO` and `CONSUMER.INFO`
decide, and only the server's 404 creates. A store that already holds the
consumer reuses its definition — including its group — rather than replacing
it, so a fresh store is what starts over after changing the group.

## What a delivery does

The handler reports the delivery's payload on stdout as `handled <payload>` and
flushes the output before returning `.ack`. A payload that is not UTF-8 text is
reported as `<N non-text bytes>` instead of being refused: this example claims
nothing about the payload's shape. The runtime then publishes exactly one
`+ACK` on the delivery's own raw acknowledgement reply.

## The grouped route

The runtime carries the group in the runtime configuration and subscription
operation: `Push.Config` has a `deliverGroup`, `Push.Ops` has a
`subscribeWithQueue` whose default ignores the group and delegates to
`subscribe`, and `Push.run` calls `subscribeWithQueue`. A transport that can
join a group overrides it; the LeanIn transport's `Client.subscribe` takes an
optional queue-group argument and puts the group in its `SUB`, and this
example's bridge exposes `Client.subscribeWithQueue` over it
([`NatsTransport/LeanIn/Client.lean`](../../packages/transport-leanin/NatsTransport/LeanIn/Client.lean)).
The JQ1 driver builds its `Push.Config` from a consumer that names
`deliver_group = some "s2-workers"` and supplies its own fresh `Push.Ops` literal
that sets both subscription routes through the LeanIn client; it is the direct
`Push.run` route that JQ1 verifies.

Only that direct route is the example's grouped claim. The
`ConsumerConfig`-to-runtime mapping in
[`JetStreamQueueTransport.lean`](JetStreamQueueTransport.lean)
(`pushConfigOf`, `pushOps`) and the worker's optional second argument, which
sets the consumer's `deliver_group`, are implemented but are not independently
supported or verified by JQ1. Grouped non-explicit policies are refused typed
before transport: the Service binding refuses a grouped `.all`, `.none` or
`.flowControl` binding as `.invalidConfiguration "a grouped service requires
explicit acknowledgement"`, and `Push.run` refuses a grouped non-explicit
consumer as `.handler "invalid Push config: a grouped push consumer requires
explicit acknowledgement"`; JSB3 pins both with a grouped explicit control and
no refused subscription. The flow runtime is not used by this example: its
ordered delivery, flow control and drain are outside JQ1, it inherits Push's
grouped non-explicit refusal, and no grouped behavior is claimed for it beyond
that refusal.

## The transport mapping

`deliveryConfig` maps a `ConsumerConfig` onto the push runtime: the
acknowledgement policy, the acknowledgement wait, `max_deliver` and
`max_ack_pending`. The wire `ack_wait` is nanoseconds while the runtime reads
milliseconds, so a positive wait is rounded up to the next millisecond and an
absent wait leaves the server's 30-second default; a `-1` or omitted delivery
bound is unlimited (`none`). `pushConfigOf` reports a consumer without a
`deliver_subject` rather than serving it, because such a consumer is pull-based
and has nothing to subscribe. `acknowledgementBody` publishes `+ACK` for `.ack`,
`-NAK` for `.nak`, `+WPI` for `.working` and `+TERM` for `.term` on the
delivery's exact acknowledgement subject. `pushOps` supplies those operations,
with `subscribe` for no group and `subscribeWithQueue` for a named one.

## The JQ1 scenario

`scripts/test.sh` runs the only scenario, JQ1. It needs two brokers: the grouped
phase's consumer names a queue group and the control phase's names none, while a
durable consumer's existing definition is reused once it exists. Each phase
therefore gets its own fresh `nats-server` with its own temporary store,
kernel-chosen loopback port and captured `-DV` protocol trace. Both brokers are
started before the driver runs, and both are stopped and reaped by the exit
trap, which also removes the stores and traces. `-DV` adds the trace and changes
no broker behavior.

The harness builds the native `jetstream-queue-jq1-contract` driver in this
example's Lake package and runs it there.

From the repository root:

```bash
nix develop -c bash examples/jetstream-queue/scripts/test.sh JQ1
```

No argument selects JQ1; any other selector exits `2`. A run prints the
observed `nats-server` version and one line per phase, and exits `0` only when
both phases pass; otherwise it prints `FAIL` with the observed counts and each
failed relation and exits `1`. A setup failure — the broker, the administration
exchanges, the traced `SUB`, the post-subscribe flush, or the batch publication
— is reported as that phase's failure rather than as a failed assertion.

A passing run shows, for the grouped phase, that the traced `SUB` records on the
two worker connections name `queue.deliver` with the exact queue field
`s2-workers`; the control phase's single record names no queue field and is
evaluated first, so its affirmative result stands whatever the grouped phase
reports. In each phase, for every published payload, the trace shows exactly one
broker delivery on exactly one worker connection with the payload as its
complete body and a raw `$JS.ACK` reply that decodes to stream `QUEUE` and
consumer `queue-worker`; exactly one handler invocation records that payload
from that same worker with the delivery's raw reply; and exactly one inbound
`PUB` with the complete body `+ACK` appears on that delivery's exact raw reply
subject from that same connection. Readiness is the traced `SUB` plus a
successful post-subscribe flush, never the worker's startup output and never the
queue field.

The contract document is
[`tests/JQ1-jetstream-queue-grouped-explicit-ack.contract.md`](tests/JQ1-jetstream-queue-grouped-explicit-ack.contract.md).
The observations are scoped to the local `nats-server` build the harness prints
— the verified runs used `nats-server: v2.15.3` — with JetStream enabled, one
replica and a temporary store; they are not delivery guarantees, and no
redelivery, breach or hang rates are measured.

## Running it by hand

The commands run from the repository root unless a step says otherwise, and
they expect the flake's shell, which supplies `nats-server`. Start a JetStream
broker with a store directory of its own:

```bash
store="$(mktemp -d)/jetstream-queue-store"
mkdir -p "$store"
nix develop -c nats-server -a 127.0.0.1 -js -sd "$store"
```

Leave it running. Build the package from its own directory, then start the
worker on a second terminal:

```bash
cd examples/jetstream-queue
nix develop ../.. -c lake build
nix develop ../.. -c ./.lake/build/bin/jetstream-queue-worker
```

Publish work on `queue.work` with any JetStream-enabled client; the worker
prints `handled <payload>` for each delivery and acknowledges it. The broker
must be `127.0.0.1`, and the worker's only advertised argument is the port.

## See also

- [`JetStreamQueueWorker.lean`](JetStreamQueueWorker.lean) for the stream and
  consumer configurations, the ensure exchanges, the handler and the
  `Push.run` call site.
- [`JetStreamQueueTransport.lean`](JetStreamQueueTransport.lean) for the
  consumer-to-runtime mapping, the settlement bodies and the LeanIn operations.
- [`JetStreamQueueWorkerMain.lean`](JetStreamQueueWorkerMain.lean) for the
  executable's entry point.
- [`scripts/test.sh`](scripts/test.sh) for the JQ1 harness, its two brokers and
  the driver's native build-and-run step.
- [`../jetstream-service/README.md`](../jetstream-service/README.md) for the
  flow and pull runtimes and the service-shaped example over the same stream
  and consumer administration.
- [`../../Nats/JetStream/Runtime/Push.lean`](../../Nats/JetStream/Runtime/Push.lean)
  for `Push.Config`, `Push.Ops`, the handler outcomes and the push loop.
