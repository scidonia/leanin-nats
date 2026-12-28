# JetStream push window

A caller running a JetStream push consumer through
`Nats.JetStream.Runtime.Push.run` with a finite `maxInFlight` window, and two
scenarios that state what the window bounds, what an omitted window means, and
that a zero window is refused before subscribing.

The example ships no client program. Its default target is the native driver
`jetstream-push-window-contract`, whose root module is
`JetStreamPushWindowContract`; [`JetStreamPushWindowContract.lean`](JetStreamPushWindowContract.lean)
constructs each `Push.Config`, supplies the handler and, for the fake-transport
scenario, its own `Push.Ops`, then drives the public `Push.run` directly.

## The package

The package is its own Lake package, requiring the core at `../..` and the
LeanIn transport at `../../packages/transport-leanin`
([`lakefile.toml`](lakefile.toml)). Its default target is the native
`jetstream-push-window-contract` driver: the live selector runs the built
binary, while the transport-free `PW1-CAP` mode keeps the interpreter runner.
The package imports published modules only.

## The window

`Push.Config.maxInFlight : Option Nat` defaults to `none`
([`Nats/JetStream/Runtime/Push.lean`](../../Nats/JetStream/Runtime/Push.lean)).
`none` is unbounded and keeps the earlier behavior: every accepted delivery is
dispatched as soon as it is read, and each settlement is published when its
handler completes, so settlements may follow handler-completion order. A finite
`some n` takes a handler slot before dispatching and holds the next delivery
until a slot frees, so at most `n` handler invocations run at once. It bounds
executing handler invocations, not the deliveries the loop reads or holds. A
bounded run publishes every settlement — the explicit acknowledgement, the
failure negative acknowledgement, `.term`, `working`, cumulative `.all`
acknowledgements once the completion frontier allows them, and deferred retries
— in consumer-delivery order, so a slow earlier handler does not let a later
delivery settle first. A finite window must be positive: `some 0` is refused
before subscribing, as `.handler` with `invalid Push config: maxInFlight must
be positive`. The same pre-subscription validation refuses a grouped
non-explicit consumer, a `.none` consumer with a finite `maxAckPending`, and an
`.all` or `.flowControl` consumer with a finite `maxAckPending`.

## The scenarios

[`scripts/test.sh`](scripts/test.sh) takes an optional selector; no argument
runs `PW1`, and any other selector exits `2`. The harness builds the package
first: the live selector runs the built native driver, and `PW1-CAP` runs the
driver through `lake env lean --run`.

| selector | broker | what it observes |
| --- | --- | --- |
| `PW1` (default) | one real `nats-server` with JetStream | settlement order under a cap of two, the omitted default and its unbounded burst, and a zero window refused |
| `PW1-CAP` | none | the finite window holding handler concurrency at two, over a fake transport |

### PW1: order, default and zero

The harness starts one `nats-server -js` with a temporary store and a `-DV`
protocol trace, taking the client port from the server's own readiness line so
the kernel chooses it. `-DV` adds the trace and changes no broker behavior; the
broker, the store and the trace are removed by the exit trap. The order and
default cases ensure their own stream and durable explicit-ack push consumer
through `STREAM.INFO` and `CONSUMER.INFO`, creating only on the server's 404,
so no case reuses another's state; the zero case's two subjects have no
consumer, so its control's `SUB` is the subscription the run itself makes.
Every case supplies its own `Push.Ops` over the LeanIn client with the clock
fixed at zero so no acknowledgement wait expires. The handler wrapper records a
delivery-keyed `START` before the case's work and an `END` in a `finally`, so a
handler that raises still releases its active count.

- **order** — `maxInFlight = some 2` over three deliveries on one stream. The
  first delivery's handler is held, the second acknowledges, and the third
  raises. The runtime records the failure and withdraws the subscription; the
  held handler is released only after that withdrawal. The trace shows exactly
  one `+ACK` on the first delivery's exact raw reply, exactly one `+ACK` on the
  second's and exactly one `-NAK` on the third's, in that delivery order, with
  the deliveries' consumer sequences increasing in the same order; the run
  result is the successor's handler failure carrying its own caught-exception
  text.
- **default** — a `Push.Config` record literal that omits `maxInFlight`; the
  config the run actually received carries `none`. Its six-delivery burst gates
  every handler, opens the gate once every published delivery's handler has
  started, and peaks above two concurrent handler invocations while every
  payload starts and ends exactly once; the run completes cleanly. This case
  states the default and its unbounded concurrency, and makes no finite-cap
  peak assertion.
- **zero** — a positive-config control runs with `some 1` on its own delivery
  subject, and the trace detector finds its `SUB`; then `some 0` on a second
  subject returns `.error (.handler "invalid Push config: maxInFlight must be
  positive")`, and the trace records no `SUB` on that subject. The control's
  `SUB` is what makes the absent one meaningful: the same detector is shown to
  find a subscription.

### PW1-CAP: the fake transport

`PW1-CAP` starts no broker and reads no trace. The driver drives the public
`Push.run` over a caller-supplied fake `Push.Ops` whose `next` serves six
scripted deliveries with valid version-1 acknowledgement replies; the
subscription, settlement operations and clock are fixed by the caller. One
invocation runs two phases:

- **control** — `maxInFlight = none`, first, over its own fake input and
  handlers and with the same delivery-3 gate as the capped run. It positively
  produces the third handler `START` and the fourth-read entrance with zero
  handler `END`s, so the detectors used on the capped run are shown to see the
  behavior a run without the window would show.
- **capped** — `some 2` with the first two handlers gated. The fake `next`
  withholds delivery 3 until both first-two handler `START`s are recorded; the
  run then reads delivery 3. Once that read is confirmed and the first two
  handlers are active, a 1000 ms monotonic observation shows no further
  handler `START` and no fourth read while the gate stays closed. The cleanup
  then marks the release, opens the gate, closes the fake input and joins the
  run; the post-release fourth-read entrance must find an `END` already
  recorded.

After both runs join, each of the six payloads has exactly one `START` and one
`END`, the read log holds the six payloads in order at positions 0 through 5,
both runs return `ok ()`, and the capped run's peak concurrent handler
invocations over its whole sequence is at most two.

The cap is evidenced here, not by `PW1`. The peak bound is a green check taken
only on the fixed path — bounded absence plus a post-release fourth-read
entrance that already saw an `END` — so it is not evidence on its own. A run
without the window is identified by a pre-release third handler `START`
observed with more than two handler invocations active; an early fourth-read
entrance without that over-limit `START` is reported as no valid red, not as a
cap assertion.

## The contract document

The contract is
[`tests/PW1-jetstream-push-window.contract.md`](tests/PW1-jetstream-push-window.contract.md).
Its observations are scoped to the local `nats-server` build the harness prints
— the recorded run used `nats-server v2.15.3` — with JetStream enabled, a
temporary store and one replica, and a fresh stream and consumer per case. They
are not delivery guarantees, and no redelivery, breach or hang rates are
measured.

## Running it

From the repository root:

```bash
nix develop -c bash examples/jetstream-push-window/scripts/test.sh
nix develop -c bash examples/jetstream-push-window/scripts/test.sh PW1-CAP
```

A run prints the observed `nats-server` version for the live selector, a
`PASS` or `FAIL` line per live case or one for the cap phase, each with its
observed values and any problem found, and the selector's own property line.
The selector exits `0` only when every check holds; otherwise it prints `FAIL`
and exits `1`. A setup failure — the administration exchanges, the
subscription, the post-subscribe flush, the publication, or the fake input's
bounded delivery-3 wait — is reported as that case's failure rather than as a
failed relation. The driver is required: a run without it fails rather than
reporting a build-only success.

## Running it by hand

The harness is the supported route. To run the driver directly, start a fresh
JetStream broker with a store and protocol trace of its own from the repository
root, and wait for its readiness line:

```bash
root="$(mktemp -d)"
mkdir -p "$root/store"
nix develop -c nats-server -a 127.0.0.1 -p 4333 -js -DV -sd "$root/store" > "$root/broker.log" 2>&1 &
until grep -q "Server is ready" "$root/broker.log" 2>/dev/null; do sleep 0.1; done
```

Then, in the same shell, build the package and run the live selector with the
broker's port and trace path:

```bash
cd examples/jetstream-push-window
nix develop ../.. -c lake build
nix develop ../.. -c ./.lake/build/bin/jetstream-push-window-contract 4333 "$root/broker.log"
```

Use a fresh broker and a fresh trace for each run: a reused trace contains an
earlier run's records, and the zero case looks for the absence of a `SUB` in
the whole file. Stop the broker when the run finishes. The driver also reads
`NATS_JETSTREAM_PUSH_WINDOW_PORT` and `NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG`
when its two arguments are absent. The cap selector needs no broker:

```bash
cd examples/jetstream-push-window
nix develop ../.. -c lake env lean --run JetStreamPushWindowContract.lean --cap-only
```

## See also

- [`JetStreamPushWindowContract.lean`](JetStreamPushWindowContract.lean) for the
  cases, the configs and the fake transport.
- [`scripts/test.sh`](scripts/test.sh) for the selector handling and the broker
  lifecycle.
- [`../../Nats/JetStream/Runtime/Push.lean`](../../Nats/JetStream/Runtime/Push.lean)
  for `Push.Config`, `Push.Ops`, the window and the settlement order.
- [`../jetstream-queue/README.md`](../jetstream-queue/README.md) for a worker
  over an explicit-acknowledgement push consumer.
- [`../jetstream-service/README.md`](../jetstream-service/README.md) for the
  flow and pull runtimes over the same delivery engine.
