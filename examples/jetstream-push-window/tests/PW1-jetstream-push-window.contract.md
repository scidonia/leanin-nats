# The push window holds deliveries beyond a finite cap, settles a capped run in consumer-delivery order, defaults to unbounded, and refuses a zero window

## PW1

- **Actor:** an application caller configuring a JetStream push consumer and
  running it through `Nats.JetStream.Runtime.Push.run` with the LeanIn
  transport's `Push.Ops` against a real local `nats-server` JetStream process.
- **Boundary:** the public `Push.run` caller surface: the `Push.Config` the
  caller constructs, the caller-supplied handler's delivery-keyed
  `START`/`END` events, the broker's verbose protocol trace, and the run
  result.
- **Given:** one fresh broker with a temporary store and fresh
  stream/consumer state per case.  A capped order run uses
  `maxInFlight = some 2` and three deliveries on one stream; a default run
  publishes six deliveries against a `Push.Config` whose record literal omits
  `maxInFlight`; a zero run uses `some 0` on a distinct delivery subject, with
  a positive-config control on its own subject first.
- **When:** the caller runs `Push.run` once per case and publishes the case's
  deliveries after the run's real subscription and post-subscribe flush are
  established.
- **Then:**
  - **order** — the first delivery's handler is held, the second decides
    `.ack`, and the third raises; the held handler is released only after the
    runtime's own handler failure has withdrawn the subscription.  The trace
    records exactly one `+ACK` on the first delivery's exact raw
    acknowledgement reply, exactly one `+ACK` on the second's, and exactly one
    `-NAK` on the third's, in that order; the parsed consumer sequences
    increase in that same delivery order; and the run result is the handler
    failure carrying the successor's own caught-exception text.
  - **default** — the `Push.Config` actually passed to the run whose record
    literal omits `maxInFlight` carries `maxInFlight = none`; its live burst's
    peak concurrent handler invocations, computed from the delivery-keyed
    `START`/`END` events, exceeds the cap-sized threshold 2, while every
    published payload starts and ends exactly once.
  - **zero** — the positive-config control's `SUB` on its own distinct subject
    is found by the same trace detector; `Push.run` with
    `maxInFlight = some 0` on a second distinct delivery subject returns
    `.error (.handler "invalid Push config: maxInFlight must be positive")`,
    and the trace records no `SUB` on that subject.

### Why

A capped run must not let a slow earlier handler be overtaken: settlements are
published in the order the consumer delivered the deliveries, so the held
predecessor's acknowledgement precedes the later acceptance and the raising
successor's negative acknowledgement, each bound to the delivery's own raw
reply and consumer sequence rather than to completion order, aggregate counts,
or stream sequence.  The omitted field is the public default, so the value the
run actually used is what must read `none`, and its uncapped live concurrency
is what must exceed the cap-sized threshold.  A zero window cannot be run: it
is refused by the existing handler-failure surface before any subscription,
which the absent `SUB` and the affirmative positive-control `SUB` together
establish.

### Fixture

`JetStreamPushWindowContract.lean` is the driver.  It runs one isolated real
broker for the whole live selector; each case creates its own stream and
durable explicit-ack push consumer through `STREAM.INFO`/`CONSUMER.INFO`,
which decide and only create on the server's 404, so no case reuses another's
state.

Every case supplies its own `Push.Ops` literal: the LeanIn client's subscription,
reading, flushing and settlement, with `nowMs := pure 0` so no acknowledgement
wait expires.  The handler wrapper records a delivery-keyed `START` before the
case's work and an `END` in a `finally`, so a handler that raises still
releases its active count.  Readiness for publishing is the subscription the
caller's `subscribe` returned, a successful post-subscribe `Ops.flush`, and the
trace's `SUB` on the delivery subject.

The order case waits for the runtime's own failure withdrawal, which the
caller's `Ops.unsubscribe` observes, before releasing the held first handler;
it then waits for the three settlements and ends the caller-owned client.  A
settlement is bound to its delivery by the exact raw acknowledgement reply the
handler received, by the delivery row the trace records for that reply and
payload, and by the parsed `$JS.ACK` fields; consumer sequences label their
relative order, which may start above 1 and have gaps, and stream sequence is
never the order key.

The default case gates every handler and releases the gate once more than
the cap-sized threshold (`capLimit = 2`, so three) handler invocations are
concurrently active, so the unbounded run's observed peak exceeds the
cap-sized threshold 2 without needing more simultaneous gated handler tasks
than the shared Lean task pool can run; it then awaits every published
payload's `START` and `END` and the settlements to reach the broker before
ending the caller-owned client.  This selector makes no finite-cap peak
assertion.

The zero case first runs a positive-config `Push.run` on
`pw1.zero.control.deliver` until its traced `SUB` and flush establish that the
detector can find a subscription, then invokes `some 0` on
`pw1.zero.deliver`.  If that call subscribes instead of refusing, the driver
withdraws the captured subscription, confirms its traced `SUB`, and ends the
caller-owned client so the reading loop returns; it then reports the zero
relation as failed rather than waiting on a timeout.

`scripts/test.sh` starts `nats-server -a 127.0.0.1 -p -1 -js -DV -sd
<temporary store>`, builds the package, and passes the broker's port and the
trace path to the driver.  `-DV` adds the protocol trace and changes no broker
behavior; the store, trace and broker are removed by the script's exit trap.

### Running

From the repository root:

    nix develop -c bash examples/jetstream-push-window/scripts/test.sh PW1

The harness prints the observed `nats-server` version and the observations are
scoped to `nats-server: v2.15.3`.  A run prints one line per case (`order`,
`default`, `zero`), the observed values, and every problem the case's
assertions found, so one case's failure cannot stand in for another's.  The
overall `PASS` line and exit status `0` require all three cases to hold; a
failed case prints `FAIL` with its observed values and exits `1`.  A setup
failure — the administration exchanges, the subscription, the post-subscribe
flush, or the batch publication — is reported as that case's failure rather
than as a failed `Then` relation.

## PW1-CAP

- **Actor:** a caller driving the public `Nats.JetStream.Runtime.Push.run` over
  a caller-supplied fake `Push.Ops` backed by the six-item fixture of
  scripted deliveries.
- **Boundary:** the `Push.Config` passed to the run; the actual `Ops.next`
  read log and the fourth-read snapshot; the caller-supplied handler's
  delivery-keyed `START`/`END` events; and both joined run results.  There is
  no broker and no transport trace.
- **Given:** six scripted deliveries in order on one subject, each with a
  valid version-1 acknowledgement reply; `maxInFlight = some 2`; and handlers
  for the first two deliveries gated by a caller latch the observer never
  releases.  The caller-owned fake `Ops.next` does not return delivery 3 until
  both first-two handler `START` events have been recorded, and the first two
  handler gates remain closed through the observation, opened only by the
  unconditional outer cleanup.  The same invocation also runs a
  `maxInFlight = none` control over its own fake input and handlers, whose
  fake `Ops.next` applies the same delivery-3 gate.
- **When:** the capped run reads the burst, and its caller-owned fake
  `Ops.next` withholds delivery 3 until both first-two handler `START` events
  have been recorded; the observer starts only after the actual `Ops.next`
  read log confirms delivery 3 was returned, then observes for 1000 ms of
  monotonic time.  The control's fake input applies the same delivery-3 gate,
  and neither gate is opened by that fixture sequencing.
- **Then:** the actual `Ops.next` read log shows delivery 3 was returned; the
  first two handler invocations are active;
  during the 1000 ms window no handler `START` beyond the first two and no
  fourth-read entrance occur while the handler gate stays closed.  The fourth
  read publishes a synchronous entrance snapshot (the handler `END` count and
  the gate state) before its wait, and a separate outcome records whether the
  candidate third `START` became active before the gate release.  In the same
  invocation the `none` control runs first and, through the same detectors,
  positively shows the candidate third `START` before the release and the
  fourth-read entrance with zero handler `END`s.  The control's own
  unconditional cleanup then marks its release, opens its gate, closes its
  fake input and joins its run; the capped run's unconditional cleanup does
  the same for the capped run on every outcome.  After the capped release the
  capped run's post-release fourth-read entrance — a new entrance made after
  the gate opened — observes at least one handler `END` already recorded.  After the joins, every one of the six unique payloads has exactly
  one handler `START` and one `END` in both the capped run and the control;
  the actual `Ops.next` read log holds the six
  given payloads in read order with positions 0 through 5; and both runs
  return `ok ()`.  The capped run's full-sequence peak concurrent handler
  invocations is at most 2, checked only on the fixed-path green outcome — a
  bounded absence observation plus a post-release fourth-read entrance that
  saw at least one handler `END` — so the peak bound is the green check and
  cannot substitute for a pre-fix red.  A run without the window is reported
  by the positive observations, never by the absence bound or the
  full-sequence peak: the cap red is strictly a pre-release third handler
  `START` observed with more than two handler invocations active at that
  `START` in the same prefix snapshot.  A fourth-read entrance before any
  `END` without that pre-release over-limit `START` is reported as no valid
  red, not as a cap assertion, and a pre-release `START` beyond the first two
  observed with at most two active is likewise no valid red.

### Why

`maxInFlight` bounds executing handler invocations, not deliveries read or
held.  At cap 2 the production reads the third delivery and then waits for a
slot; the correct path makes no fourth read while the first two handlers are
active.  A fourth-read entrance before any handler has ended while the first
two are gated is therefore the detector of a run without the window, not
evidence of a held delivery: with the window the fourth read happens only
after an `END` has freed a slot.  A handler `START` for the third delivery
while the first two are still active is the over-cap execution itself.  The actual
`Ops.next` read log and the fourth-read entrance/outcome are independent of
the runtime's internal coordinator: the entrance snapshot is
published before the wait, so the observer sees the read while it is in
flight, and the outcome records whether the third `START` became active before
the release, so a `START` produced only by the cleanup cannot be mistaken for
the red.  The unbounded control proves the same detectors can see both the
third `START` and the zero-`END` fourth-read entrance, so the capped run's
silence is meaningful and a bound expiry is never mistaken for evidence.
The post-cleanup event sequence is the whole run's evidence: the six unique
payloads each run exactly one handler invocation, and the capped run's peak
over that sequence is the window's bound on a fixed-path green run — after
bounded absence and a post-release fourth-read entrance with an `END` — not a
snapshot of one moment, and it cannot stand in for the pre-fix red.

### Fixture

`JetStreamPushWindowContract.lean`'s `PW1-CAP` mode constructs the fake
client, subscription, deliveries, read log and observation state in the
driver.  The six scripted deliveries are the given fixture input; the fake
`next` records the actual read log, each read with its payload and its
position, and withholds delivery 3 until both first-two handler `START` events
have been recorded.  That wait is caller-owned fake-input sequencing under a
finite setup watchdog; it never opens a handler gate, and after the burst the
fake `next` waits on the input's close latch.  The fourth read is the detector
for a run without the window: it publishes a synchronous entrance snapshot
(the handler `END` count and the gate state) before any wait, and when the
gate is still closed it waits for the candidate third `START`; a separate
outcome records whether that `START` became active before the recorder's
release marker, the active count at that `START`'s position in the same event
snapshot, and whether the input was closed while waiting.  A handler wrapper
records the delivery-keyed `START` and `END` events; the handlers block on a
caller gate.  `Ops.nowMs` is `pure 0`.

The `none` control runs first and the capped run second, in one driver
invocation, each with its own fake input, gate and event recorder, and each
fake input applies the same delivery-3 gate.  The observer starts only after
the read log confirms delivery 3, which the fake input returned only after
both first-two `START`s were recorded; a bounded setup watchdog on that input
wait never opens the gates, and its expiry is reported as setup/no valid red
rather than as a cap failure.  The observer then makes the 1000 ms absence
observation using `IO.monoMsNow`, checking for a `START` beyond the first two
and for a fourth-read entrance while never opening the gate.  A fourth-read
entrance before any `END` without a pre-release over-limit `START` is reported
as no valid red, not as a cap assertion, as is a pre-release `START` beyond
the first two with at most two active.  Each phase's
`finally` cleanup marks that run's release, unconditionally opens its handler
gate, closes its fake input and joins its run, storing the task's result and
failure; the capped run's post-release fourth-read entrance (a new entrance
after the gate opened) must then show an `END` already recorded.  After the joins the driver asserts, for both runs, exactly
one `START` and one `END` for each of the six unique payloads, the six given
payloads in the actual read log in order with positions 0 through 5, an
error-free task, and `Push.run`'s own `.ok ()` result for both the capped run
and the control; the capped full-sequence peak of at most 2 is asserted only
on the fixed-path green outcome of bounded absence plus a post-release
fourth-read entrance that already saw an `END`, so it cannot substitute for
the pre-fix red.

### Running

From the repository root, with no broker:

    nix develop -c bash examples/jetstream-push-window/scripts/test.sh PW1-CAP

The script builds the package and runs `lake env lean --run
JetStreamPushWindowContract.lean --cap-only`; it starts no `nats-server` and
reads no trace.  A run prints `PW1-CAP: PASS` with the read/fourth-read and
absence observations, the control's third `START` and zero-`END` fourth read,
the full-sequence checks and both run results, or `PW1-CAP: FAIL` with either
the cap red — a pre-release third handler `START` observed with more than two
handler invocations active at that `START` in the same prefix snapshot — or a
no-valid-red message for an early fourth-read entrance without that pre-release
over-limit `START`, a pre-release `START` beyond the first two with at most two
active, or an expired delivery-3 setup watchdog; it exits `1`.  The capped
full-sequence peak of at most 2 is a fixed-path green check: it runs only
after bounded absence and a post-release fourth-read entrance with at least
one `END`, and it cannot substitute for the pre-fix red.  The absent-by-bound
result on the capped run is only meaningful together with the control's
positive result.
