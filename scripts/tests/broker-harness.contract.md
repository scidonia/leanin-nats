## BH1 — cancelling a live example script with SIGTERM exits 143 and reaps its broker

### Actor

The CI runner cancelling a live step by sending `SIGTERM` to the live script
process, and, as affirmative control, a maintainer running the same live script
normally.

### Boundary

The process boundary of `bash examples/jetstream-echo/scripts/test.sh` (the real
live script, default JE1 selector) receiving `SIGTERM`, run in an isolated
temporary fixture copy.

### Given / fixture surface

An isolated temporary `fixture` root holds a copy of the repository's
`examples/jetstream-echo/scripts/test.sh` at the scenario revision, and
`scripts/lib/broker-harness.sh` copied when present at that revision (absent at
base `61cabae`, and the base script does not source it; presence is handled by
the fixture, not treated as a setup failure). The stub surface is:

- a fake `lake` executable prepended to `PATH` that records `lake <args>` to
  the ledger and exits `0`;
- a fake `nats-server` executable prepended to `PATH`: on `--version` it
  prints `nats-server: v2.15.3` and exits `0`; on broker launch
  (`-a 127.0.0.1 -p -1 ...`) it prints
  `Listening for client connections on 127.0.0.1:42222` and `Server is ready`,
  records `broker-started\t<pid>` to the ledger and its pid to the pid file,
  traps `TERM` to exit promptly, and idles until `TERM`;
- a stub driver executable at
  `$fixture/examples/jetstream-echo/.lake/build/bin/jetstream-echo-contract`
  that records `driver-started\t<pid>` to the ledger, sleeps
  `$BH1_DRIVER_SLEEP`, then appends `driver-completed` to the ledger, traps
  `TERM` to exit, and exits `0`.

No real `nats-server`, `lake`, driver, broker, network, or repository mutation
is reached; the whole fixture lives under `mktemp -d`. Directories
`$fixture/examples/jetstream-echo` for the script's `cd` exist, and the system
`timeout`, `grep`, `sed`, `date`, `bash`, and `sleep` remain on `PATH` after the
fixture `bin` directory. `NATS_LEAN_BROKER_READY_TIMEOUT` is unset for the
runs; the temporary store directory is handled by the script under test.

### Mock shape

Executable shell stubs in an isolated temporary fixture: fake `lake` and fake
`nats-server` on `PATH`, plus a stub driver executable under the fixture's
`examples/jetstream-echo/.lake/build/bin/`. Each stub appends tab-separated
records to the ledger file named by the exported `BH1_LEDGER` variable; the
fake broker also writes its pid to `$BH1_BROKER_PID_FILE`. The runner cleans
any recorded stray pids in its own `EXIT` trap. No real broker, network
service, clock, or repository mutation is reached.

### When

Signal run: start `bash "$fixture/examples/jetstream-echo/scripts/test.sh"`
with `BH1_DRIVER_SLEEP=2`, `NATS_LEAN_BROKER_READY_TIMEOUT` unset, and the
stubbed `PATH`; wait up to 10 s for `driver-started` in the ledger and the
broker pid record; send `SIGTERM` to the script pid; wait up to 10 s for the
script to exit and record its status; check broker pid liveness (`kill -0`);
then reap any still-running recorded driver/script processes in cleanup.

Control run: fresh ledger and fresh fixture, no `SIGTERM`,
`BH1_DRIVER_SLEEP=0.1`; wait up to 10 s for script exit and record its status;
check broker liveness and the ledger markers.

### Then

Signal run exits with status exactly `143` (128+SIGTERM), and its fake broker
process is no longer alive after the script exits. **Deliberate limit (not
asserted):** `driver-completed` absence is not an assertion — bash's `TERM`
trap exits immediately after cleanup and may leave the foreground
`timeout`/driver child orphaned to finish later; asserting marker absence would
test timing rather than the relation. The runner reaps recorded stray pids after
observing script exit and does not fail on their completion.

Control run: exits `0`, the ledger contains both `driver-started` and
`driver-completed`, and its broker is no longer alive (affirmative control that
the stub path, marker detector, and broker-liveness detector work).

### Why

A CI cancellation must terminate the live script with signal status and reap
its broker instead of continuing to run the foreground driver to completion.

### Relation asserted

Parsed ledger records bind the script/broker/driver pids to liveness
observations and bind `SIGTERM` to the script's exit status (`143` versus the
base normal completion `0`); the parsed control ledger binds `driver-started`
and `driver-completed` to a normal `0` exit. No token-presence check in
concatenated output is used.

### Reachability and base observation

Reachability: `red` at `61cabaebc4486372886d20e070b668e7ece8f7f6`, reconstructed
from an isolated `git archive 61cabaebc4486372886d20e070b668e7ece8f7f6 | tar -x
-C <fresh temp dir outside repo>` copy.

Base observation: the base script's `trap cleanup EXIT INT TERM` cleans up and
returns; bash then continues waiting on the foreground driver, the 2 s stub
finishes, and the base script exits `0` (well inside the 10 s observation
bound), so the `Then` assertion fails on exit status (expected `143`, observed
`0`). This is an assertion red at the scenario's own `Then`, not a setup
failure and not a watchdog timeout.

### Paths

- Scenario contract: `scripts/tests/broker-harness.contract.md`
- Runner and fixture: `scripts/tests/broker-harness-contract.sh`

### Focused command

```bash
bash scripts/tests/broker-harness-contract.sh
```
