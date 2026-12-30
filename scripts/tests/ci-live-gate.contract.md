## CI1 — the workspace gate runs every live step in CI without a skipped marker

### Actor

A maintainer (CI runner) executing the workspace gate with `CI=true` and
`NATS_LEAN_SANDBOX` unset, matching the environment of the workflow's live job.

### Boundary

The process boundary of `bash scripts/check.sh`, the public workspace gate entry
point, run from an isolated temporary working-tree copy so the script resolves
its own `root` inside that copy.

### Given / fixture surface

An isolated temporary `root` holds a copy of the repository's `scripts/check.sh`
at the gate revision, with `scripts/` available under that root. The fixture
root is populated with stubs for every executable and script `scripts/check.sh`
invokes:

- a fake `lake` executable prepended to `PATH` that records `lake <args>` to the
  ledger and exits `0`, covering `lake build`, `lake build <targets>`,
  `lake env ./.lake/build/bin/nats-transport-leanin-contract-*` under
  `timeout`, and `lake exe nats-transport-leanin-contract-client fetch`;
- `$root/.lake/build/bin/nats-test`;
- `$root/packages/auth-nkey/.lake/build/bin/nats-auth-nkey-test`;
- `$root/examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract`;
- `$root/packages/auth/scripts/test.sh`;
- `$root/examples/<name>/scripts/test.sh` for `auth-nkey`, `jetstream-echo`,
  `jetstream-kv`, `jetstream-object`, `jetstream-admin`, `sys-plane`,
  `jetstream-service`, `jetstream-queue`, `jetstream-push-window`,
  `service-micro`, and `jetstream-dlq`.

Every directory `scripts/check.sh` changes into exists in the fixture root:
`packages/transport-leanin`, `packages/auth`, `packages/auth-nkey`, and the
`examples/*` directories for `auth-nkey`, `echo`, `jetstream-echo`,
`jetstream-kv`, `jetstream-object`, `jetstream-admin`, `sys-plane`,
`jetstream-service`, `jetstream-queue`, `jetstream-push-window`,
`service-micro`, and `jetstream-dlq`. The system `timeout`, `grep`, `sed`,
`date`, and `bash` remain on `PATH` after the fixture `bin` directory.
`NATS_LEAN_SLOW`, `NATS_LEAN_LIVE_TIMEOUT`, and `NATS_LEAN_BROKER_READY_TIMEOUT`
are unset for the runs.

### Mock shape

Each stub is an executable shell script that appends its invocation name and
its arguments (tab-separated) to the ledger file named by the exported
`CI_LIVE_CONTRACT_LEDGER` environment variable, then exits `0`. No real
`nats-server`, `nats`, `lake`, broker, network, or repository mutation is
reached; the whole fixture lives under `mktemp -d`.

### When

The runner invokes `bash "$root/scripts/check.sh"` with `CI=true` and
`NATS_LEAN_SANDBOX` unset, capturing the exit status, output, and ledger; it
then repeats the same invocation on a fresh ledger with `NATS_LEAN_SANDBOX=1`
and `CI=true`.

### Then

The `CI=true`, sandbox-unset run exits `0`; its captured output contains no line
matching `(^|[[:space:]])skipped( in CI)?:`; and the parsed invocation ledger
records exactly the expected live step set (94 records), binding each
invocation name/path to its arguments:

- the auth-nkey flow-contract binary
  `examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract` with no
  arguments;
- `packages/auth/scripts/test.sh` with no arguments;
- `examples/auth-nkey/scripts/test.sh` with no arguments;
- `examples/jetstream-echo/scripts/test.sh` with no arguments, `JE2`, and `JE3`;
- `examples/jetstream-kv/scripts/test.sh` with `KV1`–`KV14`;
- `examples/jetstream-object/scripts/test.sh` with `JO1`–`JO14`;
- `examples/jetstream-admin/scripts/test.sh` with `AD1`–`AD22`;
- `examples/sys-plane/scripts/test.sh` with `SP5`–`SP9`;
- `examples/jetstream-service/scripts/test.sh` with `JS1`–`JS5` and `JSB3`–`JSB6`;
- `examples/jetstream-queue/scripts/test.sh` with `JQ1`;
- `examples/jetstream-push-window/scripts/test.sh` with `PW1` and `PW1-CAP`;
- `examples/service-micro/scripts/test.sh` with `SM1`–`SM17`;
- `examples/jetstream-dlq/scripts/test.sh` with `duplicate`, `dead-letter`,
  `eviction`, and `policy-boundary`.

On the `NATS_LEAN_SANDBOX=1`, `CI=true` control run against the same fixture:
the run exits `0`; the output does contain at least one line matching
`(^|[[:space:]])skipped( in CI)?:` (affirmative detector control on the same
skip detector); and the parsed ledger contains only build-stub records, with no
live script, flow-contract binary, auth-nkey test binary, or driver binary
invocation.

### Why

CI's live job must execute every live step, including the auth-nkey flow
contract and auth-nkey live checks, and must never report a skipped step; the
sandboxed control proves the skipped-marker detector and the live-invocation
detector actually fire.

### Relation asserted

Parsed ledger entries bind the invocation path/name to the exact expected step
set, including each live script's selector arguments, rather than testing for
token presence in concatenated output. The skip detector is verified on the
`CI=true` run by absence and affirmatively on the `NATS_LEAN_SANDBOX=1` control
by presence on the same detector.

### Reachability and base observation

Reachability: `red` at the merged-main base
`653d6ce` (the pre-fix revision containing the service-micro SM8–SM17 additions
and the old CI-only auth-nkey skips), reconstructed from an archived copy of
that revision in an isolated temporary directory outside the repository.

Expected failure at the `Then`: the base `CI=true` run exits `0` but prints

- ` skipped in CI: the auth-nkey flow contract is a known CI-harness flake; the local workspace gate runs it`
- ` skipped in CI: the auth-nkey live checks are a known CI-harness flake; the local workspace gate runs them`

so the output matches the skip detector (`live-no-skipped-marker` fails), and
the parsed ledger observes 79 of 81 records, lacking both
`examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract` and
`examples/auth-nkey/scripts/test.sh` (`live-ledger-invocations` fails); the
control assertions pass. Both failures are at the scenario's own `Then`, not at
a setup error. The earlier red at `61cabaebc4486372886d20e070b668e7ece8f7f6`
with 69 of 71 observed records (the same two missing records) remains a valid
historical base observation recorded before the ADR32 merge existed. The current
merged expectation is 94 records (AD15–AD22 and SP5–SP9 were added after that
base); the 81-record observation above describes the historical `653d6ce` base
only.

### Paths

- Scenario contract: `scripts/tests/ci-live-gate.contract.md`
- Runner and fixture: `scripts/tests/ci-live-gate-contract.sh`

### Focused command

```bash
bash scripts/tests/ci-live-gate-contract.sh
```
