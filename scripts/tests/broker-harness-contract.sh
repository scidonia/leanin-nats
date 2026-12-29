#!/usr/bin/env bash
# BH1 contract runner: run examples/jetstream-echo/scripts/test.sh in an
# isolated fixture copy with a fake nats-server, fake lake, and stub driver,
# send SIGTERM to the live script, and assert that it exits 143 with its broker
# reaped; then run an affirmative control without SIGTERM that exits 0 and
# records driver-started and driver-completed with its broker reaped.
set -u -o pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
source_script="$repo_root/examples/jetstream-echo/scripts/test.sh"
source_lib="$repo_root/scripts/lib/broker-harness.sh"
failures=0
stray_pids=()

harness_fail() {
  printf 'BH1 HARNESS/SETUP FAILURE: %s\n' "$*" >&2
  exit 2
}

assert_fail() {
  local id="$1" desc="$2" expected="$3" actual="$4"
  failures=$((failures + 1))
  printf 'ASSERTION FAILED [%s]: %s\n' "$id" "$desc"
  printf '  expected: %s\n' "$expected"
  printf '  actual:   %s\n' "$actual"
}

pid_running() {
  local pid="$1"
  [[ -n "$pid" && "$pid" =~ ^[0-9]+$ ]] || return 1
  kill -0 "$pid" 2>/dev/null || return 1
  if [[ -r "/proc/$pid/stat" ]]; then
    local state
    state="$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null || true)"
    [[ "$state" == "Z" ]] && return 1
  fi
  return 0
}

reap_recorded() {
  local pid
  for pid in "${stray_pids[@]}"; do
    [[ -n "$pid" ]] || continue
    pid_running "$pid" || continue
    kill "$pid" 2>/dev/null || true
    local i
    for (( i = 0; i < 20; i++ )); do
      pid_running "$pid" || break
      sleep 0.05
    done
    if pid_running "$pid"; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  done
  stray_pids=()
}

unset NATS_LEAN_BROKER_READY_TIMEOUT NATS_LEAN_LIVE_TIMEOUT
tmp_root="$(mktemp -d "${TMPDIR:-/tmp}/broker-harness-contract.XXXXXX")" \
  || harness_fail "cannot create isolated temporary directory"
cleanup() {
  reap_recorded
  rm -rf "$tmp_root"
}
trap cleanup EXIT

[[ -f "$source_script" ]] || harness_fail "cannot read live script: $source_script"

build_fixture() {
  local fixture="$1"
  mkdir -p "$fixture/bin" \
    "$fixture/examples/jetstream-echo/scripts" \
    "$fixture/examples/jetstream-echo/.lake/build/bin" \
    "$fixture/scripts/lib" \
    || harness_fail "cannot create fixture directories under $fixture"
  cp "$source_script" "$fixture/examples/jetstream-echo/scripts/test.sh" \
    || harness_fail "cannot copy examples/jetstream-echo/scripts/test.sh into fixture"
  # The script checks for the selected driver's .lean source path before
  # running the built binary; provide the empty source placeholder so the
  # fixture reaches the driver invocation.
  : > "$fixture/examples/jetstream-echo/JetStreamEchoContract.lean" \
    || harness_fail "cannot create fixture driver source placeholder"
  chmod 755 "$fixture/examples/jetstream-echo/scripts/test.sh" \
    || harness_fail "cannot mark fixture live script executable"
  if [[ -f "$source_lib" ]]; then
    cp "$source_lib" "$fixture/scripts/lib/broker-harness.sh" \
      || harness_fail "cannot copy scripts/lib/broker-harness.sh into fixture"
  fi

  cat > "$fixture/bin/lake" <<'EOF'
#!/usr/bin/env bash
{
  printf 'lake'
  for arg in "$@"; do printf '\t%s' "$arg"; done
  printf '\n'
} >> "${BH1_LEDGER:?BH1_LEDGER is not set}"
exit 0
EOF
  chmod 755 "$fixture/bin/lake" || harness_fail "cannot mark fake lake executable"

  cat > "$fixture/bin/nats-server" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "--version" ]]; then
  printf 'nats-server: v2.15.3\n'
  exit 0
fi
printf 'broker-started\t%s\n' "$$" >> "${BH1_LEDGER:?BH1_LEDGER is not set}"
if [[ -n "${BH1_BROKER_PID_FILE:-}" ]]; then
  printf '%s\n' "$$" > "$BH1_BROKER_PID_FILE"
fi
trap 'exit 0' TERM INT
printf 'Listening for client connections on 127.0.0.1:42222\n'
printf 'Server is ready\n'
while true; do
  sleep 0.05
done
EOF
  chmod 755 "$fixture/bin/nats-server" \
    || harness_fail "cannot mark fake nats-server executable"

  cat > "$fixture/examples/jetstream-echo/.lake/build/bin/jetstream-echo-contract" <<'EOF'
#!/usr/bin/env bash
printf 'driver-started\t%s\n' "$$" >> "${BH1_LEDGER:?BH1_LEDGER is not set}"
trap 'exit 0' TERM INT
sleep "${BH1_DRIVER_SLEEP:-0.1}"
printf 'driver-completed\n' >> "${BH1_LEDGER:?BH1_LEDGER is not set}"
exit 0
EOF
  chmod 755 "$fixture/examples/jetstream-echo/.lake/build/bin/jetstream-echo-contract" \
    || harness_fail "cannot mark stub driver executable"
}

ledger_has() {
  local ledger="$1" pattern="$2"
  [[ -f "$ledger" ]] && grep -qE -- "$pattern" "$ledger" 2>/dev/null
}

ledger_field() {
  local ledger="$1" key="$2"
  awk -F'\t' -v k="$key" '$1 == k { v = $2 } END { if (v != "") print v }' "$ledger" 2>/dev/null
}

# --- Signal run -----------------------------------------------------------
sig_fixture="$tmp_root/signal/fixture"
sig_ledger="$tmp_root/signal/ledger.tsv"
sig_pidfile="$tmp_root/signal/broker.pid"
sig_log="$tmp_root/signal/script.log"
mkdir -p "$tmp_root/signal" || harness_fail "cannot create signal run directory"
: > "$sig_ledger" || harness_fail "cannot initialise signal ledger"
build_fixture "$sig_fixture"

BH1_DRIVER_SLEEP=2 \
  BH1_LEDGER="$sig_ledger" \
  BH1_BROKER_PID_FILE="$sig_pidfile" \
  PATH="$sig_fixture/bin:$PATH" \
  bash "$sig_fixture/examples/jetstream-echo/scripts/test.sh" \
  > "$sig_log" 2>&1 &
sig_script_pid=$!
stray_pids+=("$sig_script_pid")

sig_deadline=$((SECONDS + 10))
while (( SECONDS < sig_deadline )); do
  if ledger_has "$sig_ledger" '^driver-started	' \
    && ledger_has "$sig_ledger" '^broker-started	'; then
    break
  fi
  if ! pid_running "$sig_script_pid"; then
    wait "$sig_script_pid" 2>/dev/null
    sig_early_status=$?
    harness_fail "signal-run script exited before driver/broker markers were recorded (status $sig_early_status); ledger: $(cat "$sig_ledger" 2>/dev/null); log: $(cat "$sig_log" 2>/dev/null)"
  fi
  sleep 0.05
done
if ! ledger_has "$sig_ledger" '^driver-started	' \
  || ! ledger_has "$sig_ledger" '^broker-started	'; then
  harness_fail "signal-run did not record driver-started and broker-started within 10 s; ledger: $(cat "$sig_ledger" 2>/dev/null); log: $(cat "$sig_log" 2>/dev/null)"
fi

sig_broker_pid="$(ledger_field "$sig_ledger" broker-started)"
sig_driver_pid="$(ledger_field "$sig_ledger" driver-started)"
[[ -n "$sig_broker_pid" && "$sig_broker_pid" =~ ^[0-9]+$ ]] \
  || harness_fail "signal-run broker pid record is missing or malformed: '$sig_broker_pid'"
[[ -n "$sig_driver_pid" && "$sig_driver_pid" =~ ^[0-9]+$ ]] \
  || harness_fail "signal-run driver pid record is missing or malformed: '$sig_driver_pid'"
stray_pids+=("$sig_broker_pid" "$sig_driver_pid")

kill -TERM "$sig_script_pid" \
  || harness_fail "cannot send SIGTERM to signal-run script pid $sig_script_pid"

sig_exit_deadline=$((SECONDS + 10))
while pid_running "$sig_script_pid" && (( SECONDS < sig_exit_deadline )); do
  sleep 0.05
done
if pid_running "$sig_script_pid"; then
  sig_status="still-running"
else
  wait "$sig_script_pid" 2>/dev/null
  sig_status=$?
fi

if pid_running "$sig_broker_pid"; then
  sig_broker_state="alive (pid $sig_broker_pid)"
else
  sig_broker_state="not alive (pid $sig_broker_pid)"
fi

if [[ "$sig_status" != "143" ]]; then
  assert_fail "signal-exit-status" \
    "SIGTERM to the live script exits with status 143" \
    "143" "$sig_status"
fi
if [[ "$sig_broker_state" == alive* ]]; then
  assert_fail "signal-broker-reaped" \
    "fake broker is not alive after the live script exits" \
    "not alive (pid $sig_broker_pid)" "$sig_broker_state"
fi

# --- Control run (no SIGTERM) --------------------------------------------
ctrl_fixture="$tmp_root/control/fixture"
ctrl_ledger="$tmp_root/control/ledger.tsv"
ctrl_pidfile="$tmp_root/control/broker.pid"
ctrl_log="$tmp_root/control/script.log"
mkdir -p "$tmp_root/control" || harness_fail "cannot create control run directory"
: > "$ctrl_ledger" || harness_fail "cannot initialise control ledger"
build_fixture "$ctrl_fixture"

BH1_DRIVER_SLEEP=0.1 \
  BH1_LEDGER="$ctrl_ledger" \
  BH1_BROKER_PID_FILE="$ctrl_pidfile" \
  PATH="$ctrl_fixture/bin:$PATH" \
  bash "$ctrl_fixture/examples/jetstream-echo/scripts/test.sh" \
  > "$ctrl_log" 2>&1 &
ctrl_script_pid=$!
stray_pids+=("$ctrl_script_pid")

ctrl_exit_deadline=$((SECONDS + 10))
while pid_running "$ctrl_script_pid" && (( SECONDS < ctrl_exit_deadline )); do
  sleep 0.05
done
if pid_running "$ctrl_script_pid"; then
  ctrl_status="still-running"
else
  wait "$ctrl_script_pid" 2>/dev/null
  ctrl_status=$?
fi

ctrl_broker_pid="$(ledger_field "$ctrl_ledger" broker-started)"
ctrl_driver_pid="$(ledger_field "$ctrl_ledger" driver-started)"
[[ -n "$ctrl_broker_pid" ]] && stray_pids+=("$ctrl_broker_pid")
[[ -n "$ctrl_driver_pid" ]] && stray_pids+=("$ctrl_driver_pid")

ctrl_driver_started=0
ledger_has "$ctrl_ledger" '^driver-started	' && ctrl_driver_started=1
ctrl_driver_completed=0
ledger_has "$ctrl_ledger" '^driver-completed$' && ctrl_driver_completed=1
if [[ -n "$ctrl_broker_pid" ]] && pid_running "$ctrl_broker_pid"; then
  ctrl_broker_state="alive (pid $ctrl_broker_pid)"
else
  ctrl_broker_state="not alive (pid ${ctrl_broker_pid:-unknown})"
fi

if [[ "$ctrl_status" != "0" ]]; then
  assert_fail "control-exit-status" \
    "normal live script run exits 0" \
    "0" "$ctrl_status"
fi
if (( ! ctrl_driver_started )); then
  assert_fail "control-driver-started" \
    "control ledger records driver-started" \
    "driver-started record present" "absent"
fi
if (( ! ctrl_driver_completed )); then
  assert_fail "control-driver-completed" \
    "control ledger records driver-completed" \
    "driver-completed record present" "absent"
fi
if [[ "$ctrl_broker_state" == alive* ]]; then
  assert_fail "control-broker-reaped" \
    "fake broker is not alive after the normal live script exits" \
    "not alive (pid $ctrl_broker_pid)" "$ctrl_broker_state"
fi

if (( failures > 0 )); then
  printf 'BH1 FAIL: %d assertion failure(s)\n' "$failures"
  printf 'signal ledger: %s\n' "$(cat "$sig_ledger" 2>/dev/null | tr '\n' ';')"
  printf 'control ledger: %s\n' "$(cat "$ctrl_ledger" 2>/dev/null | tr '\n' ';')"
  printf 'signal log: %s\n' "$(cat "$sig_log" 2>/dev/null)"
  exit 1
fi

printf 'BH1 PASS: signal run exited 143 with broker %s; control run exited 0 with driver-started and driver-completed and broker %s\n' \
  "$sig_broker_state" "$ctrl_broker_state"
exit 0
