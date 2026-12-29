# Shared bounded broker and child-process helpers for the live example and
# package scripts.
#
# Source this file from a script under `examples/*/scripts/` or
# `packages/*/scripts/`; it expects the caller's shell to keep its own
# `set -euo pipefail`.  The helper owns no temporary directory and starts no
# broker by itself; it bounds readiness waits, child reaping, and external
# commands, and installs a trap that exits 130 on INT and 143 on TERM after
# running the caller's cleanup.
#
# Functions:
#
#   harness_register_child <pid>
#       Remember an already-started child process so `harness_stop_children`
#       reaps it.  Registering the same pid twice is a no-op.
#
#   harness_start_nats <log> [nats-server args...]
#       Start `nats-server -a 127.0.0.1 -p -1` plus the caller's arguments,
#       with stdout and stderr redirected to <log>, and register the process.
#       The pid is left in `HARNESS_NATS_PID`; run it in the current shell
#       (not in a command substitution) so the child stays a child of the
#       script and the cleanup trap can stop it.
#
#   harness_await_nats <pid> <log> [timeout_s] [label]
#       Wait until the broker in <pid> reports `Server is ready` and its
#       `Listening for client connections on` line names a numeric client
#       port, then print that port on standard output.  The wait polls every
#       0.05 s against a wall-clock deadline of timeout_s seconds, defaulting
#       to $NATS_LEAN_BROKER_READY_TIMEOUT or 30 seconds.  A broker that exits
#       early fails immediately with the log dumped to standard error; a
#       readiness line present with no parseable port yet keeps waiting until
#       the deadline.  A non-empty label is reported as `nats-server (<label>)`
#       in failure messages.
#
#   harness_await_log <pid> <log> <pattern> [timeout_s] [label]
#       Wait until <pattern> (a POSIX extended regular expression) appears in
#       <log> while the process in <pid> is alive, with the same poll,
#       wall-clock deadline, early-exit detection, and timeout log dump as
#       `harness_await_nats`.  `label` names the process in failure messages
#       and defaults to `process`.
#
#   harness_stop_pid <pid> [grace_s]
#       Stop one child: send TERM, poll until it exits up to grace_s seconds
#       (default 5), then send KILL, and `wait` for it.  Idempotent for a pid
#       that has already exited or was already waited.
#
#   harness_stop_children [grace_s]
#       Stop every registered child in reverse registration order with
#       `harness_stop_pid`, then clear the registry.  Idempotent.
#
#   harness_run_bounded <seconds> <command...>
#       Run the command under `timeout --kill-after=10 <seconds>`, preserving
#       its exit status (124/137 for timeout and KILL).
#
#   harness_trap <cleanup_fn>
#       Install EXIT, INT, and TERM traps: the EXIT trap runs the cleanup once,
#       and INT/TERM run the cleanup once and then exit 130/143 instead of
#       returning to the script body.

HARNESS_CHILD_PIDS=()
HARNESS_NATS_PID=""
HARNESS_CLEANUP_FN=""
HARNESS_CLEANUP_DONE=0

_harness_now_us() {
  local now="${EPOCHREALTIME:-}"
  if [[ -n "$now" ]]; then
    printf '%s' "${now//[.,]/}"
  else
    printf '%s000000' "$(date +%s)"
  fi
}

_harness_timeout_to_us() {
  local seconds="$1"
  local re='^([0-9]+)(\.([0-9]+))?$'
  if [[ ! "$seconds" =~ $re ]]; then
    echo "broker-harness: invalid timeout in seconds: '$seconds'" >&2
    return 2
  fi
  local whole="${BASH_REMATCH[1]}"
  local frac="${BASH_REMATCH[3]:-}"
  frac="${frac}000000"
  frac="${frac:0:6}"
  printf '%s' "$(( 10#$whole * 1000000 + 10#$frac ))"
}

harness_register_child() {
  local pid="${1:-}"
  [[ -n "$pid" ]] || return 0
  local existing
  if (( ${#HARNESS_CHILD_PIDS[@]} > 0 )); then
    for existing in "${HARNESS_CHILD_PIDS[@]}"; do
      [[ "$existing" == "$pid" ]] && return 0
    done
  fi
  HARNESS_CHILD_PIDS+=("$pid")
}

harness_start_nats() {
  local log="${1:?harness_start_nats requires a log path}"
  shift
  : > "$log"
  nats-server -a 127.0.0.1 -p -1 "$@" > "$log" 2>&1 &
  HARNESS_NATS_PID=$!
  harness_register_child "$HARNESS_NATS_PID"
}

harness_await_log() {
  local pid="${1:?harness_await_log requires a pid}"
  local log="${2:?harness_await_log requires a log path}"
  local pattern="${3:?harness_await_log requires a pattern}"
  local timeout_s="${4:-}"
  local who="${5:-process}"
  [[ -n "$timeout_s" ]] || timeout_s="${NATS_LEAN_BROKER_READY_TIMEOUT:-30}"

  local timeout_us now_us deadline_us
  timeout_us="$(_harness_timeout_to_us "$timeout_s")" || return $?
  now_us="$(_harness_now_us)"
  deadline_us=$(( now_us + timeout_us ))

  while true; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "$who exited before it was ready:" >&2
      cat "$log" >&2 || true
      return 1
    fi
    if [[ -f "$log" ]] && grep -qE -- "$pattern" "$log" 2>/dev/null; then
      return 0
    fi
    now_us="$(_harness_now_us)"
    if (( now_us >= deadline_us )); then
      break
    fi
    sleep 0.05
  done

  echo "$who did not report readiness:" >&2
  cat "$log" >&2 || true
  return 1
}

harness_await_nats() {
  local pid="${1:?harness_await_nats requires a pid}"
  local log="${2:?harness_await_nats requires a log path}"
  local timeout_s="${3:-}"
  local label="${4:-}"
  [[ -n "$timeout_s" ]] || timeout_s="${NATS_LEAN_BROKER_READY_TIMEOUT:-30}"

  local who="nats-server"
  if [[ -n "$label" ]]; then
    who="nats-server ($label)"
  fi

  local timeout_us now_us deadline_us
  timeout_us="$(_harness_timeout_to_us "$timeout_s")" || return $?
  now_us="$(_harness_now_us)"
  deadline_us=$(( now_us + timeout_us ))

  while true; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "$who exited before it was ready:" >&2
      cat "$log" >&2 || true
      return 1
    fi
    if [[ -f "$log" ]] && grep -q -F -- 'Server is ready' "$log" 2>/dev/null; then
      local listen_line rest candidate
      listen_line="$(grep -m1 -F -- 'Listening for client connections on' "$log" 2>/dev/null || true)"
      if [[ -n "$listen_line" ]]; then
        rest="${listen_line##*Listening for client connections on }"
        rest="${rest%%$'\r'*}"
        candidate="${rest##*:}"
        if [[ "$candidate" =~ ^[0-9]+$ ]]; then
          printf '%s\n' "$candidate"
          return 0
        fi
      fi
    fi
    now_us="$(_harness_now_us)"
    if (( now_us >= deadline_us )); then
      break
    fi
    sleep 0.05
  done

  echo "$who did not report a client port:" >&2
  cat "$log" >&2 || true
  return 1
}

harness_stop_pid() {
  local pid="${1:-}"
  local grace_s="${2:-5}"
  [[ -n "$pid" ]] || return 0
  local grace_us now_us deadline_us
  grace_us="$(_harness_timeout_to_us "$grace_s")" || return $?

  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    now_us="$(_harness_now_us)"
    deadline_us=$(( now_us + grace_us ))
    while kill -0 "$pid" 2>/dev/null; do
      now_us="$(_harness_now_us)"
      if (( now_us >= deadline_us )); then
        break
      fi
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  fi
  wait "$pid" 2>/dev/null || true
  return 0
}

harness_stop_children() {
  local grace_s="${1:-5}"
  local i
  for (( i=${#HARNESS_CHILD_PIDS[@]}-1; i>=0; i-- )); do
    harness_stop_pid "${HARNESS_CHILD_PIDS[$i]}" "$grace_s"
  done
  HARNESS_CHILD_PIDS=()
}

harness_run_bounded() {
  local seconds="${1:?harness_run_bounded requires a timeout in seconds}"
  shift
  timeout --kill-after=10 "$seconds" "$@"
}

harness_cleanup_once() {
  if [[ "$HARNESS_CLEANUP_DONE" == 1 ]]; then
    return 0
  fi
  HARNESS_CLEANUP_DONE=1
  if [[ -n "$HARNESS_CLEANUP_FN" ]]; then
    "$HARNESS_CLEANUP_FN"
  fi
}

harness_trap() {
  local cleanup_fn="${1:?harness_trap requires a cleanup function}"
  HARNESS_CLEANUP_FN="$cleanup_fn"
  HARNESS_CLEANUP_DONE=0
  trap 'harness_cleanup_once' EXIT
  trap 'harness_cleanup_once; exit 130' INT
  trap 'harness_cleanup_once; exit 143' TERM
}
