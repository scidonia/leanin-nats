#!/usr/bin/env bash
# Run the auth package's checks: the pure ones, then the live ones against two
# real brokers.
#
# Each broker is configured for one credential style and bound to a port the
# kernel picks, so two runs of this script — or two worktrees running it at once
# — cannot collide.  The brokers are stopped when the script exits, whatever the
# checks' result.
#
# Run it from the flake's shell, because `nats-server` and the Lean toolchain
# come from there:
#
#   nix develop -c bash packages/auth/scripts/test.sh
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

tmp="$(mktemp -d)"
pids=()
port=""

cleanup() {
  local pid attempt
  for pid in "${pids[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      for attempt in {1..50}; do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
      done
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$tmp"
}
trap cleanup EXIT INT TERM

cat > "$tmp/user-pass.conf" <<'CONF'
authorization {
  user: alice
  password: hunter2
}
CONF

cat > "$tmp/token.conf" <<'CONF'
authorization {
  token: s3cret-token
}
CONF

# Start `nats-server` on a free port.  `-p -1` asks the kernel for one and the
# server reports the chosen port on its first log line; waiting for
# `Server is ready` also means the check does not race the bind.
#
# The chosen port is left in `port` rather than printed, so the broker stays a
# child of this shell and the trap above can stop it.
start_broker() {
  local name="$1" config="$2"
  local log="$tmp/$name.log"
  local pid attempt text rest candidate

  : > "$log"
  nats-server -a 127.0.0.1 -p -1 -c "$config" > "$log" 2>&1 &
  pid=$!
  pids+=("$pid")

  port=""
  for attempt in {1..200}; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "nats-server ($name) exited before it was ready:" >&2
      cat "$log" >&2
      return 1
    fi
    text=""
    if [[ -f "$log" ]]; then
      text="$(< "$log")"
    fi
    if [[ "$text" == *"Server is ready"* ]]; then
      rest="${text##*Listening for client connections on }"
      rest="${rest%%$'\n'*}"
      candidate="${rest##*:}"
      if [[ "$candidate" =~ ^[0-9]+$ ]]; then
        port="$candidate"
        break
      fi
    fi
    sleep 0.05
  done

  if [[ -z "$port" ]]; then
    echo "nats-server ($name) did not report a client port:" >&2
    cat "$log" >&2
    return 1
  fi
}

echo "== building nats-auth-test"
lake build nats-auth-test

start_broker user-pass "$tmp/user-pass.conf"
user_pass_port="$port"
echo "== user/password broker on 127.0.0.1:$user_pass_port"

start_broker token "$tmp/token.conf"
token_port="$port"
echo "== token broker on 127.0.0.1:$token_port"

# A scenario that never receives its expected frame would otherwise sit in a
# blocking read; a bounded wall clock turns that into a failure.
timeout 120 ./.lake/build/bin/nats-auth-test \
  --user-pass-port "$user_pass_port" \
  --token-port "$token_port"
