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
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

tmp="$(mktemp -d)"
port=""

cleanup() {
  harness_stop_children
  rm -rf "$tmp"
}
harness_trap cleanup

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
  harness_start_nats "$log" -c "$config"
  port="$(harness_await_nats "$HARNESS_NATS_PID" "$log" "" "$name")"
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
harness_run_bounded 120 ./.lake/build/bin/nats-auth-test \
  --user-pass-port "$user_pass_port" \
  --token-port "$token_port"
