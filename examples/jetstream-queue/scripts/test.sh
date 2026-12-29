#!/usr/bin/env bash
# Run the JQ1 queue-group push scenario against two isolated real brokers.
#
# The single argument selects the scenario; only JQ1 exists.
#
#   JQ1   JetStreamQueueJQ1Contract.lean
#
# The scenario needs two brokers: the grouped phase's consumer names a queue
# group, and the control phase's consumer names none.  A durable consumer's
# existing definition is reused once it exists, so the same broker cannot
# serve both phases; each phase gets its own fresh broker with its own
# temporary store directory, kernel-chosen loopback port and captured `-DV`
# trace.  Both are started before the driver runs, and both are stopped and
# reaped by the exit trap, which also removes the stores and traces, so a run
# leaves no process and no state behind.
#
# The scenario driver is `JetStreamQueueJQ1Contract.lean` in this example. It
# builds the native `jetstream-queue-jq1-contract` target in this package and
# runs that binary, driving the public `Push.run` API directly.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-queue/scripts/test.sh JQ1
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
root="$(cd "$package/../.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

selector="${1:-JQ1}"
case "$selector" in
  JQ1)
    driver="$package/JetStreamQueueJQ1Contract.lean"
    target="jetstream-queue-jq1-contract"
    ;;
  *)
    echo "unknown scenario selector '$selector': expected JQ1" >&2
    exit 2
    ;;
esac

echo "== $(nats-server --version)"

lake build "$target"

tmp="$(mktemp -d)"
mkdir -p "$tmp/grouped-store" "$tmp/control-store"
grouped_pid=""
control_pid=""

cleanup() {
  harness_stop_children
  rm -rf "$tmp"
}
harness_trap cleanup

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line.  `-DV` adds the protocol trace the driver parses and changes
# no broker behavior.
harness_start_nats "$tmp/grouped.log" -js -DV -sd "$tmp/grouped-store"
grouped_pid="$HARNESS_NATS_PID"
harness_start_nats "$tmp/control.log" -js -DV -sd "$tmp/control-store"
control_pid="$HARNESS_NATS_PID"
grouped_port="$(harness_await_nats "$grouped_pid" "$tmp/grouped.log")"
control_port="$(harness_await_nats "$control_pid" "$tmp/control.log")"

if [[ ! -f "$driver" ]]; then
  echo "$driver is absent: the $selector driver is required," >&2
  echo "so the brokers on 127.0.0.1:$grouped_port and 127.0.0.1:$control_port were started but" >&2
  echo "nothing could run." >&2
  exit 1
fi

harness_run_bounded 180 ".lake/build/bin/$target" \
  "$grouped_port" "$tmp/grouped.log" "$control_port" "$tmp/control.log"
