#!/usr/bin/env bash
# Run a JetStream dead-letter scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument runs JDP1.
#
#   (no argument)  JDP1 duplicate     JetStreamDlqDuplicateContract.lean
#   duplicate                         JetStreamDlqDuplicateContract.lean
#   dead-letter    JDP2               JetStreamDlqDeadLetterContract.lean
#   eviction       JDP3               JetStreamDlqEvictionContract.lean
#   policy-boundary JDP4              JetStreamDlqPolicyBoundaryContract.lean
#
# The broker is `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  The store
# directory and the broker are both removed by the exit trap, so a run leaves
# no process and no state behind.
#
# The example package is built first, then the selected driver's executable
# target by name.  The driver is a non-default `lean_exe` because it imports
# the trace helper that no default target builds; the workspace gate runs this
# script, and an absent advertised-route check must not become a build-only
# success.
#
# Every scenario this example's scripts/test.sh runs parses the broker's
# protocol trace, so the broker always runs with `-DV`, which adds the trace
# and changes no broker behaviour.  The broker's port is passed as the driver's
# first argument and in `NATS_JETSTREAM_DLQ_PORT`, and the trace's path in
# `NATS_JETSTREAM_DLQ_BROKER_LOG`.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-dlq/scripts/test.sh [duplicate|dead-letter|eviction|policy-boundary]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

selector="${1:-duplicate}"
exe_target=""
exe_name=""
case "$selector" in
  duplicate)
    exe_target="jetstream-dlq-duplicate-contract"
    exe_name="jetstream-dlq-duplicate-contract"
    ;;
  dead-letter)
    exe_target="jetstream-dlq-dead-letter-contract"
    exe_name="jetstream-dlq-dead-letter-contract"
    ;;
  eviction)
    exe_target="jetstream-dlq-eviction-contract"
    exe_name="jetstream-dlq-eviction-contract"
    ;;
  policy-boundary)
    exe_target="jetstream-dlq-policy-boundary-contract"
    exe_name="jetstream-dlq-policy-boundary-contract"
    ;;
  *)
    echo "unknown scenario selector '$selector': expected duplicate, dead-letter, eviction, policy-boundary, or no argument for duplicate" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
mkdir -p "$tmp/store"
broker_pid=""

cleanup() {
  harness_stop_children
  rm -rf "$tmp"
}
harness_trap cleanup

echo "== $(nats-server --version)"

lake build

# The scenario's driver is an executable target the default targets do not
# build, so the harness builds it by name before it runs.
lake build "$exe_target"

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which the shared harness reads.  `-DV` adds the protocol trace
# the driver parses; it changes no broker behaviour.
harness_start_nats "$tmp/broker.log" -js -DV -sd "$tmp/store"
broker_pid="$HARNESS_NATS_PID"
port="$(harness_await_nats "$broker_pid" "$tmp/broker.log")"

if [[ ! -x ".lake/build/bin/$exe_name" ]]; then
  echo ".lake/build/bin/$exe_name is absent after building $exe_target:" >&2
  echo "the $selector driver is required, so the broker on 127.0.0.1:$port was started" >&2
  echo "but nothing could run." >&2
  exit 1
fi

NATS_JETSTREAM_DLQ_PORT="$port" \
  NATS_JETSTREAM_DLQ_BROKER_LOG="$tmp/broker.log" \
  harness_run_bounded 120 ".lake/build/bin/$exe_name" "$port"
