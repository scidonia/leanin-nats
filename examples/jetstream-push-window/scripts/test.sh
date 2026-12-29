#!/usr/bin/env bash
# Run the push-window contract.
#
# The optional first argument selects the scenario; no argument runs PW1.
#
#   (no argument)  PW1       live broker: order, omitted default, zero
#   PW1-CAP                  fake transport: the finite window cap
#
# PW1 starts `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  `-DV` adds
# the protocol trace the driver parses to bind deliveries and settlements to
# the broker's connections; it changes no broker behaviour.  The store, the
# trace and the broker are all removed by the exit trap, so a run leaves no
# process and no state behind.
#
# PW1-CAP needs no broker: the driver drives the public `Push.run` over the
# caller-supplied fake `Push.Ops`, so this script builds the package and runs
# the driver in its cap mode without starting a server or reading a trace.
#
# The example package is built first. The live selector runs the built native
# `jetstream-push-window-contract` binary; PW1-CAP keeps the `lake env lean
# --run` interpreter path because it never reaches the transport. The live
# selector receives the broker's client port as its first argument and in
# `NATS_JETSTREAM_PUSH_WINDOW_PORT`, and the trace's
# path as its second argument and in
# `NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG`.  The driver is required: a run
# without it fails, because a contract must not become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-push-window/scripts/test.sh [PW1|PW1-CAP]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

selector="${1:-PW1}"
case "$selector" in
  PW1)
    driver="JetStreamPushWindowContract.lean"
    mode="live"
    ;;
  PW1-CAP)
    driver="JetStreamPushWindowContract.lean"
    mode="cap"
    ;;
  *)
    echo "unknown scenario selector '$selector': expected PW1, PW1-CAP, or no argument" >&2
    exit 2
    ;;
esac

if [[ ! -f "$driver" ]]; then
  echo "$driver is absent: the $selector driver is required." >&2
  exit 1
fi

lake build

if [[ "$mode" == "cap" ]]; then
  # No broker: the fake transport and the scripted deliveries are inside the
  # driver, and this mode never reaches the transport.
  leanin_lib=".lake/packages/leanin/.lake/build/lib"
  harness_run_bounded 180 lake env lean \
    --load-dynlib="$leanin_lib/libleanin_LeanIn.so" \
    --run "$driver" --cap-only
  exit $?
fi

target="jetstream-push-window-contract"
lake build "$target"

tmp="$(mktemp -d)"
mkdir -p "$tmp/store"
broker_pid=""

cleanup() {
  harness_stop_children
  rm -rf "$tmp"
}
harness_trap cleanup

echo "== $(nats-server --version)"

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which the shared harness reads.
harness_start_nats "$tmp/broker.log" -js -DV -sd "$tmp/store"
broker_pid="$HARNESS_NATS_PID"
port="$(harness_await_nats "$broker_pid" "$tmp/broker.log")"

NATS_JETSTREAM_PUSH_WINDOW_PORT="$port" \
NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG="$tmp/broker.log" \
  harness_run_bounded 180 ".lake/build/bin/$target" "$port" "$tmp/broker.log"
