#!/usr/bin/env bash
# Run a JetStream echo scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument keeps the
# round trip, so an existing invocation of this script is unchanged.
#
#   (no argument)  JE1  the round trip:                 JetStreamEchoContract.lean
#   JE2            terminal malformed work:             JetStreamEchoTermContract.lean
#   JE3            failed echo publication, redelivery: JetStreamEchoNakContract.lean
#
# The broker is `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  The store
# directory and the broker are both removed by the exit trap, so a run leaves
# no process and no state behind.
#
# The example's server and client are built first; JE3 additionally builds
# `jetstream-echo-fault-server`, the test-only worker whose first echo
# publication is refused, because it is not a default target. The selected
# native driver target is built and its binary run from this directory,
# receiving the broker's port as its first argument and in
# `NATS_JETSTREAM_ECHO_PORT`. JE2 and JE3 parse the
# broker's protocol trace, so their broker runs with `-DV` and its log path is
# passed in `NATS_JETSTREAM_ECHO_BROKER_LOG`; JE1's broker invocation is
# unchanged.  The driver is required: a run without it fails, because the
# workspace gate runs this script and an absent advertised-route check must not
# become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-echo/scripts/test.sh [JE2|JE3]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

selector="${1:-JE1}"
case "$selector" in
  JE1)
    driver="JetStreamEchoContract.lean"
    target="jetstream-echo-contract"
    trace=0
    ;;
  JE2)
    driver="JetStreamEchoTermContract.lean"
    target="jetstream-echo-term-contract"
    trace=1
    ;;
  JE3)
    driver="JetStreamEchoNakContract.lean"
    target="jetstream-echo-nak-contract"
    trace=1
    ;;
  *)
    echo "unknown scenario selector '$selector': expected JE2 or JE3, or no argument for JE1" >&2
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

lake build "$target"
if [[ "$selector" == "JE3" ]]; then
  lake build jetstream-echo-fault-server
fi

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which the shared harness reads.  `-DV` adds the protocol trace
# the JE2 and JE3 drivers parse; it changes no broker behaviour.
if (( trace )); then
  harness_start_nats "$tmp/broker.log" -js -DV -sd "$tmp/store"
else
  harness_start_nats "$tmp/broker.log" -js -sd "$tmp/store"
fi
broker_pid="$HARNESS_NATS_PID"
port="$(harness_await_nats "$broker_pid" "$tmp/broker.log")"

if [[ ! -f "$driver" ]]; then
  echo "$driver is absent: the $selector driver is required," >&2
  echo "so the broker on 127.0.0.1:$port was started but nothing could run." >&2
  exit 1
fi

if (( trace )); then
  NATS_JETSTREAM_ECHO_BROKER_LOG="$tmp/broker.log" \
  NATS_JETSTREAM_ECHO_PORT="$port" \
    harness_run_bounded 120 ".lake/build/bin/$target" "$port"
else
  NATS_JETSTREAM_ECHO_PORT="$port" \
    harness_run_bounded 120 ".lake/build/bin/$target" "$port"
fi
