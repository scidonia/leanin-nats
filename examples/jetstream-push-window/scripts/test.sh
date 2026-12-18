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
  timeout 180 lake env lean \
    --load-dynlib="$leanin_lib/libnetuv.so" \
    --load-dynlib="$leanin_lib/libpinned_cell.so" \
    --load-dynlib="$leanin_lib/liblane_handoff_common.so" \
    --load-dynlib="$leanin_lib/liblane_handoff_spsc.so" \
    --load-dynlib="$leanin_lib/liblane_handoff_mpsc.so" \
    --load-dynlib="$leanin_lib/libsync_core.so" \
    --load-dynlib="$leanin_lib/libleanin_LeanIn.so" \
    --run "$driver" --cap-only
  exit $?
fi

target="jetstream-push-window-contract"
lake build "$target"

tmp="$(mktemp -d)"
mkdir -p "$tmp/store"
broker_pid=""
port=""

cleanup() {
  if [[ -n "$broker_pid" ]] && kill -0 "$broker_pid" 2>/dev/null; then
    kill "$broker_pid" 2>/dev/null || true
    for _ in {1..50}; do
      kill -0 "$broker_pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$broker_pid" 2>/dev/null || true
    wait "$broker_pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT INT TERM

echo "== $(nats-server --version)"

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which is what this loop reads.
nats-server -a 127.0.0.1 -p -1 -js -DV -sd "$tmp/store" > "$tmp/broker.log" 2>&1 &
broker_pid=$!

for _ in {1..200}; do
  if ! kill -0 "$broker_pid" 2>/dev/null; then
    echo "nats-server exited before it was ready:" >&2
    cat "$tmp/broker.log" >&2
    exit 1
  fi
  text=""
  if [[ -f "$tmp/broker.log" ]]; then
    text="$(< "$tmp/broker.log")"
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
  echo "nats-server did not report a client port:" >&2
  cat "$tmp/broker.log" >&2
  exit 1
fi

NATS_JETSTREAM_PUSH_WINDOW_PORT="$port" \
NATS_JETSTREAM_PUSH_WINDOW_BROKER_LOG="$tmp/broker.log" \
  timeout 180 ".lake/build/bin/$target" "$port" "$tmp/broker.log"
