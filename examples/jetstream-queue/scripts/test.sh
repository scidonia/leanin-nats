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
# The scenario driver is `JetStreamQueueJQ1Contract.lean` in this example.  It
# runs in `examples/jetstream-service`'s Lake environment, which already
# carries the core and the TCP transport: the example package's own manifest
# and modules are not needed, and the public `Push.run` API is driven directly.
# The harness builds only that environment's support/transport/push chain.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-queue/scripts/test.sh JQ1
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
root="$(cd "$package/../.." && pwd)"

selector="${1:-JQ1}"
case "$selector" in
  JQ1)
    driver="$package/JetStreamQueueJQ1Contract.lean"
    ;;
  *)
    echo "unknown scenario selector '$selector': expected JQ1" >&2
    exit 2
    ;;
esac

echo "== $(nats-server --version)"

tmp="$(mktemp -d)"
mkdir -p "$tmp/grouped-store" "$tmp/control-store"
grouped_pid=""
control_pid=""

cleanup() {
  for pid in "$grouped_pid" "$control_pid"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      for _ in {1..50}; do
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

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line.  `-DV` adds the protocol trace the driver parses and changes
# no broker behavior.
start_broker() { # store-dir log-path
  nats-server -a 127.0.0.1 -p -1 -js -DV -sd "$1" > "$2" 2>&1 &
  echo $!
}

await_broker() { # pid log-path -> client port
  local pid="$1" log="$2" text rest candidate
  for _ in {1..200}; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "nats-server exited before it was ready:" >&2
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
        echo "$candidate"
        return 0
      fi
    fi
    sleep 0.05
  done
  echo "nats-server did not report a client port:" >&2
  cat "$log" >&2
  return 1
}

grouped_pid="$(start_broker "$tmp/grouped-store" "$tmp/grouped.log")"
control_pid="$(start_broker "$tmp/control-store" "$tmp/control.log")"
grouped_port="$(await_broker "$grouped_pid" "$tmp/grouped.log")"
control_port="$(await_broker "$control_pid" "$tmp/control.log")"

if [[ ! -f "$driver" ]]; then
  echo "$driver is absent: the $selector driver is required," >&2
  echo "so the brokers on 127.0.0.1:$grouped_port and 127.0.0.1:$control_port were started but" >&2
  echo "nothing could run." >&2
  exit 1
fi

(
  cd "$root/examples/jetstream-service"
  lake build JetStreamServicePush
  timeout 180 lake env lean --run "$driver" \
    "$grouped_port" "$tmp/grouped.log" "$control_port" "$tmp/control.log"
)
