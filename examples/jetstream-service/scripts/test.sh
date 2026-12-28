#!/usr/bin/env bash
# Run a JetStream service scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument runs JS1.
#
#   (no argument)  JS1  JetStreamServiceJS1Contract.lean
#   JS2                JetStreamServiceJS2Contract.lean
#   JS3                JetStreamServiceJS3Contract.lean
#   JS4                JetStreamServiceJS4Contract.lean
#   JS5                JetStreamServiceJS5Contract.lean (built executable)
#   JSB1               JetStreamServiceBindingContract.lean (built executable)
#   JSB2               JetStreamServicePushWindowContract.lean (built executable)
#   JSB3               JetStreamServiceGroupedPolicyContract.lean (built executable)
#   JSB4               JetStreamServiceAckPolicyNoneContract.lean (built executable)
#   JSB5               JetStreamServiceAckPolicyAllContract.lean (built executable)
#   JSB6               JetStreamServiceWorkingContract.lean (built executable)
#
# The broker is `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  The store
# directory and the broker are both removed by the exit trap, so a run leaves
# no process and no state behind.
#
# The example package is built first; the selected native driver target is
# built and its binary run from this directory (JS4 stays core-only on
# `lake env lean --run`), receiving the broker's port as its first argument and
# in `NATS_JETSTREAM_SERVICE_PORT`. The driver is required: a run without it
# fails, because the workspace gate runs this script and an absent
# advertised-route check must not become a build-only success.
#
# A scenario whose driver parses the broker's protocol trace runs its broker
# with `-DV`, which adds the trace and changes no broker behaviour, and its log
# path is passed in `NATS_JETSTREAM_SERVICE_BROKER_LOG`.  The JS1–JS3 and
# JSB1–JSB6 drivers do that: they bind publications, deliveries and settlements
# on the broker's connections.  A driver that parses the trace selects it the
# same way.
#
# JS4's driver parses no trace.  It ends the broker while the pull server is
# connected, so its selector runs the broker without `-DV` and passes the
# broker's process id in `NATS_JETSTREAM_SERVICE_BROKER_PID`; no other selector
# receives it.
#
# JS5 additionally configures the broker with `jetstream { domain: JS5DOM }`
# and parses its `-DV` trace to bind the domain-prefixed API and fetch requests
# and the same-run default-prefix fetch control.  Its driver is a non-default
# `lean_exe` target built and run by name.
#
# JSB1's, JSB2's, JSB3's, JSB4's, JSB5's and JSB6's drivers are non-default
# `lean_exe` targets, because they import the service binding module that none
# of the default targets build.  Each selector builds its target and runs it
# with the broker's port as its first argument and the same environment
# variables; the driver parses the trace, so the broker runs with `-DV`.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-service/scripts/test.sh [JS2|JS3|JS4|JS5|JSB1|JSB2|JSB3|JSB4|JSB5|JSB6]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

selector="${1:-JS1}"
extra_target=""
exe_target=""
exe_name=""
broker_pid_env=0
domain_broker=0
case "$selector" in
  JS1)
    driver="JetStreamServiceJS1Contract.lean"
    trace=1
    exe_target="jetstream-service-js1-contract"
    exe_name="jetstream-service-js1-contract"
    ;;
  JS2)
    driver="JetStreamServiceJS2Contract.lean"
    trace=1
    exe_target="jetstream-service-js2-contract"
    exe_name="jetstream-service-js2-contract"
    ;;
  JS3)
    driver="JetStreamServiceJS3Contract.lean"
    trace=1
    extra_target="jetstream-service-push-fault-server"
    exe_target="jetstream-service-js3-contract"
    exe_name="jetstream-service-js3-contract"
    ;;
  JS4)
    driver="JetStreamServiceJS4Contract.lean"
    trace=0
    broker_pid_env=1
    ;;
  JS5)
    driver="JetStreamServiceJS5Contract.lean"
    trace=1
    domain_broker=1
    exe_target="jetstream-service-js5-contract"
    exe_name="jetstream-service-js5-contract"
    ;;
  JSB1)
    driver="JetStreamServiceBindingContract.lean"
    trace=1
    exe_target="jetstream-service-binding-contract"
    exe_name="jetstream-service-binding-contract"
    ;;
  JSB2)
    driver="JetStreamServicePushWindowContract.lean"
    trace=1
    exe_target="jetstream-service-push-window-contract"
    exe_name="jetstream-service-push-window-contract"
    ;;
  JSB3)
    driver="JetStreamServiceGroupedPolicyContract.lean"
    trace=1
    exe_target="jetstream-service-grouped-policy-contract"
    exe_name="jetstream-service-grouped-policy-contract"
    ;;
  JSB4)
    driver="JetStreamServiceAckPolicyNoneContract.lean"
    trace=1
    exe_target="jetstream-service-ack-policy-none-contract"
    exe_name="jetstream-service-ack-policy-none-contract"
    ;;
  JSB5)
    driver="JetStreamServiceAckPolicyAllContract.lean"
    trace=1
    exe_target="jetstream-service-ack-policy-all-contract"
    exe_name="jetstream-service-ack-policy-all-contract"
    ;;
  JSB6)
    driver="JetStreamServiceWorkingContract.lean"
    trace=1
    exe_target="jetstream-service-working-contract"
    exe_name="jetstream-service-working-contract"
    ;;
  *)
    echo "unknown scenario selector '$selector': expected JS2, JS3, JS4, JS5, JSB1, JSB2, JSB3, JSB4, JSB5, JSB6, or no argument for JS1" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
mkdir -p "$tmp/store"
broker_pid=""
port=""
if (( domain_broker )); then
  cat > "$tmp/domain.conf" <<'EOF'
jetstream {
  domain: JS5DOM
}
EOF
fi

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

lake build

# The refused-result scenario drives the test-only fault worker, which is not a
# default target, so the harness builds it by name before the driver runs.
if [[ -n "$extra_target" ]]; then
  lake build "$extra_target"
fi

# The binding scenario's driver is an executable target that the default
# targets do not build, so the harness builds it by name as well.
if [[ -n "$exe_target" ]]; then
  lake build "$exe_target"
fi

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which is what this loop reads.  `-DV` adds the protocol trace
# a scenario driver parses; it changes no broker behaviour.  JS5 also supplies
# its domain configuration file.
if (( trace )); then
  if (( domain_broker )); then
    nats-server -a 127.0.0.1 -p -1 -js -DV -sd "$tmp/store" -c "$tmp/domain.conf" > "$tmp/broker.log" 2>&1 &
  else
    nats-server -a 127.0.0.1 -p -1 -js -DV -sd "$tmp/store" > "$tmp/broker.log" 2>&1 &
  fi
elif (( domain_broker )); then
  nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store" -c "$tmp/domain.conf" > "$tmp/broker.log" 2>&1 &
else
  nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store" > "$tmp/broker.log" 2>&1 &
fi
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

if [[ ! -f "$driver" ]]; then
  echo "$driver is absent: the $selector driver is required," >&2
  echo "so the broker on 127.0.0.1:$port was started but nothing could run." >&2
  exit 1
fi

driver_env=(NATS_JETSTREAM_SERVICE_PORT="$port")
if (( broker_pid_env )); then
  driver_env+=("NATS_JETSTREAM_SERVICE_BROKER_PID=$broker_pid")
fi
if (( trace )); then
  driver_env+=("NATS_JETSTREAM_SERVICE_BROKER_LOG=$tmp/broker.log")
fi
if [[ -n "$exe_name" ]]; then
  env "${driver_env[@]}" \
    timeout 120 ".lake/build/bin/$exe_name" "$port"
else
  leanin_lib=".lake/packages/leanin/.lake/build/lib"
  env "${driver_env[@]}" \
    timeout 120 lake env lean \
      --load-dynlib="$leanin_lib/libleanin_LeanIn.so" \
      --run "$driver" "$port"
fi
