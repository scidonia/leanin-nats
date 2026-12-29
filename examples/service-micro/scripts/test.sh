#!/usr/bin/env bash
# Run one service-micro contract scenario against a local real broker.
#
#   nix develop -c bash examples/service-micro/scripts/test.sh SM1
#   nix develop -c bash examples/service-micro/scripts/test.sh SM1 red
#
# SM1–SM4, SM10, SM11–SM16 build the example, start an isolated `nats-server`
# 2.15.3 on a kernel-chosen loopback port, and run
# `tests/MicroServiceContract.lean` against the responder(s) and caller or
# discovering clients on distinct connections.  SM5, SM6, SM8 and SM9 call the
# configuration API, and SM17 calls the service-error parser; they start no
# broker.  SM7 also starts an isolated broker and runs
# `tests/MicroJsonEscaping.lean`, which serves its own definition and checks
# that a `$SRV.INFO` response carrying a control character parses as JSON.  The
# broker and its temporary state are removed by the exit trap, so a run leaves
# no process and no state behind.
#
# The scenario driver serves the fixture's own definition in-process by default.
# `MICRO_SERVICE_EXTERNAL_RESPONDER` names a responder executable to start on
# the broker's port instead; the driver then starts no service and only the
# discovering client acts, so the same scenario bytes observe that responder.
# The executable receives the broker port as its first argument and reports
# readiness with the word `serving` on its standard output.
#
# The mode is explicit.  `fixed` (the default) serves the fixture's own
# definition in-process.  `red` requires MICRO_SERVICE_EXTERNAL_RESPONDER and
# never serves the fixture's own definition, so a red run that forgot its
# responder cannot silently pass in-process.  Only the SM1–SM4, SM10 and SM16
# live contract scenarios take a red route: SM11–SM15 are configured-route
# scenarios with no base red route and run in fixed mode only, SM5, SM6, SM8
# and SM9 configure a definition, SM17 parses error headers, and SM7 serves the
# definition it builds.
#
# The driver is required: a run without it fails, because an absent scenario
# must not become a build-only success.
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

selector="${1:-}"
case "$selector" in
  SM1|SM2|SM3|SM4|SM16) live=1; driver=contract ;;
  SM5|SM6|SM8|SM9|SM17) live=0; driver=contract ;;
  SM7) live=1; driver=escaping ;;
  SM10) live=1; driver=contract ;;
  SM11|SM12|SM13|SM14|SM15) live=1; driver=contract ;;
  *)
    echo "unknown scenario selector '${selector}': expected SM1, SM2, SM3, SM4, SM5, SM6, SM7, SM8, SM9, SM10, SM11, SM12, SM13, SM14, SM15, SM16 or SM17" >&2
    exit 2
    ;;
esac

mode="${2:-fixed}"
case "$mode" in
  fixed)
    if [[ "$driver" = contract ]] && [[ -n "${MICRO_SERVICE_EXTERNAL_RESPONDER:-}" ]]; then
      echo "fixed mode serves the fixture's own definition; use red mode for an external responder" >&2
      exit 2
    fi
    if [[ "$driver" = escaping ]] && [[ -n "${MICRO_SERVICE_EXTERNAL_RESPONDER:-}" ]]; then
      echo "SM7 serves the definition it builds; MICRO_SERVICE_EXTERNAL_RESPONDER is not used" >&2
      exit 2
    fi
    ;;
  red)
    if [[ "$driver" = escaping ]]; then
      echo "SM7 serves the definition it builds, so it has no red route." >&2
      exit 2
    fi
    case "$selector" in
      SM11|SM12|SM13|SM14|SM15)
        echo "$selector is a new-surface configured-route contract and has no base red route." >&2
        exit 2
        ;;
    esac
    if (( ! live )); then
      echo "red mode runs a live contract scenario; $selector is a config-only contract" >&2
      echo "scenario and starts no broker, so it has no external responder to observe." >&2
      exit 2
    fi
    if [[ -z "${MICRO_SERVICE_EXTERNAL_RESPONDER:-}" ]]; then
      echo "red mode requires MICRO_SERVICE_EXTERNAL_RESPONDER naming the base responder;" >&2
      echo "without it the fixture would serve its own definition and the run could pass." >&2
      exit 2
    fi
    ;;
  *)
    echo "unknown mode '$mode': expected fixed or red" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
broker_pid=""
responder_pid=""

cleanup() {
  if [[ -n "$responder_pid" ]] && kill -0 "$responder_pid" 2>/dev/null; then
    kill "$responder_pid" 2>/dev/null || true
    for _ in {1..50}; do
      kill -0 "$responder_pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$responder_pid" 2>/dev/null || true
    wait "$responder_pid" 2>/dev/null || true
  fi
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

lake build

port=""
driver_env=()
if (( live )); then
  echo "== $(nats-server --version)"
  nats-server -a 127.0.0.1 -p -1 > "$tmp/broker.log" 2>&1 &
  broker_pid=$!

  # `-p -1` lets the kernel choose a free port; the broker reports it on its
  # readiness line, which is what this loop reads.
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

  if [[ "$mode" = red ]]; then
    "$MICRO_SERVICE_EXTERNAL_RESPONDER" "$port" > "$tmp/responder.log" 2>&1 &
    responder_pid=$!
    for _ in {1..200}; do
      if ! kill -0 "$responder_pid" 2>/dev/null; then
        echo "the external responder exited before it was ready:" >&2
        cat "$tmp/responder.log" >&2
        exit 1
      fi
      if [[ -f "$tmp/responder.log" ]] && grep -q "serving" "$tmp/responder.log"; then
        break
      fi
      sleep 0.05
    done
    if ! grep -q "serving" "$tmp/responder.log" 2>/dev/null; then
      echo "the external responder did not report readiness:" >&2
      cat "$tmp/responder.log" >&2
      exit 1
    fi
    driver_env+=("MICRO_SERVICE_RESPONDER=external")
  fi

fi

case "$driver" in
  contract) driver_file="tests/MicroServiceContract.lean"; target="micro-service-contract" ;;
  escaping) driver_file="tests/MicroJsonEscaping.lean"; target="micro-json-escaping" ;;
esac

if [[ ! -f "$driver_file" ]]; then
  echo "$driver_file is absent: the $selector scenario is required," >&2
  echo "so nothing could run." >&2
  exit 1
fi

lake build "$target"

if [[ "$driver" = escaping ]]; then
  # The escaping check serves its own definition and takes only the broker port.
  timeout 120 ".lake/build/bin/$target" "$port"
elif (( live )); then
  env "${driver_env[@]}" \
    timeout 120 ".lake/build/bin/$target" "$selector" "$port"
else
  timeout 120 ".lake/build/bin/$target" "$selector"
fi
