#!/usr/bin/env bash
# Run a JetStream KV scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument runs KV1.
#
#   (no argument)  KV1  put/get/delete, absent and deleted keys: JetStreamKvKV1Contract.lean
#   KV2                create-if-absent refuses an existing key: JetStreamKvKV2Contract.lean
#   KV3                compare-and-update refuses a stale revision: JetStreamKvKV3Contract.lean
#   KV4                bucket watch returns put/delete/purge entries in order: JetStreamKvKV4Contract.lean
#   KV5                key watch returns its key and not another key's publish: JetStreamKvKV5Contract.lean
#   KV6                history returns a key's put revisions and delete marker: JetStreamKvKV6Contract.lean
#   KV7                purge removes old revisions and history keeps the marker: JetStreamKvKV7Contract.lean
#   KV8                bucket/key watches report writer events in order through a sentinel: JetStreamKvKV8Contract.lean
#   KV9                keys omit delete/purge markers and restore after a put: JetStreamKvKV9Contract.lean
#   KV10               bucket info/counts, history/age update, storage refusal, delete: JetStreamKvKV10Contract.lean
#   KV11               per-entry TTL readable then expiring to no-message; no-TTL control survives: JetStreamKvKV11Contract.lean
#   KV12               pattern watches a.* and a.> deliver matching keys in stream order, exclude deeper/sibling keys: JetStreamKvKV12Contract.lean
#   KV13               bucket purge returns stored count, erases markers, keeps stream/config/consumers: JetStreamKvKV13Contract.lean
#   KV14               domain-configured bridge/KV client API and fetch prefix plus default fetch control: JetStreamKvKV14Contract.lean
#
# The broker is `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  The store
# directory and the broker are both removed by the exit trap, so a run leaves
# no process and no state behind.
#
# KV14 additionally runs its broker with `jetstream { domain: KV14DOM }` and
# `-DV`, passing the broker log path in `NATS_JETSTREAM_KV_BROKER_LOG`; its
# driver parses the protocol trace.  No other selector sets that variable.
#
# The example package is built first, including the selected native driver
# target; the built binary runs from this directory and receives the broker's
# port as its first argument and in `NATS_JETSTREAM_KV_PORT`.  The driver is
# required: a run without it fails,
# because an absent scenario check must not become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-kv/scripts/test.sh [KV2|KV3|KV4|KV5|KV6|KV7|KV8|KV9|KV10|KV11|KV12|KV13|KV14]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

selector="${1:-KV1}"
case "$selector" in
  KV1) driver="JetStreamKvKV1Contract.lean"; target="jetstream-kv-kv1-contract" ;;
  KV2) driver="JetStreamKvKV2Contract.lean"; target="jetstream-kv-kv2-contract" ;;
  KV3) driver="JetStreamKvKV3Contract.lean"; target="jetstream-kv-kv3-contract" ;;
  KV4) driver="JetStreamKvKV4Contract.lean"; target="jetstream-kv-kv4-contract" ;;
  KV5) driver="JetStreamKvKV5Contract.lean"; target="jetstream-kv-kv5-contract" ;;
  KV6) driver="JetStreamKvKV6Contract.lean"; target="jetstream-kv-kv6-contract" ;;
  KV7) driver="JetStreamKvKV7Contract.lean"; target="jetstream-kv-kv7-contract" ;;
  KV8) driver="JetStreamKvKV8Contract.lean"; target="jetstream-kv-kv8-contract" ;;
  KV9) driver="JetStreamKvKV9Contract.lean"; target="jetstream-kv-kv9-contract" ;;
  KV10) driver="JetStreamKvKV10Contract.lean"; target="jetstream-kv-kv10-contract" ;;
  KV11) driver="JetStreamKvKV11Contract.lean"; target="jetstream-kv-kv11-contract" ;;
  KV12) driver="JetStreamKvKV12Contract.lean"; target="jetstream-kv-kv12-contract" ;;
  KV13) driver="JetStreamKvKV13Contract.lean"; target="jetstream-kv-kv13-contract" ;;
  KV14) driver="JetStreamKvKV14Contract.lean"; target="jetstream-kv-kv14-contract" ;;
  *)
    echo "unknown scenario selector '$selector': expected KV1, KV2, KV3, KV4, KV5, KV6, KV7, KV8, KV9, KV10, KV11, KV12, KV13 or KV14" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
mkdir -p "$tmp/store"
broker_pid=""
port=""
domain_broker=0
if [[ "$selector" == "KV14" ]]; then
  domain_broker=1
  cat > "$tmp/domain.conf" <<'EOF'
jetstream {
  domain: KV14DOM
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

lake build "$target"

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which is what this loop reads.  KV14 configures a JetStream
# domain and `-DV` adds the protocol trace its driver parses.
if (( domain_broker )); then
  nats-server -a 127.0.0.1 -p -1 -js -DV -sd "$tmp/store" -c "$tmp/domain.conf" > "$tmp/broker.log" 2>&1 &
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

if (( domain_broker )); then
  NATS_JETSTREAM_KV_PORT="$port" NATS_JETSTREAM_KV_BROKER_LOG="$tmp/broker.log" \
    timeout 120 ".lake/build/bin/$target" "$port"
else
  NATS_JETSTREAM_KV_PORT="$port" timeout 120 ".lake/build/bin/$target" "$port"
fi
