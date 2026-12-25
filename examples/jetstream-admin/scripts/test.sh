#!/usr/bin/env bash
# Run a JetStream administration scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument runs AD1.
#
#   (no argument)  AD1  stream create/info/update/delete: JetStreamAdminAD1Contract.lean
#   AD2                consumer create/info/delete:      JetStreamAdminAD2Contract.lean
#   AD3                stream and consumer list/names:   JetStreamAdminAD3Contract.lean
#   AD4                stream config breadth round trip: JetStreamAdminAD4Contract.lean
#   AD5                consumer config breadth round trip: JetStreamAdminAD5Contract.lean
#   AD6                direct get by sequence and last subject: JetStreamAdminAD6Contract.lean
#   AD7                message get by sequence with parsed headers: JetStreamAdminAD7Contract.lean
#   AD8                message delete and typed missing-sequence error: JetStreamAdminAD8Contract.lean
#   AD9                stream purge by sequence and keep bounds: JetStreamAdminAD9Contract.lean
#   AD10               stream purge by subject filter: JetStreamAdminAD10Contract.lean
#   AD11               account info and limits match the configured limits: JetStreamAdminAD11Contract.lean
#   AD12               consumer pause/resume with structured info: JetStreamAdminAD12Contract.lean
#
# The broker is `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  The script
# prints the broker's observed version, and the store directory and the broker
# are both removed by the exit trap, so a run leaves no process and no state
# behind.  No external network is used.
#
# The example package is built first, including the selected native driver
# target; the built binary runs from this directory and receives the broker's
# port as its first argument and in `NATS_JETSTREAM_ADMIN_PORT`.  The driver is
# required: a run without it fails,
# because an absent scenario check must not become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-admin/scripts/test.sh [AD2|AD3|AD4|AD5|AD6|AD7|AD8|AD9|AD10|AD11|AD12]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

selector="${1:-AD1}"
case "$selector" in
  AD1) driver="JetStreamAdminAD1Contract.lean"; target="jetstream-admin-ad1-contract" ;;
  AD2) driver="JetStreamAdminAD2Contract.lean"; target="jetstream-admin-ad2-contract" ;;
  AD3) driver="JetStreamAdminAD3Contract.lean"; target="jetstream-admin-ad3-contract" ;;
  AD4) driver="JetStreamAdminAD4Contract.lean"; target="jetstream-admin-ad4-contract" ;;
  AD5) driver="JetStreamAdminAD5Contract.lean"; target="jetstream-admin-ad5-contract" ;;
  AD6) driver="JetStreamAdminAD6Contract.lean"; target="jetstream-admin-ad6-contract" ;;
  AD7) driver="JetStreamAdminAD7Contract.lean"; target="jetstream-admin-ad7-contract" ;;
  AD8) driver="JetStreamAdminAD8Contract.lean"; target="jetstream-admin-ad8-contract" ;;
  AD9) driver="JetStreamAdminAD9Contract.lean"; target="jetstream-admin-ad9-contract" ;;
  AD10) driver="JetStreamAdminAD10Contract.lean"; target="jetstream-admin-ad10-contract" ;;
  AD11) driver="JetStreamAdminAD11Contract.lean"; target="jetstream-admin-ad11-contract" ;;
  AD12) driver="JetStreamAdminAD12Contract.lean"; target="jetstream-admin-ad12-contract" ;;
  *)
    echo "unknown scenario selector '$selector': expected AD1, AD2, AD3, AD4, AD5, AD6, AD7, AD8, AD9, AD10, AD11 or AD12" >&2
    exit 2
    ;;
esac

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

lake build "$target"

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which is what this loop reads.  AD11 configures explicit
# account limits and a credential-less default user landing in that account;
# every other scenario keeps the default broker.
if [[ "$selector" == "AD11" ]]; then
  cat > "$tmp/ad11.conf" <<'EOF'
jetstream {
  max_mem_store: 64000000
  max_file_store: 128000000
}
accounts {
  APP {
    users: [{user: app, password: pass}]
    jetstream {
      max_memory: 32000000
      max_store: 96000000
      max_streams: 7
      max_consumers: 9
      max_ack_pending: 11
      memory_max_stream_bytes: 16000000
      store_max_stream_bytes: 48000000
      max_bytes_required: true
    }
  }
}
no_auth_user: app
EOF
  nats-server -c "$tmp/ad11.conf" -a 127.0.0.1 -p -1 -js -sd "$tmp/store" > "$tmp/broker.log" 2>&1 &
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

NATS_JETSTREAM_ADMIN_PORT="$port" timeout 120 ".lake/build/bin/$target" "$port"
