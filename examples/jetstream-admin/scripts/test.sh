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
#   AD13               domain-configured admin/direct-get/publish API and trace: JetStreamAdminAD13Contract.lean
#   AD14               explicit-accounts prefix/remap admin API and trace: JetStreamAdminAD14Contract.lean
#   AD15               consumer priority/pause config round-trip with refusals: JetStreamAdminAD15Contract.lean
#   AD16               typed consumer priority-group info state: JetStreamAdminAD16Contract.lean
#   AD17               general publish Nats-TTL expiry, max_age and refusals: JetStreamAdminAD17Contract.lean
#   AD18               stream subject transforms config and live storage: JetStreamAdminAD18Contract.lean
#   AD19               multi-chunk snapshot/restore round-trip: JetStreamAdminAD19Contract.lean
#   AD20               snapshot/restore typed errors and subscription release: JetStreamAdminAD20Contract.lean
#   AD21               domain-configured snapshot/restore API prefix and trace: JetStreamAdminAD21Contract.lean
#   AD22               default-window snapshot in-flight delivery and bounded read: JetStreamAdminAD22Contract.lean
#
# The broker is `nats-server -js` with a store directory under this run's
# temporary directory, listening on a kernel-chosen loopback port.  The script
# prints the broker's observed version, and the store directory and the broker
# are both removed by the exit trap, so a run leaves no process and no state
# behind.  No external network is used.
#
# AD13 runs its broker with `jetstream { domain: AD13DOM }` and `-DV`, and AD14
# runs a static explicit-accounts SYS/A/B broker with `-DV`; both pass the
# broker log path in `NATS_JETSTREAM_ADMIN_BROKER_LOG` so the driver parses the
# protocol trace.  AD21 runs its broker with `jetstream { domain: AD21DOM }` and
# `-DV` and passes the broker log path in `NATS_JETSTREAM_ADMIN_BROKER_LOG`; no
# other selector sets that variable.
#
# The example package is built first, including the selected native driver
# target; the built binary runs from this directory and receives the broker's
# port as its first argument and in `NATS_JETSTREAM_ADMIN_PORT`.  The driver is
# required: a run without it fails,
# because an absent scenario check must not become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-admin/scripts/test.sh [AD2|AD3|AD4|AD5|AD6|AD7|AD8|AD9|AD10|AD11|AD12|AD13|AD14|AD15|AD16|AD17|AD18|AD19|AD20|AD21|AD22]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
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
  AD13) driver="JetStreamAdminAD13Contract.lean"; target="jetstream-admin-ad13-contract" ;;
  AD14) driver="JetStreamAdminAD14Contract.lean"; target="jetstream-admin-ad14-contract" ;;
  AD15) driver="JetStreamAdminAD15Contract.lean"; target="jetstream-admin-ad15-contract" ;;
  AD16) driver="JetStreamAdminAD16Contract.lean"; target="jetstream-admin-ad16-contract" ;;
  AD17) driver="JetStreamAdminAD17Contract.lean"; target="jetstream-admin-ad17-contract" ;;
  AD18) driver="JetStreamAdminAD18Contract.lean"; target="jetstream-admin-ad18-contract" ;;
  AD19) driver="JetStreamAdminAD19Contract.lean"; target="jetstream-admin-ad19-contract" ;;
  AD20) driver="JetStreamAdminAD20Contract.lean"; target="jetstream-admin-ad20-contract" ;;
  AD21) driver="JetStreamAdminAD21Contract.lean"; target="jetstream-admin-ad21-contract" ;;
  AD22) driver="JetStreamAdminAD22Contract.lean"; target="jetstream-admin-ad22-contract" ;;
  *)
    echo "unknown scenario selector '$selector': expected AD1, AD2, AD3, AD4, AD5, AD6, AD7, AD8, AD9, AD10, AD11, AD12, AD13, AD14, AD15, AD16, AD17, AD18, AD19, AD20, AD21 or AD22" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
mkdir -p "$tmp/store"
broker_pid=""
domain_broker=0
accounts_broker=0
ad21_domain_broker=0
if [[ "$selector" == "AD13" ]]; then
  domain_broker=1
  cat > "$tmp/ad13.conf" <<'EOF'
jetstream {
  domain: AD13DOM
}
EOF
elif [[ "$selector" == "AD14" ]]; then
  accounts_broker=1
  cat > "$tmp/ad14.conf" <<'EOF'
system_account: SYS
accounts {
  SYS {
    users: [{user: sys, password: ad14sys}]
  }
  A {
    users: [{user: a, password: ad14a}]
    mappings: { "$JS.MINE.API.>": "$JS.API.>" }
    imports: [
      { service: { account: B, subject: "$JS.API.>" }, to: "$JS.API.>" },
      { service: { account: B, subject: "ad14.>" }, to: "ad14.>" }
    ]
  }
  B {
    jetstream: enabled
    users: [{user: b, password: ad14b}]
    exports: [
      { service: "$JS.API.>", accounts: [A] },
      { service: "ad14.>", accounts: [A] }
    ]
  }
}
EOF
elif [[ "$selector" == "AD21" ]]; then
  ad21_domain_broker=1
  cat > "$tmp/ad21.conf" <<'EOF'
jetstream {
  domain: AD21DOM
}
EOF
fi

cleanup() {
  harness_stop_children
  rm -rf "$tmp"
}
harness_trap cleanup

echo "== $(nats-server --version)"

lake build "$target"

# `-p -1` lets the kernel choose a free port; the server reports it on its
# readiness line, which the shared harness reads.  AD11 configures explicit
# account limits and a credential-less default user landing in that account;
# AD13 configures a JetStream domain and `-DV`; AD14 configures static explicit
# accounts and `-DV`; AD21 configures a JetStream domain and `-DV`; every other
# scenario keeps the default broker.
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
  harness_start_nats "$tmp/broker.log" -c "$tmp/ad11.conf" -js -sd "$tmp/store"
elif (( domain_broker )); then
  harness_start_nats "$tmp/broker.log" -js -DV -sd "$tmp/store" -c "$tmp/ad13.conf"
elif (( accounts_broker )); then
  harness_start_nats "$tmp/broker.log" -js -DV -sd "$tmp/store" -c "$tmp/ad14.conf"
elif (( ad21_domain_broker )); then
  harness_start_nats "$tmp/broker.log" -js -DV -sd "$tmp/store" -c "$tmp/ad21.conf"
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

if (( domain_broker || accounts_broker || ad21_domain_broker )); then
  NATS_JETSTREAM_ADMIN_PORT="$port" NATS_JETSTREAM_ADMIN_BROKER_LOG="$tmp/broker.log" \
    harness_run_bounded 120 ".lake/build/bin/$target" "$port"
else
  NATS_JETSTREAM_ADMIN_PORT="$port" harness_run_bounded 120 ".lake/build/bin/$target" "$port"
fi
