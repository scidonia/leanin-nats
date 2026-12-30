#!/usr/bin/env bash
# Run a system-plane monitoring scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument runs SP5.
#
#   (no argument)  SP5  server monitoring:  SysPlaneSP5Contract.lean
#   SP6                 account monitoring: SysPlaneSP6Contract.lean
#
# The broker is nats-server v2.15.3 reading a static config file under this
# run's temporary directory: a kernel-chosen loopback port, a JetStream store
# under the temporary directory, `system_account: SYS` and the accounts `SYS`
# (user sys / password syspass) and `APP` (JetStream enabled, user app /
# password apppass). The config file is written before the broker starts so a
# later RELOAD re-reads the same file, and the temporary directory and broker
# are removed by the exit trap. No external network is used.
#
# The example package is built first, including the selected native driver
# target; the built binary receives the broker's port as its first argument and
# in NATS_SYS_PLANE_PORT. The driver is required: a run without it fails,
# because an absent scenario check must not become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/sys-plane/scripts/test.sh [SP5|SP6]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

selector="${1:-SP5}"
case "$selector" in
  SP5) driver="SysPlaneSP5Contract.lean"; target="sys-plane-sp5-contract" ;;
  SP6) driver="SysPlaneSP6Contract.lean"; target="sys-plane-sp6-contract" ;;
  *)
    echo "unknown scenario selector '$selector': expected SP5 or SP6" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
broker_pid=""

cleanup() {
  harness_stop_children
  rm -rf "$tmp"
}
harness_trap cleanup

echo "== $(nats-server --version)"

lake build "$target"

# The config is written before the broker starts and has no `listen` member, so
# the harness's `-p -1` selects a kernel-chosen loopback port and a later RELOAD
# re-reads the same file without moving the listener.
cat > "$tmp/sys-plane.conf" <<EOF
jetstream {
  store_dir: "$tmp/js"
}
system_account: SYS
accounts {
  SYS {
    users: [{user: sys, password: syspass}]
  }
  APP {
    jetstream: enabled
    users: [{user: app, password: apppass}]
  }
}
EOF

harness_start_nats "$tmp/broker.log" -c "$tmp/sys-plane.conf"
broker_pid="$HARNESS_NATS_PID"
port="$(harness_await_nats "$broker_pid" "$tmp/broker.log")"

if [[ ! -f "$driver" ]]; then
  echo "$driver is absent: the $selector driver is required," >&2
  echo "so the broker on 127.0.0.1:$port was started but nothing could run." >&2
  exit 1
fi

NATS_SYS_PLANE_PORT="$port" harness_run_bounded 120 ".lake/build/bin/$target" "$port"
