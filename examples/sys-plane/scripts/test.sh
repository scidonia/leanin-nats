#!/usr/bin/env bash
# Run a system-plane scenario against an isolated real broker.
#
# The optional first argument selects the scenario; no argument runs SP5.
#
#   (no argument)  SP5  server monitoring:  SysPlaneSP5Contract.lean
#   SP6                 account monitoring: SysPlaneSP6Contract.lean
#   SP7                 server control:     SysPlaneSP7Contract.lean
#   SP8                 account claims:     SysPlaneSP8Contract.lean
#   SP9                 user info:          SysPlaneSP9Contract.lean
#
# SP5, SP6, SP7 and SP9 run against the static system-account broker.  The
# broker is nats-server v2.15.3 reading a static config file under this run's
# temporary directory: a kernel-chosen loopback port, a JetStream store under
# the temporary directory, `system_account: SYS` and the accounts `SYS` (user
# sys / password syspass) and `APP` (JetStream enabled, user app / password
# apppass).  The config file is written before the broker starts so a later
# RELOAD re-reads the same file.
#
# SP8 runs against an operator + full directory resolver broker generated with
# `nats auth` under this run's temporary directory: an operator, a SYSTEM
# account and an APP account with their JWTs, a MISSING account whose JWT is
# not copied into the resolver, user credentials for `sys` and `app`, a FULL
# resolver directory holding the SYSTEM and APP account JWTs, and a broker
# config naming the operator JWT, the system account public key and the
# resolver with `allow_delete: true`.  No private key or JWT is committed.
#
# In both fixtures the temporary directory and broker are removed by the exit
# trap, and no external network is used.
#
# The example package is built first, including the selected native driver
# target; the built binary receives the broker's port.  The driver is
# required: a run without it fails, because an absent scenario check must not
# become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/sys-plane/scripts/test.sh [SP5|SP6|SP7|SP8|SP9]
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../../../scripts/lib/broker-harness.sh"
cd "$package"

selector="${1:-SP5}"
case "$selector" in
  SP5) driver="SysPlaneSP5Contract.lean"; target="sys-plane-sp5-contract" ;;
  SP6) driver="SysPlaneSP6Contract.lean"; target="sys-plane-sp6-contract" ;;
  SP7) driver="SysPlaneSP7Contract.lean"; target="sys-plane-sp7-contract" ;;
  SP8) driver="SysPlaneSP8Contract.lean"; target="sys-plane-sp8-contract" ;;
  SP9) driver="SysPlaneSP9Contract.lean"; target="sys-plane-sp9-contract" ;;
  *)
    echo "unknown scenario selector '$selector': expected SP5, SP6, SP7, SP8 or SP9" >&2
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

if [[ "$selector" == "SP8" ]]; then
  export HOME="$tmp/home"
  export XDG_DATA_HOME="$tmp/xdg"
  export XDG_CONFIG_HOME="$tmp/config"
  mkdir -p "$HOME" "$XDG_DATA_HOME" "$XDG_CONFIG_HOME" "$tmp/resolver"

  harness_run_bounded 30 nats auth operator add TEST >/dev/null
  harness_run_bounded 30 nats auth account add APP --operator TEST --defaults >/dev/null
  harness_run_bounded 30 nats auth account add MISSING --operator TEST --defaults >/dev/null
  harness_run_bounded 30 nats auth user add sys SYSTEM --operator TEST --defaults --credential "$tmp/sys.creds" >/dev/null
  harness_run_bounded 30 nats auth user add app APP --operator TEST --defaults --credential "$tmp/app.creds" >/dev/null

  store="$XDG_DATA_HOME/nats/nsc/stores/TEST"
  operator_jwt="$store/TEST.jwt"
  system_jwt="$store/accounts/SYSTEM/SYSTEM.jwt"
  app_jwt="$store/accounts/APP/APP.jwt"
  system_public="$(harness_run_bounded 30 nats auth operator info | sed -n 's/.*System Account: SYSTEM (\([A-Z0-9]*\)).*/\1/p')"
  app_public="$(harness_run_bounded 30 nats auth account info APP | sed -n 's/^Account APP (\([A-Z0-9]*\)).*/\1/p')"
  missing_public="$(harness_run_bounded 30 nats auth account info MISSING | sed -n 's/^Account MISSING (\([A-Z0-9]*\)).*/\1/p')"

  if [[ -z "$system_public" || -z "$app_public" || -z "$missing_public" ]]; then
    echo "could not read the operator's system, APP or MISSING account public key" >&2
    exit 1
  fi
  for file in "$operator_jwt" "$system_jwt" "$app_jwt" "$tmp/sys.creds" "$tmp/app.creds"; do
    if [[ ! -f "$file" ]]; then
      echo "nats auth did not generate $file" >&2
      exit 1
    fi
  done

  cp "$system_jwt" "$tmp/resolver/$system_public.jwt"
  cp "$app_jwt" "$tmp/resolver/$app_public.jwt"
  cat > "$tmp/operator.conf" <<EOF
operator: "$operator_jwt"
system_account: "$system_public"
resolver: { type: FULL, dir: "$tmp/resolver", allow_delete: true }
EOF

  harness_start_nats "$tmp/broker.log" -c "$tmp/operator.conf"
  broker_pid="$HARNESS_NATS_PID"
  port="$(harness_await_nats "$broker_pid" "$tmp/broker.log")"
  echo "== operator broker on 127.0.0.1:$port; system account $system_public; APP account $app_public"

  if [[ ! -f "$driver" ]]; then
    echo "$driver is absent: the $selector driver is required," >&2
    echo "so the broker on 127.0.0.1:$port was started but nothing could run." >&2
    exit 1
  fi

  harness_run_bounded 120 ".lake/build/bin/$target" \
    --port "$port" \
    --sys-creds "$tmp/sys.creds" \
    --app-creds "$tmp/app.creds" \
    --system-public "$system_public" \
    --app-public "$app_public" \
    --missing-public "$missing_public" \
    --app-jwt "$app_jwt"
else
  # The config is written before the broker starts and has no `listen` member,
  # so the harness's `-p -1` selects a kernel-chosen loopback port and a later
  # RELOAD re-reads the same file without moving the listener.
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
fi
