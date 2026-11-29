#!/usr/bin/env bash
# The workspace gate: build the core, run its checks, then build and run the
# transport and auth package suites, the auth-nkey pure, flow and live checks,
# the echo build, the TCP and WebSocket scenario drivers (service scenarios
# included), and the three `wss://` contract executables
# (`nats-transport-ws-contract-wss-channel`, `-wss-direct` and
# `-wss-terminated`).
#
# The auth-nkey live script generates its own operator and account credentials
# with `nats auth` and starts its own brokers, so the gate needs `natscli` but
# no prepared credentials.
#
# The scenario drivers are the ones the `Running` sections of
# `packages/transport-tcp/tests/*.md` and `packages/transport-ws/tests/*.md`
# name; this script derives each package's list from its own scenario files
# rather than repeating them, so a new scenario enters the gate by adding its
# driver there.
#
# The three `wss://` contract executables are the slow set: each generates
# temporary certificates and starts a real broker, so they are not part of the
# default gate.  Set `NATS_LEAN_SLOW=1` (or run `scripts/check-slow.sh`) to
# include them.
#
# This is the full gate; `scripts/packages-build.sh` is the separate build-only
# helper, and `nix flake check` runs this script in a sandbox.  A step that
# fails stops the run.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

step() { printf '== %s\n' "$*"; }

step "core: lake build"
lake build

step "core: nats-test"
./.lake/build/bin/nats-test

step "packages/transport-tcp: build and checks"
(cd packages/transport-tcp && lake build && ./.lake/build/bin/nats-transport-tcp-test)

step "packages/transport-ws: build and checks"
(cd packages/transport-ws && lake build && ./.lake/build/bin/nats-transport-ws-test)

step "packages/auth: build and checks, pure and live (its own brokers)"
bash packages/auth/scripts/test.sh

step "packages/auth-nkey: build and pure checks"
(cd packages/auth-nkey && lake build && ./.lake/build/bin/nats-auth-nkey-test)

step "examples/auth-nkey: build and run the flow contract"
(cd examples/auth-nkey \
  && lake build nats-auth-nkey-flow-contract \
  && ./.lake/build/bin/nats-auth-nkey-flow-contract)

step "examples/auth-nkey: live checks (its own brokers)"
bash examples/auth-nkey/scripts/test.sh

step "examples/echo: build"
(cd examples/echo && lake build)

# The scenario drivers are modules with their own `main`, and they are run
# directly against the built package.  The modules each driver's `Running`
# section needs are built here first, so a driver never depends on an object
# that only an earlier invocation produced.  Each package derives its driver
# list from its own scenario files.  A driver that blocks turns into a failed
# step rather than a hung gate.
step "packages/transport-tcp: build the scenario modules"
(cd packages/transport-tcp \
  && lake build \
    NatsTransportTest.ContractServicePeer \
    NatsTransportTest.ContractServiceFailure)

# The driver list is the one the scenario files name, not a second list here.
# A scenario file that cannot be read is a failure, not a partial list: grep
# exits 1 when nothing matches, which falls through to the empty-list error
# below, and any higher status (an unreadable or missing file) stops the gate.
step "packages/transport-tcp: derive the scenario drivers"
grep_status=0
driver_matches="$(
  grep -hoE 'lake env lean --run NatsTransportTest/[A-Za-z0-9_]+\.lean' \
    packages/transport-tcp/tests/*.md
)" || grep_status=$?
if (( grep_status > 1 )); then
  echo "cannot read the scenario files under packages/transport-tcp/tests/*.md" >&2
  exit 1
fi
driver_names="$(
  if [[ -n "$driver_matches" ]]; then
    printf '%s\n' "$driver_matches" \
      | sed -E 's#.*NatsTransportTest/([A-Za-z0-9_]+)\.lean#\1#' \
      | sort -u
  fi
)"
if [[ -z "$driver_names" ]]; then
  echo "no scenario drivers named under packages/transport-tcp/tests/*.md" >&2
  exit 1
fi

drivers=()
while IFS= read -r driver; do
  if [[ ! -f "packages/transport-tcp/NatsTransportTest/$driver.lean" ]]; then
    echo "scenario driver NatsTransportTest/$driver.lean is named under" \
      "packages/transport-tcp/tests but has no file" >&2
    exit 1
  fi
  drivers+=("$driver")
done <<< "$driver_names"

printf 'scenario drivers, transport-tcp (%d): %s\n' \
  "${#drivers[@]}" "${drivers[*]}"

for driver in "${drivers[@]}"; do
  step "packages/transport-tcp: driver $driver"
  (cd packages/transport-tcp \
    && timeout 120 lake env lean --run "NatsTransportTest/$driver.lean")
done

step "packages/transport-ws: build the scenario modules"
(cd packages/transport-ws \
  && lake build \
    NatsTransportWsTest.ContractPeer \
    NatsTransportWsTest.ContractCommandPeer \
    NatsTransportWsTest.ContractLifecyclePeer \
    NatsTransportWsTest.ContractServicePeer \
    NatsTransportWsTest.ContractServiceFailurePeer)

# The driver list is the one the scenario files name, not a second list here.
# A scenario file that cannot be read is a failure, not a partial list: grep
# exits 1 when nothing matches, which falls through to the empty-list error
# below, and any higher status (an unreadable or missing file) stops the gate.
step "packages/transport-ws: derive the scenario drivers"
grep_status=0
driver_matches="$(
  grep -hoE 'lake env lean --run NatsTransportWsTest/[A-Za-z0-9_]+\.lean' \
    packages/transport-ws/tests/*.md
)" || grep_status=$?
if (( grep_status > 1 )); then
  echo "cannot read the scenario files under packages/transport-ws/tests/*.md" >&2
  exit 1
fi
driver_names="$(
  if [[ -n "$driver_matches" ]]; then
    printf '%s\n' "$driver_matches" \
      | sed -E 's#.*NatsTransportWsTest/([A-Za-z0-9_]+)\.lean#\1#' \
      | sort -u
  fi
)"
if [[ -z "$driver_names" ]]; then
  echo "no scenario drivers named under packages/transport-ws/tests/*.md" >&2
  exit 1
fi

drivers=()
while IFS= read -r driver; do
  if [[ ! -f "packages/transport-ws/NatsTransportWsTest/$driver.lean" ]]; then
    echo "scenario driver NatsTransportWsTest/$driver.lean is named under" \
      "packages/transport-ws/tests but has no file" >&2
    exit 1
  fi
  drivers+=("$driver")
done <<< "$driver_names"

printf 'scenario drivers, transport-ws (%d): %s\n' \
  "${#drivers[@]}" "${drivers[*]}"

for driver in "${drivers[@]}"; do
  step "packages/transport-ws: driver $driver"
  (cd packages/transport-ws \
    && timeout 120 lake env lean --run "NatsTransportWsTest/$driver.lean")
done

if [[ "${NATS_LEAN_SLOW:-0}" == "1" ]]; then
  # The three `wss://` contracts are non-default executables, so the package
  # build above does not produce them.  Each runs the public client against a
  # real broker: the run needs the shell's `openssl` and `nats-server` on
  # `PATH`, and each executable links the package's C targets — the OpenSSL
  # session bridge for all three, and the pre-terminated TLS terminator for the
  # third.  A driver that blocks turns into a failed step rather than a hung
  # gate.  This is the slow set; the default gate skips it.
  step "packages/transport-ws: wss contracts (slow set)"
  (cd packages/transport-ws \
    && lake build \
      nats-transport-ws-contract-wss-channel \
      nats-transport-ws-contract-wss-direct \
      nats-transport-ws-contract-wss-terminated \
    && echo 'wss contract: channel' \
    && timeout 120 ./.lake/build/bin/nats-transport-ws-contract-wss-channel \
    && echo 'wss contract: direct' \
    && timeout 120 ./.lake/build/bin/nats-transport-ws-contract-wss-direct \
    && echo 'wss contract: terminated' \
    && timeout 120 ./.lake/build/bin/nats-transport-ws-contract-wss-terminated)
else
  printf '== packages/transport-ws: wss contracts (slow set; NATS_LEAN_SLOW=1 to run)\n'
fi
