#!/usr/bin/env bash
# The workspace gate: build the core, run its checks, then build and run the
# transport and auth package suites, the auth-nkey pure checks and flow
# contract, the echo build, the WebSocket scenario drivers and the three
# `wss://` contract executables (`nats-transport-ws-contract-wss-channel`,
# `-wss-direct` and `-wss-terminated`).  The auth-nkey
# live script runs separately.
#
# This is the full gate; `scripts/packages-build.sh` is the separate build-only
# helper, and `nix flake check` runs this script in a sandbox.  A step that
# fails stops the run.
#
# The auth-nkey live script (`examples/auth-nkey/scripts/test.sh`) is not part
# of this gate: it needs `natscli` and operator credentials it generates at run
# time, so it runs on its own where those are available.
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

step "examples/echo: build"
(cd examples/echo && lake build)

# The scenario drivers are modules with their own `main`, outside the package's
# import graph, so each is run directly against the built package.  Their peer
# modules are outside that graph too, so they are built here for the drivers to
# import.  A driver that blocks turns into a failed step rather than a hung gate.
step "packages/transport-ws: build the scenario peers"
(cd packages/transport-ws \
  && lake build \
    NatsTransportWsTest.ContractPeer \
    NatsTransportWsTest.ContractCommandPeer \
    NatsTransportWsTest.ContractLifecyclePeer \
    NatsTransportWsTest.ContractServicePeer)

drivers=(
  ContractStart
  ContractFlush
  ContractPublish
  ContractUnsubscribe
  ContractRequestReply
  ContractRequestTimeout
  ContractNextEvent
  ContractDrain
  ContractDrainDeadline
  ContractCloseDelivery
  ContractPostCloseRefusal
  ContractService
)

for driver in "${drivers[@]}"; do
  step "packages/transport-ws: driver $driver"
  (cd packages/transport-ws \
    && timeout 120 lake env lean --run "NatsTransportWsTest/$driver.lean")
done

# The three `wss://` contracts are non-default executables, so the package build
# above does not produce them.  Each runs the public client against a real
# broker: the run needs the shell's `openssl` and `nats-server` on `PATH`, and
# each executable links the package's C targets — the OpenSSL session bridge for
# all three, and the pre-terminated TLS terminator for the third.  A driver that
# blocks turns into a failed step rather than a hung gate.
step "packages/transport-ws: wss contracts"
(cd packages/transport-ws \
  && lake build \
    nats-transport-ws-contract-wss-channel \
    nats-transport-ws-contract-wss-direct \
    nats-transport-ws-contract-wss-terminated \
  && timeout 120 ./.lake/build/bin/nats-transport-ws-contract-wss-channel \
  && timeout 120 ./.lake/build/bin/nats-transport-ws-contract-wss-direct \
  && timeout 120 ./.lake/build/bin/nats-transport-ws-contract-wss-terminated)
