#!/usr/bin/env bash
# Run the workspace gate including the slow contract executables: four `wss://`
# clients and nine direct-TLS clients, the transport-leanin package's TLS and
# `wss://` selectors, which generate certificates and start real brokers or
# test-controlled loopback peers.  The default `scripts/check.sh` skips them
# for the fast CI gate.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export NATS_LEAN_SLOW=1
exec bash "$root/scripts/check.sh" "$@"
