#!/usr/bin/env bash
# Run the workspace gate including the slow WSS contract executables, which
# generate certificates and start real brokers.  The default `scripts/check.sh`
# skips them for the fast CI gate.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export NATS_LEAN_SLOW=1
exec bash "$root/scripts/check.sh" "$@"
