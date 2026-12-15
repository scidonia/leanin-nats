#!/usr/bin/env bash
# Run the workspace gate including the slow transport-leanin selectors: the
# channel TLS and `wss://` selectors with the `wsf` framing probe, the client
# TLS and `wss://` selectors, and the service `tls` selector, which generate
# certificates and start real brokers or test-controlled loopback peers. The
# default `scripts/check.sh` skips them for the fast CI gate.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export NATS_LEAN_SLOW=1
exec bash "$root/scripts/check.sh" "$@"
