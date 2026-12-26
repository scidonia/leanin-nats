#!/usr/bin/env bash
# Run the workspace gate including the slow transport-leanin selectors: the
# channel and client TLS and `wss://` selectors — including client
# certificate/key and server-name configuration, insecure-skip-verify refusal,
# negotiated TLS facts, certificate reload and the `tls_required` plaintext
# refusal — the client cluster discovery and failover selector, the `wsf`
# framing probe, and the service `tls` selector, which generate certificates
# and start real brokers or test-controlled loopback peers. The default
# `scripts/check.sh` skips them for the fast CI gate.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export NATS_LEAN_SLOW=1
exec bash "$root/scripts/check.sh" "$@"
