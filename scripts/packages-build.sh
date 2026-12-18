#!/usr/bin/env bash
# Build the core and every optional package, and run the core's checks.
#
# This is the build-only helper. The full gate, which also runs the
# leanin-nats-transport package's contract drivers and selectors, the auth and
# auth-nkey checks, and every example package's build and live scenarios, is
# `scripts/check.sh`; `nix flake check` runs that script in a sandbox. The
# auth-nkey live script runs inside the workspace gate.
#
# The core is the repository root and has no Lake dependencies.  A package
# under packages/ declares its own; this script builds it where it lives so a
# package's dependencies never leak into the core's build.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

lake build
.lake/build/bin/nats-test

shopt -s nullglob
for dir in packages/*/ examples/*/; do
  # A package may use the TOML configuration or the Lean DSL; the auth-nkey
  # package needs the DSL to register its C target.
  { [ -f "$dir/lakefile.toml" ] || [ -f "$dir/lakefile.lean" ]; } || continue
  echo "== building $dir"
  (cd "$dir" && lake build)
done
