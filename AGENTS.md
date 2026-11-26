# Repository instructions

## Toolchain

Lean and Lake come from the flake. Run every toolchain command through it:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-test
nix flake check
```

The repository has no Lake dependencies: every module elaborates from Lean's own
library, so a build needs no network beyond the flake's own inputs.

`lean-toolchain` and the flake's `leanPackages.lean4` are one unit: moving one
without the other gives a `lake` that tries to fetch a toolchain of its own, and
the failure looks like a build failure rather than a missing toolchain.

## Tests

- Checks live in `NatsTest/`, in the `NatsTest` library, and run from the
  `nats-test` executable. Both are default targets, so `lake build` fails when a
  check does; `nix flake check` runs the same build and the suite in a sandbox.
- A check names the property it establishes, not the function it calls:
  "HPUB reports the header size and the header-plus-payload total" rather than
  "encodeHpub works".
- Wire behavior gets a check that distinguishes *incomplete* (`none`) from
  *malformed* (an error). A truncated frame must stay retryable, and a frame
  that cannot become valid must not.
- A failing run prints each check's line and its expected and actual bytes;
  `Bytes` renders as text when it is printable ASCII and as hex otherwise, so
  the CRLFs in a frame stay visible.

## Style

- `Nats/Wire.lean` is pure: no `IO`, no sockets. Transport belongs in its own
  module.
- Payload lengths are byte counts. Do not compute them from `String.length`.
- Protocol docstrings cite the sentence of the protocol they implement.
