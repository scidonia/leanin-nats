# Optional packages

The core is the repository root: the Lake package `nats` holds the pure
protocol, the client model, the service model — a handler with its contract, and
the responder session that runs it — and their invariants and checks. It has
**no Lake dependencies** — it elaborates from Lean's own library — and it never
imports anything from this directory.

Everything that chooses a runtime, a crypto implementation, or a wire transport
lives under `packages/` as its own Lake package:

| directory | what it is | depends on |
|---|---|---|
| `auth/` | the user/password and token credentials; no crypto | the core |
| `auth-nkey/` | seed-only NKey, seeded `.creds` JWT and bearer JWT; Ed25519 via OpenSSL | the core, OpenSSL |
| `transport-tcp/` | the socket reader/writer and the feed loop | the core, its runtime (Lean's `Std.Async`) |
| `transport-ws/` (planned) | the WebSocket framing over an HTTP library | the TCP package, the HTTP/WebSocket library |

`auth/`, `auth-nkey/` and `transport-tcp/` exist; `transport-ws/` is planned. A
package is added when its work starts, not before.

Runnable examples live in `examples/`, outside the packages: they use the
packages from outside, the way a caller does, and each is a worked use of a
published interface. `examples/echo/` is the echo service and client;
`examples/auth-nkey/` holds the fake-peer client-route scenarios and the live
NKey/seeded/bearer broker checks.

## The interfaces a package plugs into

The core establishes that these exist and never depends on an implementation:

- **Auth** — `Nats.Connection.Credential` (user/password, token, NKey, or
  JWT with an optional seed) and `Nats.Auth.Signer` (a function answering the
  server's nonce). The core carries a `Credential` and a `Signer`; a seeded JWT
  or NKey with no signer refuses to handshake rather than send an unsigned
  credential, while a bearer JWT (no seed) needs no signer. `noSigner` is the
  refusing default. A package supplies `Signer` implementations; two packages
  may implement the same algorithm side by side.
- **Transport** — the pure receive path (`Nats.Wire`/`Nats.Connection`/the
  client `feed` and the ordered effect list). A transport package owns the IO
  and calls that seam; the core never names a socket, a runtime thread, or a
  library.
- **Service** — the handler and its contract relation (in the core). A package
  may offer a facade over it but not an alternative semantics.

## Adding a package

1. Create `packages/<name>/lakefile.toml` with `[[require]] name = "nats"` and a
   relative `path` back to the root; keep the package's own dependencies there.
   The exception is a native C target: Lake 4.35's TOML has no key for a C
   source, so `auth-nkey` uses `lakefile.lean` with its C target, archive and
   `-lcrypto`, and OpenSSL is in the flake's shell and check inputs.
2. Build it with `lake build` from its directory — the workspace check does the
   same for every package it finds (`lakefile.toml` or `lakefile.lean`).
3. Say in the package's `README` what evidence it carries: the checks it runs,
   any proof it adds, and which dependency (a runtime, a crypto library) is
   trusted rather than proven.

The workspace check is `nix develop -c bash scripts/packages-build.sh`; it
builds the core, runs `nats-test`, and then builds every package under this
directory. `nix flake check` runs it in a sandbox. When a package pulls in a
dependency, that dependency belongs in the flake's check inputs and in the
package's own manifest — never in the core.

## Trust boundary

The core's proofs are the core's evidence. A package's runtime, its crypto, and
its HTTP library are the package's evidence and are named as such: a signature
this repository did not prove is not a signature this repository proved. The
`auth-nkey` OpenSSL bridge is trusted native code: it validates a 32-byte seed
and moves raw Ed25519 signature and public-key bytes, while the base64url and
NKey spellings are Lean code covered by checks. Its live evidence is limited to
the server version and configuration named in `packages/auth-nkey/README.md`.
