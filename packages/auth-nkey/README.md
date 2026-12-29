# nats-auth-nkey

The optional package that implements the core's `Nats.Auth.Signer` seam with
OpenSSL's Ed25519 and supplies the NKey, seeded-JWT and bearer-JWT credentials.

- **Lake package:** `leanin-nats-auth-nkey`
- **Lean namespace:** `NatsAuthNKey`
- **Directory:** `packages/auth-nkey`
- **Depends on:** the core `leanin-nats` by path; OpenSSL only at the native link
  boundary.

It is not the `leanin-nats-auth` package: `packages/auth` keeps token and
user/password credentials and has no cryptography. This package is the one that
signs.

## Constructors

Each constructor returns the core's `Nats.Connection.Credential`, which the
transport's `Connection.Config` carries beside `NatsAuthNKey.signer`.

| constructor | input | credential | `CONNECT` authentication fields |
| --- | --- | --- | --- |
| `nkeyFromSeed seedText` | canonical user NKey seed text | `.nkey publicNKey seed` | `nkey`, `sig` |
| `creds credsText` | `.creds` file text | `.jwt jwt (some seed)` | `jwt`, `sig`; no `nkey` |
| `bearerJwt jwtText` | JWT text | `.jwt jwt none` | `jwt` only; no `nkey`, no `sig` |
| `signer` | — | `Nats.Auth.Signer` | signs the `INFO` nonce for the seeded and NKey forms |

`nkeyFromSeed` decodes the seed with the core's strict decoder, derives the raw
Ed25519 public key through the C bridge, and encodes the user public NKey with
the core's `Nats.Auth.encodeUserPublicNKey` — the user prefix, the 32 raw
bytes, a little-endian CRC16/XMODEM, base32 without padding. `creds` uses the
core's strict `parseCreds`; the JWT's subject is still required for the file but
is not sent as `nkey`. `bearerJwt` refuses an empty JWT with the core's wording
and needs no nonce or signer.

`signer` checks the decoded seed is 32 bytes, passes the nonce's UTF-8 bytes to
OpenSSL, and returns the 64-byte signature as unpadded RFC 4648 base64url — 86
characters, `-` and `_`, never `=`. A wrong seed size or an OpenSSL failure is an
`Except` error.

## Wire shape

`CONNECT` carries the authentication fields in the order the core binds them:

- NKey: `nkey` (the derived public NKey) then `sig` (the signature over the
  server's `INFO` nonce);
- seeded JWT: `jwt` (the file's token) then `sig` (the same kind of nonce
  signature); no `nkey`;
- bearer JWT: `jwt` alone; no nonce and no signer.

The server verifies the JWT's signature and claims. The client does not send a
JWT's subject as `nkey`. The live checks use the ordinary `SUB`/`PUB` commands:
the subscriber flushes after `SUB`, the publisher flushes after `PUB`, and the
subscriber reads the exact payload. `signer` is used only to answer the `INFO`
nonce; it plays no part in `SUB` or `PUB`.

## OpenSSL trust boundary

`NatsAuthNKey/OpenSSL.c` exposes two raw operations:

- `lean_nats_auth_nkey_sign_raw(seed, message)` returns exactly 64 signature
  bytes, or `none`;
- `lean_nats_auth_nkey_public_raw(seed)` returns exactly 32 public-key bytes, or
  `none`.

Each validates a 32-byte seed in C, uses OpenSSL's EVP Ed25519, and frees every
EVP object on every path. The Lean wrapper validates the seed length first and
maps `none` to an `Except` error. Base64url and the NKey base32/CRC spelling are
Lean code, not C, so the wire spelling is covered by checks.

The C bridge is trusted native code, not a proof. The core has no crypto or Lake
dependency: only this package's `lakefile.lean` compiles the C target, attaches
the archive to `lean_lib NatsAuthNKey`, and links `-lcrypto`. The flake supplies
OpenSSL to the dev shell and the sandbox check. A signature this repository did
not prove is not a signature this repository proved.

## Build

Lake 4.35's TOML configuration has no key for a C source, so this package uses
the Lean DSL `lakefile.lean`: an `openssl_o` target, a static
`libnatsauthnkey`, `moreLinkObjs`, and `moreLinkArgs := #["-lcrypto"]`.
`scripts/packages-build.sh` recognises both `lakefile.toml` and
`lakefile.lean`.

```bash
cd packages/auth-nkey
nix develop -c lake build
nix develop -c lake exe nats-auth-nkey-test      # 19 checks
```

`nix flake check` builds this package's native target in the sandbox and prints
`skipped` for the pure executable; it also builds the example's flow-contract
executable and prints `skipped` for that contract and the live script; the
workspace gate (`scripts/check.sh`, run unsandboxed and by the check workflow's
`live` job) runs the pure checks, the flow contract and the live script: the
live script starts its own brokers on loopback and generates the operator,
account and user credentials with `nats auth` under a temporary `HOME`, so
neither a broker nor a credential is required from outside.

## Evidence

The 19 focused checks cover RFC 8032 Ed25519 signatures and public keys,
canonical base64url spelling and length, invalid seed sizes at the Lean wrappers
and at the raw entry points, `nkeyFromSeed`, strict `.creds`, `bearerJwt`, and
the exact `CONNECT` field bindings. The core suite (`NatsTest`, run by `nats-test`)
includes the two public-NKey encoder checks. The three fake-peer scenarios in
`examples/auth-nkey` are the client-route basis: NKey
`nkey`+`sig`, seeded JWT `jwt`+`sig` with no `nkey`, and bearer JWT `jwt` alone
with the signer never called. Run them with
`cd examples/auth-nkey && nix develop -c lake exe nats-auth-nkey-flow-contract`
(3/3).

The live evidence is six observations against local `nats-server v2.15.3`
brokers, with credentials generated per run by `natscli 0.5.1`'s `nats auth` in
an isolated `HOME`/`XDG_DATA_HOME`/`XDG_CONFIG_HOME` under `mktemp` — an
operator, account, system account, users and `.creds` — removed by the script's
exit trap. No live-broker or generated private credential fixture is checked in; the
repository's JWT literals and RFC 8032 seed/public-key/signature values are public
deterministic test vectors. `examples/auth-nkey/scripts/test.sh` observed:

1. an NKey credential derived from the configured seed subscribing, flushing
   and receiving the exact payload;
2. an NKey credential from a different seed refused with the broker's fatal
   `Authorization Violation` - as a startup refusal of `Connection.startOn` on
   the LeanIn carrier, or a terminal cause after the marker publish - and no
   delivery;
3. a seeded JWT from `.creds` subscribing, flushing and receiving the exact
   payload;
4. the same JWT paired with a different seed refused with the fatal
   `Authorization Violation` - as a startup refusal or a terminal cause after
   the marker publish - and no delivery;
5. a bearer JWT without a seed subscribing, flushing and receiving the exact
   payload, with a signer that errors if called but is never called;
6. a bearer JWT with an invalid issuer signature refused with the fatal
   `Authorization Violation` - as a startup refusal or a terminal cause after
   the marker publish - and no delivery.

These are observations of that server version and those configurations, not a
general server-acceptance guarantee for other versions, modes or settings, and
not a substitute for the client-route scenarios. The carried token and
user/password script remains in `packages/auth/scripts/test.sh` (15 pure checks
plus 4 live checks, 19 total).
