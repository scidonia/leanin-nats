# `leanin-nats-auth`

The credential styles that authenticate with a value the caller already holds:
a bare token, and a user name with a password.  Neither answers the server's
nonce, so neither needs a signature, a hash, or a key — and this package has no
crypto dependency.

The core is the repository root (`leanin-nats`).  This package requires it by path and
the core never imports this package; the [`packages` boundary](../README.md)
says what a package owns.

## API

`NatsAuth` is a thin layer over the core's `Nats.Connection` and `Nats.Auth`
surfaces, so a credential value is the core's own `Connection.Credential` and
the machine that carries it is the core's.

| definition | what it is |
|---|---|
| `token : String → Except String Credential` | `Connection.Credential.token`, refusing an empty token with `Nats.Auth.tokenAuth`'s text |
| `userPassword : String → Option String → Except String Credential` | `Connection.Credential.userPassword`, refusing an empty user or a missing/empty password with `Nats.Auth.userPasswordAuth`'s text |
| `signer : Nats.Auth.Signer` | `Connection.noSigner`: a credential that would need a signature is refused, not sent unsigned |
| `start : Credential → Connection.State` | the machine waiting for `INFO`, carrying the credential and `signer` |
| `authFields : Credential → Option String → Except String AuthFields` | the `CONNECT` authentication fields, bound by the core with `signer` |
| `handshake : Credential → Nats.Info.Info → Except String Connection.Outcome` | the machine's answer to the greeting; its single effect is the `CONNECT` to send |

A `CONNECT` is a JSON object, so a token or password carrying a quote or a
backslash is escaped by the core's `connectOptions`; this package adds no
serialization of its own.

## Evidence

The checks live in `NatsAuthTest` and run from the `nats-auth-test` executable.
Both libraries and the executable are default targets, so `lake build` fails
when a check does not elaborate.  The live checks need a broker, so they run
from `scripts/test.sh`, which starts the brokers and passes their ports.

**Pure checks** (`NatsAuthTest/Credentials.lean`) drive the public API with
literals and a scripted `INFO`:

- each constructor yields the expected `Connection.Credential` and refuses the
  values the core refuses, naming the same missing input;
- `signer` is `noSigner`, and an NKey credential handed to `authFields` is
  refused with `the connection has no signer` rather than bound without a
  signature;
- a token binds exactly `auth_token`, a user/password binds exactly `user` and
  `pass`, and the nonce is not read by either;
- the handshake's one effect is a `CONNECT` command whose text carries the
  credential's fields and no `sig`.

**Live checks** (`NatsAuthTest/Live.lean`) drive the core's machine over TCP
against `nats-server` 2.15.3, each broker on a kernel-chosen port:

- against a broker configured with `user: alice`, `password: hunter2`, a
  user/password client handshakes, subscribes, flushes, and receives a message
  published by a second client that authenticated with the same credential;
- against a broker configured with `token: s3cret-token`, the token client does
  the same;
- a token credential against the user/password broker, and a user/password
  credential against the token broker, each end the connection as the core's
  `Connection.Phase.failed cause` carrying the broker's `Authorization
  Violation`, with `Connection.isRecoverable cause = false` and no delivery —
  the fatal branch of `Connection.complaint`, not the recoverable report.

The exchange is ordered by the broker's own acknowledgements: the subscriber
flushes after `SUB`, the publisher flushes after `PUB`, and each waits for the
`flushAcked` of that exact `PING`, so no sleep stands in for ordering.

## Running it

```bash
nix develop -c bash packages/auth/scripts/test.sh
```

The script builds the executable, starts one broker per style on a free port,
waits for `Server is ready`, runs the executable with both ports, and stops the
brokers on exit.  It needs `nats-server` from the flake's shell; the broker is
the environment the code is checked against, not a Lake dependency.

From the package directory:

```bash
nix develop -c lake build          # the package, the checks and their executable
```

## What is trusted rather than proven

- The broker: `nats-server` 2.15.3 from nixpkgs.  A live check observes what it
  accepts; this repository does not prove anything about it.
- The socket layer: `Std.Async.TCP` from Lean's own library, over libuv.  It is
  the test driver's transport, not part of `NatsAuth`.
- The core's `Nats.Connection`/`Nats.Auth` invariants are the core's evidence;
  this package proves nothing and adds no theorems.  What it establishes is
  that a credential it constructs is the value the core binds and that a broker
  accepts it.
