# Architecture

## What this is for

Lean processes speaking NATS, in two shapes:

- **next to a broker** — a service in a cluster talks plaintext TCP to a NATS server on
  `127.0.0.1`, which is a leaf or cluster member and owns any encryption;
- **from a dev machine** — the only outside door to a cluster is `wss` (tunnelled over
  Cloudflare), because dev machines move and may be a different machine every day.

The protocol is one thing. The way its bytes move is several. This document fixes the
boundary between them.

## Layers

```mermaid
graph TD
  wire["Nats.Wire · bytes ⇄ frames"] --> machine["Nats.Connection · protocol state machine"]
  info["Nats.Info · INFO options"] --> machine
  auth["Nats.Auth · creds → CONNECT fields"] --> machine
  machine --> pump["Nats.Client · carrier pump"]
  pump --> carrier{{"Carrier · send / recv / close"}}
  carrier --> tcp["Std.Async.TCP · in the toolchain"]
  carrier --> wss["LeanHttp · WS binary messages over libcurl/TLS"]
  signer["nats-auth · Ed25519 signer"] -.-> auth
```

`Nats.Wire`, `Nats.Info`, `Nats.Auth` and `Nats.Connection` are pure: bytes in, values and
effects out. Everything above `Carrier` is identical whichever transport is underneath.

## Packages

One Lake package per dependency boundary. A package is not a layer for its own sake; it is
the unit that decides what a consumer pulls in.

| package | contents | dependencies | why it is separate |
| --- | --- | --- | --- |
| `nats` | `Wire`, `Info`, `Auth` parsing, `Connection`, `Client` pump, TCP carrier | none | the part every consumer wants, and it builds in a sandbox with nothing fetched |
| `nats-auth` | Ed25519 signing of `INFO`'s nonce, behind `Nats.Auth.Signer` | `openssl` via a C shim | crypto is a native dependency the pure core must not carry |
| `nats-wss` | `Carrier` over LeanHttp's WebSocket binary messages | `leanhttp`, `leanws`, libcurl | TLS and WS framing are the only new dependencies |
| `nats-leanin` | `Task.EAsync` adapter over `awaitAsyncE` | `leanin` | an optional runtime, and the client's own half in leanin is `Std.Async` anyway |

Each package is a sibling directory with its own `lakefile`, `lake-manifest.json` and
`lean-toolchain`; consumers outside this repository reach one with a git requirement and
`subDir`. Reservoir indexes one package per repository, so only the root package can be
published under this repository's own name — the other packages are consumable by git
reference, not by registry name.

## The invariant

**A transport package implements `Carrier` and nothing else.** `Carrier` is three
operations: send a byte string, receive up to a bound or end-of-stream, close.

Sid table, queue groups, flush correlation, `PING`/`PONG`, `max_payload`, `CONNECT`, error
transitions and reconnect replay all live in the machine. A transport that grows protocol
knowledge is a defect, because the next transport then has to reimplement it and the two
drift.

## The machine

States: awaiting `INFO`, connected, draining, closed, failed with a cause. Effects:
`Send bytes`, `Deliver message`, `Flush acknowledged`, `Closed cause`.

Reconnect is a state, not a loop: it retains the subscription table and the outbound
policy, so replay is a transition rather than a rebuild.

The machine is data, which is why:

- behaviour is identical across transports, and one transport's fix is every transport's;
- it is testable with scripted bytes — `INFO`, `MSG`, `PING`, `+OK`, `-ERR`, a dropped
  connection — with no socket, no broker and no TLS;
- a new runtime supplies a `Carrier`, not a protocol. If leanin grows a native client
  socket (it has none today: its shim has no `np_uv_connect`), that driver changes and
  this document does not.

## The dev-machine transport

`wss` over Cloudflare is not a variation on a local socket; it changes the requirements.

- **Assume the connection drops.** A laptop sleeps, changes networks, or is closed. For
  this transport, reconnect with subscription replay is part of the first release, not a
  later nicety.
- **Two heartbeats, not one.** NATS's `PING`/`PONG` and the WebSocket layer's own ping
  (server default `2m`) are independent; the carrier answers the WS one, the machine owns
  the NATS one.
- **`INFO.connect_urls` are internal addresses.** A tunnelled client must never follow
  them; they name hosts it cannot reach, and following them leaks the cluster's shape.
- **Publishing across a drop is a policy.** Either buffer up to a bound and replay, or fail
  those publishes loudly. Both are defensible; silently dropping is not.
- **Certificates stop at the carrier.** Core never sees a certificate, a hostname, or a
  proxy; the carrier that speaks `wss` owns all of it.

## Non-goals for the first release

TLS in core — the toolchain has no TLS client, and `Std.Async.TCP.SSL` is an open PR
(#14066). JetStream. The leafnode protocol. Cluster discovery from `INFO.connect_urls`.
TLS termination on the server side.

## Tests

| subject | how |
| --- | --- |
| wire and `INFO` | byte strings, no socket (already in `NatsTest`) |
| the machine | scripted byte sequences and effects, no socket and no broker |
| core over TCP | a real `nats-server` started by the scenario, plaintext |
| `wss` | a `nats-server` with a `websocket` listener in the sandbox; Cloudflare only as a manual staging check |

## Open decisions

- Which HTTP client the service side uses (LeanHttp, leancurl, or the `curl` subprocess).
- What a service does when its connection drops: exit for a supervisor to restart, or stay
  up and resume.
- Where auth material comes from: a creds file path, an inline seed, or both.
