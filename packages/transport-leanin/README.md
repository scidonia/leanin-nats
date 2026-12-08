# transport-leanin

The LeanIn-backed transport for the core's pure client. The core is the
repository root; this package owns the socket, the LeanIn runtime surface, and
the place where the client's effects land. The core never imports anything from
here, and this package changes no core module.

One package carries all four NATS carriers — `nats://`, `tls://`, `ws://` and
`wss://`. LeanIn supplies the TCP and TLS carriers; the WebSocket upgrade and
message layer come from the shared `sc-http-lean` package. There is one channel
value and one client engine, not four implementations.

## Files

| file | what it is |
|---|---|
| `NatsTransport/LeanIn/Channel.lean` | the one socket value: `Endpoint`, `connect`, `read?`, the cancelable `readCancelable?`, `write` and `close` over LeanIn's TCP and TLS carriers and the shared WebSocket layer |
| `NatsTransport/LeanIn/WebSocket.lean` | the WebSocket session over a LeanIn transport: the shared handshake, response-head parsing, frames, message reassembly and bounds |
| `NatsTransport/LeanIn/Client.lean` | the public client: `Config`, `start`, the greeting and `CONNECT` handshake, the serialized effect executor, the subscription and event mailboxes, and the caller's commands |
| `NatsTransportLeanInTest/` | the loopback TCP smoke, the controlled channel and client peers, and the four non-default contract drivers: channel, client, service and JetStream |
| `tests/` | the channel and client contracts, the service contracts and the JetStream contracts, one file per carrier or lifecycle family where it applies |

The package declares the `NatsTransportLeanIn` library, whose globs compile
everything under `NatsTransport/`, and the `NatsTransportLeanInTest` library
that compiles the smoke and the controlled peers. The default executable is the
loopback TCP smoke `nats-transport-leanin-smoke`; the channel, client,
service and JetStream contract drivers are non-default executables built by
target name, and each compiles its own root module. The executables name
`-luv`, `-lssl` and
`-lcrypto`: `-luv` is the libuv that LeanIn's `netuv` extern library wraps, and
`-lssl -lcrypto` are the OpenSSL libraries the inherited `sc_tls` v0.6.0
`openssl` bridge wraps. LeanIn builds the `netuv` archive; `sc_tls` builds the
`openssl` archive.

## The pinned LeanIn source

LeanIn is a git pin, not a vendored tree, at the `v0.9.1` release:

`b365502b68e58eeb3ca80ed039572a5102a390e1`
(`https://github.com/scidonia/leanin`)

The package's Lake `require` names that commit (`lakefile.lean:33`) and
`lake-manifest.json` records the same resolution. Outside Nix, Lake fetches the
pin into this package's own `.lake/packages` directory.

The root flake's `leanin` source input and its `flake.lock` entry are distinct
from the package's Lake dependency: the flake pins its own source tree, while
the package's Lake `require` and manifest resolve the package's dependencies.
A change to one does not move the other. The sandbox check stages the flake's
`leanin` source at this package's `.lake/packages/leanin` path and its
`sc-tls-lean-v06` source (`sc_tls` v0.6.0) at `.lake/packages/sc_tls`, which
the Lake override uses to resolve the inherited dependency without a network fetch.

LeanIn v0.9.1 requires `sc_tls` v0.6.0. Lake resolves it as an inherited
dependency, recorded in `lake-manifest.json` at revision
`de0adf131e4ee262e2ec9777b2f5fe9084857970`; this package declares no direct
`sc_tls` require. The verified TLS session is that package's `Tls` library,
which LeanIn drives over the socket it keeps.

LeanIn supplies the native runtime below this package: `LeanIn.Net.Tcp` for
sockets, `LeanIn.Net.Tls` for verified TLS, and `LeanIn.Task`/`LeanIn.Runtime`
for the async surface. This package adds no executor, no `IO` client facade and
no `Std.Async` socket reactor.

## The pinned sc-http source

The runtime-free WebSocket and HTTP values are the `sc-http-lean` package's,
pinned by this package's Lake `require` at the `v0.4.0` tag and resolved to a
revision in `lake-manifest.json`. `Http.WebSocket.Handshake` renders and
validates the Upgrade, `Http.Wire.parseResponseHead` reads the response head,
and `Http.WebSocket.Frame` and `Http.WebSocket.Message` own frame coding and
message reassembly. The package is a pure library: it owns no socket and this
package still carries its bytes on LeanIn.

## The channel and its four carriers

`Nats.Transport.LeanIn.Channel` is the package's only socket value. An
`Endpoint` states where and how to connect; `Channel.connect` returns a
`Channel` only after that connection is established, and the connected value
carries bytes.

| endpoint | scheme | how it is established |
|---|---|---|
| `.tcp host port readSize` | `nats://` | one `LeanIn.Net.Tcp.Client`; no framing is added, every read is the carrier's chunk and every write is one whole buffer |
| `.tls host port config readSize` | `tls://` | connect TCP, read the server's plaintext `INFO` greeting with `LeanIn.Net.Tls.readPreface`, then upgrade that same client with `Tls.start` |
| `.ws host port target readSize` | `ws://` | connect TCP, render the Upgrade with `Http.WebSocket.Handshake.renderRequest`, parse and validate the `101` response, and carry masked frames over that client to `target` |
| `.wss host port config target readSize` | `wss://` | connect TCP, complete verified TLS with `Tls.start`, then run the same Upgrade and frame session inside the verified stream |

`readSize` defaults to `65536` on every endpoint. On a byte route it bounds one
public read — the carrier's cancelable read owns its own size and the channel
trims the result, holding the suffix for the next read; on a WebSocket route a
message payload is delivered whole and `readSize` does not bound the layer's
internal reads. `target` defaults to `/`.

The direct-TLS route follows the server's protocol order: the greeting is read
in plaintext on the accepted connection before the handshake, `Tls.start`
claims that same client, and `read?` returns the exact greeting bytes — at most
`readSize` per call — before any TLS application byte. The preface is never
fed to TLS and never dropped. For `wss://` the TLS stage runs first and the
Upgrade request travels inside the verified session, so a peer the TLS stage
refuses never receives an Upgrade.

The public operations are:

- `connect : Endpoint → Option Nat → Task.EAsync Error Channel` — the option is
  an absolute monotonic-millisecond deadline for the direct-TLS plaintext
  preface; an expired preface closes the hidden TCP socket and reports the TLS
  layer's `.timeout`.
- `read? : Channel → Task.EAsync OperationError (Option ByteArray)` — the next
  chunk, one binary message payload on a WebSocket route, or `none` at end of
  stream.
- `readCancelable? : Channel → Task.Task Unit → Option Std.Time.Millisecond.Offset →
  Task.EAsync OperationError (Option (Option ByteArray))` — outer `none` is the
  caller's stop, `some none` the end of stream, `some (some bytes)` data, and an
  expired deadline is the route's typed `.deadline`. On a byte route a stop or
  deadline consumes no byte; on a WebSocket route the message stays whole and a
  pending pong write stays with the layer.
- `write : Channel → ByteArray → Task.EAsync OperationError Unit` — one whole
  buffer, completed after the carrier accepted it; one binary message on a
  WebSocket route.
- `close : Channel → Task.EAsync OperationError Unit` — releases the
  connection. A second close after a successful one succeeds without closing
  again, so the peer observes one close exchange on every route.

`Channel.Error` keeps establishment stages apart: `.connect` carries
`LeanIn.Net.Error`, `.tls` carries `LeanIn.Net.Tls.Error`, and `.websocket`
carries `WebSocketError`. A read, write or close after establishment reports
`OperationError`, whose `.transport` carries the byte carrier's typed cause and
whose `.websocket` carries the WebSocket layer's `WebSocketError`, with its
lower cause still nested inside `.transport`. No frozen message is parsed to
recover a category.

Both `Channel.Error.websocket` and `OperationError.websocket` now carry this
package's `WebSocketError`, replacing the former `LeanIn.Net.WebSocket.Error`
payload. Callers matching that former type should match `WebSocketError`
instead; the outer `.websocket` category and typed protocol, transport, bounds,
busy and release-failure causes remain.

`Channel` also no longer re-exports `LeanIn.Net.Tcp`, `LeanIn.Net.Tls`,
`LeanIn.Net.WebSocket`, or `LeanIn.Runtime.Time`; downstream importers must
import the modules they use directly.

## The client

`Nats.Transport.LeanIn.Client.start` opens one `Channel` and drives one
`Nats.Client.Session` over it. `Config` holds the endpoint, an optional
credential, the signer, the request-inbox token and the connect deadline:

```lean
structure Config where
  endpoint : Endpoint := .tcp "127.0.0.1" 4222
  credential : Option Nats.Connection.Credential := none
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  inboxId : String := "transport"
  connectTimeoutMs : Nat := 5000
```

The endpoint is the channel's own value, so host, port, read size and the TLS
trust configuration are stated once. There is no URL parser and no second copy
of those fields.

`start` reads the server's `INFO`, feeds it to the session, writes the
`CONNECT` the session produced, and then issues one connection flush: the
`PING` follows `CONNECT` on the same socket and the server's `PONG` proves it
parsed the handshake. A successful `start` means the peer answered, not merely
that the socket took bytes. The greeting wait is bounded by
`connectTimeoutMs`; a listener that accepts and never speaks is closed rather
than left half-open.

Once the handshake completes, one reader drives the channel and every
transition — a caller command or a read — runs under one LeanIn-task gate with
its effects in order. A write is written whole before that transition's next
effect, and no second writer can appear between them. Deliveries go to the
mailbox of the sid they name; session reports go to one event mailbox; both are
unbounded FIFOs.

`ClientError` names the layer that failed: `.connect`, `.connectTimeout`,
`.tls`, `.handshake`, `.command`, `.transport`, `.protocol`, `.peerClosed` and
`.flushTimeout`, each carrying the lower typed value where one exists.
`.unsupportedScheme` is declared (`Client.lean:161`) but never constructed at
this revision, and its message is stale — it still says the client connects only
TCP and TLS. It promises no scheme-rejection route: the client accepts the four
`Endpoint` constructors and parses no URL.

The public operations are:

- `Client.start` (the configuration above, plus an optional clock parameter
  used by the greeting-deadline contracts)
- `Client.publish client subject payload (headers : Option Nats.Headers.HeaderBlock := none)`
  emits a `PUB` when `headers` is `none` and an `HPUB` when the block is `some`,
  preserving the transition's effect order.
- `Client.subscribe client subject options` — returns a `Subscription` whose
  `Subscription.next` takes the oldest message, then `none` after
  `unsubscribe` or the client's end.
- `Client.unsubscribe client subscription` — sends `UNSUB`, removes the sid
  from delivery routing and ends that subscription's mailbox after its queued
  prefix.
- `Client.request client subject payload timeoutMs headers?` — allocates a
  request inbox and handle, settles on its own handle, and returns the core's
  `Nats.RequestResult`: an answer, `.timeout`, `.noResponders`, or `.closed`
  with the close's cause. An optional `Nats.Headers.HeaderBlock` travels on the
  request's own publish.
- `Client.flush client timeoutMs?` — absorbs the connection's numbered flush
  into the session and completes only when its own `PONG` arrives; an expired
  deadline is `.flushTimeout` while the core's id stays pending.
- `Client.drain client timeoutMs?` — enters the session's `draining` phase,
  waits for pending requests and its own flush, or closes cleanly at the drain
  deadline.
- `Client.close client` — abrupt: settles pending requests as `.closed`, hands
  over the queued prefix and releases the channel; no drain `PING` is sent.
- `Client.nextEvent client` — the next recoverable session event, or `none`
  once the client ended and the queued events were taken.
- `Client.waitClosedDetailed client` — the latched terminal cause, replayed to
  every later caller; `none` is a clean end.

A terminal end is latched once: the first typed cause is recorded, pending
requests and flushes settle, the mailboxes end, and the channel is released.
Later cleanup never replaces the recorded cause, and other public commands after
that end are refused with the session's typed phase refusal before they write; a
later `Client.close` replays a stored release failure instead.

A caller runs the client program with `LeanIn.Runtime.run` on an executor it
created; this package owns no executor, and every public computation is
`LeanIn.Task.EAsync` on a typed error channel.

## Service runtime and machine handlers

The service surface is present: `Nats.Transport.LeanIn.Service.start` serves
the core responder model over this client, with `Responder.drain`,
`Responder.nextFault` and `Entry.cancel`. A service handler is the external
compiled `async def` machine over the accepted payload and its acceptance
proof; its completion carries a `Nats.Service.Answer contract payload`, so the
answer's proof travels in the value. Admission, completion, drain counting and
publication go through the core's `Nats.Service.Session` and
`Nats.Service.Runtime` unchanged. The service driver carries the `service`,
`machine`, `drain` and `failure` contracts.

A JetStream transport adapter is present at
`NatsTransport/LeanIn/JetStream.lean`: `publishWithAck` publishes one message
with a `Nats-Msg-Id` header and returns the stream's classified
acknowledgement, and `submit` subscribes the caller's application inbox,
publishes the submission's work request, and joins the acknowledgement with the
application's result under one absolute deadline. The adapter is not an
advertised route. It establishes no object route of its own, and this package
exposes no reusable key-value or object host or builder.

This package exercises the core key-value and object clients only through
test-local integrations: `NatsTransportLeanInTest/ContractJetStream.lean`
installs a host and broker whose request, publish and acknowledged publish are
the public client operations, and its `kv` and `object` contracts drive the core
`Nats.JetStream.Kv.Client` and `Nats.JetStream.Object.Client` against a real
loopback `nats-server` 2.15.3 with JetStream. The `object` contract stores a
300,000-byte object as chunks of 131,072, 131,072 and 37,856 bytes and reads it
back intact. Those
hosts and brokers live in the test tree and are not package APIs. The current
package carries ordinary publish, subscribe, request, flush, drain and close,
plus the four channel carriers.

## Contract commands

The channel, client, service and JetStream drivers are non-default targets.
Build a driver by target name, then run one selector. These are the commands
from the contracts' own `Focused runs` blocks, run from the repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp1'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client lifecycle'
```

The channel driver's selectors, each from a contract's `Focused runs` block:

| selector | what it drives |
|---|---|
| `tcp1`, `tcp2` | plaintext TCP delivery and a typed connect refusal |
| `tls1` … `tls8` | direct TLS: greeting before the exchange, one-connection handshake, preface refusal, chain and name refusals, handshake bound, plaintext tail refusal, truncation, typed read failure |
| `ws1`, `ws2` | plaintext WebSocket delivery and a refused Upgrade |
| `wss1`, `wss2`, `wss3` | verified WebSocket delivery, untrusted chain, nested failure after TLS and Upgrade |
| `can5` | two sequential closes succeed with one peer close exchange |
| `lbc1tcp`, `lbc1tls`, `lbc1ws`, `lbc1wss` | a stop ends a pending read and consumes no byte |
| `lbc2tcp`, `lbc2tls`, `lbc2ws`, `lbc2wss` | an expired deadline ends a pending read and consumes no byte |
| `lbc4ws`, `lbc4wss` | a caller deadline crosses a pending WebSocket ping/pong |

With no selector the channel driver runs only the four success contracts —
`tcp1`, `tls1`, `ws1` and `wss1` — and prints a summary line for each. It is
not a fifth scenario and does not run the failure or cancellation selectors.

The client driver's selectors:

| selector | what it drives |
|---|---|
| `tcp` | the accepted plaintext route, the handshake `CONNECT`, the greeting deadline, effect ordering, subscriptions and request/reply |
| `tls` | the accepted direct-TLS route and the same startup behavior over TLS |
| `lifecycle` | unsubscribe, events, request deadlines, no-responders, close, numbered flush, drain and abrupt close |
| `errors` | typed establishment, transport, protocol and terminal failures, including the latched terminal result |
| `ws` | the plaintext WebSocket route through the public client |
| `wss` | the verified WebSocket route and its typed establishment failures |

With no selector the client driver runs only `tcp`, `tls`, `lifecycle` and
`errors`; `ws` and `wss` are named selectors of their own. The `tcp` contract's
`Focused runs` block also unsets the test-only `NATS_LEANIN_C4_TEST_MODE` seam
before building and running.

The service driver's selectors are `service`, `machine`, `drain` and `failure`.
With no selector it runs `service`. `Focused runs` commands, from the
repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service service'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service machine'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service drain'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service failure'
```

The JetStream driver's `kv` selector runs the key-value contract: the core
`Nats.JetStream.Kv.Client.createBucket`, `put` and `get` over a test-local host
using public `Client.request` for create/put/get and mapping the host's pull
callback through public `Client.fetch`; the contract does not exercise pulls.
`Focused runs` commands, from the repository root:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env "$PWD/.lake/build/bin/nats-transport-leanin-contract-jetstream" kv'
```

The JetStream driver's `object` selector runs the object-store contract: the
core `Nats.JetStream.Object.Client.createBucket`, `put` and `get` over a
test-local broker using public `Client.request` for create, put and get; the
object is 300,000 bytes, so the put stores chunks of 131,072, 131,072 and
37,856 bytes and the get reassembles them. `Focused runs` commands:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake env "$PWD/.lake/build/bin/nats-transport-leanin-contract-jetstream" object'
```

The relative `./.lake/build/bin/…` path works with `lake env` from this
package; the JetStream examples use `$PWD/.lake/build/bin/…` for the same
executable. The selector
prints one `JETSTREAM|<relation>|PASS|…` or `JETSTREAM|<relation>|FAIL|…` line
per relation and ends with `JETSTREAM|result|PASS|<selector>` or
`JETSTREAM|result|FAIL|<selector>`. Exit `2` means the run could not reach its
observations, such as a missing or unpinned `nats-server` 2.15.3.

Every driver exits `0` when every relation holds, `1` when a relation fails,
and `2` when it could not reach its observations — a missing broker,
certificate, child process or peer event.

## Evidence

The contracts drive a real loopback `nats-server` 2.15.3 or test-controlled
loopback peers; no scenario reaches a network outside loopback, and no broker,
peer or certificate outlives the invocation that created it. The real broker's
debug/trace log is parsed for the accepted connection, any TLS handshake and the
commands it parsed, so a `CONNECT` is observed where the server read it rather
than inferred from the caller's bytes. The controlled peers live in
`NatsTransportLeanInTest/ChannelPeers.lean` and `ClientPeers.lean` and record an
ordered event log at the site each event was learned.

The direct-TLS fixtures generate certificates with the shell's `openssl`; the
controlled TLS peers relay their accepted socket to a pinned `openssl s_server`
child (OpenSSL 3.5.9) and record the greeting, handshake and application
exchange against the same connection id. The `wss://` fixtures generate a
run-local authority and peer certificates the same way.

The package's thirty contract files under `tests/` are observations of that
broker build, those peer behaviors, the test-defined transports and those
fixture certificates — not a promise about another server version, a proxy or a
trust store this repository does not run.

## Trusted, not proven

The core's proofs are the core's evidence. This package adds no theorem.
It trusts LeanIn's native layer: libuv and LeanIn's `netuv` shim for socket
connect, send, receive and shutdown; LeanIn's `LeanIn.Net.Tls` driving the
inherited `sc_tls` v0.6.0 session and its `openssl` bridge for the verified
`tls://` and `wss://` routes; and
`Http.WebSocket.Frame` and `Http.WebSocket.Message` for framing, reassembly and
the message bounds. OpenSSL makes the trust, chain and host-name decisions, and
the contracts observe the refusals and the accepted connections rather than
proving that a peer was verified.

This package does not use the repository's `packages/transport-tls` stream, and
no LeanIn TLS decision is attributed to `transport-tls` or to the core. The
caller's host is the name the certificate must carry,
`LeanIn.Net.Tls.Config.caFile` is an additional PEM trust anchor, and there is no
setting that skips verification.

## Limits

- There is no reconnect and no subscription replay; a dropped connection ends
  the client with its typed cause.
- `Client.publish client subject payload (headers : Option Nats.Headers.HeaderBlock := none)`
  emits a `PUB` for `none` and an `HPUB` carrying the block for `some`.
- The service responder and machine-handler surface is present: the service
  driver carries the `service`, `machine`, `drain` and `failure` contracts. The
  JetStream transport adapter
  (`NatsTransport/LeanIn/JetStream.lean`) provides `publishWithAck` and
  `submit`. Key-value and object/object-chunk are reached only through the
  test-local hosts and brokers in
  `NatsTransportLeanInTest/ContractJetStream.lean`, not through a package host,
  broker or route.
- `scripts/check.sh` builds the four contract drivers and runs the plain TCP
  and WebSocket selectors; its TLS and `wss://` selectors are in the slow set
  (`scripts/check-slow.sh` or `NATS_LEAN_SLOW=1`). The commands above remain the
  package-local way to run one selector.
- The `Client.start` clock parameter exists for the greeting-deadline
  contracts; it is not a second production configuration.
