# transport-ws

The WebSocket transport for the core's pure client. The core is the repository
root; this package owns the RFC 6455 upgrade and the binary-message carrier, the
thread that reads the session, the runtime choice, the place where the client's
effects land, and the service facade over the shared responder runtime. The core
never imports anything from here.

Two carriers are supported. `ws://` is the plaintext upgrade, where any TLS belongs
to an ingress in front of the server; its broker-driven checks run the server's
WebSocket listener with `no_tls: true` for it
(`NatsTransportWsTest/Broker.lean:87-93`). `wss://` is the same upgrade over a TLS
connection this package establishes and verifies itself
(`NatsTransport/WS/TLS.lean:760`): the system roots plus an optional PEM
`Config.caFile`, the URI's host as the name the certificate must carry, TLS 1.2 or
later, and no configuration that skips verification. Three contracts observe
`wss://` against real `nats-server` listeners; see [Evidence](#evidence).

## Files

| file | what it is |
|---|---|
| `NatsTransport/WS/Channel.lean` | the WebSocket session: scheme routing, upgrade, binary read, binary write, close |
| `NatsTransport/WS/TLS.lean` | the verified TLS stream under a `wss://` upgrade: trust, host-name check, OpenSSL session, pump and close |
| `NatsTransport/WS/OpenSSL.c` | the native bridge: an OpenSSL session driven over memory buffers, with no socket of its own |
| `NatsTransport/WS/Client.lean` | the read loop, the handshake, the effect executor, and the caller's commands |
| `NatsTransport/WS/Service.lean` | the WebSocket operations over the shared responder runtime |
| `lakefile.lean` | the package: the `leanws` pin, the OpenSSL and terminator C targets, the libraries, and the contract executables |
| `NatsTransportWsTest/` | the broker checks, the loopback scenario peers, the scenario drivers, and the `wss://` contract fixtures |
| `tests/` | one scenario description per file, each naming its driver and command |

## The carrier

`NatsTransport.WS.Channel.connect` takes the URI, `leanws`'s client options and an
optional `TLSConfig` (`Channel.lean:68`). A `wss` scheme goes through
`NatsTransport.WS.TLS.connect` and returns only once the peer is verified; every
other scheme is the plaintext upgrade `leanws`'s client performs on the socket
(`:76-86`). Either way every frame this side sends is masked, and
`Channel.read?` hands each binary message's payload to the caller unchanged
(`:88-101`). A text frame is reported as a transport failure rather than
re-encoded: NATS has no UTF-8 payload rule, and converting the peer's bytes would
hide the mismatch. A write sends one buffer as one binary message (`:103-112`), and
the first close sends the closing frame and shuts the session down; later closes
are no-ops (`:114-126`). The inner layer — the greeting, `CONNECT`, `PING`/`PONG`,
the subscription table — is not this package's: the channel never looks at the
bytes it carries.

## The verified TLS layer

`NatsTransport.WS.TLS` (`TLS.lean:1-40`) supplies the `Std.Http.Transport` the
upgrade runs over, and nothing else: the RFC 6455 framing and the NATS byte stream
stay `leanws`'s and the core's.

- **Trust.** `TLSConfig.caFile` is a PEM bundle added to OpenSSL's default verify
  locations. The environment's `SSL_CERT_FILE` and `SSL_CERT_DIR` are loaded as
  well, best effort (`OpenSSL.c:209-266`). If the default paths cannot be loaded,
  a readable `caFile` is the anchor on its own; with neither, the connection fails
  before the handshake rather than proceeding unverified. There is no flag that
  disables verification.
- **What is checked.** `SSL_VERIFY_PEER` with TLS 1.2 as the minimum protocol, the
  URI's host as the required host name (an address is checked as an IP subject
  alternative name), and SNI sent for a name (`OpenSSL.c:192-197,300-320`).
  Renegotiation is disabled. No client certificate is presented.
- **How it moves.** One OpenSSL session per connection, fed from memory BIOs under
  the connection's state lock; a pump task decrypts into a bounded channel, and
  every produce-and-send sequence runs under one write lock so ciphertext leaves in
  the order the session generated it. The stream ends only on the peer's
  `close_notify`; a transport that stops without one is reported as a truncated
  stream rather than an orderly close (`TLS.lean:1-40`).
- **What the core learns.** Nothing cryptographic. `Client.start` records one
  Boolean on the session's connection state after the channel connected — true for
  a `.wss` carrier, false for `.ws` (`Client.lean:564-571`) — and the core derives
  both the greeting's TLS refusal and `CONNECT`'s `tls_required` from it
  (`Nats/Connection.lean:358`).

## The client

One `Client` owns one `Channel` and one `Nats.Client.Session`. Its state is
guarded by one mutex, and every transition runs the session's step and then
carries out that step's effects in the session's own order while the mutex is
still held, so the wire order is the effect order (`NatsTransport/WS/Client.lean:1-31`).

The read loop hands each binary message's payload to `Nats.Client.Session.feed`;
a NATS frame that arrived across two messages waits in the connection's buffer,
so a message boundary is not a frame boundary. The greeting is a frame like any
other: the core parses `INFO` and emits `CONNECT`, and `start` writes that
`CONNECT` before it reports the client ready. `start` builds the URI from
`Config.scheme` and the caller's port — neither scheme infers the other's — and
records the carrier's verified-TLS fact on the state it hands the core
(`Client.lean:542-575`). A greeting the core refuses — a TLS demand this carrier
cannot meet, missing credentials — ends the start with the core's typed reason
(`Client.lean:136-150`). After each transition the loop drains every
subscription's queue into that subscription's mailbox, because the core hands a
queued message to the caller only on a dequeue.

The core's `closed` effect ends the client, with the core's cause or the failed
read or write's own text. The mailboxes and the event channel are closed but not
emptied, so values already queued stay receivable; every pending request settles
as `closed`, every waiting flush is answered, and the WebSocket session is
closed (`Client.lean:280-311`).

## Using it

```lean
import NatsTransportWs

open Nats.Transport.WS

def main : IO Unit := do
  match ← start { host := "127.0.0.1", port := 8080 } with
  | .error error => IO.eprintln s!"could not connect: {error}"
  | .ok client => do
    match ← client.subscribe "demo.topic" with
    | .error error => IO.eprintln s!"could not subscribe: {error}"
    | .ok subscription => do
      match ← client.request "demo.service" "ping".toUTF8 2000 with
      | .ok (.ok answer) => IO.println s!"answer: {answer.payload.size} bytes"
      | .ok (.error reason) => IO.println s!"no answer: {repr reason}"
      | .error refusal => IO.println s!"request refused: {refusal}"
      match ← subscription.next with
      | some message => IO.println s!"received {message.payload.size} bytes"
      | none => IO.println "the client ended"
      let _ ← client.close
```

`wss://` is the same call with the carrier selected and, when the listener's
certificate is not trusted through the system roots, the anchor supplied:

```lean
  match ← start { host := "broker.example", scheme := .wss, port := 443,
                  caFile := some "ca.pem", path := "/" } with
  | .error error => IO.eprintln s!"could not connect over wss: {error}"
  | .ok _client => IO.println "connected over wss"
```

A refused certificate or host name arrives as `ClientError.connect` carrying the
OpenSSL check that refused it; there is no argument that turns verification off.
The port is always the caller's: a `.wss` config left at the default `80` is a
caller's mistake rather than a silent rewrite.

The public surface, all in `Nats.Transport.WS`:

- `Scheme` (`NatsTransport/WS/Client.lean:65`) and `Config` (`:86-121`): the carrier
  (`ws` by default, or `wss`), the host, the listener's port, the upgrade target,
  the optional `caFile` PEM anchor used only by `wss`, the core's `Credential` and
  `Signer` unchanged, the inbox token, and one timeout bounding both the upgrade
  and the wait for `INFO`.
- `TLSConfig` (`NatsTransport/WS/TLS.lean:63`) and
  `Channel.connect : URI → LeanWs.ClientOptions → TLSConfig → IO (Except
  LeanWs.ConnectError Channel)` (`Channel.lean:68`), with `Channel.read?` (`:88`),
  `Channel.write` (`:103`) and `Channel.close` (`:114`) for a caller that wants
  the bytes without the client.
- `start : Config → IO (Except ClientError Client)` (`Client.lean:542`).
- `Client.publish` (`:619`; an optional `Nats.Headers.HeaderBlock` — `some`
  sends `HPUB`, `none` sends `PUB`), `Client.subscribe` (`:642`),
  `Client.unsubscribe` (`:669`)
- `Client.request` (`:698`) — the deadline is this transport's timer, reported to
  the core as its timeout input; an optional `Nats.Headers.HeaderBlock` travels
  on the request's own `HPUB`, while the generated inbox remains the reply
  subject
- `Client.flush` (`:747`, default 5000 ms; resolves on the `PONG`),
  `Client.drain` (`:789`, default 5000 ms), `Client.close` (`:831`)
- `Subscription.next` (`:173`), `Client.nextEvent` (`:851`),
  `Client.waitClosed` (`:856`)
- `Nats.Transport.WS.Service.start : Client → Service → List String →
  IO (Except ClientError Responder)` (`NatsTransport/WS/Service.lean:111`),
  with `Responder.nextFault` (`:78`) and `Responder.drain`
  (`:91`, `IO (Except ClientError Unit)` — stop admitting and wait for accepted
  work, leaving the client for the caller to close); a subject that is not an
  exact key is refused at start
- `ClientError` — `handshake`, `command`, `subject`, `connect`, or `transport`
  (`Client.lean:123-134`), kept apart because the repairs differ; `connect` is
  the upgrade or a `wss` TLS handshake never completing, and its text is the
  OpenSSL check's (`:137-150`)

## Headers

A caller supplies a typed `Nats.Headers.HeaderBlock` and the core encodes it;
there is no wire-byte or builder API beyond `HeaderBlock.encode`. Passing
`headers := some block` to `Client.publish` or `Client.request` sends `HPUB`
inside the binary WebSocket message, and `none` keeps `PUB`. The transport
carries the frame as bytes, so a block or payload that is not UTF-8, or that
contains a line delimiter, still arrives unchanged:

- The server must have advertised header support in its `INFO`
  (`headers:true`), or the command is refused before anything is written to the
  WebSocket session.
- The `maxPayload` check counts the encoded header block plus the payload; a
  body of exactly the limit is accepted.
- On `request`, the block travels on the request's own `HPUB`; the generated
  inbox is still the reply field, so the matching answer settles the instance
  and its parsed headers are on the returned `Nats.Msg`.

Serving uses the same type on both sides: the handler's `respond` receives the
inbound `Option HeaderBlock` as its second argument (inspectable metadata, not a
contract operand), and its `Answer` carries a `Nats.Service.Response` whose
`headers` and `bytes` the contract relation constrains. A response with a block
is published as `HPUB`; a headerless response remains `PUB`.

## The service route

`NatsTransport/WS/Service.lean` serves the core's responder model over this
client. The loop is `Nats.Service.Runtime` in the core — the same module the TCP
package uses — so this file supplies only its WebSocket operations: each of
`subscribe`, `unsubscribe`, `publish`, `flush`, `next` and `waitClosed` passes
straight through to the client, and `errorMessage` is this package's
`ClientError.message` (`Service.lean:43-53`). The core's
`Nats.Service.Session` keeps its own pure transition: the runtime admits each
inbound message as a `Request` under the model mutex, runs the handler's
`respond` in a task of its own with that mutex released, applies the completion
under the mutex again, and publishes the returned answer's response — its
optional header block and bytes — after releasing it
(`Nats/Service/Runtime.lean:87-103`, `:231`, `:168`). A slow handler therefore
delays only its own request, and responses may reach the socket in an order other
than arrival.

`Service.start` subscribes to each exact subject key once — a repeated key would
answer every request twice (`Nats/Service/Runtime.lean:407`) — refuses a subject
that is not an exact key, a wildcard or a malformed token, with
`ClientError.subject` before subscribing it, flushes with a bounded 5000 ms so
the server has processed the interest before it returns, and withdraws what it
subscribed if a later subscription or that flush fails, and reports a failed
withdrawal's own error in place of the setup error
(`:385`, and `start`'s flush-failure branch, `:443-447`). `Responder.drain` is
the graceful stop: under the model mutex it refuses new requests, then withdraws
the subscriptions and flushes with the bounded 5000 ms, then waits, holding no
model lock, until every accepted handler task has finished and its response
publication attempt has completed. It keeps the same client open throughout, so
the caller closes that client afterwards; a successful drain promises no broker
delivery or acknowledgement, only that no accepted handler task remains and
every publish attempt has finished. A withdrawal or that flush the transport
refuses is returned as the typed `ClientError` after the accepted work has still
been awaited, never as success, and there is no deadline: a handler that never
returns keeps the drain pending. Closing the client directly is the abrupt
route, and the runtime observes that end through `waitClosed`. A handler that
raises is reported on the fault channel and its pending entry is completed
without an answer, so the accepted work is released and the caller times out. A
response the transport refuses is reported on `Responder.nextFault` and serving
continues.

## Evidence

Most checks in `NatsTransportWsTest` drive a real broker: they start a child
`nats-server` whose configuration asks for a free port on both listeners
(`Broker.lean:87-93`), read the WebSocket URL from the server's ports file — never
the plain `nats://` listener — and run against it. The others — the recoverable
error's text, the held-`PONG` drain, the post-close refusal and the five service
checks — use a deterministic loopback peer, because the text a broker reports
depends on server configuration this suite does not install, and those cases need a
peer that holds or withholds a frame on command. Nineteen checks passed: eleven
against a `nats-server` v2.15.3 WebSocket listener and eight against that peer.

Run them from this directory:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-transport-ws-test
```

The nineteen checks are:

| check | property |
|---|---|
| start | the WebSocket upgrade and the greeting's `CONNECT` complete |
| flush | the server answers the handshake's flush with `PONG` |
| publish/subscribe | exact payloads, one of them non-UTF-8, arrive in publish order |
| subscription.next | messages are handed over in publish order |
| unsubscribe | a first payload arrives, then unsubscribe+flush suppresses the second within a bounded deadline |
| request/reply | the response's subject is the observed request's exact reply |
| request (no responders) | a request to a subject nobody subscribes to settles as the broker's `noResponders` |
| request timeout | a request to a live subscriber that does not answer settles as timeout within its finite limit |
| events | a recoverable `-ERR`'s exact text is returned by `nextEvent` |
| drain | completes cleanly only after the outstanding request times out |
| drain (held PONG) | stays unresolved while the peer holds its `PONG`, then ends cleanly |
| close | a message handed over before the close is still returned, then `none` |
| close | a publish after close is refused with the closed phase and adds no wire command |
| service | the responder answers on the reply subject the peer sent, with the handler's payload |
| service concurrency | a slow handler does not block an unrelated request: the fast request is answered while the slow handler is still held |
| service duplicates | a repeated subject key creates one responder, so one request is answered once |
| service rollback | a setup that fails on a later subscription withdraws it, by subscription id |
| service flush rollback | a withheld flush acknowledgement withdraws the subscriptions and fails the setup |
| service withdrawal failure | a setup whose withdrawal is refused reports the withdrawal's error, not the setup error |

### The `wss://` contracts

Three non-default executables, built and run by `scripts/check-slow.sh`
(`lakefile.lean:79,118-123`), drive `wss://` against real listeners. They are the
slow set, so the default `scripts/check.sh` gate skips them. Each has a contract
under `tests/`:

| contract | fixture | what it asserts |
| --- | --- | --- |
| WSS1 `Channel` (`tests/WSS1-channel-verifies-peer.contract.md`) | a loopback `nats-server` 2.15.3 TLS WebSocket listener, two fixture authorities, and a listener certificate carrying only `IP:127.0.0.1` | six connect outcomes: trust through the default path; a distinct anchor supplied by `caFile`; chain refusal with both default paths unusable; the same case accepted with a valid file; an unknown issuer refused; a certificate that does not name the connected address refused. Each refusal is a typed `ClientError.connect` naming the check that refused it. |
| WSS2 direct client (`tests/WSS2-client-uses-wss.contract.md`) | the same TLS listener, started with `-DV` so its protocol trace is kept | the preflight `Channel` reads an `INFO` with `tlsRequired = true`; the client's server trace shows that connection's `CONNECT` with `tls_required:true`, its exact `PUB` subject and payload, and the flush's `<<- [PING]` followed by `->> [PONG]` |
| WSS3 pre-terminated client (`tests/WSS3-client-uses-preterminated-wss.contract.md`) | a plaintext `websocket { no_tls: true }` listener plus a test-only C TLS terminator (`NatsTransportWsTest/ContractWssTerminator.c`) | the preflight `INFO` reports `tlsRequired = false` while the client's carrier is verified TLS; the `CONNECT` still declares `tls_required:true`, the exact payload reaches the broker, and no flush is asserted |

The terminator is linked only into the WSS3 executable (`lakefile.lean:121-123`),
never into `NatsTransportWs`, so neither the library nor the default suite's
executable carries test-only native code. Each fixture generates its certificates
with the shell's `openssl` and reaches nothing outside loopback. A contract is an
observation of `nats-server` 2.15.3, those fixture certificates and, for WSS3,
that terminator; none of them says anything about another server version or about
an ingress service this repository does not run.

Each check has a finite deadline and a named failure. The checks are listed at
`NatsTransportWsTest/Suite.lean:909`, and the executable's entry point is
`NatsTransportWsTest/Main.lean`.

Each file under `tests/` states one scenario — its actor, the public boundary it
drives, the observable outcome and the exact command — with the driver under
`NatsTransportWsTest/` that runs it. The `tests/` files name twenty-one
executables: eighteen scenario drivers from seventeen files, one file naming two,
and three `wss://` contracts. The header routes are `WS15`–`WS17`
(`ContractPublishHeaders`, `ContractRequestHeaders`, `ContractServiceHeaders`),
beside the existing drivers. The peer-based drivers use a loopback WebSocket
peer (no broker, no external network) so the scenario's own assertion is the
thing observed; the three `wss://` contracts drive a real local broker.
`nix flake check` builds and runs the check executable, the scenario drivers and
the `wss://` contracts in its sandbox, with `leanws` injected as a path override
(`flake.nix:84-102`).

## The dependency

`leanws` is pinned to release v0.4.0 at commit
`f7619d85534f33309e328ee0da40d90089efcfcd` (`lakefile.lean:36`), and the same
source is the flake's `leanws` input with `flake = false`
(`flake.nix:9-13`). The release declares Lean 4.36.0 while this repository stays
on 4.35.0; `fixedToolchain = true` keeps the package's toolchain at the
repository's version (`lakefile.lean:22-28`), and that pairing is a tested local
exception rather than an upstream guarantee. Outside Nix, Lake fetches the pin
once into this package's own `.lake/packages`; the sandbox-only override file is
never committed.

OpenSSL is the other dependency, and it is native: `NatsTransport/WS/OpenSSL.c`
builds to a static archive that `NatsTransportWs` links with `-lssl -lcrypto`
(`lakefile.lean:47-66`), and the contract terminator is a second archive linked
only into the WSS3 executable (`:103-123`). The dev shell and the flake check both
provide the compiler, the headers and the libraries.

## Trusted, not proven

The core's proofs are the core's evidence. What this package trusts is `leanws`
for the RFC 6455 upgrade, masking and framing, Lean's standard-library
asynchronous IO and the libuv underneath it for the socket, timers and shutdown,
and OpenSSL for a `wss://` peer's trust, chain and host-name decisions. This
package adds no theorem. The checks observe behavior against one broker build,
one loopback peer and the fixture certificates; they do not establish it for
every server version, every interleaving, every proxy, or every trust store. A
contract showing that a refusal happened is the evidence that verification was
not skipped; nothing here proves that a verify call is correct.

## Limits

- Both carriers ship: plaintext `ws://` and verified `wss://`. There is no
  client certificate (mTLS), no direct `tls://` carrier, and no way to skip
  verification — an untrusted chain or a name mismatch fails the connection
  before any WebSocket byte moves.
- No reconnect and no subscription replay: a dropped connection ends the client
  with its cause, and no publish is buffered across a drop.
- No control-PING generation and no address discovery: the only `PING` this side
  originates is a flush's, and `INFO`'s `connect_urls` and `ws_connect_urls` are
  never followed.
- No JetStream.
- A text frame from the server ends the client rather than being reinterpreted.
- A request to a subject nobody subscribes to settles as `noResponders` on the
  broker's status-503 header, because `CONNECT` advertises `no_responders`
  whenever the server announced headers. A request a live subscriber receives
  but does not answer still settles as `timeout`, through the caller's deadline.
- The loop drains each subscription's queue into its mailbox after every
  transition, so the core's queue bounds govern what one message enqueues.
