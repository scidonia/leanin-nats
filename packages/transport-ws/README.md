# transport-ws

The WebSocket transport for the core's pure client. The core is the repository
root; this package owns the RFC 6455 upgrade and the binary-message carrier, the
thread that reads the session, the runtime choice, the place where the client's
effects land, and the service facade over the shared responder runtime. The core
never imports anything from here.

Both carriers run over the shared `websocket-std` client from `sc-http-lean`
v0.15.0 (`31f2227`), which owns name resolution, TCP, the upgrade, the RFC 6455 frame and
message layer, and — for `wss://` — the verified TLS session. `ws://` is the
plaintext upgrade, where any TLS belongs to an ingress in front of the server;
the nineteen-check suite runs the server's WebSocket listener with
`no_tls: true` for it (`NatsTransportWsTest/Broker.lean:87-93`). `wss://` adds
the shared client's TLS session: the platform roots plus an optional PEM
`Config.caFile`, the URI's host as the name the certificate must carry, TLS 1.2
or later, and no configuration that skips verification. This package keeps only
the NATS adapter: one binary message per buffer, the TLS-versus-transport error
split, and the read loop with its recovery path. Five `wss://` contract scenarios
observe it against real listeners and test-controlled peers, on four slow
executables; see [Evidence](#evidence). Direct `tls://` is
not a carrier of this package; it belongs to `packages/transport-tcp`.

## Files

| file | what it is |
|---|---|
| `NatsTransport/WS/Channel.lean` | the WebSocket session: scheme routing, upgrade, binary read, binary write, close |
| `NatsTransport/WS/TLS.lean` | the `wss://` trust configuration and the package's typed TLS failure, with the shared `sc_tls` session's refusals mapped onto the `connect` / `timeout` / `io` categories |
| `NatsTransport/WS/Client.lean` | the read loop, the handshake, the effect executor, and the caller's commands |
| `NatsTransport/WS/Service.lean` | the WebSocket operations over the shared responder runtime |
| `NatsTransport/WS/JetStream.lean` | the submit adapter: publish-with-acknowledgement and submit-and-wait over the client, driving the core's pure `Nats.JetStream.Submit` model; not an advertised route and with no broker contract |
| `lakefile.lean` | the package: the `websocket-std` pin, the test-only WSS3 terminator target, the libraries, and the contract executables |
| `NatsTransportWsTest/` | the broker checks, the package-owned loopback WebSocket peer (`Peer.lean`), the scenario drivers, and the `wss://` contract fixtures |
| `tests/` | one scenario description per file, each naming its driver and command |

## The carrier

`NatsTransport.WS.Channel.connect` takes the URI, the package's `Options`
and an optional `TLSConfig`; `Channel.connectDetailed` exposes the same connect
with the TLS carrier's failure kept apart from the connection and upgrade's.
Both schemes complete the shared client's upgrade; a `wss` connect additionally
verifies the peer before a single upgrade byte is sent. Every frame this side
sends is masked, and `Channel.read?` hands each binary message's payload to the
caller unchanged. A text frame is reported as a transport failure rather than
re-encoded: NATS has no UTF-8 payload rule, and converting the peer's bytes would
hide the mismatch. A write sends one buffer as one binary message, and the first
close stops new operations, releases a parked read through the carrier's
cancellation handle when one exists, and shuts the session down. Every close
call shares that shutdown's result: a concurrent close waits for it and a later
close reports the settled outcome, so a pending close is never reported as
success and a failed close reaches every caller with the same typed failure.
The inner layer — the greeting, `CONNECT`, `PING`/`PONG`, the
subscription table — is not this package's: the channel never looks at the bytes
it carries.

`Options` offers only what the shared client performs: the connect bound,
the bound on the TLS handshake and upgrade, one optional subprotocol, the parked
read size, the close bound, and the whole-message byte and fragment limits. The
previous library also exposed its own request headers, several offered
subprotocols, a send queue with a timeout, and an idle ping; the shared client
has none of those, so none of them is a knob here. Writes are serialized rather
than queued, because the shared client refuses a concurrent application send
instead of queueing it. A shutdown signals the carrier's cancellation handle
only when a receive is parked, which is what releases it; with no read in flight
nothing is cancelled, so the closing frame and the peer's answering close run
under the configured close bound. A `wss://` carrier whose cancellation was
signalled refuses its closing frame at the next TLS write boundary, so a
shutdown that had to wake a read may close without delivering that frame.

## The verified TLS layer

The verified session is the shared `sc_tls` v0.6.0 library, which this package
requires directly (overriding the one the pinned client's graph carries): the
`websocket-std` client drives its OpenSSL bridge over the socket it already
connected, verifies the peer's chain and host name before the upgrade, and
reports a refusal with the bridge's constructor. This package keeps only what
its own callers name: the `TLSConfig.caFile` anchor and the three failure
categories.

- **Trust.** `TLSConfig.caFile` is a PEM bundle added to the platform trust store.
  With no file the platform roots alone are trusted. There is no flag that
  disables verification.
- **What is checked.** The URI's host is the name the certificate must carry (an
  address is checked as an IP subject alternative name), the chain must verify to
  a trusted anchor, and the protocol is TLS 1.2 or later. No client certificate is
  presented.
- **How it moves.** One TLS session per connection, fed from memory BIOs; a
  transport that stops without the peer's `close_notify` is reported as a
  truncated stream rather than an orderly close.
- **Categories.** A chain that did not verify, a certificate that does not name
  the configured host, an unusable trust file, and a handshake refusal are
  `TLS.Error.connect`; an expired connect deadline on a `wss://` connect is
  `TLS.Error.timeout`, including a deadline that elapses while the HTTP upgrade
  response is awaited, because the previous carrier carried that response stream
  inside its TLS failure category; a truncated stream or record-layer failure
  after verification is `TLS.Error.io`. A `wss://` setup that expires before
  TLS begins (the overall deadline during name resolution or the TCP connect)
  cannot be told apart from the TLS handshake's at this layer and takes the same
  category; that residual ambiguity is documented. The bridge reports tags
  rather than prose, so the
  diagnostic wording lives in `NatsTransport/WS/TLS.lean`; the chain and name
  refusals keep the wording the WSS contracts assert.
- **What the core learns.** Nothing cryptographic. `Client.start` records one
  Boolean on the session's connection state after the channel connected — true for
  a `.wss` carrier, false for `.ws` — and the core derives both the greeting's TLS
  refusal and `CONNECT`'s `tls_required` from it (`Nats/Connection.lean:361`).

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
(`Client.lean:876-884`, `:1382`). A greeting the core refuses returns its typed
reason when `Config.retryOnFailedConnect := false`. With retry enabled, only a
greeting that demands a credential none was supplied for (`.handshake
.authRequired`) remains terminal; other initial greeting failures, including a
TLS demand this carrier cannot meet, are retry-eligible. After each transition
the loop drains every subscription's queue into that subscription's mailbox,
because the core hands a queued message to the caller only on a dequeue.

The core's `closed` effect ends the client, with the core's cause or the failed
read or write's own text. The mailboxes and the event channel are closed but not
emptied, so values already queued stay receivable; every pending request settles
as `closed`, every waiting flush is answered, and the WebSocket session is
closed (`Client.lean:580-608`).

An established connection that drops is not a terminal close. The read loop, or
a failed write, records the cause, resets only the connection-local state
(`Nats.Client.Session.onLoss`), and leaves the reader to the shared
`Nats.Client.Recovery` decisions: whether the loss is retried at all, which
attempt comes next, the fixed wait plus a jitter sample, whether the bounded
offline writer admits a pending publication, and in what order a replacement
replays retained state. Each retry dials the endpoint the `Config` retains, with
the same `connectTimeoutMs` per attempt, answers the fresh `INFO`, replays the
retained subscription table, then writes the publications the caller made while
offline, then re-arms the flushes the caller queued — the order the TCP client
uses. This package keeps the runtime work: dialling, timers, the binary
messages, TLS and carrier error mapping, and settlement.

Not every end is a loss. A WebSocket protocol, text or bounds refusal, a
protocol-error end, and a clean close or drain are terminal and are not retried;
a drain asked for while reconnecting ends the client rather than pretending the
drain completed. `Config.allowReconnect := false` keeps an established loss
terminal at its own cause. `Config.retryOnFailedConnect := true` makes
retry-eligible initial handshake failures start a retrying client instead of
returning the failure; the field defaults false. Only a greeting that demands a
credential none was supplied for (`.handshake .authRequired`) remains terminal
either way; other initial greeting failures—including a TLS demand this carrier
cannot meet—are retry-eligible when the field is true.

The lifecycle is reported apart from message events. `Client.nextReconnectEvent?`
hands over the latest `ReconnectEvent` — `.reconnecting attempt cause`,
`.reconnected`, or the terminal `.closed cause attempts` — and events a caller
does not read coalesce into that one slot rather than stalling retries. Retry
exhaustion is one terminal `.closed` with `ClientError.noServers` and the outage's
attempt count. The reconnect fields mirror the TCP client's, which are Go
v1.56.0's defaults: `maxReconnect` 60 (negative is unlimited, `0` is an empty
budget), `reconnectWaitMs` 2000, a plaintext jitter bound of 100 ms and a
`wss` one of 1000 ms, and `reconnectBufferBytes` 8 MiB of serialized wire bytes
as a pre-append threshold, so an admitted command is appended whole.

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

A refused certificate chain or host name arrives as `ClientError.tls`, carrying
the package's `TLS.Error` that names the check that refused it; a stalled
handshake is `.tls .timeout`, and a stream that fails after verification is
`.tls (.io message)`. A WebSocket upgrade the listener refuses, a refused TCP
connection, or a socket that never answers, stays `ClientError.connect`. An
expired `wss://` connect deadline is reported as `.tls .timeout`, including a
deadline that elapses while the HTTP upgrade response is awaited: the previous
carrier classified the upgrade response stream as part of its TLS failure, so
this mapping keeps that classification. A pre-TLS `wss://` setup deadline (the
overall deadline during a blackholed lookup or TCP connect) is indistinguishable
here and takes the same category; that residual ambiguity is documented rather
than papered over. There is no argument that turns verification off. The port
is always the caller's: a `.wss` config left at the default `80` is a caller's
mistake rather than a silent rewrite.

The public surface, all in `Nats.Transport.WS`:

- `Scheme` (`NatsTransport/WS/Client.lean:101`) and `Config` (`:128`): the
  carrier (`ws` by default, or `wss`), the host, the listener's port, the
  upgrade target, the optional `caFile` PEM anchor used only by `wss`, the core's
  `Credential` and `Signer` unchanged, the inbox token, one timeout bounding both
  the upgrade and the wait for `INFO` on each attempt, and the reconnect fields
  the TCP client also carries (`:151-173`): `allowReconnect` (default true),
  `retryOnFailedConnect` (default false), `maxReconnect` (60), the wait and jitter
  bounds, and `reconnectBufferBytes`.
- `TLSConfig` (`NatsTransport/WS/TLS.lean`) and
  `Channel.connect : URI → Options → TLSConfig → IO (Except ConnectError
  Channel)`, with `Channel.connectDetailed` (keeping `ConnectFailure.tls` apart
  from `ConnectFailure.upgrade`), `Channel.read?`, `Channel.write`,
  `Channel.closeDetailed` (typed `ChannelFailure`) and `Channel.close` (raising
  wrapper) for a caller that wants the bytes without the client. `Options`
  is the supported subset of the old client options; see [The carrier](#the-carrier).
- `start : Config → IO (Except ClientError Client)` (`Client.lean:1468`).
- `Client.publish` (`:1534`; an optional `Nats.Headers.HeaderBlock` — `some`
  sends `HPUB`, `none` sends `PUB`), `Client.subscribe` (`:1624`),
  `Client.unsubscribe` (`:1660`)
- `Client.publishWithReply` (`:1582`) — the same publish with the caller's reply
  subject in the `PUB` frame; an ordinary `Client.publish` still sends none
- `Client.request` (`:1917`) — the deadline is this transport's timer, reported to
  the core as its timeout input; an optional `Nats.Headers.HeaderBlock` travels
  on the request's own `HPUB`, while the generated inbox remains the reply
  subject
- `Client.fetch` (`:1845`) — one batch from one pull consumer: the request goes
  out on `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with a reply inbox from
  the client's own `FETCH.<inboxId>.<counter>` namespace, and the call returns
  the `Nats.JetStream.Fetch.Batch` the receive machine retained. A local
  `timeoutMs` that wins returns the partial batch with `status = none`; a server
  408 is `status = some (.requestTimeout _)`; a client that ends under the call is
  `ClientError.transport`. It is one-shot: a second batch is another `fetch`.
  A stream or consumer name that is not one subject token, and a request the
  encoder refuses (a `batch` below one), are `ClientError.fetchRequest`, and
  neither publishes anything. A fetch inbox its still-open client refuses to
  withdraw is returned as that refusal's `ClientError` rather than the batch it
  would have reported; an earlier publish or receive failure stays the error the
  call returns even when its cleanup also fails, and a refusal after the client
  ended is benign because that end already released the subscription
- `Client.Testing.startWithFetchClock` (`:1481`) — **test-only**: build a client
  whose fetch deadline is read from the supplied `FetchClock` instead of the
  system clock. It is not part of the supported end-user API, and `Client.fetch`
  takes no clock argument
- `Client.Testing.startWithRecoveryClock` (`:1492`) — **test-only**: the same
  constructor with the retry waits, jitter samples and replacement greeting
  deadlines read from the supplied `RecoveryClock`; the initial establishment and
  every fetch keep the system clock. It is not part of the supported end-user API
- `Client.Testing.startWithFetchClockAndUnsubscribeFailure` (`:1507`) — **test-only**:
  the same constructor with one armed refusal, so the client's next fetch-inbox
  withdrawal reports `ClientError.command (.subscription "injected-fetch-sid")`
  instead of sending its `UNSUB`. The refusal is injected once, for that
  withdrawal only: the withdrawal that reports it sends no `UNSUB`, and a later
  fetch on the same client withdraws its inbox normally. It is not part of the
  supported end-user API
- `Client.flush` (`:1992`, default 5000 ms; resolves on the `PONG`),
  `Client.drain` (`:2051`, default 5000 ms), `Client.close` (`:2118`). A drain
  asked for while reconnecting ends the client with `ClientError.reconnecting`
  instead of reporting a completed drain.
- `Subscription.next` (`:317`), `Client.nextEvent` (`:2170`),
  `Client.waitClosed` (`:2216`) and `Client.waitClosedDetailed` (`:2200`, the typed
  TLS-versus-text end cause)
- `Client.nextReconnectEvent?` (`:2181`) — the latest lifecycle observation, or
  `none` once the stream is closed. `ReconnectStatus` (`:252`) is one of
  `.reconnecting attempt cause`, `.reconnected` and the terminal
  `.closed cause attempts`; `ReconnectEvent` (`:266`) carries the status with the
  count of unread events it coalesced.
- `Nats.Transport.WS.Service.start : Client → Service → List String →
  IO (Except ClientError Responder)` (`NatsTransport/WS/Service.lean:111`),
  with `Responder.nextFault` (`:78`) and `Responder.drain`
  (`:91`, `IO (Except ClientError Unit)` — stop admitting and wait for accepted
  work, leaving the client for the caller to close); a subject that is not an
  exact key is refused at start
- `ClientError` — `handshake`, `command`, `subject`, `connect`, `tls`,
  `fetchRequest`, `transport`, and the reconnect causes `noServers`,
  `reconnecting`, `flushConnectionClosed` and `reconnectBufferExceeded`
  (`Client.lean:196-220`), kept apart because the repairs differ;
  `connect` is the WebSocket upgrade or TCP connection never completing, `tls`
  keeps the package TLS error's category for a refused chain or name, a
  handshake deadline and a TLS stream failure, `fetchRequest` is a pull
  request refused before anything was sent, and the reconnect causes are the TCP
  client's public text for an exhausted retry budget, a drain during recovery, a
  flush lost with its connection and the bounded writer's overflow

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

Twenty-six scenario drivers under `NatsTransportWsTest/` drive the public
paths through a loopback WebSocket peer, and `scripts/check.sh` derives them
from the `Running` sections of `tests/*.md` rather than from a list: a
default-gate run reports `scenario drivers, transport-ws (26)`. Two of them
carry the three recovery contracts: `ContractReconnectReplay` runs WS23, the
established `ws://` loss, and `ContractReconnectPolicies` runs WS24, the
initial-retry control, and WS25, the reconnect budget's exhaustion. The three
JetStream drivers are:

| driver | contract | what it asserts |
| --- | --- | --- |
| `ContractPublishWithReply` | `tests/WS18-publish-with-reply.contract.md` | the peer's parsed `PUB` carries the caller's reply subject and payload, and a later ordinary publish on the same subject carries no reply field |
| `ContractFetchBatch` | `tests/WS19-pull-fetch-batch.contract.md` (WS19–WS19g) | a one-message 404 control whose request `PUB` subject is exact and whose reply is the fetch's own parsed `SUB`; two distinct deliveries in arrival order on a `batch = 2` call; the zero-batch, dotted-stream and dotted-consumer refusals with the peer's frame counts unchanged; a manual-clock expiry returning the partial batch with `status = none`; a server 408; a client close ending a pending fetch as `.transport`; and a live inbox-withdrawal refusal, armed once through the test-only constructor on a client of its own, returned as `ClientError.command (.subscription "injected-fetch-sid")` instead of that client's 404 batch, with no `UNSUB` parsed for it. Each completed fetch withdraws its inbox with a parsed `UNSUB` matching its `SUB` |
| `ContractFetchStatus` | `tests/WS20-pull-fetch-status.contract.md` | 404, 408, 409, a 100 idle heartbeat followed by a delivery, and an unrecognized 499 each classify to their typed outcome with the status line's exact description |

`ContractFetchBatch` installs its deadline clock through
`Client.Testing.startWithFetchClock`, so its expiry cases run on virtual time;
the other drivers use an ordinary client. Its last section arms the one-shot
withdrawal refusal through
`Client.Testing.startWithFetchClockAndUnsubscribeFailure`, after a 404 control on
a separate client.

The channel close paths are `ContractChannelCloseHandshake` (WS21),
`ContractChannelCloseDeadline` (WS22), and
`ContractChannelCloseDetailedDeadline` (WS22a).

### The `wss://` contracts

Four non-default executables, built and run by `scripts/check-slow.sh`, carry
five `wss://` contract scenarios against real listeners and test-controlled
peers. They are the slow set, so the default `scripts/check.sh` gate skips them.
Each scenario has a contract under `tests/`; WSS5 runs inside the direct-WSS
executable through its `wss5` selector, so the set stays four executables:

| contract | fixture | what it asserts |
| --- | --- | --- |
| WSS1 `Channel` (`tests/WSS1-channel-verifies-peer.contract.md`) | a loopback `nats-server` 2.15.3 TLS WebSocket listener, two fixture authorities, and a listener certificate carrying only `IP:127.0.0.1` | six connect outcomes: trust through the default path; a distinct anchor supplied by `caFile`; chain refusal with both default paths unusable; the same case accepted with a valid file; an unknown issuer refused; a certificate that does not name the connected address refused. Each refusal is a `Channel.ConnectError` naming the check that refused it at the `Channel.connect` boundary. |
| WSS2 direct client (`tests/WSS2-client-uses-wss.contract.md`) | the same TLS listener, started with `-DV` so its protocol trace is kept | the preflight `Channel` reads an `INFO` with `tlsRequired = true`; the client's server trace shows that connection's `CONNECT` with `tls_required:true`, its exact `PUB` subject and payload, and the flush's `<<- [PING]` followed by `->> [PONG]` |
| WSS3 pre-terminated client (`tests/WSS3-client-uses-preterminated-wss.contract.md`) | a plaintext `websocket { no_tls: true }` listener plus a test-only C TLS terminator (`NatsTransportWsTest/ContractWssTerminator.c`) | the preflight `INFO` reports `tlsRequired = false` while the client's carrier is verified TLS; the `CONNECT` still declares `tls_required:true`, the exact payload reaches the broker, and no flush is asserted |
| WSS4 typed TLS errors (`tests/WSS4-client-reports-typed-tls-errors.contract.md`) | a loopback TLS listener with two fixture authorities and an `IP:127.0.0.1` certificate, plus a TCP peer that observes ClientHello and withholds its TLS response, plus the broker's abrupt-stop handle | four independently reported cases: an untrusted chain is `.tls (.connect message)` naming the chain refusal; a trusted certificate that does not name the configured host is `.tls (.connect message)` naming the name refusal; a stalled handshake is `.tls .timeout`; an abrupt `SIGKILL` without `close_notify` is reported by `waitClosedDetailed` as `.tls (.io message)`. Each case rejects a plain `ClientError.connect` or `.transport` in its place. |
| WSS5 reconnect and replay (`tests/WSS5-client-reconnect-replay.contract.md`) | a local TLS/WebSocket listener behind a pinned `openssl s_server` terminator, with a run-generated authority and an `IP:127.0.0.1` certificate, plus the fake recovery clock through `Client.Testing.startWithRecoveryClock` | an established `wss://` session loses its TLS stream with a flush in flight, the caller's next publish is accepted, and the client retries: the first replacement's TLS stream ends before `INFO` so it carries no command, the later replacement greets and its parsed retained `SUB` has a lower index than exactly one buffered `PUB` naming the caller's subject and payload, and the final flush is acknowledged |

The terminator is linked only into the WSS3 executable (`lakefile.lean:122-125`),
never into `NatsTransportWs`, so neither the library nor the nineteen-check
executable carries test-only native code. Each fixture generates its certificates
with the shell's `openssl` and reaches nothing outside loopback. A contract is an
observation of `nats-server` 2.15.3 or a test-controlled peer, those fixture
certificates and, for WSS3 and WSS5, a TLS terminator child; none of them says
anything about another server version or about an ingress service this
repository does not run.

Each check has a finite deadline and a named failure. The checks are listed at
`NatsTransportWsTest/Suite.lean:910`, and the executable's entry point is
`NatsTransportWsTest/Main.lean`.

Each file under `tests/` states one scenario — its actor, the public boundary it
drives, the observable outcome and the exact command — with the driver under
`NatsTransportWsTest/` that runs it. The `tests/` files name thirty
executables: twenty-six scenario drivers from twenty-six files — one file names
two drivers and two files share one — and five `wss://` contract scenarios on
four executables. The header routes are `WS15`–`WS17`
(`ContractPublishHeaders`, `ContractRequestHeaders`, `ContractServiceHeaders`),
beside the existing drivers. The peer-based drivers use a loopback WebSocket
peer (no broker, no external network) so the scenario's own assertion is the
thing observed; the `wss://` contract scenarios drive a real local broker or
test-controlled peers. `nix flake check` is the sandbox gate that builds and runs
the check executable and the fast scenario drivers; the `wss://` contract
scenarios are the slow set, so the default gate skips them.

## The dependency

`websocket-std` is pinned to `scidonia/sc-http-lean` tag `v0.4.0` at commit
`2124189bc88689db7ae9b40f71579b0c6db29cd8`, package subdirectory
`packages/websocket-std` (`lakefile.lean`). Its own manifest names
`sc-tls-lean` v0.1.0 for the TLS session, which this package overrides with a
direct `sc_tls` v0.6.0 requirement (`lakefile.lean`), and carries the shared
`http` and
`transport-std` packages from the same repository. The pin's declared toolchain
is the repository's Lean 4.35.0, and `fixedToolchain = true` keeps this package
on it (`lakefile.lean`). Outside Nix, Lake fetches the pin and its transitive
dependencies once into this package's own `.lake/packages`.

This package's only native target is the test-only terminator archive linked into
the WSS3 executable. Every other executable links the shared session's bridge
archive and declares `-lssl -lcrypto` in this package's lakefile; the dev shell
and the flake check provide the compiler, the OpenSSL headers and the libraries.
The direct `tls://` route in `packages/transport-tcp` drives the same shared
session.

## Trusted, not proven

The core's proofs are the core's evidence. What this package trusts is the
shared `websocket-std` client from `sc-http-lean` v0.15.0 for the RFC 6455
upgrade, masking, framing and the message bounds, Lean's standard-library
asynchronous IO and the libuv underneath it for the socket, timers and shutdown,
and the shared `sc_tls` v0.6.0 OpenSSL bridge it drives for a `wss://` peer's
trust, chain and host-name decisions. This package adds no theorem. The checks
observe behavior against one broker build, one loopback peer and the fixture
certificates; they do not establish it for every server version, every
interleaving, every proxy, or every trust store. A contract showing that a
refusal happened is the evidence that verification was not skipped; nothing here
proves that a verify call is correct.

## Limits

- Both carriers ship: plaintext `ws://` and verified `wss://`. This package
  carries no direct `tls://`; that carrier belongs to `packages/transport-tcp`
  over the shared `sc_tls` v0.6.0 session, while this package's `wss://` session
  is the same `sc_tls` library. Here there is no client certificate
  (mTLS) and no way to skip verification — an untrusted chain or a name
  mismatch fails the connection before any WebSocket byte moves.
- An established `ws://` or `wss://` connection that drops is retried through
  the shared `Nats.Client.Recovery` policy rather than ending the client: a
  replacement replays the retained subscriptions, then the publications accepted
  while offline (bounded by `Config.reconnectBufferBytes`), then the flushes the
  caller queued. `Config.allowReconnect := false` keeps an established loss
  terminal at its own cause. An initial handshake/greeting failure is retried only
  when `Config.retryOnFailedConnect := true`, except a greeting that demands a
  credential none was supplied for (`.handshake .authRequired`), which remains
  terminal. A WebSocket protocol, text or bounds refusal, a protocol-error end, and
  a clean close or drain are not retried. The retry budget is per outage
  (`maxReconnect`, default 60), and its exhaustion is a terminal
  `ClientError.noServers`. The recovery contract is an observation against
  loopback peers and a test-controlled TLS terminator, not a promise about a
  proxy, a server version, or a remote cluster.
- No control-PING generation and no address discovery: the only `PING` this side
  originates is a flush's, and `INFO`'s `connect_urls` and `ws_connect_urls` are
  never followed. The previous library's idle liveness ping is gone with it, and
  the recovery path adds no periodic heartbeat or stale-connection timer.
- `Options.maxMessageBytes = 4 MiB` (4194304 bytes) and
  `Options.maxMessageFragments = 1024` preserve the previous whole-message and
  fragment bounds. The shared client has no per-frame size cap, so the old
  separate 1 MiB per-frame refusal is gone: one frame may now carry up to the
  whole-message bound. That widens the accepted set; the total message bound is
  unchanged. No contract asserts the old per-frame refusal.
- The close bound defaults to 2000 ms, matching the previous session's default,
  though the shared client's own default is 5000 ms.
- A `wss://` close that had to cancel a parked read may not deliver its closing
  frame: the carrier has one cancellation handle, and its TLS writes stop at the
  next boundary once that handle is signalled. The session still releases the
  carrier. `Channel.closeDetailed` returns a typed `ChannelFailure` and
  `Channel.close` raises an `IO.Error` for a close that did not complete: an
  expired close deadline (on both the idle and the parked-read paths), a failed
  carrier release, a peer that ends without its closing frame, or a `.busy`
  refusal outlasting the close bound. Only the cancellation this close itself
  signalled for a parked read completes it. Every close call shares the one
  shutdown's result, so a concurrent close waits for it and a later close
  reports the same failure instead of success. The client records that failure
  in the background shutdown and surfaces it from `Client.close` and
  `Client.waitClosedDetailed` as the existing `ClientError.transport` when there
  is no primary end cause; with a primary cause — a `.transport` session end, or
  any end cause a racing read loop set — the close failure is appended to its
  text, never replacing it, and `Client.close` reports that primary cause rather
  than `.ok`.
- No request headers and no multi-subprotocol negotiation: the shared client
  offers at most one subprotocol and renders the upgrade itself.
- The JetStream support in this package is the two one-shot primitives — a
  reply-capable publish and a batch fetch that classifies and counts its replies
  through the core's model — and the submit adapter in
  `NatsTransport/WS/JetStream.lean`, which compiles and drives the core's pure
  `Nats.JetStream.Submit` model. The completion-paced push, flow and pull loops
  are core modules under `Nats/JetStream/Runtime/`; they are transport-neutral,
  outside this package, and their scripted checks use fakes rather than this
  transport. The submit adapter is not an advertised route and has no broker
  contract, and this package carries no KV or blob.
- A text frame from the server ends the client rather than being reinterpreted.
- A request to a subject nobody subscribes to settles as `noResponders` on the
  broker's status-503 header, because `CONNECT` advertises `no_responders`
  whenever the server announced headers. A request a live subscriber receives
  but does not answer still settles as `timeout`, through the caller's deadline.
- The loop drains each subscription's queue into its mailbox after every
  transition, so the core's queue bounds govern what one message enqueues.
