# transport-tcp

The TCP transport for the core's pure client. The core is the repository root;
this package owns the socket, the thread that reads it, the runtime choice, and
the place where the client's effects land. The core never imports anything from
here, and this package changes no core module.

## Files

| file | what it is |
|---|---|
| `NatsTransport/Channel.lean` | the socket: resolve, connect, read, write, flush, close, and the TLS upgrade over the connected socket |
| `NatsTransport/TLS.lean` | the direct `tls://` stream: `Nats.Transport.TLS.Config`, `Error` and `establish` over an already-connected socket, driving the shared `sc_tls` v0.6.0 session and its pump |
| `NatsTransport/Client.lean` | the read loop, the handshake, the effect executor, and the caller's commands, including `Client.subscribeWithQueue`, which puts a queue group in the `SUB` frame |
| `NatsTransport/Service.lean` | the TCP operations over the core's shared responder runtime |
| `NatsTransport/JetStream.lean` | the submit adapter: publish-with-acknowledgement and submit-and-wait over the client, driving the core's pure `Nats.JetStream.Submit` model; not an advertised route, and its `submit` path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the service example's local `nats-server` v2.15.3 scenarios — service-composition coverage, not a dedicated adapter-package broker contract |
| `NatsTransportTest/` | the checks, run against a real `nats-server` |

## The runtime

The package is built on Lean's standard-library asynchronous IO (`Std.Async`,
which drives libuv sockets through promises). One client owns one socket and one
`Nats.Client.Session`; a single mutex guards the session and the transport's own
state, and every transition — a caller's command or a read's bytes — is applied
and its effects carried out while that mutex is held.
The effect list is therefore the wire order: no second writer can slip bytes
between two effects of one transition. The read loop runs in its own task; the
caller's commands and the read loop serialize on the mutex, not on each other's
liveness.

The runtimes' deadlines — the connect timeout, a request's timeout, a flush's
timeout, the drain deadline — are races between a timer and the client's own end
signal, so ending a client also ends every deadline that was waiting on it.

## The core seam it drives

Nothing here reaches into the core's internals; it calls the published entry
points:

- `Nats.Client.Session.feed` for the server's bytes. `feed` walks whole frames
  through `Nats.Client.Inbound.takeFrames` — the same guarded path that enforces
  the payload limit `INFO` announces — keeps an incomplete frame in the
  connection's buffer across reads, and ends the session on a malformed frame or
  a fatal server error.
- The session's commands: `publish`, `subscribe`, `unsubscribe`, `request`,
  `dequeueInto`, `onTimeout`, `onDrainDeadline`, `drain`, `close`. `publish`
  and `request` take an optional `Nats.Headers.HeaderBlock`; `none` keeps the
  payload-only `PUB`, and `some` is sent as `HPUB` by the core.
- `Session.absorb` over a `Nats.Connection.flush` outcome for `Client.flush`:
  the session has no flush command of its own, so the flush is the connection's
  numbered `PING`, absorbed into the session by the session's own `absorb`.
- `Session.closeWith` when the transport itself ends the connection (the peer
  closed, or the socket failed).

The greeting is the core's handshake: the first `INFO` frame fed to the session
produces `CONNECT`, and `start` returns only after that `CONNECT` has been
written, so a caller's first publish does not race the handshake.

## The direct-TLS carrier

`Config.tls` is `Option Nats.Transport.TLS.Config` and defaults to `none`, which
is the plaintext carrier the rest of this README describes. `some config`
selects verified TLS on the same socket, and the caller's `host` and `port` are
used unchanged — the default port stays `4222`, and no URI is parsed.

The server's protocol fixes the order. `start` opens the raw TCP socket, reads
the first plaintext `INFO` frame, and only then upgrades that same connection
through `Nats.Transport.TLS` over the shared `sc_tls` v0.6.0 session
(`NatsTransport/TLS.lean`; `NatsTransport/Client.lean:777-811`). The one
`connectTimeoutMs` deadline covers
the greeting and the handshake. After the peer is verified the saved `INFO` is
fed to a session whose carrier fact says TLS, so the client sends `CONNECT`
with `tls_required:true` over the TLS stream. No `CONNECT` is sent and no byte
falls back to plaintext on any failure: a greeting that does not end within the
bound, an oversized or malformed `INFO`, bytes after its CRLF, a TLS alert, or a
refused chain or name ends `start` with a diagnostic and closes the socket. This
is INFO-before-TLS, not a TLS-first handshake.

Trust is the shared stream's: the system roots plus, when supplied,
`TLS.Config.caFile` as an additional PEM authority. The caller's host is the name
the certificate must carry, an IP literal is checked as an address, and there is
no configuration that skips verification. `ClientError.tls` carries the shared
`Nats.Transport.TLS.Error` — `.connect` for a refused chain or name, `.timeout`
for the bounded handshake, `.io` for a TLS stream failure — so a caller
distinguishes those repairs from a plaintext `connect` or a `handshake` refusal.
`Client.waitClosedDetailed` reports a verified stream that ends without
`close_notify` as `.some (.tls (.io message))`, any other non-clean end as
`.some (.transport message)`, and a clean end as `none`; `Client.waitClosed` is
the same cause in words. The supported surface is the same public operations
below: publish, subscribe, request, flush, drain, close, `Subscription.next`,
`Client.nextEvent`, `Client.waitClosedDetailed`, `Client.waitClosed` and
`Service.start`/`Responder.drain`.

## What the effect executor does

`Nats.Client.Session` emits one ordered list of `send`, `deliver`, `event`,
`settle` and `closed` effects. This package carries them out in that order:

- `send` goes to the socket, whole, under the socket channel's write lock.
- `deliver` goes to the mailbox of the sid it names.
- `settle` resolves the request waiting on that handle.
- `event` goes to the client's event channel, readable with `nextEvent`.
- `closed` ends the client: mailboxes and the event channel are closed (values
  already in them stay readable), every pending request settles as `closed`,
  every waiting flush is answered, and the socket is shut down.

A write that fails ends the client with the socket's error and stops the
remaining effects; the caller learns the cause from the engine's end rather
than from a silently partial transition.

The session hands a queued message to the caller only on a dequeue, so after
every transition the loop drains each subscription's queue into that
subscription's mailbox. The core's queue bounds therefore apply to what one read
enqueues, and `Subscription.next` hands over what has left the queue.

## Using it

```lean
import NatsTransport

open Nats.Transport.TCP

def main : IO Unit := do
  match ← start { host := "127.0.0.1", port := 4222 } with
  | .error error => IO.eprintln s!"could not connect: {error}"
  | .ok client => do
    match ← client.subscribe "demo.topic" with
    | .error error => IO.eprintln s!"could not subscribe: {error}"
    | .ok subscription => do
      -- The client asks for `echo:false`, so a publish from *another*
      -- connection is what this subscription receives.
      match ← client.request "demo.service" "ping".toUTF8 2000 with
      | .ok (.ok answer) => IO.println s!"answer: {answer.payload.size} bytes"
      | .ok (.error reason) => IO.println s!"no answer: {repr reason}"
      | .error refusal => IO.println s!"request refused: {refusal}"
      match ← subscription.next with
      | some message => IO.println s!"received {message.payload.size} bytes"
      | none => IO.println "the client ended"
      let _ ← client.close
```

Direct TLS is the same call with the carrier selected and, when the listener's
certificate is not trusted through the system roots, the anchor supplied:

```lean
  match ← start { host := "broker.example", port := 4222,
                  tls := some { caFile := some "ca.pem" } } with
  | .error error => IO.eprintln s!"could not connect over TLS: {error}"
  | .ok _client => IO.println "connected over TLS"
```

The public surface, all in `Nats.Transport.TCP`:

- `start : Config → IO (Except ClientError Client)` (`Config.tls` selects the
  carrier; `none` is plaintext)
- `Client.publish` (an optional `Nats.Headers.HeaderBlock`; `some` sends
  `HPUB`, `none` sends `PUB`), `Client.subscribe`, `Client.unsubscribe`
- `Client.subscribeWithQueue client subject group options`
  (`NatsTransport/Client.lean:889`) — the subject-only subscribe with the
  caller's queue group passed into the core session's subscribe, so the `SUB`
  frame carries `subject group sid` instead of `subject sid`. The group must be
  one nonempty token, and a group the core refuses is the session's typed
  refusal before a sid is allocated. The sid, mailbox and returned handle are the
  subject-only route's, the queue bounds in `options` apply to each read's
  arrivals, and `Client.unsubscribe` withdraws the same handle. A transport
  serving a grouped JetStream push consumer reaches this route through
  `Push.Ops.subscribeWithQueue`. This states the frame the client emits, not how
  a server distributes a group's messages; grouped `ack_policy=all`/`.none` are
  not covered by JQ1.
- `Client.publishWithReply client subject reply payload`
  (`NatsTransport/Client.lean:833`) — the same publish with the caller's reply
  subject in the `PUB` frame; an ordinary `Client.publish` still sends none
- `Client.request` (the deadline is this transport's timer, reported to the core
  as its timeout input; an optional `Nats.Headers.HeaderBlock` travels on the
  request's own `HPUB`, while the generated inbox remains the reply subject)
- `Client.fetch client stream consumer request timeoutMs`
  (`NatsTransport/Client.lean:1060`) — one batch from one pull consumer. It publishes the request on
  `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with a reply inbox from its own
  `FETCH.<inboxId>.<counter>` namespace, classifies each reply and returns the
  `Nats.JetStream.Fetch.Batch` the receive machine retained. A local `timeoutMs`
  that wins returns the partial batch with `status = none`; a server 408 is
  `status = some (.requestTimeout _)`; a client that ends under the call is
  `ClientError.transport`. It is one-shot: a second batch is another `fetch`.
  A stream or consumer name that is not one subject token, and a request the
  encoder refuses (a `batch` below one), are `ClientError.fetchRequest`, and
  neither publishes anything. A fetch inbox its still-open client refuses to
  withdraw is returned as that refusal's `ClientError` rather than the batch it
  would have reported; an earlier publish or receive failure stays the error the
  call returns even when its cleanup also fails, and a refusal after the client
  ended is benign because that end already released the subscription
- `Client.Testing.startWithFetchClock : Config → FetchClock →
  IO (Except ClientError Client)` (`NatsTransport/Client.lean:768`) — **test-only**: build a client whose
  fetch deadline is read from the supplied clock instead of the system clock. It
  is not part of the supported end-user API, and `Client.fetch` takes no clock
  argument
- `Client.Testing.startWithFetchClockAndUnsubscribeFailure : Config →
  FetchClock → IO (Except ClientError Client)`
  (`NatsTransport/Client.lean:783`) — **test-only**: the same constructor with one
  armed refusal, so the client's next fetch-inbox withdrawal reports
  `ClientError.command (.subscription "injected-fetch-sid")` instead of sending
  its `UNSUB`. The refusal is injected once, for that withdrawal only: the
  withdrawal that reports it sends no `UNSUB`, and a later fetch on the same
  client withdraws its inbox normally. It is not part of the supported end-user
  API
- `Client.flush` (waits for the `PONG`), `Client.drain`, `Client.close`
- `Subscription.next`, `Client.nextEvent`, `Client.waitClosedDetailed`
  (`NatsTransport/Client.lean:1294`, the typed end cause: `.tls` for a verified
  stream end, `.transport` for another non-clean end, `none` for a clean one)
  and `Client.waitClosed` (`:1300`, the same cause in words)
- `Nats.Transport.TCP.Service.start : Client → Service → List String →
  IO (Except ClientError Responder)` — serve the core's service model on the
  client's exact subject keys; a subject that is not an exact key is refused
  at start
- `Responder.drain : IO (Except ClientError Unit)`
  (`NatsTransport/Service.lean:93`) — stop admitting, withdraw the service's
  subscriptions, and wait for the handler work already accepted to finish and
  publish; the client stays open for the caller to close
- `Responder.nextFault : IO (Option String)`
  (`NatsTransport/Service.lean:80`)
- `ClientError` — `handshake`, `command`, `subject`, `connect`, `tls`,
  `fetchRequest` or `transport`, kept apart because the repairs differ; `tls`
  carries the shared `Nats.Transport.TLS.Error` for the direct-TLS carrier, and
  `fetchRequest` is a pull request refused before anything was sent
- `Channel` — the socket itself, for a caller that wants the bytes without the
  session

## Headers

A caller supplies a typed `Nats.Headers.HeaderBlock` and the core encodes it;
there is no wire-byte or builder API beyond `HeaderBlock.encode`. Passing
`headers := some block` to `Client.publish` or `Client.request` sends `HPUB`,
and `none` keeps `PUB`:

- The server must have advertised header support in its `INFO`
  (`headers:true`), or the command is refused before anything is written to the
  socket.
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

## The service runtime

`NatsTransport/Service.lean` serves the core's verified service model over this
client. The serving loop itself is `Nats.Service.Runtime` in the core — the same
module the WebSocket package drives (`packages/transport-ws/README.md`) — so
this file supplies only the TCP operations: `subscribe`, `unsubscribe`,
`publish`, `flush`, `next` and `waitClosed` pass straight through to the client,
and `errorMessage` is this package's `ClientError.message`
(`NatsTransport/Service.lean:45-55`). `Nats.Transport.TCP.Service.start client
service subjects` keeps its name and type (`NatsTransport/Service.lean:113-119`):
it subscribes to each exact subject key once (a repeated entry would answer
every request twice), refuses a subject that is not an exact key — a wildcard
or a malformed token — with `ClientError.subject` before subscribing it,
flushes with a bounded 5000 ms so the broker has processed the interest before
it returns, and answers every inbound request through the same client and
socket: the message becomes a `Nats.Service.Request` (the id is a local counter —
NATS request/reply carries none), `Nats.Service.Session.step` accepts it under
the model mutex, the handler's `respond` runs in a task of its own with that
mutex released, the completion is applied under the mutex again, and the
returned answer's response — its optional header block and bytes — is published
after it is released (`Nats/Service/Runtime.lean:231`, `:168`). A slow handler therefore delays only
its own request, and responses may reach the socket in an order other than
arrival. A setup that fails on a later subscription, or on that flush, withdraws
what it already made (`Nats/Service/Runtime.lean:393-401`, and `start`'s
flush-failure branch, `:443-447`); when a withdrawal fails, that transport error
is returned in place of the setup error, which the WebSocket package's suite
checks. A request the
model refuses — no reply subject, a rejected payload, an unknown subject —
produces no response, which is the protocol's own answer: the caller's request
settles as its timeout. A handler that raises is reported on the fault channel
and its pending entry is completed without an answer, so the accepted work is
released and the caller times out. A response the transport refuses — a payload
over the server's limit, an invalid reply subject — is reported on
`Responder.nextFault` and serving continues, so the caller times out and the
fault names why. The
runtime's own ids are monotone, so an open session resets its state to the
initial one whenever nothing is pending, keeping the model's accepted-id
bookkeeping bounded to the pending window; a session that is draining keeps the
phase its completion produced instead, so admission is not reopened while a
drain is in progress. The runtime drives the model's accept, complete and drain
transitions. `Responder.drain` is the graceful stop: under the model mutex it
refuses new requests, then withdraws the service's subscriptions and flushes
with the bounded 5000 ms, then waits, holding no model lock, until every
accepted handler task has finished and its response publication attempt has
completed. It keeps the same client open throughout, so the caller closes that
client afterwards; `Client.drain` and `Client.close` remain the transport-level
lifecycle, and `Client.close` is the abrupt route that does not wait for
accepted handler tasks. A successful drain promises no broker delivery or
acknowledgement: it promises that no accepted handler task remains and every
publish attempt has finished. A withdrawal or that flush the transport refuses
is returned as the typed `ClientError` after the accepted work has still been
awaited, never as success, and there is no deadline — a handler that never
returns keeps the drain pending.

`examples/echo/` is a runnable server and client on this path, with its own
contract, handler and routing; the `service` check in the suite drives the
runtime through the broker with a service of its own.

## Evidence

The checks in `NatsTransportTest` drive a real broker: they start a child
`nats-server` with `-p -1` so the server chooses a free port, read the port from
the server's own ports file, and run against it. The broker observed in this
package's development was `nats-server v2.15.3`, chosen freshly on each run.

Run them from this directory:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-transport-tcp-test
```

The fifteen checks are:

| check | property |
|---|---|
| start | the greeting's `CONNECT` completes and the server answers a flush |
| start (plaintext default) | the default configuration is plaintext on the caller's port, and the observed greeting declares `tls_required:false` |
| publish/subscribe | three messages round-trip in publish order |
| request/reply | a responder's answer settles the core session's request on its `INBOX.` subject |
| request (no responders) | a request to a subject nobody subscribes to settles as the server's `noResponders` |
| request | a request to a live subscriber that does not answer settles as the caller's timeout |
| close | messages handed over before the close survive it, and later commands are refused |
| drain | the client ends cleanly once the drain flush is acknowledged |
| unsubscribe | a withdrawn subscription receives nothing more |
| service | the echo model answers immediately with exactly the request's bytes, refuses what the model refuses (a reply-less publication, a rejected payload), and reports a response the transport refused while the caller times out |
| service concurrency | a slow handler does not block an unrelated request: the fast request is answered while the slow handler is still held |
| service duplicates | a repeated subject key creates one responder: one request is answered once on the wire |
| service rollback | a setup that fails on a later subscription withdraws the one it made: the fake broker records the `SUB`, and the matching `UNSUB` after it |
| service wildcard | a wildcard subject is refused at start naming the subject and the exact-key rule, and the fake broker records no `SUB` for it |
| service flush rollback | a setup whose flush is never acknowledged fails, and the fake broker records the `SUB` and the matching `UNSUB` after it |

Nine scenario drivers under `NatsTransportTest/` drive the public paths through
loopback peers, and `scripts/check.sh` derives them from the `Running` sections of
`tests/*.md` rather than from a list: a default-gate run reports `scenario
drivers, transport-tcp (9)`.

| driver | contract | what it asserts |
| --- | --- | --- |
| `ContractServiceConcurrency`, `ContractServiceDrain`, `ContractServiceFailure` | their own `tests/` files | the public request, drain and fault paths |
| `ContractPublishHeaders` | `tests/TCP4-client-publish-headers.contract.md` | the peer's parsed `HPUB` carries the caller's subject, the supplied block's canonical header bytes and payload, declared sizes that agree, and no reply field |
| `ContractRequestHeaders` | `tests/TCP5-client-request-headers.contract.md` | the request's `HPUB` carries the supplied block after a `SUB` for its own inbox, and the peer's `HMSG` answer carries its header block and payload back |
| `ContractServiceHeaders` | `tests/TCP6-service-header-roundtrip.contract.md` | the response `HPUB` reaches the reply subject the request carried, with its `X-Observed` value equal to the request's `X-Request` value and the expected payload |
| `ContractPublishWithReply` | `tests/TCP7-publish-with-reply.contract.md` | the peer's parsed `PUB` carries the caller's reply subject and payload, and a later ordinary publish on the same subject carries no reply field |
| `ContractFetchBatch` | `tests/TCP8-pull-fetch-batch.contract.md` (TCP8–TCP8g) | a one-message 404 control whose request `PUB` subject is exact and whose reply is the fetch's own parsed `SUB`; two distinct deliveries in arrival order on a `batch = 2` call; the zero-batch, dotted-stream and dotted-consumer refusals with the peer's frame counts unchanged; a manual-clock expiry returning the partial batch with `status = none`; a server 408; a client close ending a pending fetch as `.transport`; and a live inbox-withdrawal refusal, armed once through the test-only constructor on a client of its own, returned as `ClientError.command (.subscription "injected-fetch-sid")` instead of that client's 404 batch, with no `UNSUB` parsed for it. Each completed fetch withdraws its inbox with a parsed `UNSUB` matching its `SUB` |
| `ContractFetchStatus` | `tests/TCP9-pull-fetch-status.contract.md` | 404, 408, 409, a 100 idle heartbeat followed by a delivery, and an unrecognized 499 each classify to their typed outcome with the status line's exact description |

`ContractFetchBatch` installs its deadline clock through
`Client.Testing.startWithFetchClock`, so its expiry cases run on virtual time and
monotonic time is only a bounded-poll watchdog in the driver; the other drivers
use an ordinary client. Its last section arms the one-shot withdrawal refusal
through `Client.Testing.startWithFetchClockAndUnsubscribeFailure`, after a 404
control on a separate client.

### The direct-TLS contracts

Nine non-default executables, built and run by `scripts/check-slow.sh`, drive
`tls://` against a loopback `nats-server` 2.15.3 TLS listener and two
test-controlled loopback peers. They are the slow set, so the default
`scripts/check.sh` gate skips them. Each has a contract under `tests/`:

| contract | fixture | what it asserts |
| --- | --- | --- |
| TLS1 (`tests/TLS1-direct-client-uses-verified-tls.contract.md`) | a TLS-required loopback listener with a generated CA and an `IP:127.0.0.1` certificate | the server trace binds one connection: verified TLS completes before that connection's parsed `CONNECT` with `tls_required:true`, then the exact `PUB` subject and payload and the flush's `PING`/`PONG` |
| TLS2 (`tests/TLS2-direct-client-rejects-untrusted-ca.contract.md`) | the same listener, an unrelated `caFile` | a typed TLS chain refusal, no `CONNECT` on the attempted connection, with a same-run positive-control `CONNECT` through the same parser |
| TLS3 (`tests/TLS3-direct-client-rejects-name-mismatch.contract.md`) | a trusted CA whose certificate names another address | a typed host-mismatch refusal, no `CONNECT`, with the same parser's positive control |
| TLS4 (`tests/TLS4-direct-client-bounds-tls-handshake.contract.md`) | a local peer that sends valid `INFO` and then withholds its TLS response | `.tls .timeout` within the configured deadline plus a named scheduling margin, and no `CONNECT` |
| TLS5 (`tests/TLS5-direct-client-rejects-plaintext-tail.contract.md`) | a local peer whose one write is `INFO` plus a plaintext suffix | the explicit pre-TLS tail diagnostic, with no suffix reinterpretation, ClientHello or `CONNECT`, after same-run controls observe a valid ClientHello and `CONNECT` |
| TLS6 (`tests/TLS6-direct-client-subscriptions-over-tls.contract.md`) | a real TLS listener and two direct-TLS clients | the subscriber receives a parsed message whose exact `subject` and `payload` are the publisher's |
| TLS7 (`tests/TLS7-direct-tls-service-drains-and-closes.contract.md`) | a real TLS listener, a service on one client and a requester on another, and a handler barrier | the request is answered while the drain is held pending; after release the exact response arrives, drain succeeds, and `Client.close` succeeds on the same service client |
| TLS8 (`tests/TLS8-direct-client-reports-tls-io-failure.contract.md`) | a real TLS listener, terminated without `close_notify` after a trace-confirmed `PING` | a pending `Client.flush` returns `.tls (.io _)` |
| TLS9 (`tests/TLS9-direct-client-reports-typed-passive-close.contract.md`) | an idle, already-started direct-TLS client whose real TLS listener is killed with `SIGKILL`, so the stream ends without `close_notify` | `Client.waitClosedDetailed` returns `.some (.tls (.io _))` with a non-empty diagnostic within 5,000 ms |

The contracts name those non-default executables in their `Running` sections
rather than the `lake env lean --run` form, so the fast derived driver list does
not include them. Each fixture generates its certificates with the shell's
`openssl` and reaches nothing outside loopback. A contract is an observation of
`nats-server` 2.15.3, those fixture certificates and that peer behavior; none of
them says anything about another server version, a proxy, or a trust store this
repository does not run.

`nix flake check` builds and runs the checks' executable in its sandbox, so a
change that breaks it fails the check. `nats-server` is among the check's inputs,
because the checks start a broker. The sandbox runs the fast gate only; the
direct-TLS contracts are the slow set and are skipped there.

## Trusted, not proven

The core's proofs are the core's evidence. What this package trusts is Lean's
standard library asynchronous IO and the libuv underneath it: socket connect,
send, receive, timer and shutdown are library code, not this repository's
proof. For direct TLS it also trusts the shared `sc_tls` v0.6.0 OpenSSL
session: OpenSSL makes the peer's trust, chain and host-name decisions,
and the direct-TLS contracts observe the refusals and the accepted connections
rather than proving that a peer was verified. This package adds no theorem. The
checks observe behavior against a real server; they do not establish it for
every server or every interleaving.

## Limits

- A request to a subject nobody subscribes to settles as `noResponders` on the
  server's status-503 header, because `CONNECT` advertises `no_responders`
  whenever the server announced headers. A request a live subscriber receives
  but does not answer still settles as `timeout`, through the caller's deadline.
- The loop drains each subscription's queue into its mailbox after every
  transition, so the core's queue bounds govern a single read's burst. A slow-consumer event
  is still possible — a read can enqueue more than the bound — but the checks do
  not manufacture one, because TCP segmentation decides whether a burst arrives
  in one read.
- Established-session loss follows the client's reconnect policy; when retries
  are enabled, exhaustion closes it with `ClientError.noServers` and the attempt
  count. Initial connection failures are not retried by default
  (`retryOnFailedConnect = false`). WebSocket support is a separate package
  (`packages/transport-ws`); this package does not depend on it.
- The direct-TLS carrier is INFO-before-TLS on an existing TCP socket, not a
  TLS-first handshake: the server's plaintext `INFO` is the protocol's first
  bytes. There is no client certificate (mTLS), no session resumption, and no
  setting that skips verification; the caller's host and port
  are used as given, with no separate TLS port rule.
- The JetStream support in this package is the two one-shot primitives — a
  reply-capable publish and a batch fetch that classifies and counts its replies
  through the core's model — and the submit adapter in
  `NatsTransport/JetStream.lean`, which compiles and drives the core's pure
  `Nats.JetStream.Submit` model. The completion-paced push, flow and pull loops
  are core modules under `Nats/JetStream/Runtime/`; they are transport-neutral,
  outside this package, and `examples/jetstream-service/` supplies their TCP
  operations. The submit adapter is not an advertised route; its `submit` path is
  exercised by JS1–JS3 through `JetStreamServiceCaller` under the service
  example's local `nats-server` v2.15.3 scenarios — service-composition coverage,
  not a dedicated adapter-package broker contract — and this package carries no KV
  or blob.
- `Channel.flush` is a no-op: writes are not buffered and `send` completes only
  after the socket took the bytes. The protocol's flush is `Client.flush`.
