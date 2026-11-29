# transport-ws

The WebSocket transport for the core's pure client. The core is the repository
root; this package owns the RFC 6455 upgrade and the binary-message carrier, the
thread that reads the session, the runtime choice, the place where the client's
effects land, and the service facade over the shared responder runtime. The core
never imports anything from here.

Only plaintext `ws://` is supported: the channel leaves TLS to an ingress in front of
the server (`NatsTransport/WS/Channel.lean:1-20`), and the checks run the server's
WebSocket listener with `no_tls: true` (`NatsTransportWsTest/Broker.lean:76-90`).

## Files

| file | what it is |
|---|---|
| `NatsTransport/WS/Channel.lean` | the WebSocket session: upgrade, binary read, binary write, close |
| `NatsTransport/WS/Client.lean` | the read loop, the handshake, the effect executor, and the caller's commands |
| `NatsTransport/WS/Service.lean` | the WebSocket operations over the shared responder runtime |
| `NatsTransportWsTest/` | the broker checks, the loopback scenario peers, and the scenario drivers |
| `tests/` | one scenario description per file, each naming its driver and command |

## The carrier

`NatsTransport.WS.Channel` completes the upgrade with `leanws`'s client
(`Channel.lean:51-57`), so every frame this side sends is masked, and it hands
each binary message's payload to the caller unchanged (`:65-78`). A text frame
is reported as a transport failure rather than re-encoded: NATS has no UTF-8
payload rule, and converting the peer's bytes would hide the mismatch (`:65-78`).
A write sends one buffer as one binary message (`:80-86`), and the first close
sends the closing frame and shuts the session down; later closes are no-ops
(`:91-100`). The inner layer — the greeting, `CONNECT`, `PING`/`PONG`, the
subscription table — is not this package's: the channel never looks at the bytes
it carries.

## The client

One `Client` owns one `Channel` and one `Nats.Client.Session`. Its state is
guarded by one mutex, and every transition runs the session's step and then
carries out that step's effects in the session's own order while the mutex is
still held, so the wire order is the effect order (`NatsTransport/WS/Client.lean:1-16`).

The read loop hands each binary message's payload to `Nats.Client.Session.feed`;
a NATS frame that arrived across two messages waits in the connection's buffer,
so a message boundary is not a frame boundary. The greeting is a frame like any
other: the core parses `INFO` and emits `CONNECT`, and `start` writes that
`CONNECT` before it reports the client ready. A greeting the core refuses — TLS,
missing credentials — ends the start with the core's typed reason
(`Client.lean:10-20`). After each transition the loop drains every
subscription's queue into that subscription's mailbox, because the core hands a
queued message to the caller only on a dequeue (`Client.lean:20-25`).

The core's `closed` effect ends the client, with the core's cause or the failed
read or write's own text. The mailboxes and the event channel are closed but not
emptied, so values already queued stay receivable; every pending request settles
as `closed`, every waiting flush is answered, and the WebSocket session is
closed (`Client.lean:26-46`).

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

The public surface, all in `Nats.Transport.WS`:

- `start : Config → IO (Except ClientError Client)` (`NatsTransport/WS/Client.lean:504`).
  `Config` carries the host, the listener's port, the upgrade target, the core's
  `Credential` and `Signer` unchanged, the inbox token, and one timeout bounding
  both the upgrade and the wait for `INFO` (`:67-88`).
- `Client.publish` (`:565`), `Client.subscribe` (`:587`), `Client.unsubscribe` (`:614`)
- `Client.request` (`:639`) — the deadline is this transport's timer, reported to
  the core as its timeout input
- `Client.flush` (`:686`, default 5000 ms; resolves on the `PONG`),
  `Client.drain` (`:728`, default 5000 ms), `Client.close` (`:770`)
- `Subscription.next` (`:145`), `Client.nextEvent` (`:790`),
  `Client.waitClosed` (`:795`)
- `Nats.Transport.WS.Service.start : Client → Service → List String →
  IO (Except ClientError Responder)` (`NatsTransport/WS/Service.lean:109`),
  with `Responder.nextFault` (`:76`) and `Responder.drain`
  (`:89`, `IO (Except ClientError Unit)` — stop admitting and wait for accepted
  work, leaving the client for the caller to close); a subject that is not an
  exact key is refused at start
- `ClientError` — `handshake`, `command`, `subject`, `connect`, or `transport`
  (`:95-105`), kept apart because the repairs differ
- `Channel` — the session itself, for a caller that wants the bytes without the
  client

## The service route

`NatsTransport/WS/Service.lean` serves the core's responder model over this
client. The loop is `Nats.Service.Runtime` in the core — the same module the TCP
package uses — so this file supplies only its WebSocket operations: each of
`subscribe`, `unsubscribe`, `publish`, `flush`, `next` and `waitClosed` passes
straight through to the client, and `errorMessage` is this package's
`ClientError.message` (`Service.lean:42-50`). The core's
`Nats.Service.Session` keeps its own pure transition: the runtime admits each
inbound message as a `Request` under the model mutex, runs the handler's
`respond` in a task of its own with that mutex released, applies the completion
under the mutex again, and publishes the returned answer's bytes after releasing
it (`Nats/Service/Runtime.lean:86-103`, `:226`, `:164`). A slow handler therefore
delays only its own request, and responses may reach the socket in an order other
than arrival.

`Service.start` subscribes to each exact subject key once — a repeated key would
answer every request twice (`Nats/Service/Runtime.lean:402`) — refuses a subject
that is not an exact key, a wildcard or a malformed token, with
`ClientError.subject` before subscribing it, flushes with a bounded 5000 ms so
the server has processed the interest before it returns, and withdraws what it
subscribed if a later subscription or that flush fails, and reports a failed
withdrawal's own error in place of the setup error
(`:380`, and `start`'s flush-failure branch, `:438-443`). `Responder.drain` is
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
(`Broker.lean:83-90`), read the WebSocket URL from the server's ports file — never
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

Each check has a finite deadline and a named failure. The checks are listed at
`NatsTransportWsTest/Suite.lean:909`, and the executable's entry point is
`NatsTransportWsTest/Main.lean`.

Each file under `tests/` states one scenario — its actor, the public boundary it
drives, the observable outcome and the exact command — with the driver under
`NatsTransportWsTest/` that runs it. The fourteen files name fifteen drivers, one
file naming two. Those drivers use a loopback WebSocket peer
(no broker, no external network) so the scenario's own assertion is the thing
observed. `nix flake check` builds and runs the check executable and the
scenario drivers in its sandbox, with `leanws` injected as a path override
(`flake.nix:69-88`).

## The dependency

`leanws` is pinned to release v0.4.0 at commit
`f7619d85534f33309e328ee0da40d90089efcfcd` (`lakefile.toml:23-26`), and the same
source is the flake's `leanws` input with `flake = false`
(`flake.nix:6-12`). The release declares Lean 4.36.0 while this repository stays
on 4.35.0; `fixedToolchain = true` keeps the package's toolchain at the
repository's version (`lakefile.toml:6-12`), and that pairing is a tested local
exception rather than an upstream guarantee. Outside Nix, Lake fetches the pin
once into this package's own `.lake/packages`; the sandbox-only override file is
never committed.

## Trusted, not proven

The core's proofs are the core's evidence. What this package trusts is `leanws`
for the RFC 6455 upgrade, masking and framing, and Lean's standard-library
asynchronous IO and the libuv underneath it for the socket, timers and shutdown.
This package adds no theorem. The checks observe behavior against one broker
build and one loopback peer; they do not establish it for every server version,
every interleaving, or every proxy.

## Limits

- Plaintext `ws://` only. No `wss`, no TLS, no client certificates; an ingress
  terminates TLS.
- No reconnect and no subscription replay: a dropped connection ends the client
  with its cause.
- No JetStream.
- A text frame from the server ends the client rather than being reinterpreted.
- A request to a subject nobody subscribes to settles as `noResponders` on the
  broker's status-503 header, because `CONNECT` advertises `no_responders`
  whenever the server announced headers. A request a live subscriber receives
  but does not answer still settles as `timeout`, through the caller's deadline.
- The loop drains each subscription's queue into its mailbox after every
  transition, so the core's queue bounds govern what one message enqueues.
