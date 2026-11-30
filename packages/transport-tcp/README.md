# transport-tcp

The TCP transport for the core's pure client. The core is the repository root;
this package owns the socket, the thread that reads it, the runtime choice, and
the place where the client's effects land. The core never imports anything from
here, and this package changes no core module.

## Files

| file | what it is |
|---|---|
| `NatsTransport/Channel.lean` | the socket: resolve, connect, read, write, flush, close |
| `NatsTransport/Client.lean` | the read loop, the handshake, the effect executor, and the caller's commands |
| `NatsTransport/Service.lean` | the TCP operations over the core's shared responder runtime |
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

The public surface, all in `Nats.Transport.TCP`:

- `start : Config → IO (Except ClientError Client)`
- `Client.publish` (an optional `Nats.Headers.HeaderBlock`; `some` sends
  `HPUB`, `none` sends `PUB`), `Client.subscribe`, `Client.unsubscribe`
- `Client.request` (the deadline is this transport's timer, reported to the core
  as its timeout input; an optional `Nats.Headers.HeaderBlock` travels on the
  request's own `HPUB`, while the generated inbox remains the reply subject)
- `Client.flush` (waits for the `PONG`), `Client.drain`, `Client.close`
- `Subscription.next`, `Client.nextEvent`, `Client.waitClosed`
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
- `ClientError` — `handshake`, `command`, `subject`, `connect`, or `transport`,
  kept apart because the repairs differ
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
what it already made (`Nats/Service/Runtime.lean:385`, and `start`'s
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

The fourteen checks are:

| check | property |
|---|---|
| start | the greeting's `CONNECT` completes and the server answers a flush |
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

Six scenario drivers under `NatsTransportTest/` — `ContractPublishHeaders`,
`ContractRequestHeaders`, `ContractServiceHeaders`, `ContractServiceConcurrency`,
`ContractServiceDrain` and `ContractServiceFailure` — drive the public publish,
request, header round-trip, drain and fault paths through deterministic loopback
peers, one contract under `tests/` per driver (`TCP1`–`TCP6`).
`scripts/check.sh` derives them from the `Running` sections of `tests/*.md`
rather than from a list.

`nix flake check` builds and runs the checks' executable in its sandbox, so a
change that breaks it fails the check. `nats-server` is among the check's inputs,
because the checks start a broker.

## Trusted, not proven

The core's proofs are the core's evidence. What this package trusts is Lean's
standard library asynchronous IO and the libuv underneath it: socket connect,
send, receive, timer and shutdown are library code, not this repository's
proof. This package adds no theorem. The checks observe behavior against a real
server; they do not establish it for every server or every interleaving.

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
- No reconnect, no TLS, no WebSocket; a dropped connection ends the client with
  its cause. The WebSocket transport is a separate package (`packages/transport-ws`),
  and this package does not depend on it.
- `Channel.flush` is a no-op: writes are not buffered and `send` completes only
  after the socket took the bytes. The protocol's flush is `Client.flush`.
