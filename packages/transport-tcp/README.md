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
  `dequeueInto`, `onTimeout`, `onDrainDeadline`, `drain`, `close`.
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
- `Client.publish`, `Client.subscribe`, `Client.unsubscribe`
- `Client.request` (the deadline is this transport's timer, reported to the core
  as its timeout input)
- `Client.flush` (waits for the `PONG`), `Client.drain`, `Client.close`
- `Subscription.next`, `Client.nextEvent`, `Client.waitClosed`
- `Nats.Transport.TCP.Service.start : Client → Service → List String →
  IO (Except ClientError Responder)` — serve the core's service model on the
  client's exact subject keys; a subject that is not an exact key is refused
  at start
- `ClientError` — `handshake`, `command`, `subject`, `connect`, or `transport`,
  kept apart because the repairs differ
- `Channel` — the socket itself, for a caller that wants the bytes without the
  session

## The service runtime

`NatsTransport/Service.lean` serves the core's verified service model over this
client. The serving loop itself is `Nats.Service.Runtime` in the core — the same
module the WebSocket package drives (`packages/transport-ws/README.md`) — so
this file supplies only the TCP operations: `subscribe`, `unsubscribe`,
`publish`, `flush`, `next` and `waitClosed` pass straight through to the client,
and `errorMessage` is this package's `ClientError.message`
(`NatsTransport/Service.lean:32-41`). `Nats.Transport.TCP.Service.start client
service subjects` keeps its name and type (`NatsTransport/Service.lean:77-83`):
it subscribes to each exact subject key once (a repeated entry would answer
every request twice), refuses a subject that is not an exact key — a wildcard
or a malformed token — with `ClientError.subject` before subscribing it,
flushes with a bounded 5000 ms so the broker has processed the interest before
it returns, and answers every inbound request with the model's own response: the
message becomes a `Nats.Service.Request` (the id is a local counter — NATS
request/reply carries none), `Nats.Service.Session.step` accepts it, a
completion emits the handler's response, and the model's `publish` effects go to
the socket in that order under one lock (`Nats/Service/Runtime.lean:107-141`). A
setup that fails on a later subscription, or on that flush, withdraws what it
already made (`Nats/Service/Runtime.lean:196-226`, `:264-268`); when a
withdrawal fails, that transport error is returned in place of the setup error,
which the WebSocket package's suite checks. A request the
model refuses — no reply subject, a rejected payload, an unknown subject —
produces no response, which is the protocol's own answer: the caller's request
settles as its timeout. A response the transport refuses — a payload over the
server's limit, an invalid reply subject — is reported on `Responder.nextFault`
and serving continues, so the caller times out and the fault names why. The
runtime's own ids are monotone, so its state resets to the initial one whenever
nothing is pending, keeping the model's accepted-id bookkeeping bounded to the
pending window. The runtime drives the model's accept and complete transitions;
drain and close are the caller's transport-level lifecycle
(`Client.drain`/`Client.close`). The caller stops a responder by closing the
client, which the runtime observes through `waitClosed`; the responder adds no
close route of its own.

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

The twelve checks are:

| check | property |
|---|---|
| start | the greeting's `CONNECT` completes and the server answers a flush |
| publish/subscribe | three messages round-trip in publish order |
| request/reply | a responder's answer settles the core session's request on its `INBOX.` subject |
| request | an unanswered request settles as the caller's timeout |
| close | messages handed over before the close survive it, and later commands are refused |
| drain | the client ends cleanly once the drain flush is acknowledged |
| unsubscribe | a withdrawn subscription receives nothing more |
| service | the echo model answers immediately with exactly the request's bytes, refuses what the model refuses (a reply-less publication, a rejected payload), and reports a response the transport refused while the caller times out |
| service duplicates | a repeated subject key creates one responder: one request is answered once on the wire |
| service rollback | a setup that fails on a later subscription withdraws the one it made: the fake broker records the `SUB`, and the matching `UNSUB` after it |
| service wildcard | a wildcard subject is refused at start naming the subject and the exact-key rule, and the fake broker records no `SUB` for it |
| service flush rollback | a setup whose flush is never acknowledged fails, and the fake broker records the `SUB` and the matching `UNSUB` after it |

`nix flake check` builds the checks' executable in its sandbox (so a change that
breaks it fails the check) and runs the core's own suite; it does not run the
broker checks. `nats-server` is among the check's inputs so a check that
runs the executable has the broker it needs.

## Trusted, not proven

The core's proofs are the core's evidence. What this package trusts is Lean's
standard library asynchronous IO and the libuv underneath it: socket connect,
send, receive, timer and shutdown are library code, not this repository's
proof. This package adds no theorem. The checks observe behavior against a real
server; they do not establish it for every server or every interleaving.

## Limits

- A request to a subject nobody subscribes to settles as `timeout`, not
  `noResponders`: the core's `CONNECT` does not advertise `no_responders`, so
  the server sends nothing for that inbox. The core's `RequestError.noResponders`
  is therefore unreachable through this transport until the core advertises the
  option. (Reported as an interface gap rather than worked around here.)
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
