# Echo service and client

A working echo service and client against a real NATS server. `EchoServer.lean`
is a complete service in one file — its contract, its handler and its routing —
answered by the core's verified service model; the client is the transport's
`request`.

## Run it

A broker, from the repository root (the dev shell provides `nats-server`):

```bash
nix develop -c nats-server
```

Build and serve, from this directory (Lake fetches the core and the transport by
path, so nothing needs installing):

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/echo-server
```

Then ask for an echo from another shell:

```bash
nix develop -c .lake/build/bin/echo-client
# hello, nats -> hello, nats

nix develop -c .lake/build/bin/echo-client "second message"
# second message -> second message
```

The server takes a port as its first argument (default `4222`); the client takes
a payload and then a port, so `echo-client "payload" 4333` talks to a server on
`4333`.

## How a service is written

A service is three declarations and one call. All three are in
`EchoServer.lean`, not in the library: the library supplies the vocabulary, the
model and the runtime, and you supply the meaning of your subject.

### 1. The contract: what the service promises

A contract separates two questions that are easy to confuse: which request
payloads does the handler take at all (`accepts`), and which response payloads
satisfy it for a given request (`relates`). Turning a request away and
answering it wrongly are different failures, so they are different fields.

```lean
def echoContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request response => request = response
```

The echo contract takes every payload and requires the response to be
byte-identical to the request.

### 2. The handler: the answer, and the proof it is right

A handler owns one exact subject key, the contract, and the effectful work that
computes the answer. `respond` is concrete `IO` and returns an `Answer`: the
bytes to publish together with the proof that they satisfy the contract for that
request. The proof travels in the value, so the compiler refuses a handler that
cannot produce its correctness evidence, and the responder session emits the
publish effect for those bytes without running the handler's work again; the
runtime carries it to the socket.

```lean
def echoHandler : Nats.Service.Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload _ => pure ⟨payload, rfl⟩
```

For echo the answer is the request itself, so the proof is `rfl`. A handler
computing a digest would do its work in `respond`'s `IO`, state its digest
property as the contract's `relates`, and return the proof with its bytes; the
shape does not change.

### 3. The service: which subject goes to which handler

The service is routing. `handlerFor` is the lookup, and `handlerFor_is_keyed`
says that a handler returned for a key owns that same key, so routing cannot
answer a subject with a handler that carries a different one.

```lean
def echoService : Nats.Service.Service where
  handlerFor := fun subject => if subject = "echo" then some echoHandler else none
  handlerFor_is_keyed := by
    intro subject handler h
    by_cases hs : subject = "echo"
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h
```

A service with several subjects lists each key here. The lookup is an exact
key: there is no wildcard matching and no server-side subscription in the
model.

### 4. Serving it

```lean
match ← Nats.Transport.TCP.Service.start client echoService ["echo"] with
| .error error => IO.eprintln s!"could not serve echo: {error.message}"
| .ok _responder =>
  IO.println "serving echo; Ctrl-C to stop"
  let _ ← client.waitClosed
  IO.println "connection ended"
```

The full wiring — connecting, serving, and the exit status on an unclean close —
is in `EchoServer.lean`.

`start` subscribes to each exact subject key, flushes so the broker has
processed the interest before it returns, and serves every inbound message on the
same client and socket: the message becomes a `Nats.Service.Request`, the runtime
admits it under the model mutex and runs the handler's `respond` in its own task,
the completion is applied under the mutex again, and the answer's bytes are
published after it is released. A slow handler therefore delays only its own
request, and answers may reach the socket in an order other than arrival. The id
is the responder's local counter — NATS request/reply carries none.

## What happens to what the service cannot answer

- A request the model refuses — no reply subject, a payload the contract
  rejects, a subject no handler owns — produces no response. That is the
  protocol's own answer: the caller's request settles as its timeout, and the
  service invents nothing.
- A handler that raises is reported on `Responder.nextFault` and its pending
  entry is completed without an answer, so the accepted work is released and the
  caller times out.
- A response the transport refuses — a payload over the server's limit, an
  invalid reply subject — is reported on `Responder.nextFault` and serving
  continues, so the caller times out and the fault says why.
- A responder stops gracefully with `Responder.drain`: it refuses new requests,
  withdraws the `echo` subscription, and returns once every accepted handler has
  finished and its response publication attempt has completed, keeping the same
  client open so the caller closes it afterwards. A successful drain promises no
  broker delivery or acknowledgement, only that no accepted handler task
  remains; a handler that never returns keeps it pending. `Client.drain` and
  `Client.close` remain the client's own transport-level lifecycle, and closing
  the client directly is the abrupt route for a serving application.

## Watch it on the wire

With `natscli` in the dev shell, the same service answers a request from the
CLI, which is the same wire exchange the example client makes:

```bash
nix develop -c nats request echo hello
# hello
```

A publication without a reply settles nothing (the model refuses it as
`noReply`), and a request nobody can answer settles as the caller's timeout.
