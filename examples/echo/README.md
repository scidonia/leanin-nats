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

A handler owns one exact subject key, the contract, and the function that
computes the answer. `fulfills` is the proof that every payload the contract
accepts has an answer satisfying the contract — a field, not a comment, so the
compiler refuses a handler without its correctness evidence.

```lean
def echoHandler : Nats.Service.Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload => payload
  fulfills := fun _ _ => rfl
```

For echo the response is the request, so the proof is `rfl`. A handler
computing a digest would state its digest property as the contract's `relates`
and prove it here; the shape does not change.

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
processed the interest before it returns, and runs the model's accept and
complete transitions for every inbound message: the message becomes a
`Nats.Service.Request`, the session accepts it (the contract decides), the
completion emits the handler's answer to the request's reply subject, and the
model's `publish` effect goes to the socket in the model's order. The id is the
responder's local counter — NATS request/reply carries none.

## What happens to what the service cannot answer

- A request the model refuses — no reply subject, a payload the contract
  rejects, a subject no handler owns — produces no response. That is the
  protocol's own answer: the caller's request settles as its timeout, and the
  service invents nothing.
- A response the transport refuses — a payload over the server's limit, an
  invalid reply subject — is reported on `Responder.nextFault` and serving
  continues, so the caller times out and the fault says why.
- Draining and closing are the client's transport-level lifecycle
  (`Client.drain`/`Client.close`); a responder's serving loops end with the
  client, so those two model transitions are not driven through `Session.step`
  here.

## Watch it on the wire

With `natscli` in the dev shell, the same service answers a request from the
CLI, which is the same wire exchange the example client makes:

```bash
nix develop -c nats request echo hello
# hello
```

A publication without a reply settles nothing (the model refuses it as
`noReply`), and a request nobody can answer settles as the caller's timeout.
