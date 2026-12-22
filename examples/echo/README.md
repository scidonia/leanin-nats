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
payloads does the handler take at all (`accepts`), and which response header
block and bytes satisfy it for a given request (`relates`). Turning a request
away and answering it wrongly are different failures, so they are different
fields. The response's optional header block is one of `relates`' operands, so
a promised header is part of what the contract relates; an inbound request's
header block is not.

```lean
def echoContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => request = response
```

The echo contract takes every payload and requires the response to be
byte-identical to the request. It says nothing about a response header block,
so the echo handler sends none.

### 2. The handler: the answer, and the proof it is right

A handler owns one exact subject key, the contract, and the effectful work that
computes the answer. `respond` is concrete `IO` and takes the request payload,
the inbound optional header block and the proof that the contract accepts the
payload; it returns an `Answer`: a typed `Response` — an optional header block
and the bytes — together with the proof that the response satisfies the
contract for that request. The proof travels in the value, so the compiler
refuses a handler that cannot produce its correctness evidence, and the
responder session emits the publish effect for that response without running the
handler's work again; the runtime carries it to the socket. The inbound header
block is there for the handler to inspect; it is not an operand of `accepts` or
`relates`.

```lean
def echoHandler : Nats.Service.Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload _ _ => pure ⟨{ headers := none, bytes := payload }, rfl⟩
```

For echo the answer is the request itself in a headerless response, so the proof
is `rfl`. A handler computing a digest would do its work in `respond`'s `IO`,
state its digest property as the contract's `relates`, and return the proof with
its response; the shape does not change.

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
match ← TransportBridge.Service.start client echoService ["echo"] with
| .error error => IO.eprintln s!"could not serve echo: {error.message}"
| .ok _responder =>
  IO.println "serving echo; Ctrl-C to stop"
  let _ ← client.waitClosed
  IO.println "connection ended"
```

The full wiring — connecting, serving, and the exit status on an unclean close —
is in `EchoServer.lean`.

`TransportBridge.Service.start` creates a short-lived `Service` handle over
the worker's `Connection` and registers one durable subscription per exact
subject key, flushes so the broker has processed the interest before it returns,
and binds each core handler as a machine handler whose `respond` runs on the
bridge's blocking pool. Every inbound message is served on that client's
connection: the connection engine admits the request into the core
`Nats.Service` session state on the connection's worker, runs the handler
through its durable registration, applies the completion transition on that
worker, and writes the answer — its optional header block and bytes — on the
same connection. A handler holds later deliveries on its own subscription in
subscription order, while another subject's registration keeps serving; the
service handle's registrations live on the bridge client's connection, so
closing that client closes the connection and ends them. The id is the
responder's local counter — NATS request/reply carries none.

## Sending and answering headers

The header block is a typed value at every boundary: `Nats.Headers.HeaderBlock`
holds the optional status and the ordered `key: value` fields.
`HeaderBlock.encode` is the only encoder — callers do not assemble wire bytes.
The core's `Nats.Headers.Builder` adds the checked from-pairs constructor
`HeaderBlock.fromPairs` (validating keys and values with the parser's rules and
preserving order and duplicates) and the exact-byte merge helpers
`HeaderBlock.mergeFields` and `Nats.Headers.mergeHeaders`. The example bridge
does not use them, and `HeaderBlock.encode` remains the canonical writer: it
writes the canonical block, or refuses one the parser could not have produced.

- **Client.** `Client.request "echo" payload timeoutMs (headers := some block)`
  sends the block on the request's own `HPUB`; `none` keeps `PUB`. The server
  must have advertised `headers:true` in its `INFO`, or the call is refused
  before anything is sent. The `maxPayload` check counts the encoded header
  block plus the payload, and a body of exactly the limit is accepted. The
  generated inbox remains the reply subject, so the matching answer settles the
  request as before.
- **Service.** `respond` receives the inbound `Option HeaderBlock` as its second
  argument, so a handler can read a request header. It returns a `Response`; set
  `headers := some block` to answer with `HPUB`, or `none` to answer with `PUB`.
  A contract that promises a response header states it in `relates`, which takes
  the request payload, the response's optional header block and the response
  bytes. Inbound request headers remain inspectable metadata: they are not
  operands of `accepts` or `relates`.

A handler that answers with a header it read back would return something like
`{ headers := some observed, bytes := "ack".toUTF8 }` and state in `relates`
that `observed` is the block it produced; `EchoServer.lean` keeps the echo
example headerless, and the LeanIn package's header round-trip contracts
exercise the two-sided path on the wire.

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
- A responder stops gracefully with `Responder.drain`: it seals admission,
  refusing new requests, and returns once every accepted handler has finished
  and its response publication attempt has completed and the fault fence has
  settled. It does not withdraw the `echo` subscription, which stays registered
  on the worker connection, and leaves the service handle's internal client
  open; withdrawing the registrations and closing that internal client belong
  to `Service.drain` and `Service.close`. A successful drain promises no broker
  delivery or acknowledgement, only that no accepted handler task remains; a
  handler that never returns keeps it pending. The bridge's
  `Client.drain` and `Client.close` act on its worker `Connection`
  (`Connection.drain` and `Connection.close`); closing the connection directly
  is the abrupt route for a serving application.

## Watch it on the wire

With `natscli` in the dev shell, the same service answers a request from the
CLI, which is the same wire exchange the example client makes:

```bash
nix develop -c nats request echo hello
# hello
```

A publication without a reply settles nothing (the model refuses it as
`noReply`), and a request nobody can answer settles as the caller's timeout.
