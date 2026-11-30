/-
  The service runtime: the core's service model driven over the TCP transport.

  `Nats.Service` separates a pure model from the effectful work that answers a
  request.  `Contract.accepts` and `Contract.relates` are pure decisions, and the
  responder session (`Session.step`) is a pure transition: it holds accepted
  requests as pending entries, enforces the lifecycle, and emits the publish
  effect.  A handler's `respond` is concrete `IO` —
  `(payload : Wire.Bytes) → (requestHeaders : Option HeaderBlock) →
  contract.accepts payload = true → IO (Answer contract payload)` — so a handler
  may do its own `IO`, may inspect the inbound header block, and its `Answer`
  carries the `Response` — an optional header block and the bytes — to publish
  together with the proof that it satisfies the contract.  The serving loop that runs that work is
  `Nats.Service.Runtime`, which is transport-neutral; this
  module supplies its TCP operations — the subscription that receives requests,
  the socket that carries the responses, and this package's error-to-text
  projection — so the same runtime serves this client and the WebSocket one.

  The public routes are `start`, which begins serving, `Responder.nextFault`,
  and `Responder.drain`, which stops admitting requests and returns once the
  handler work already accepted has finished and its response publication
  attempt has completed, leaving the client open for the caller to close
  afterwards.  The id is the responder's own counter.  NATS request/reply
  correlates on the reply subject and carries no request id, so the model's id
  is a local scheduling key: it names the pending entry a completion consumes,
  and it never reaches the wire as an extra field.

  A request the model refuses — no reply subject, a payload the contract
  rejects, or a subject no handler owns — produces no response.  That is the
  protocol's own behaviour: the caller's request settles as its timeout, and
  the service invents no answer.  A handler that raises is reported on the
  responder's fault channel and its pending entry is completed without an
  answer, so the accepted work is released; a response the transport refuses is
  reported on the same channel and serving continues: the caller times out
  either way, and the fault names why no answer was published on the socket.
-/
import NatsTransport.Client
import Nats.Service.Runtime

namespace Nats.Transport.TCP.Service

open Nats.Service

/-- The TCP operations the shared responder runtime drives. -/
private def operations : Runtime.Ops Client Subscription ClientError where
  subscribe := fun client subject => client.subscribe subject
  invalidSubject := fun subject => .subject subject
  unsubscribe := fun client subscription => client.unsubscribe subscription
  publish := fun client subject response =>
    client.publish subject response.bytes response.headers
  flush := fun client timeoutMs => client.flush timeoutMs
  next := fun subscription => subscription.next
  waitClosed := fun client => client.waitClosed
  errorMessage := fun error => error.message

/-- A running responder.

Closing its client stops it, and `faults` reads block until a serving loop
reports a handler that raised, a response the transport refused, or the
responder ends.  `drain` is the graceful stop: it refuses new requests,
withdraws the TCP subscriptions, and returns once every accepted handler task
has finished and its response publication attempt has completed, leaving this
client open for the caller to close. -/
structure Responder where
  /-- The client the responder serves on. -/
  client : Client
  /-- Faults the serving loops observed, in order: a handler that raised, or a
  response the transport refused. -/
  faults : Std.CloseableChannel.Sync String
  private runtime : Runtime.Responder Client Subscription ClientError

namespace Responder

/-- The next fault a serving loop observed, or `none` once the responder ended.

A fault is a handler that raised, with its own exception's message, or a
response the transport refused — a payload over the server's limit, an invalid
reply subject — with the transport's own message. The caller's request times out
whether or not the fault is read. -/
def nextFault (responder : Responder) : IO (Option String) :=
  Std.CloseableChannel.Sync.recv responder.faults

/-- Stop admitting requests, withdraw the service's subscriptions, and wait
until every handler already accepted has finished.

A successful drain promises no broker delivery or acknowledgement: it promises
that no accepted handler task remains and that each one's response publication
attempt has finished.  The client is not closed and stays usable throughout, so
the caller closes this same client after `drain` returns.  There is no deadline;
a handler that never returns keeps the drain pending.  A withdrawal or flush the
transport refuses is returned as this package's typed `ClientError`, after the
already accepted work has still been awaited, never as a successful drain. -/
def drain (responder : Responder) : IO (Except ClientError Unit) :=
  Runtime.Responder.drain responder.runtime

end Responder

/-- Start serving a service over a client: subscribe to each exact subject key
once and answer every request with the model's response, until the client ends.

A subject that is not an exact key — a wildcard or a malformed token — is
refused at start with `ClientError.subject`, before it is subscribed.

Every subscription is made first and the flush runs before this returns, so the
broker has processed the interest and a request sent after `start` cannot race
it.  A failed setup withdraws what it created; if a withdrawal fails, `start`
returns that withdrawal's error instead of the setup error, so a caller cannot
infer that nothing remains running.  The setup error is returned only when
every withdrawal succeeded.  A caller stops a responder gracefully with
`Responder.drain`, which keeps the client open until accepted work has finished
and its response publication attempt has completed — not broker delivery or
acknowledgement; closing the client directly is the abrupt route and stops the loops. -/
def start (client : Client) (service : Service) (subjects : List String) :
    IO (Except ClientError Responder) := do
  match ← Runtime.start operations client service subjects with
  | .error error => return .error error
  | .ok running =>
    return .ok
      { client := running.client, faults := running.faults, runtime := running }

end Nats.Transport.TCP.Service
