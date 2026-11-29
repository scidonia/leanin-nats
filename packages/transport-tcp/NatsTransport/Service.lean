/-
  The service runtime: the core's service model driven over the TCP transport.

  `Nats.Service` is a pure model: a subject-keyed handler and the responder
  session that accepts a request, completes it, and emits one response.  The
  serving loop itself is `Nats.Service.Runtime`, which is transport-neutral; this
  module supplies its TCP operations — the subscription that receives requests,
  the socket that carries the responses, and this package's error-to-text
  projection — so the same runtime serves this client and the WebSocket one.

  The public route is unchanged: `start` keeps its name and type, and
  `Responder` keeps its fields and `nextFault`.  The id is the responder's own
  counter.  NATS request/reply correlates on the reply subject and carries no
  request id, so the model's id is a local scheduling key: it names the pending
  entry a completion consumes, and it never reaches the wire as an extra field.

  A request the model refuses — no reply subject, a payload the contract
  rejects, or a subject no handler owns — produces no response.  That is the
  protocol's own behaviour: the caller's request settles as its timeout, and
  the service invents no answer.  A response the transport refuses is reported
  on the responder's fault channel and serving continues: the caller times out
  either way, and the fault names why the answer never reached the socket.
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
  publish := fun client subject payload => client.publish subject payload
  flush := fun client timeoutMs => client.flush timeoutMs
  next := fun subscription => subscription.next
  waitClosed := fun client => client.waitClosed
  errorMessage := fun error => error.message

/-- A running responder.

Closing its client stops it, and `faults` reads block until a serving loop
reports a response the transport refused or the responder ends. -/
structure Responder where
  /-- The client the responder serves on. -/
  client : Client
  /-- Faults the serving loops observed, in order. -/
  faults : Std.CloseableChannel.Sync String

namespace Responder

/-- The next fault a serving loop observed, or `none` once the responder ended.

A fault is a response the transport refused — a payload over the server's
limit, an invalid reply subject — with the transport's own message. The
caller's request times out whether or not the fault is read. -/
def nextFault (responder : Responder) : IO (Option String) :=
  Std.CloseableChannel.Sync.recv responder.faults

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
every withdrawal succeeded.  The caller owns the client and its end is what
stops the loops, so a caller stops a responder by closing the client. -/
def start (client : Client) (service : Service) (subjects : List String) :
    IO (Except ClientError Responder) := do
  match ← Runtime.start operations client service subjects with
  | .error error => return .error error
  | .ok responder => return .ok { client := responder.client, faults := responder.faults }

end Nats.Transport.TCP.Service
