/-
  The object-store client's LeanIn adapter.

  The core client is transport-neutral: it sends through a
  `Nats.JetStream.Object.Broker` holding a request, a publish, an acknowledged
  publish and a bounded pull operation, so the core imports no optional
  package.  This example supplies those operations from an already-started
  `TransportBridge.Client`, mapping the transport's typed failures onto the
  seam's strings.

  The mapping keeps what a caller can act on.  A command refusal or a client
  that ended under the operation is the transport's own message; a request that
  did not produce a message — a deadline, no responder, or a close before the
  answer — is named as such rather than reported as an empty reply.  The pull
  goes through `Client.fetch`, which publishes one `CONSUMER.MSG.NEXT` and
  returns its batch; a pull reply arrives on the fetch's own inbox rather than
  as the single answer a request exchange waits for, so it is not routed through
  `Client.request`.

  This module is the package's default target, so `lake build` compiles it.  A
  broker-backed scenario driver is a native non-default target; JO2 is
  core-only and keeps `lake env lean --run`.
-/
import TransportBridge
import Nats.JetStream.Object.Client

namespace JetStreamObjectTcp

open TransportBridge

/-- Why a request produced no message, in words.

The transport's `RequestError` is local to one request, so it is reported as a
broker failure in the object client's own error type. -/
def requestErrorText : Nats.RequestError → String
  | .timeout => "the request timed out"
  | .noResponders => "no responder answered the request"
  | .closed none => "the client closed before the request was answered"
  | .closed (some cause) =>
    s!"the client closed before the request was answered: {cause}"

/-- The object client's broker seam over a started LeanIn client.

`request` maps the transport's command failure and the request's own settlement
to the seam's string failure; `publish` maps the transport's command failure and
passes the optional header block through, so the metadata publication's
`Nats-Rollup` header reaches the wire; `publishAck` sends through
`Client.request`, whose generated reply inbox receives the stream's
acknowledgement and whose optional header block carries `Nats-Rollup` on an
acknowledged metadata publication, and returns the raw acknowledgement message
for the core to classify; `pullBatch` maps one `Client.fetch` exchange and
returns the batch it read. -/
def brokerFor (transport : Client) : Nats.JetStream.Object.Broker :=
  { request := fun subject payload timeoutMs => do
      match ← Client.request transport subject payload timeoutMs with
      | .error error => return .error error.message
      | .ok (.ok message) => return .ok message
      | .ok (.error error) => return .error (requestErrorText error)
    publish := fun subject payload headers => do
      match ← Client.publish transport subject payload headers with
      | .error error => return .error error.message
      | .ok () => return .ok ()
    publishAck := fun subject payload headers timeoutMs => do
      match ← Client.request transport subject payload timeoutMs headers with
      | .error error => return .error error.message
      | .ok (.ok message) => return .ok message
      | .ok (.error error) => return .error (requestErrorText error)
    pullBatch := fun stream consumer request timeoutMs => do
      match ← Client.fetch transport stream consumer request timeoutMs with
      | .error error => return .error error.message
      | .ok batch => return .ok batch }

/-- Build an object client for `bucket` over a started LeanIn client.

The bucket is validated by the core client: it must be one subject token.  A
refused bucket is the core client's typed `invalidInput` error.  `apiPrefix`
addresses the client's API requests and defaults to `$JS.API`. -/
def clientFor (transport : Client) (bucket : String) (timeoutMs : Nat := 5000)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    IO (Except Nats.JetStream.Object.Client.Error Nats.JetStream.Object.Client) :=
  Nats.JetStream.Object.Client.create (brokerFor transport) bucket timeoutMs
    apiPrefix

end JetStreamObjectTcp
