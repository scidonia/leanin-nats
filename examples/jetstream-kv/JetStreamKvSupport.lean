/-
  The TCP adapter for the JetStream KV example.

  The core KV client is transport-neutral: it sequences the JetStream
  request/reply exchanges and bounded pulls and classifies their results, and a
  host supplies one callback for each.  This module is that host for the TCP
  transport, and it
  owns the connection lifecycle — start the client, run the caller's action,
  close the client.  Nothing here sequences a KV operation or maps a broker
  error; those decisions stay in the core client.
-/
import NatsTransport
import Nats.JetStream.Kv.Client

namespace JetStreamKv

/-- The KV client's host over the TCP transport.

Each exchange is one `Nats.Transport.TCP.Client.request` with the exchange's
subject, payload, timeout and optional header block, and each pull is one
`Nats.Transport.TCP.Client.fetch` with the stream, consumer, fetch request and
timeout.  The transport's own `ClientError` is returned unchanged by both, so
the KV client's transport-error case carries exactly what the transport
reported. -/
def host (tcp : Nats.Transport.TCP.Client) :
    Nats.JetStream.Kv.Client.Host Nats.Transport.TCP.ClientError :=
  { request := fun exchange =>
      Nats.Transport.TCP.Client.request tcp exchange.subject exchange.payload
        exchange.timeoutMs exchange.headers
    pullBatch := fun stream consumer request timeoutMs =>
      Nats.Transport.TCP.Client.fetch tcp stream consumer request timeoutMs }

/-- A KV client whose requests go through this TCP transport client.

The KV client keeps its default 5000 ms deadline; a caller that needs another
bound builds one with `{ client with timeoutMs := ... }`. -/
def client (tcp : Nats.Transport.TCP.Client) :
    Nats.JetStream.Kv.Client Nats.Transport.TCP.ClientError :=
  { host := host tcp }

/-- Connect to `127.0.0.1:<port>`, run `action`, and always close the client.

A connection failure is returned before `action` runs.  When the action
returned, the close is performed; a close failure is reported instead of the
action's result, because a client that could not be closed did not finish
cleanly.  When the action throws, the client is closed and the exception is
rethrown unchanged; a close failure on that path cannot replace the failure
that ended the action.  The client is started on the loopback interface and the
port is the caller's, so a test picks the broker's kernel-assigned port.
-/
def withClient (port : Nat) (action : Nats.Transport.TCP.Client → IO (Except String α)) :
    IO (Except String α) := do
  if port > 65535 then
    return .error s!"{port} is not a TCP port: a port is in 0..65535"
  match ← Nats.Transport.TCP.start
      { host := "127.0.0.1", port := UInt16.ofNat port } with
  | .error error => return .error error.message
  | .ok tcp =>
    let result ←
      try
        action tcp
      catch error => do
        let _ ← Nats.Transport.TCP.Client.close tcp
        throw error
    match ← Nats.Transport.TCP.Client.close tcp with
    | .error error => return .error error.message
    | .ok () => return result

end JetStreamKv
