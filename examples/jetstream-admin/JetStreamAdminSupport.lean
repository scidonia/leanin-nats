/-
  The transport adapter for the JetStream administration example.

  The core administration client is transport-neutral: it builds the request
  subjects and bodies, sequences one bounded exchange per operation, and
  classifies the typed response.  A host supplies the exchange callback.  This
  module is that host for the LeanIn transport, and it owns the connection
  lifecycle — start the client, run the caller's action, close the client.
  Nothing here builds an administration subject or classifies a broker answer;
  those decisions stay in the core client.
-/
import TransportBridge
import Nats.JetStream.Admin.Client
import Nats.JetStream.Snapshot

namespace JetStreamAdmin

/-- The administration client's host over the LeanIn transport.

Each exchange is one `TransportBridge.Client.request` with the exchange's
subject, payload and timeout, and no header block.  The bridge's `ClientError`
alias names the transport's `ConnectionError` and is returned unchanged, so the
client's transport-error case carries exactly what the transport reported. -/
def host (tcp : TransportBridge.Client) :
    Nats.JetStream.Admin.Client.Host TransportBridge.ClientError :=
  { request := fun exchange =>
      TransportBridge.Client.request tcp exchange.subject exchange.payload
        exchange.timeoutMs none }

/-- An administration client whose requests go through this LeanIn transport.

The client addresses API requests under `apiPrefix` (`$JS.API` by default) and
keeps its default 5000 ms deadline; a caller that needs another bound builds one
with `{ client with timeoutMs := ... }`. -/
def client (tcp : TransportBridge.Client)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    Nats.JetStream.Admin.Client TransportBridge.ClientError :=
  { host := host tcp, apiPrefix := apiPrefix }

/-- The snapshot/restore host over the LeanIn transport.

Requests go through `TransportBridge.Client.request` with the exchange's
subject, payload and timeout and no header block; acknowledgements are empty
publishes; the delivery subscription's bounded read maps the bridge's
`ReadOutcome` onto the core's `Arrival` and its release withdraws the bridge
subscription.  The delivery subscription is sized to
`Snapshot.maxSubscriptionCapacity` (32769) messages with the default drop
policy, so the server's worst-case in-flight snapshot burst plus terminal
message fits without a silent queue drop; the capacity is only a bound over
the bridge's growable FIFO.  The bridge's `ClientError` alias is returned
unchanged. -/
def snapshotHost (tcp : TransportBridge.Client) :
    Nats.JetStream.Snapshot.Host TransportBridge.ClientError :=
  { request := fun exchange =>
      TransportBridge.Client.request tcp exchange.subject exchange.payload
        exchange.timeoutMs none
    publish := fun subject payload =>
      TransportBridge.Client.publish tcp subject payload none
    subscribe := fun subject => do
      match ← TransportBridge.Client.subscribe tcp subject
          { queueCapacity := Nats.JetStream.Snapshot.maxSubscriptionCapacity } with
      | .error error => pure (.error error)
      | .ok subscription =>
        pure (.ok {
          nextWithin := fun timeoutMs => do
            match ← TransportBridge.Subscription.nextWithin subscription timeoutMs with
            | .ok (.message message) => pure (.ok (.message message))
            | .ok .silent => pure (.ok .silent)
            | .ok .ended => pure (.ok .ended)
            | .error error => pure (.error error)
          unsubscribe :=
            TransportBridge.Client.unsubscribe tcp subscription
        })
  }

/-- A snapshot/restore client whose exchanges, publishes and delivery
subscription go through this LeanIn transport.

The client addresses API requests under `apiPrefix` (`$JS.API` by default)
and keeps its default 5000 ms deadline; a caller that needs another bound
builds one with `{ snapshotClient tcp with timeoutMs := ... }`. -/
def snapshotClient (tcp : TransportBridge.Client)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    Nats.JetStream.Snapshot.Client TransportBridge.ClientError :=
  { host := snapshotHost tcp, timeoutMs := 5000, apiPrefix := apiPrefix }

/-- Connect to `127.0.0.1:<port>`, run `action`, and always close the client.

A connection failure is returned before `action` runs.  When the action
returned, the close is performed; a close failure is reported instead of the
action's result, because a client that could not be closed did not finish
cleanly.  When the action throws, the client is closed and the exception is
rethrown unchanged; a close failure on that path cannot replace the failure
that ended the action.  The client is started on the loopback interface and the
port is the caller's, so a run picks the broker's kernel-assigned port. -/
def withClient (port : Nat) (action : TransportBridge.Client → IO (Except String α)) :
    IO (Except String α) := do
  if port > 65535 then
    return .error s!"{port} is not a TCP port: a port is in 0..65535"
  match ← TransportBridge.start
      { host := "127.0.0.1", port := UInt16.ofNat port } with
  | .error error => return .error error.message
  | .ok tcp =>
    let result ←
      try
        action tcp
      catch error => do
        let _ ← TransportBridge.Client.close tcp
        throw error
    match ← TransportBridge.Client.close tcp with
    | .error error => return .error error.message
    | .ok () => return result

end JetStreamAdmin
