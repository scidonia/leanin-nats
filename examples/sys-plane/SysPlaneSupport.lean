/-
  The transport adapter for the system-plane example.

  The core system-plane client is transport-neutral: it builds the request
  subjects and bodies, sequences one bounded exchange or broadcast collection,
  and classifies the typed response.  A host supplies the request and collect
  callbacks.  This module is that host for the LeanIn transport, and it owns
  the connection parameters — endpoint, credentials or user/password, and the
  declared account context — and the connection lifecycle: start the client,
  run the caller's action, close the client.  Nothing here builds a system
  subject or classifies a broker answer; those decisions stay in the core.
-/
import TransportBridge
import Nats.Sys

namespace SysPlane

/-- The transport error type this driver's host reports. -/
abbrev TransportError := TransportBridge.ClientError

/-- The system-plane host over the LeanIn transport.

Each single exchange is one `TransportBridge.Client.request` and each broadcast
collection is one `TransportBridge.Client.collect`, both carrying the exchange's
subject, payload, deadline and (for collection) its empty-terminator flag.  The
bridge's `ClientError` is returned unchanged, so the error's transport case
carries exactly what the transport reported. -/
def host (tcp : TransportBridge.Client) : Nats.Sys.Host TransportError :=
  { request := fun exchange =>
      TransportBridge.Client.request tcp exchange.subject exchange.payload
        exchange.timeoutMs none
    collect := fun exchange =>
      TransportBridge.Client.collect tcp exchange.subject exchange.payload
        exchange.timeoutMs exchange.stopOnEmpty }

/-- A system-plane client over this LeanIn transport with the declared account
context the caller supplies. -/
def client (tcp : TransportBridge.Client)
    (context : Nats.Sys.Context := .unspecified) :
    Nats.Sys.Client TransportError :=
  { host := host tcp, context := context }

/-- The parameters one example connection uses: loopback endpoint, credential,
declared account context and inbox id. -/
structure ConnectionSpec where
  /-- The host to connect to. -/
  host : String := "127.0.0.1"
  /-- The broker port. -/
  port : Nat := 4222
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers the greeting's nonce, needed when the credential
  is a seeded JWT. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The account context the driver declares for system-only guards. -/
  context : Nats.Sys.Context := .unspecified
  /-- The token the core builds request and collect inboxes from. -/
  inboxId : String := "sys-plane"
  /-- How long one connection attempt may wait for the greeting. -/
  connectTimeoutMs : Nat := 5000

/-- A connection spec with a user/password credential on the given port. -/
def ConnectionSpec.userPassword (port : Nat) (user password : String)
    (context : Nats.Sys.Context := .unspecified) : ConnectionSpec :=
  { port := port
    credential := some (.userPassword user (some password))
    context := context }

/-- A connection spec with a caller-supplied credential on the given port. -/
def ConnectionSpec.fromCredential (port : Nat)
    (credential : Nats.Connection.Credential)
    (context : Nats.Sys.Context := .unspecified) : ConnectionSpec :=
  { port := port, credential := some credential, context := context }

/-- One connected example client: the transport facade and its system-plane
client. -/
structure Connection where
  /-- The LeanIn transport facade. -/
  tcp : TransportBridge.Client
  /-- The system-plane client over this connection's declared context. -/
  sys : Nats.Sys.Client TransportError

/-- Validate a port as a TCP port in 0..65535. -/
private def checkPort (port : Nat) : Except String UInt16 :=
  if port > 65535 then
    .error s!"{port} is not a TCP port: a port is in 0..65535"
  else
    .ok (UInt16.ofNat port)

/-- Connect to the configured endpoint, run `action`, and always close the
connection.

A connection failure is returned before `action` runs.  When the action
returned, the close is performed; a close failure is reported instead of the
action's result, because a client that could not be closed did not finish
cleanly.  When the action throws, the client is closed and the exception is
rethrown unchanged. -/
def withClient (spec : ConnectionSpec)
    (action : Connection → IO (Except String α)) :
    IO (Except String α) := do
  match checkPort spec.port with
  | .error message => return .error message
  | .ok port =>
    match ← TransportBridge.start
        { host := spec.host
          port := port
          credential := spec.credential
          signer := spec.signer
          inboxId := spec.inboxId
          connectTimeoutMs := spec.connectTimeoutMs } with
    | .error error => return .error error.message
    | .ok tcp =>
      let connection : Connection := { tcp := tcp, sys := client tcp spec.context }
      let result ←
        try
          action connection
        catch error => do
          let _ ← TransportBridge.Client.close tcp
          throw error
      match ← TransportBridge.Client.close tcp with
      | .error error => return .error error.message
      | .ok () => return result

/-- Connect two clients in order, run `action` with both, and close both
afterwards (the second before the first). -/
def withClients (first second : ConnectionSpec)
    (action : Connection → Connection → IO (Except String α)) :
    IO (Except String α) :=
  withClient first fun firstConnection =>
    withClient second fun secondConnection =>
      action firstConnection secondConnection

end SysPlane
