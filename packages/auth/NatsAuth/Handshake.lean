/-
  The handshake for a signature-free credential: the `CONNECT` fields it binds
  and the command the machine sends in answer to the server's greeting.

  <https://docs.nats.io/reference/reference-protocols/nats-protocol#connect>

  The greeting is the only input besides the credential: it carries the nonce a
  signing credential would have to answer, and this package's credentials ignore
  it.  `Nats.Connection.handshake` builds the `CONNECT` options object from the
  greeting's policy and the fields `Nats.Auth` binds; these wrappers fix the
  signer to `NatsAuth.signer`, so a caller of this package always gets the
  refusal a style without a signature needs rather than a different package's
  signer.
-/
import NatsAuth.Credential

namespace NatsAuth

open Nats

/-- A connection waiting for the server's greeting, carrying a signature-free
credential and the signer that refuses to sign.

`Nats.Connection.start` is the machine's own constructor; this is the same value
with the credential wrapped and the signer fixed, which is what every caller of
this package needs. -/
def start (credential : Connection.Credential) : Connection.State :=
  Connection.start (some credential) signer

/-- The `CONNECT` authentication fields a credential binds, with no signature.

`nonce` is accepted because the machine's binding takes it; these styles do not
read it.  A credential kind that would need a signature is refused here rather
than bound with an empty `sig`, because `signer` is `noSigner`. -/
def authFields (credential : Connection.Credential) (nonce : Option String) :
    Except String Nats.Auth.AuthFields :=
  credential.fields nonce signer

/-- Answer the server's greeting with a signature-free credential.

The outcome is the machine's: its effect list is the `CONNECT` a transport puts
on the wire, and its state is connected and carries what the greeting announced.
A greeting this client cannot answer — TLS required, a credential that does not
bind — is the returned error, so no `CONNECT` exists for it. -/
def handshake (credential : Connection.Credential) (info : Nats.Info.Info) :
    Except String Connection.Outcome :=
  Connection.handshake (start credential) info

end NatsAuth
