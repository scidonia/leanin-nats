/-
  The two credential constructors, and the signer their `CONNECT` runs with.

  A constructor refuses the values the core's binding refuses, and does so by
  asking the core: the refusal text a caller reads is `Nats.Auth.tokenAuth`'s or
  `Nats.Auth.userPasswordAuth`'s, so a credential that exists in this package is
  one the core can bind.  The handshake repeats the binding because the machine
  owns it, and both agree because there is one implementation.

  <https://docs.nats.io/reference/reference-protocols/nats-protocol#connect>
-/
import Nats.Connection

namespace NatsAuth

open Nats

/-- A token credential: `CONNECT` carries the token as `auth_token`.

An empty token is refused by `Nats.Auth.tokenAuth`, which is where the refusal's
wording lives.  A token is not a signature, so no `Signer` participates. -/
def token (value : String) : Except String Connection.Credential := do
  let _ ← Nats.Auth.tokenAuth value
  return .token value

/-- A user/password credential: `CONNECT` carries `user` and `pass`.

The password is an `Option` so a caller that has none says so rather than
passing an empty string; `Nats.Auth.userPasswordAuth` refuses either form, and
also an empty user name.  Neither value is a signature, so no `Signer`
participates. -/
def userPassword (user : String) (password : Option String) :
    Except String Connection.Credential := do
  let _ ← Nats.Auth.userPasswordAuth user password
  return .userPassword user password

/-- The signer these credentials run with: the connection's own `noSigner`.

A token or a password authenticates by the value the caller already holds, so
there is no nonce to answer.  `noSigner` exists for the other direction: a
credential handed to this package that would need a signature is refused with
`the connection has no signer` rather than sent with an empty `sig`, which a
server cannot tell from a missing credential. -/
def signer : Nats.Auth.Signer := Connection.noSigner

end NatsAuth
