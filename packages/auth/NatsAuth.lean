/-
  The credential styles that authenticate without signing anything: a bare
  token, and a user name with a password.

  <https://docs.nats.io/using-nats/developer/connecting/username_password>
  <https://docs.nats.io/using-nats/developer/connecting/token>

  The core already reads a credentials file, binds every credential kind to its
  `CONNECT` fields and carries the resulting `Credential` in its protocol
  machine.  This package supplies the two kinds that need no cryptography: a
  constructor for each that refuses a value no server could accept, the
  `Signer` they run with — `Nats.Connection.noSigner`, because neither style
  answers the server's nonce — and the handshake that turns a greeting and one
  of these credentials into the `CONNECT` the machine sends.

  Nothing here signs, hashes or derives a key.  A credential that would need a
  signature is refused by `noSigner` rather than sent with an empty `sig`; the
  package that owns that algorithm supplies the signer instead.
-/
import NatsAuth.Credential
import NatsAuth.Handshake
