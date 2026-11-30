/-
  The verified TLS stream shared by the transports.

  `NatsTransportTls.TLS` is the public module: a trust configuration, a typed
  failure, and a `Stream` over an already-connected socket.  The OpenSSL bridge
  behind it is this package's own native target; no transport owns a second
  TLS implementation.
-/
import NatsTransportTls.TLS
