/-
  The WebSocket transport for the pure NATS client.

  `NatsTransport.WS.Channel` is the connection: the RFC 6455 upgrade through
  `leanws`, a binary message's payload as the NATS byte stream, a send as one
  binary message, and the closing handshake.  `NatsTransport.WS.Client` is the
  loop that drives the core: it feeds the server's bytes into
  `Nats.Client.Session.feed`, carries out the ordered effect list on the
  session, answers the greeting with `CONNECT` through the core's handshake, and
  exposes the commands a caller uses.

  Only plaintext `ws://` is supported; TLS is left to an ingress in front of the
  server.
-/
import NatsTransport.WS.Channel
import NatsTransport.WS.Client
import NatsTransport.WS.Service
