/-
  The TCP transport for the pure NATS client.

  `NatsTransport.Channel` is the socket: resolve, connect, read, write, flush,
  close.  `NatsTransport.Client` is the loop that drives the core: it reads the
  server's bytes into `Nats.Client.Session.feed`, carries out the ordered effect
  list on the socket and on the caller's subscriptions, answers the greeting
  with `CONNECT` through the core's handshake, and exposes the commands a
  caller uses — publish, subscribe, next message, request, flush, drain, close.
-/
import NatsTransport.Channel
import NatsTransport.Client
import NatsTransport.Service
