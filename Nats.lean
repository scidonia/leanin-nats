/-
  A NATS client for Lean 4.

  The library is layered: `Nats.Wire` is the protocol's byte format and knows
  nothing about sockets, and the transport that carries those bytes is added
  as its own layer.
-/
import Nats.Wire
