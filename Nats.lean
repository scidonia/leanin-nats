/-
  A NATS client for Lean 4.

  The library is layered: `Nats.Wire` is the protocol's byte format and knows
  nothing about sockets; `Nats.Info` reads the options object a server sends
  first; `Nats.Auth` reads the credentials a client authenticates with;
  `Nats.Connection` is the protocol machine over those values; and the transport
  that carries its bytes is added as its own layer.
-/
import Nats.Wire
import Nats.Info
import Nats.Auth
import Nats.Connection
import Nats.Connection.Invariants
import Nats.Cluster
import Nats.Headers
import Nats.Headers.Builder
import Nats.Msg
import Nats.Request
import Nats.Subject
import Nats.Subject.CoverFuseAllSorted
import Nats.Subject.CoverSortedFuseDetected
import Nats.Subject.InterestContainsPatternOfCover
import Nats.Subject.CoverNormalFormEqOfSameLanguage
import Nats.Client
import Nats.Client.Invariants
import Nats.Client.Recovery
import Nats.Service.Invariants
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Snapshot
import Nats.JetStream.Invariants
import Nats.JetStream.Delivery
import Nats.JetStream.Submit
import Nats.JetStream.Get
import Nats.JetStream.Kv
import Nats.JetStream.Object
import Nats.Sys
