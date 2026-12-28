/-
  The JetStream configuration umbrella.

  A caller that needs a stream or consumer configuration reads this module
  instead of the leaf modules: it re-exports the policy values
  (`Nats.JetStream.Types`), a stream's configuration and its JSON
  (`Nats.JetStream.Config.Stream`), a consumer's configuration and its JSON
  (`Nats.JetStream.Config.Consumer`), and the JetStream API prefix
  (`Nats.JetStream.ApiPrefix`).  This module adds no definitions of its own;
  the JSON surface stays inside the configuration leaves and does not reach
  the root `Nats` import graph, and the API prefix carries no JSON dependency.
-/
import Nats.JetStream.Types
import Nats.JetStream.Config.Stream
import Nats.JetStream.Config.Consumer
import Nats.JetStream.ApiPrefix
