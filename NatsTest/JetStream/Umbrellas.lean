/-
  Compile-only coverage for the JetStream umbrellas.

  `Nats.JetStream.Config` and `Nats.JetStream.Api` are entry points no root
  module imports, so a default build would skip them.  The checks' aggregate
  imports this module to put both umbrellas in that build's closure; the
  `#check`s name one public declaration from each umbrella and from the leaves
  the Api umbrella re-exports, so elaborating this module is the evidence that
  each entry point resolves.
-/
import Nats.JetStream.Config
import Nats.JetStream.Api
import Nats.JetStream.Fetch

#check Nats.JetStream.StreamConfig
#check Nats.JetStream.Api.Consumer.CreateResult
#check Nats.JetStream.Api.Msg.MsgDeleteResult
#check Nats.JetStream.Api.Account.InfoResult
#check Nats.JetStream.Api.Direct.DirectGetResponse
#check Nats.JetStream.Fetch.FetchRequest
