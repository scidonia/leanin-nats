/-
  The JetStream model's checks.

  Each part of the model contributes its own module; this one lists them so the
  test executable has a single JetStream entry point.
-/
import NatsTest.JetStream.StreamConfig
import NatsTest.JetStream.ConsumerConfig
import NatsTest.JetStream.Ack
import NatsTest.JetStream.StreamApi
import NatsTest.JetStream.ConsumerApi
import NatsTest.JetStream.Consumer
import NatsTest.JetStream.Fetch
import NatsTest.JetStream.FetchReceive
import NatsTest.JetStream.Umbrellas

namespace NatsTest.JetStream

/-- Every JetStream check. -/
def run : IO (List Result) := do
  let streamConfig ← StreamConfig.run
  let consumerConfig ← ConsumerConfig.run
  let ack ← Ack.run
  let streamApi ← StreamApi.run
  let consumerApi ← ConsumerApi.run
  let consumer ← Consumer.run
  let fetch ← Fetch.run
  let fetchReceive ← FetchReceive.run
  return streamConfig ++ consumerConfig ++ ack ++ streamApi ++ consumerApi ++
    consumer ++ fetch ++ fetchReceive

end NatsTest.JetStream
