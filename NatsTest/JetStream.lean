/-
  The JetStream model's checks.

  Each part of the model contributes its own module; this one lists them so the
  test executable has a single JetStream entry point.
-/
import NatsTest.JetStream.StreamConfig
import NatsTest.JetStream.ConsumerConfig
import NatsTest.JetStream.ApiPrefix
import NatsTest.JetStream.Ack
import NatsTest.JetStream.StreamApi
import NatsTest.JetStream.SnapshotApi
import NatsTest.JetStream.SnapshotClient
import NatsTest.JetStream.ConsumerApi
import NatsTest.JetStream.Consumer
import NatsTest.JetStream.Fetch
import NatsTest.JetStream.FetchReceive
import NatsTest.JetStream.Get
import NatsTest.JetStream.Msg
import NatsTest.JetStream.Account
import NatsTest.JetStream.Admin
import NatsTest.JetStream.Direct
import NatsTest.JetStream.Kv
import NatsTest.JetStream.Object
import NatsTest.JetStream.Umbrellas
import NatsTest.JetStream.Delivery
import NatsTest.JetStream.Submit
import NatsTest.JetStream.RuntimePush
import NatsTest.JetStream.RuntimeFlow
import NatsTest.JetStream.RuntimePull
import NatsTest.JetStream.Service

namespace NatsTest.JetStream

/-- Every JetStream check. -/
def run : IO (List Result) := do
  let streamConfig ← StreamConfig.run
  let consumerConfig ← ConsumerConfig.run
  let apiPrefix ← ApiPrefix.run
  let ack ← Ack.run
  let streamApi ← StreamApi.run
  let snapshotApi ← SnapshotApi.run
  let snapshotClient ← SnapshotClient.run
  let consumerApi ← ConsumerApi.run
  let consumer ← Consumer.run
  let fetch ← Fetch.run
  let fetchReceive ← FetchReceive.run
  let get ← Get.run
  let msg ← Msg.run
  let account ← Account.run
  let admin ← Admin.run
  let direct ← Direct.run
  let kv ← Kv.run
  let objects ← Object.run
  let delivery ← Delivery.run
  let submit ← Submit.run
  let runtimePush ← RuntimePush.run
  let runtimeFlow ← RuntimeFlow.run
  let runtimePull ← RuntimePull.run
  let service ← Service.run
  return streamConfig ++ consumerConfig ++ apiPrefix ++ ack ++ streamApi ++ consumerApi ++
    consumer ++ fetch ++ fetchReceive ++ get ++ msg ++ account ++ admin ++ direct ++ kv ++
    objects ++ delivery ++ submit ++ runtimePush ++ runtimeFlow ++ runtimePull ++ service ++
    snapshotApi ++ snapshotClient

end NatsTest.JetStream
