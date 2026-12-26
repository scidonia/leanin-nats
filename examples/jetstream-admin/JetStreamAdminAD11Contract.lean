/-
  AD11: account info and account limits through the public administration
  client match the account limits configured on the broker.

  Actor: a Lean application using the public `Nats.JetStream.Admin.Client`
  operations `accountInfo` and `accountLimits` (with `createStream` and
  `createConsumer` for the fixture) and the example transport bridge's raw
  request (`TransportBridge.Client.request`) for the same-run `$JS.API.INFO`
  control, through this driver.
  Boundary: the public `Nats.JetStream.Admin.Client.accountInfo` and
  `Admin.Client.accountLimits` operations and their single bounded `Host`
  exchanges over the public `Nats.JetStream.Api.Account` request/response
  model; the loopback JetStream broker's `$JS.API.INFO` exchange, reached
  through `JetStreamAdmin.withClient` / `JetStreamAdmin.client`, with the
  credential-less connection landing in the configured account `APP`; a
  same-run `$JS.API.INFO` exchange built through the public
  `Api.Account.InfoRequest` and sent through `TransportBridge.Client.request`
  on the same connection is the broker-state control.  `createStream` and
  `createConsumer` are fixture setup only.
  Given: a fresh broker started from a temporary configuration with explicit
  account limits on `APP` and `no_auth_user: app`; the stream `AD11_STREAM`
  over `subjects: ["ad11.>"]` created through `Admin.Client.createStream` and
  one consumer `AD11_CONSUMER` created through `Admin.Client.createConsumer`,
  so the account holds one stream and one consumer.
  When: one live invocation calls `Admin.Client.accountInfo`, then
  `Admin.Client.accountLimits`, then sends the raw same-run `$JS.API.INFO`
  control exchange built from `Api.Account.InfoRequest` (`{}` body) and
  decodes its reply with `Api.Account.InfoResult.ofJsonString?`.
  Then: `accountInfo` is `.ok info` and binds every `AccountLimits` field to
  the configured literal (`max_memory == 32000000`, `max_storage == 96000000`,
  `max_streams == 7`, `max_consumers == 9`, `max_ack_pending == 11`,
  `memory_max_stream_bytes == 16000000`, `storage_max_stream_bytes ==
  48000000`, `max_bytes_required == true`); `info.streams == 1` and
  `info.consumers == 1`; `info.domain == none`; `info.api.level >= 1`,
  `info.api.total >= 2`, `info.api.errors == 0` and `info.api.inflight ==
  none`; `accountLimits` is `.ok limits` with `limits == info.limits` and
  equal to the configured literal record; the raw control reply decodes as
  `.ok rawInfo` with `rawInfo.limits == info.limits`, `rawInfo.streams == 1`,
  `rawInfo.consumers == 1`, `rawInfo.domain == none`, `rawInfo.api.level >= 1`,
  `rawInfo.api.errors == 0` and `rawInfo.api.inflight == none`.  A malformed
  reply, transport failure, non-answer, wrong-typed member or server refusal
  is a setup failure or failed relation, not a claim of the configured limits.
  A failed relation prints one `FAIL` line with expected and observed values
  and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Account
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Consumer
import TransportBridge

open Lean
open Nats.JetStream

namespace JetStreamAdminAD11Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: account info and limits match the configured account limits"

/-- The live fixture's stream: `AD11_STREAM` over `ad11.>`.  The account's
`max_bytes_required` limit requires a stream config to carry `max_bytes`, so
the fixture sets an explicit limit within the configured account storage. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD11_STREAM\",\"subjects\":[\"ad11.>\"],\"max_bytes\":1000000}"

/-- The live fixture's consumer: a durable explicit-ack pull consumer on
`AD11_STREAM`. -/
private def consumerConfigJson : String :=
  "{\"name\":\"AD11_CONSUMER\",\"durable_name\":\"AD11_CONSUMER\",\"ack_policy\":\"explicit\"}"

/-- The stream the fixture creates. -/
private def streamName : String := "AD11_STREAM"

/-- The consumer the fixture creates. -/
private def consumerName : String := "AD11_CONSUMER"

/-- The account limits configured for the broker's `APP` account, matching the
temporary configuration written by `examples/jetstream-admin/scripts/test.sh`. -/
private def expectedLimits : Api.Account.AccountLimits :=
  { max_memory := 32000000
    max_storage := 96000000
    max_streams := 7
    max_consumers := 9
    max_ack_pending := 11
    memory_max_stream_bytes := 16000000
    storage_max_stream_bytes := 48000000
    max_bytes_required := true }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- An administration client over the example's LeanIn host. -/
private abbrev AdminClient := Nats.JetStream.Admin.Client TransportError

/-- Why an administration operation produced no typed response, in words. -/
private def describeError : Nats.JetStream.Admin.Client.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Decode the stream fixture through the public stream config JSON boundary. -/
private def decodeStreamConfig (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Decode the consumer fixture through the public consumer config JSON
boundary. -/
private def decodeConsumerConfig (label text : String) :
    ExceptT String IO ConsumerConfig := do
  match ConsumerConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the consumer config JSON to decode, observed refusal: {message}"

/-- Create a stream through the public administration client. -/
private def createStream (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Create a consumer through the public administration client. -/
private def createConsumer (client : AdminClient) (label : String)
    (config : ConsumerConfig) : ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← Nats.JetStream.Admin.Client.createConsumer client streamName consumerName config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the consumer create failed: {describeError error}"

/-- Bind every configured account limit to its expected literal. -/
private def checkLimits (label : String) (limits : Api.Account.AccountLimits) :
    ExceptT String IO Unit := do
  checkEq s!"{label} max_memory" expectedLimits.max_memory limits.max_memory
  checkEq s!"{label} max_storage" expectedLimits.max_storage limits.max_storage
  checkEq s!"{label} max_streams" expectedLimits.max_streams limits.max_streams
  checkEq s!"{label} max_consumers" expectedLimits.max_consumers limits.max_consumers
  checkEq s!"{label} max_ack_pending" expectedLimits.max_ack_pending limits.max_ack_pending
  checkEq s!"{label} memory_max_stream_bytes"
    expectedLimits.memory_max_stream_bytes limits.memory_max_stream_bytes
  checkEq s!"{label} storage_max_stream_bytes"
    expectedLimits.storage_max_stream_bytes limits.storage_max_stream_bytes
  checkEq s!"{label} max_bytes_required"
    expectedLimits.max_bytes_required limits.max_bytes_required

/-- Bind the account info limits, usage, domain and API statistics to the
configured fixture. -/
private def checkAccountInfo (label : String) (info : Api.Account.AccountInfo) :
    ExceptT String IO Unit := do
  checkLimits s!"{label} limits" info.limits
  checkEq s!"{label} streams" (1 : Int) info.streams
  checkEq s!"{label} consumers" (1 : Int) info.consumers
  checkEq s!"{label} domain" (none : Option String) info.domain
  if info.api.level < 1 then
    throw s!"{label} api.level: expected at least 1, observed {info.api.level}"
  if info.api.total < 2 then
    throw s!"{label} api.total: expected at least 2, observed {info.api.total}"
  checkEq s!"{label} api.errors" (0 : Nat) info.api.errors
  checkEq s!"{label} api.inflight" (none : Option Nat) info.api.inflight

/-- Send the raw `$JS.API.INFO` control exchange built from the public
`Api.Account.InfoRequest` on the same connection and decode its reply with the
public `Api.Account.InfoResult.ofJsonString?`. -/
private def observeRawAccountInfo (tcp : TransportBridge.Client) :
    ExceptT String IO Api.Account.AccountInfo := do
  let request : Api.Account.InfoRequest := {}
  let payload := (Api.Account.InfoRequest.body request).compress.toUTF8
  let message ←
    match ← TransportBridge.Client.request tcp request.subject payload with
    | .error error =>
      throw s!"the raw account info request failed: {repr error}"
    | .ok (.error error) =>
      throw s!"the raw account info request settled without an answer: {repr error}"
    | .ok (.ok message) => pure message
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      throw s!"the raw account info reply is not UTF-8 text: {message.payload.size} bytes"
    | some text => pure text
  match Api.Account.InfoResult.ofJsonString? text with
  | .error message =>
    throw s!"the raw account info reply did not decode: {message}"
  | .ok (.error apiError) =>
    throw s!"the raw account info request was refused: {repr apiError}"
  | .ok (.ok info) => pure info

/-- The live scenario: create the stream and consumer fixture, read the account
info and limits through the public administration client, and compare both to
the configured account limits and to the same-run raw `$JS.API.INFO` control. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let streamConfig ← decodeStreamConfig "the AD11 stream fixture" streamConfigJson
  let createdStream ← createStream client "the AD11 stream create" streamConfig
  checkEq "the AD11 stream create response name" streamName createdStream.config.name

  let consumerConfig ← decodeConsumerConfig "the AD11 consumer fixture" consumerConfigJson
  let createdConsumer ← createConsumer client "the AD11 consumer create" consumerConfig
  checkEq "the AD11 consumer create response name" consumerName createdConsumer.name

  -- The public account-info operation reports the configured limits, the
  -- nonzero usage of the created fixture and the server's API snapshot.
  let info ←
    match ← Nats.JetStream.Admin.Client.accountInfo client with
    | .ok info => pure info
    | .error error =>
      throw s!"the AD11 account info: expected .ok info, observed error: {describeError error}"
  checkAccountInfo "the AD11 account info" info

  -- The public account-limits operation is the same limits record as the
  -- info response and equals the configured literal record.
  match ← Nats.JetStream.Admin.Client.accountLimits client with
  | .ok limits =>
    checkEq "the AD11 account limits equal the account info limits" info.limits limits
    checkEq "the AD11 account limits equal the configured limits" expectedLimits limits
  | .error error =>
    throw s!"the AD11 account limits: expected .ok limits equal to the account info \
      limits, observed error: {describeError error}"

  -- The same-run raw `$JS.API.INFO` control on the same connection binds the
  -- response's limits, usage, domain and API statistics to the public reads.
  let rawInfo ← observeRawAccountInfo tcp
  checkEq "the raw account info control limits equal the account info limits"
    info.limits rawInfo.limits
  checkEq "the raw account info control streams" (1 : Int) rawInfo.streams
  checkEq "the raw account info control consumers" (1 : Int) rawInfo.consumers
  checkEq "the raw account info control domain" (none : Option String) rawInfo.domain
  if rawInfo.api.level < 1 then
    throw s!"the raw account info control api.level: expected at least 1, \
      observed {rawInfo.api.level}"
  checkEq "the raw account info control api.errors" (0 : Nat) rawInfo.api.errors
  checkEq "the raw account info control api.inflight"
    (none : Option Nat) rawInfo.api.inflight

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_ADMIN_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_ADMIN_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_ADMIN_PORT")

/-- Run the live account-info scenario and return the process status.  A
connection or setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamAdmin.withClient port (fun tcp =>
      live (JetStreamAdmin.client tcp) tcp) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamAdminAD11Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD11Contract.run args)
