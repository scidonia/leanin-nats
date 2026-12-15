/-
  AD1: a stream is created, inspected, updated and deleted through the
  transport-neutral administration client.

  Actor: a Lean application using the public
  `Nats.JetStream.Admin.Client` through this driver.
  Boundary: the public stream administration operations over the loopback
  JetStream broker.  The broker's own `STREAM.INFO` answer, read through the
  leaf request builder on the same connection, is the state observer; the
  lifecycle actions stay the public administration client's.
  Given: a fresh broker and one stream configuration whose name is
  `AD1_STREAM` and whose subjects match that name; the update changes
  `max_msgs` and keeps the name.
  When: one lifecycle invocation creates the stream, inspects it, updates it,
  inspects it again, and deletes it, in that order over the same client.
  Then: after the create, the broker's leaf `STREAM.INFO` reports
  `AD1_STREAM` with the submitted `max_msgs`; the create response's
  configuration names `AD1_STREAM` with the submitted limits; the info
  responses report the same name; the update response reports the submitted
  `max_msgs` while keeping the name; the post-update info reports the updated
  value; and the delete response reports success.

  The create's typed result is retained rather than inspected first, so the
  broker state decides the outcome.  A recognized API not-found from the state
  observer proves the stream absent; a transport failure, an undecodable reply
  or any other API error is a setup failure rather than an assertion.

  The driver compares parsed typed constructors and their structured fields;
  it never searches printed text for tokens.  A failed relation prints one
  `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client

open Nats.JetStream

namespace JetStreamAdminAD1Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: a stream is created, inspected, updated and deleted through the administration client"

/-- The stream this scenario creates and deletes. -/
private def streamName : String := "AD1_STREAM"

/-- The stream configuration the scenario submits to create. -/
private def initialConfig : StreamConfig :=
  { name := streamName
    subjects := #["ad1.>"]
    retention := .limits
    storage := .file
    max_consumers := -1
    max_msgs := 100
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .old
    num_replicas := 1
    no_ack := false
    duplicate_window := 0 }

/-- The configuration the scenario updates to: the same stream with one
modeled limit changed. -/
private def updatedConfig : StreamConfig :=
  { initialConfig with max_msgs := 50 }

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

/-- Ask the broker for this scenario's stream through the leaf `STREAM.INFO`
request.

A present `error` with the API's not-found status is the broker saying the
stream does not exist, which is `none`.  A transport failure, a request that
settled without an answer, a reply that is not text or not the typed
description, and any other API error are setup failures: they do not prove
anything about the stream's presence. -/
private def observeStream (tcp : TransportBridge.Client) :
    ExceptT String IO (Option Api.Stream.StreamInfoResponse) := do
  let request ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .error message =>
      throw s!"the broker stream info request was refused: {message}"
    | .ok request => pure request
  let message ←
    match ← TransportBridge.Client.request tcp request.subject
        (Api.Stream.InfoRequest.body request).compress.toUTF8 with
    | .error error =>
      throw s!"the broker stream info request failed: {repr error}"
    | .ok (.error error) =>
      throw s!"the broker stream info request settled without an answer: {repr error}"
    | .ok (.ok message) => pure message
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      throw s!"the broker stream info reply is not UTF-8 text: {message.payload.size} bytes"
    | some text => pure text
  match Api.Stream.InfoResult.ofJsonString? text with
  | .error message =>
    throw s!"the broker stream info reply did not decode: {message}"
  | .ok (.error apiError) =>
    if apiError.code == 404 then
      pure none
    else
      throw s!"the broker stream info request was refused: {repr apiError}"
  | .ok (.ok response) => pure (some response)

/-- Assert that the broker reports this scenario's stream, and return its
description.  A recognized API not-found is the observable absence. -/
private def requireStreamPresent (tcp : TransportBridge.Client) (label : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  match ← observeStream tcp with
  | some response => pure response
  | none =>
    throw s!"{label}: expected the stream {repr streamName} to be present, \
      observed a recognized API not-found"

/-- The scenario: one create, info, update, info and delete, in that order,
through the same public client. -/
private def exercise (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  -- The create: its typed result is retained, not inspected, so the broker
  -- state is what decides whether the create took effect.
  let createResult ←
    Nats.JetStream.Admin.Client.createStream client initialConfig

  -- The broker-state assertion: the created stream must be observable at the
  -- broker with the submitted configuration.
  let observed ← requireStreamPresent tcp "the broker's stream after the create"
  checkEq "the broker's stream name after the create"
    streamName observed.config.name
  checkEq "the broker's stream max_msgs after the create"
    initialConfig.max_msgs observed.config.max_msgs

  -- The create's typed response, checked only after the broker state.
  let created ←
    match createResult with
    | .ok response => pure response
    | .error error => throw s!"the stream create failed: {describeError error}"
  checkEq "the created stream's name" streamName created.config.name
  checkEq "the created stream's max_msgs"
    initialConfig.max_msgs created.config.max_msgs

  -- The first inspection: the same name and submitted limit.
  let firstInfo ←
    match ← Nats.JetStream.Admin.Client.infoStream client streamName with
    | .ok response => pure response
    | .error error => throw s!"the stream info before the update failed: {describeError error}"
  checkEq "the stream info's name" streamName firstInfo.config.name
  checkEq "the stream info's max_msgs"
    initialConfig.max_msgs firstInfo.config.max_msgs

  -- The update: the submitted configuration is what the server reports.
  let updated ←
    match ← Nats.JetStream.Admin.Client.updateStream client updatedConfig with
    | .ok response => pure response
    | .error error => throw s!"the stream update failed: {describeError error}"
  checkEq "the updated stream's name" streamName updated.config.name
  checkEq "the updated stream's max_msgs"
    updatedConfig.max_msgs updated.config.max_msgs

  -- The second inspection: the updated limit persisted under the same name.
  let secondInfo ←
    match ← Nats.JetStream.Admin.Client.infoStream client streamName with
    | .ok response => pure response
    | .error error => throw s!"the stream info after the update failed: {describeError error}"
  checkEq "the stream info's name after the update"
    streamName secondInfo.config.name
  checkEq "the stream info's max_msgs after the update"
    updatedConfig.max_msgs secondInfo.config.max_msgs

  -- The delete: the broker reports the stream deleted.
  match ← Nats.JetStream.Admin.Client.deleteStream client streamName with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw "the stream delete's success flag: expected true, observed false"
  | .error error => throw s!"the stream delete failed: {describeError error}"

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

/-- Run the scenario once and return the process status.  A connection or
setup failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← JetStreamAdmin.withClient port (fun tcp =>
      exercise (JetStreamAdmin.client tcp) tcp) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamAdminAD1Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD1Contract.run args)
