/-
  AD2: a consumer is created, inspected and deleted through the
  transport-neutral administration client.

  Actor: a Lean application using the public
  `Nats.JetStream.Admin.Client` through this driver.
  Boundary: the public consumer administration operations over the loopback
  JetStream broker.  The broker's own `CONSUMER.INFO` answer, read through the
  leaf request builder on the same connection, is the state observer; the
  lifecycle actions stay the public administration client's.
  Given: a fresh broker, the `AD2_STREAM` stream seeded through the leaf stream
  request builder, and one consumer configuration that names `AD2_CONSUMER` on
  that stream.  The configuration has no delivery subject, so the consumer is
  pull-based and nothing is published, subscribed or delivered.
  When: one lifecycle invocation seeds the stream, then creates the consumer,
  inspects it and deletes it, in that order over the same client.
  Then: after the create, the broker's leaf `CONSUMER.INFO` reports a
  description binding `stream_name` to `AD2_STREAM` and `name` to
  `AD2_CONSUMER`; the create response binds the same two names; the info
  response binds the same two names; and the delete response reports success.

  The create's typed result is retained rather than inspected first, so the
  broker state decides the outcome.  A recognized API not-found from the state
  observer proves the consumer absent; a transport failure, an undecodable
  reply or any other API error is a setup failure rather than an assertion.

  The driver compares parsed typed constructors and their structured fields;
  it never searches printed text for tokens.  A failed relation prints one
  `FAIL` line with the expected and observed values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client

open Lean
open Nats.JetStream

namespace JetStreamAdminAD2Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: a consumer is created, inspected and deleted through the administration client"

/-- The stream the scenario's consumer belongs to. -/
private def streamName : String := "AD2_STREAM"

/-- The consumer this scenario creates, inspects and deletes. -/
private def consumerName : String := "AD2_CONSUMER"

/-- The stream configuration seeded before the consumer lifecycle. -/
private def streamConfig : StreamConfig :=
  { name := streamName
    subjects := #["ad2.>"]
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

/-- The consumer configuration the scenario submits.  It names the subject's
consumer in both name members and carries no delivery subject, so the consumer
is pull-based. -/
private def consumerConfig : ConsumerConfig :=
  { name := some consumerName
    durable_name := some consumerName
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "ad2.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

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

/-- Seed the scenario's stream through the leaf stream-create request.

This is fixture setup, not a caller operation: a transport failure, a request
without an answer, a reply that does not decode, or a refusal is the run's own
failure rather than an assertion the scenario makes.  The stream is created
over the same connection the administration client uses. -/
private def seedStream (tcp : TransportBridge.Client) :
    IO (Except String Unit) := do
  match Api.Stream.CreateRequest.make? streamName streamConfig with
  | .error message => return .error s!"the fixture stream request was refused: {message}"
  | .ok request =>
    match ← TransportBridge.Client.request tcp request.subject
        (Api.Stream.CreateRequest.body request).compress.toUTF8 with
    | .error error =>
      return .error s!"the fixture stream request failed: {repr error}"
    | .ok (.error error) =>
      return .error s!"the fixture stream request settled without an answer: {repr error}"
    | .ok (.ok message) =>
      match String.fromUTF8? message.payload.toByteArray with
      | none =>
        return .error s!"the fixture stream reply is not UTF-8 text: {message.payload.size} bytes"
      | some text =>
        match Api.Stream.CreateResult.ofJsonString? text with
        | .error message =>
          return .error s!"the fixture stream reply did not decode: {message}"
        | .ok (.error error) =>
          return .error s!"the fixture stream create was refused: {repr error}"
        | .ok (.ok response) =>
          if response.config.name == streamName then
            return .ok ()
          else
            return .error s!"the fixture stream create described {repr response.config.name} \
              instead of {repr streamName}"

/-- Ask the broker for this scenario's consumer through the leaf
`CONSUMER.INFO` request.

A present `error` with the API's not-found status is the broker saying the
consumer does not exist, which is `none`.  A transport failure, a request that
settled without an answer, a reply that is not text or not the typed
description, and any other API error are setup failures: they do not prove
anything about the consumer's presence. -/
private def observeConsumer (tcp : TransportBridge.Client) :
    ExceptT String IO (Option Api.Consumer.ConsumerInfo) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumerName with
    | .error message =>
      throw s!"the broker consumer info request was refused: {message}"
    | .ok request => pure request
  let message ←
    match ← TransportBridge.Client.request tcp request.subject
        (Api.Consumer.InfoRequest.body request).compress.toUTF8 with
    | .error error =>
      throw s!"the broker consumer info request failed: {repr error}"
    | .ok (.error error) =>
      throw s!"the broker consumer info request settled without an answer: {repr error}"
    | .ok (.ok message) => pure message
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      throw s!"the broker consumer info reply is not UTF-8 text: {message.payload.size} bytes"
    | some text => pure text
  match Api.Consumer.InfoResult.ofJsonString? text with
  | .error message =>
    throw s!"the broker consumer info reply did not decode: {message}"
  | .ok (.error apiError) =>
    if apiError.code == 404 then
      pure none
    else
      throw s!"the broker consumer info request was refused: {repr apiError}"
  | .ok (.ok response) => pure (some response)

/-- Assert that the broker reports this scenario's consumer, and return its
description.  A recognized API not-found is the observable absence. -/
private def requireConsumerPresent (tcp : TransportBridge.Client) (label : String) :
    ExceptT String IO Api.Consumer.ConsumerInfo := do
  match ← observeConsumer tcp with
  | some response => pure response
  | none =>
    throw s!"{label}: expected the consumer {repr consumerName} on stream \
      {repr streamName} to be present, observed a recognized API not-found"

/-- The scenario: seed the stream, then one consumer create, info and delete,
in that order, through the same public client. -/
private def exercise (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let _ ← seedStream tcp

  -- The create: its typed result is retained, not inspected, so the broker
  -- state is what decides whether the create took effect.
  let createResult ←
    Nats.JetStream.Admin.Client.createConsumer client streamName consumerName
      consumerConfig

  -- The broker-state assertion: the created consumer must be observable at
  -- the broker under both names.
  let observed ← requireConsumerPresent tcp "the broker's consumer after the create"
  checkEq "the broker's consumer stream_name after the create"
    streamName observed.stream_name
  checkEq "the broker's consumer name after the create"
    consumerName observed.name

  -- The create's typed response, checked only after the broker state.
  let created ←
    match createResult with
    | .ok response => pure response
    | .error error => throw s!"the consumer create failed: {describeError error}"
  checkEq "the created consumer's stream_name" streamName created.stream_name
  checkEq "the created consumer's name" consumerName created.name

  -- The inspection: the same two names.
  let info ←
    match ← Nats.JetStream.Admin.Client.infoConsumer client streamName consumerName with
    | .ok response => pure response
    | .error error => throw s!"the consumer info failed: {describeError error}"
  checkEq "the consumer info's stream_name" streamName info.stream_name
  checkEq "the consumer info's name" consumerName info.name

  -- The delete: the broker reports the consumer deleted.
  match ← Nats.JetStream.Admin.Client.deleteConsumer client streamName consumerName with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw "the consumer delete's success flag: expected true, observed false"
  | .error error => throw s!"the consumer delete failed: {describeError error}"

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

end JetStreamAdminAD2Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD2Contract.run args)
