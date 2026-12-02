/-
  AD3: stream and consumer listings and names report the created objects, and
  a deleted object is gone from the same listings.

  Actor: a Lean application using the public
  `Nats.JetStream.Admin.Client` through this driver.
  Boundary: the public `listStreams`, `streamNames`, `listConsumers` and
  `consumerNames` results over the loopback JetStream broker, plus the public
  delete results that remove the fixtures.  The broker's own `CONSUMER.INFO`
  answer, read through the leaf request builder on the same connection, is the
  state observer for the deletion effect; the lifecycle actions stay the
  public administration client's.
  Given: a fresh broker with one named stream and one named consumer, seeded
  through the existing leaf stream and consumer create request builders and
  then confirmed through the leaf info request builders, so the fixture is
  known to exist before any listing is read.
  When: one listing invocation deletes the consumer, observes its absence at
  the broker, re-seeds and confirms it, reads both stream views and both
  consumer views, deletes the consumer again, reads the consumer views again,
  deletes the stream, and reads the stream views again.
  Then: after the first consumer delete the broker's leaf `CONSUMER.INFO`
  answers a recognized API not-found, so the consumer is gone.  After the
  re-seed, each membership predicate is true for the seeded object: the stream
  description list contains the stream whose `config.name` is `AD3_STREAM`,
  the stream name list contains that exact string, the consumer description
  list contains the entry whose `stream_name` and `name` are `AD3_STREAM` and
  `AD3_CONSUMER`, and the consumer name list contains that exact string.
  After the later consumer delete succeeds, the same consumer predicates are
  false.  After the stream delete succeeds, the same stream predicates are
  false.  No assertion infers membership from printed text.

  The first delete's typed result is retained rather than inspected first, so
  the broker state decides whether the deletion took effect.  A transport
  failure, an undecodable reply or an API error other than not-found is a
  setup failure rather than an assertion.

  The driver compares parsed typed constructors and their structured fields;
  a failed relation prints one `FAIL` line with the expected and observed
  values and exits 1.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client

open Lean
open Nats.JetStream

namespace JetStreamAdminAD3Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: stream and consumer lists and names report the created objects, and a deleted object is gone"

/-- The stream this scenario seeds and deletes. -/
private def streamName : String := "AD3_STREAM"

/-- The consumer this scenario seeds and deletes. -/
private def consumerName : String := "AD3_CONSUMER"

/-- The stream configuration the fixture seeds. -/
private def streamConfig : StreamConfig :=
  { name := streamName
    subjects := #["ad3.>"]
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

/-- The consumer configuration the fixture seeds.  It names the stream's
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
    filter_subject := some "ad3.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := Nats.Transport.TCP.ClientError

/-- An administration client over the example's TCP host. -/
private abbrev AdminClient := Nats.JetStream.Admin.Client TransportError

/-- Whether a list of stream configuration names contains the seeded stream's
exact name. -/
private def streamListed (names : Array String) : Bool :=
  names.any (fun name => name == streamName)

/-- Whether a stream name list contains the seeded stream's exact name. -/
private def streamNamed (names : Array String) : Bool :=
  names.any (fun name => name == streamName)

/-- Whether a consumer description list contains the seeded consumer, bound to
its stream name and its own name. -/
private def consumerListed (consumers : Array Api.Consumer.ConsumerInfo) : Bool :=
  consumers.any (fun info =>
    info.stream_name == streamName && info.name == consumerName)

/-- Whether a consumer name list contains the seeded consumer's exact name. -/
private def consumerNamed (names : Array String) : Bool :=
  names.any (fun name => name == consumerName)

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless the membership predicate is true. -/
private def checkPresent (label : String) (present : Bool) : ExceptT String IO Unit :=
  if present then
    pure ()
  else
    throw s!"{label}: expected the seeded object to be present, observed absent"

/-- Fail if the membership predicate is true. -/
private def checkAbsent (label : String) (present : Bool) : ExceptT String IO Unit :=
  if present then
    throw s!"{label}: expected the deleted object to be absent, observed present"
  else
    pure ()

/-- Why an administration operation produced no typed response, in words. -/
private def describeError : Nats.JetStream.Admin.Client.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Seed the fixture stream through the leaf stream-create request.  Setup
failure is the run's own failure rather than a membership assertion. -/
private def seedStream (tcp : Nats.Transport.TCP.Client) :
    IO (Except String Unit) := do
  match Api.Stream.CreateRequest.make? streamName streamConfig with
  | .error message => return .error s!"the fixture stream request was refused: {message}"
  | .ok request =>
    match ← Nats.Transport.TCP.Client.request tcp request.subject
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

/-- Seed the fixture consumer through the leaf consumer-create request. -/
private def seedConsumer (tcp : Nats.Transport.TCP.Client) :
    IO (Except String Unit) := do
  match Api.Consumer.CreateRequest.make? streamName consumerName streamName
      consumerConfig with
  | .error message => return .error s!"the fixture consumer request was refused: {message}"
  | .ok request =>
    match ← Nats.Transport.TCP.Client.request tcp request.subject
        (Api.Consumer.CreateRequest.body request).compress.toUTF8 with
    | .error error =>
      return .error s!"the fixture consumer request failed: {repr error}"
    | .ok (.error error) =>
      return .error s!"the fixture consumer request settled without an answer: {repr error}"
    | .ok (.ok message) =>
      match String.fromUTF8? message.payload.toByteArray with
      | none =>
        return .error s!"the fixture consumer reply is not UTF-8 text: {message.payload.size} bytes"
      | some text =>
        match Api.Consumer.CreateResult.ofJsonString? text with
        | .error message =>
          return .error s!"the fixture consumer reply did not decode: {message}"
        | .ok (.error error) =>
          return .error s!"the fixture consumer create was refused: {repr error}"
        | .ok (.ok response) =>
          if response.stream_name == streamName && response.name == consumerName then
            return .ok ()
          else
            return .error s!"the fixture consumer create described \
              {repr (response.stream_name, response.name)} instead of \
              {repr (streamName, consumerName)}"

/-- Confirm the fixture stream exists through the leaf stream-info request. -/
private def confirmStream (tcp : Nats.Transport.TCP.Client) :
    IO (Except String Unit) := do
  match Api.Stream.InfoRequest.make? streamName none with
  | .error message => return .error s!"the fixture stream info request was refused: {message}"
  | .ok request =>
    match ← Nats.Transport.TCP.Client.request tcp request.subject
        (Api.Stream.InfoRequest.body request).compress.toUTF8 with
    | .error error =>
      return .error s!"the fixture stream info request failed: {repr error}"
    | .ok (.error error) =>
      return .error s!"the fixture stream info request settled without an answer: {repr error}"
    | .ok (.ok message) =>
      match String.fromUTF8? message.payload.toByteArray with
      | none =>
        return .error s!"the fixture stream info reply is not UTF-8 text: {message.payload.size} bytes"
      | some text =>
        match Api.Stream.InfoResult.ofJsonString? text with
        | .error message =>
          return .error s!"the fixture stream info reply did not decode: {message}"
        | .ok (.error error) =>
          return .error s!"the fixture stream info was refused: {repr error}"
        | .ok (.ok response) =>
          if response.config.name == streamName then
            return .ok ()
          else
            return .error s!"the fixture stream info described {repr response.config.name} \
              instead of {repr streamName}"

/-- Confirm the fixture consumer exists through the leaf consumer-info
request. -/
private def confirmConsumer (tcp : Nats.Transport.TCP.Client) :
    IO (Except String Unit) := do
  match Api.Consumer.InfoRequest.make? streamName consumerName with
  | .error message => return .error s!"the fixture consumer info request was refused: {message}"
  | .ok request =>
    match ← Nats.Transport.TCP.Client.request tcp request.subject
        (Api.Consumer.InfoRequest.body request).compress.toUTF8 with
    | .error error =>
      return .error s!"the fixture consumer info request failed: {repr error}"
    | .ok (.error error) =>
      return .error s!"the fixture consumer info request settled without an answer: {repr error}"
    | .ok (.ok message) =>
      match String.fromUTF8? message.payload.toByteArray with
      | none =>
        return .error s!"the fixture consumer info reply is not UTF-8 text: {message.payload.size} bytes"
      | some text =>
        match Api.Consumer.InfoResult.ofJsonString? text with
        | .error message =>
          return .error s!"the fixture consumer info reply did not decode: {message}"
        | .ok (.error error) =>
          return .error s!"the fixture consumer info was refused: {repr error}"
        | .ok (.ok response) =>
          if response.stream_name == streamName && response.name == consumerName then
            return .ok ()
          else
            return .error s!"the fixture consumer info described \
              {repr (response.stream_name, response.name)} instead of \
              {repr (streamName, consumerName)}"

/-- Ask the broker for this scenario's consumer through the leaf
`CONSUMER.INFO` request.

A present `error` with the API's not-found status is the broker saying the
consumer does not exist, which is `none`.  A transport failure, a request that
settled without an answer, a reply that is not text or not the typed
description, and any other API error are setup failures: they do not prove
anything about the consumer's presence. -/
private def observeConsumer (tcp : Nats.Transport.TCP.Client) :
    ExceptT String IO (Option Api.Consumer.ConsumerInfo) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumerName with
    | .error message =>
      throw s!"the broker consumer info request was refused: {message}"
    | .ok request => pure request
  let message ←
    match ← Nats.Transport.TCP.Client.request tcp request.subject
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

/-- The scenario: confirm the fixtures, delete the consumer and observe its
absence at the broker, re-seed and confirm the consumer, read both stream and
both consumer views, delete the consumer again and re-read its views, delete
the stream and re-read its views. -/
private def exercise (client : AdminClient) (tcp : Nats.Transport.TCP.Client) :
    ExceptT String IO Unit := do
  -- Fixture setup, completed and confirmed before any administration effect.
  let _ ← seedStream tcp
  let _ ← seedConsumer tcp
  let _ ← confirmStream tcp
  let _ ← confirmConsumer tcp

  -- The delete: its typed result is retained, not inspected, so the broker
  -- state is what decides whether the deletion took effect.
  let deleteResult ←
    Nats.JetStream.Admin.Client.deleteConsumer client streamName consumerName

  -- The broker-state assertion: the deleted consumer must be gone.
  match ← observeConsumer tcp with
  | none => pure ()
  | some response =>
    throw s!"the broker's consumer after the delete: expected the consumer \
      {repr consumerName} on stream {repr streamName} to be absent, observed \
      the broker still describes {repr (response.stream_name, response.name)}"

  -- The delete's typed response, checked only after the broker state.
  let deleted ←
    match deleteResult with
    | .ok response => pure response
    | .error error =>
      throw s!"the consumer delete before the listing failed: {describeError error}"
  checkEq "the consumer delete's success flag before the listing"
    true deleted.success

  -- Re-seed and confirm the consumer for the affirmative listing controls.
  let _ ← seedConsumer tcp
  let _ ← confirmConsumer tcp

  -- The affirmative controls: the same predicates used after deletion are
  -- true for the seeded objects now.
  let streams ←
    match ← Nats.JetStream.Admin.Client.listStreams client with
    | .ok response => pure response
    | .error error => throw s!"the stream listing failed: {describeError error}"
  checkPresent "the stream listing contains the seeded stream"
    (streamListed (streams.map (fun info => info.config.name)))

  let streamNames ←
    match ← Nats.JetStream.Admin.Client.streamNames client with
    | .ok response => pure response
    | .error error => throw s!"the stream names failed: {describeError error}"
  checkPresent "the stream names contain the seeded stream" (streamNamed streamNames)

  let consumers ←
    match ← Nats.JetStream.Admin.Client.listConsumers client streamName with
    | .ok response => pure response
    | .error error => throw s!"the consumer listing failed: {describeError error}"
  checkPresent "the consumer listing contains the seeded consumer"
    (consumerListed consumers)

  let consumerNames ←
    match ← Nats.JetStream.Admin.Client.consumerNames client streamName with
    | .ok response => pure response
    | .error error => throw s!"the consumer names failed: {describeError error}"
  checkPresent "the consumer names contain the seeded consumer"
    (consumerNamed consumerNames)

  -- Delete the consumer and re-read the same consumer views.
  match ← Nats.JetStream.Admin.Client.deleteConsumer client streamName consumerName with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw "the consumer delete's success flag: expected true, observed false"
  | .error error => throw s!"the consumer delete failed: {describeError error}"

  let consumersAfter ←
    match ← Nats.JetStream.Admin.Client.listConsumers client streamName with
    | .ok response => pure response
    | .error error => throw s!"the consumer listing after the delete failed: {describeError error}"
  checkAbsent "the consumer listing after the delete" (consumerListed consumersAfter)

  let consumerNamesAfter ←
    match ← Nats.JetStream.Admin.Client.consumerNames client streamName with
    | .ok response => pure response
    | .error error => throw s!"the consumer names after the delete failed: {describeError error}"
  checkAbsent "the consumer names after the delete" (consumerNamed consumerNamesAfter)

  -- Delete the stream and re-read the same stream views.
  match ← Nats.JetStream.Admin.Client.deleteStream client streamName with
  | .ok response =>
    if response.success then
      pure ()
    else
      throw "the stream delete's success flag: expected true, observed false"
  | .error error => throw s!"the stream delete failed: {describeError error}"

  let streamsAfter ←
    match ← Nats.JetStream.Admin.Client.listStreams client with
    | .ok response => pure response
    | .error error => throw s!"the stream listing after the delete failed: {describeError error}"
  checkAbsent "the stream listing after the delete"
    (streamListed (streamsAfter.map (fun info => info.config.name)))

  let streamNamesAfter ←
    match ← Nats.JetStream.Admin.Client.streamNames client with
    | .ok response => pure response
    | .error error => throw s!"the stream names after the delete failed: {describeError error}"
  checkAbsent "the stream names after the delete" (streamNamed streamNamesAfter)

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

end JetStreamAdminAD3Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 := JetStreamAdminAD3Contract.run args
