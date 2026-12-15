/-
  JO6: a sealed bucket refuses a later object put with the server's typed
  sealed-stream error and stores nothing.

  Actor: a caller running this driver through the public
  `Nats.JetStream.Object.Client` API (`createBucket`, `put`, `seal`,
  `bucketStatus`, `deleteBucket`) and the `JetStreamObjectTcp` LeanIn adapter.
  Boundary: one real LeanIn transport to the isolated `nats-server` JetStream
  process the fixture harness starts; every creation, publication, update and
  status read travels that one transport.  No fake or in-process broker is
  involved.
  Given: an empty temporary store and bucket `jo6`; the control object
  `jo6-control`, whose deterministic 64-byte payload is one chunk and whose
  stored metadata is visible in the bucket's status; and the different object
  `jo6-refused`, with its own deterministic payload, which is not stored yet.
  When: the caller creates the bucket, stores the control object, confirms the
  control's stored message count and last sequence through `bucketStatus`,
  seals the bucket through public `seal`, reads the status again, puts
  `jo6-refused`, and reads the status once more.
  Then: the control's stored state establishes that the status reading reports
  stored messages, so the later comparison is a live detector; the seal reports
  success; the second put is exactly a typed `Error.api` whose `ApiError` has
  `code = 400` and `err_code = some 10109`; and the post-put status has the
  same message count and the same `last_seq` as the pre-put status.  The
  assertion set is evaluated to the end even when the typed-refusal assertion
  fails, so a cut that makes the put succeed also shows the stored-message
  difference.

  No assertion reads printed output; the `PASS`/`FAIL` lines report the result
  and nothing more.
-/
import Lean.Data.Json
import TransportBridge
import Nats.JetStream.Object.Client
import Nats.JetStream.Object.Chunk
import Nats.JetStream.Api.Stream
import JetStreamObjectTcp

namespace JetStreamObjectSealContract

open Lean

private abbrev Transport := TransportBridge.Client
private abbrev ObjectClient := Nats.JetStream.Object.Client
private abbrev StreamInfoResponse := Nats.JetStream.Api.Stream.StreamInfoResponse
private abbrev ApiError := Nats.JetStream.ApiError

/-- The requirement this scenario states. -/
private def checkName : String :=
  "jetstream object: a sealed bucket refuses a later put with the server's 400/10109 error and stores no message"

/-- The bucket the scenario addresses. -/
private def bucket : String := "jo6"

/-- The control object stored before sealing. -/
private def controlName : String := "jo6-control"

/-- The object whose put the sealed bucket must refuse. -/
private def refusedName : String := "jo6-refused"

/-- The control payload: 64 bytes, the byte at index `i` is
`(11 * i + 2) % 256`. -/
private def controlPayload : ByteArray :=
  ByteArray.mk <| ((List.range 64).toArray.map fun index =>
    UInt8.ofNat ((11 * index + 2) % 256))

/-- The refused payload: 80 bytes, the byte at index `i` is
`(13 * i + 9) % 256`. -/
private def refusedPayload : ByteArray :=
  ByteArray.mk <| ((List.range 80).toArray.map fun index =>
    UInt8.ofNat ((13 * index + 9) % 256))

/-- The control's stored messages: its one chunk and its metadata. -/
private def controlMessages : Nat := Nats.JetStream.Object.chunkCount controlPayload + 1

/-! ## Reporting -/

/-- Refuse with the assertion and what was observed. -/
private def fail {α : Type} (assertion observed : String) : IO α :=
  throw (IO.userError s!"{assertion}\n      observed: {observed}")

/-- Record a failed assertion without stopping the remaining ones. -/
private def record (failures : IO.Ref (Array String))
    (assertion observed : String) : IO Unit :=
  failures.modify fun current => current.push s!"{assertion}\n      observed: {observed}"

/-- Record an equality assertion, reporting both operands when they differ. -/
private def expectEq {α : Type} [BEq α] [Repr α]
    (failures : IO.Ref (Array String)) (assertion : String)
    (expected observed : α) : IO Unit :=
  if expected == observed then
    pure ()
  else
    record failures assertion s!"expected {repr expected}, observed {repr observed}"

/-- A JetStream API error's status pair and description. -/
private def apiErrorText (error : ApiError) : String :=
  let code :=
    match error.err_code with
    | some errCode => s!"{error.code}/{errCode}"
    | none => toString error.code
  match error.description with
  | some description => s!"{code}: {description}"
  | none => code

/-- Create a bucket or fail the step that depends on it. -/
private def createBucket (client : ObjectClient) (assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.createBucket client with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok () => pure ()

/-- Store an object or fail the step that depends on it. -/
private def put (client : ObjectClient) (name : String) (data : ByteArray)
    (assertion : String) : IO Unit := do
  match ← Nats.JetStream.Object.Client.put client name data with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok _ => pure ()

/-- Read the bucket status or fail the step that depends on it. -/
private def status (client : ObjectClient) (assertion : String) :
    IO StreamInfoResponse := do
  match ← Nats.JetStream.Object.Client.bucketStatus client with
  | .error error => fail assertion (Nats.JetStream.Object.Client.Error.message error)
  | .ok status => pure status

/-- Delete a bucket, keeping a setup or cleanup failure from hiding the
assertion it follows. -/
private def deleteQuietly (client : ObjectClient) : IO Unit := do
  let _ ← Nats.JetStream.Object.Client.deleteBucket client
  pure ()

/-- A caller's object client for the bucket over the started transport. -/
private def clientFor (transport : Transport) : IO ObjectClient := do
  match ← JetStreamObjectTcp.clientFor transport bucket with
  | .ok client => pure client
  | .error error =>
    fail "the object client is created for the bucket"
      (Nats.JetStream.Object.Client.Error.message error)

/-! ## The scenario -/

/-- The typed sealed-stream refusal the second put must report. -/
private def checkRefusal (failures : IO.Ref (Array String))
    (result : Except Nats.JetStream.Object.Client.Error Nats.JetStream.Object.Meta) : IO Unit :=
  match result with
  | .ok _ =>
    record failures
      "a put into a sealed bucket is refused with the server's 400/10109"
      "the put succeeded"
  | .error (.api _ apiError) =>
    if apiError.code == 400 && apiError.err_code == some (10109 : UInt16) then
      pure ()
    else
      record failures
        "a put into a sealed bucket is refused with the server's 400/10109"
        (apiErrorText apiError)
  | .error error =>
    record failures
      "a put into a sealed bucket is refused with the server's 400/10109"
      (Nats.JetStream.Object.Client.Error.message error)

/-- Run the seal sequence once against the started transport. -/
private def exercise (transport : Transport) : IO Unit := do
  let client ← clientFor transport
  try
    createBucket client "the bucket is created"

    -- The control object establishes that a status read reports stored
    -- messages, so the post-put comparison detects a stored message.
    put client controlName controlPayload "the control object is stored"
    let controlStatus ← status client "the status after the control object is read"
    let failures ← IO.mkRef #[]
    expectEq failures
      "the stored control object is visible in the bucket's message count"
      controlMessages controlStatus.state.messages
    expectEq failures
      "the stored control object is the bucket's last stored message"
      controlMessages controlStatus.state.last_seq

    match ← Nats.JetStream.Object.Client.seal client with
    | .error error => fail "the bucket is sealed" (Nats.JetStream.Object.Client.Error.message error)
    | .ok _ => pure ()
    let sealedStatus ← status client "the status after sealing is read"
    let putResult ← Nats.JetStream.Object.Client.put client refusedName refusedPayload
    let finalStatus ← status client "the status after the refused put is read"

    -- Evaluate every post-put relation even when the first fails, so a cut
    -- that lets the put succeed also shows the stored-message difference.
    expectEq failures
      "the sealed bucket still stores the control object's messages"
      controlMessages sealedStatus.state.messages
    checkRefusal failures putResult
    expectEq failures
      "the refused put stores no message"
      sealedStatus.state.messages finalStatus.state.messages
    expectEq failures
      "the refused put does not advance the bucket's last sequence"
      sealedStatus.state.last_seq finalStatus.state.last_seq

    let failed ← failures.get
    if !failed.isEmpty then
      throw (IO.userError (String.intercalate "\n      " failed.toList))
  finally
    deleteQuietly client

/-! ## Entry point -/

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_OBJECT_PORT`. -/
private def portOf : Option String → Option UInt16
  | some text => text.toNat?.map fun value => value.toUInt16
  | none => none

private def brokerPort (args : List String) : IO UInt16 := do
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_OBJECT_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set \
          NATS_JETSTREAM_OBJECT_PORT")

/-- Start the one transport the driver uses. -/
private def startTransport (port : UInt16) : IO Transport := do
  match ← TransportBridge.start
      { host := "127.0.0.1", port := port
        inboxId := "contracts-jetstream-object-seal" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the transport could not start: {error}")

private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  try
    let transport ← startTransport port
    try
      exercise transport
      IO.println s!"PASS  {checkName}"
      return 0
    finally
      let _ ← TransportBridge.Client.close transport
  catch error =>
    IO.println s!"FAIL  {checkName}\n      {error}"
    return 1

end JetStreamObjectSealContract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamObjectSealContract.run args)
