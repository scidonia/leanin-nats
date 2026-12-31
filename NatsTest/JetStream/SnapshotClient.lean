/-
  Checks for the transport-neutral snapshot and restore client in
  `Nats.JetStream.Snapshot`.

  Every check drives the public `snapshotStream` or `restoreStream` over a
  deterministic fake `Snapshot.Host String` that records every host call in
  order — subscribe, request, publish, bounded receive and unsubscribe — and
  answers scripted request results, arrivals and failures.  The tests bind the
  exact call order, request subjects under the default, domain and remapped
  `ApiPrefix`, request bodies, client deadline, acknowledgement subject and
  empty payload, reply-less trailing chunk, terminal success variants, protocol
  statuses, malformed responses and chunks, server API errors, incomplete
  versus malformed versus transport versus request failures, exactly-once
  subscription release and release-failure precedence, restore stop-on-failure
  with no remaining chunk or terminator, and the received and accepted chunk
  and byte counts.  A control check also confirms the existing
  `Nats.JetStream.Api.Stream` subject builder and `Nats.JetStream.Admin.Client`
  purge operation still work beside the new module.
-/
import Nats.JetStream.Snapshot
import Nats.JetStream.Admin.Client
import Nats.Subscription
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.JetStream.SnapshotClient

open NatsTest
open Lean
open Nats
open Nats.Wire
open Nats.JetStream
open Nats.JetStream.Api.Stream
open Nats.JetStream.Snapshot

/-! ## Fixtures -/

/-- The configuration a snapshot response reports and a restore request
carries. -/
private def ordersConfig : StreamConfig :=
  { name := "ORDERS"
    subjects := #["orders.>"]
    retention := .limits
    storage := .file
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .old
    num_replicas := 1
    no_ack := false
    duplicate_window := 120000000000 }

/-- The state a snapshot direct response reports. -/
private def snapshotState : StreamState :=
  { messages := 7
    bytes := 123
    first_seq := 2
    last_seq := 8
    consumer_count := 1
    first_ts := "2026-11-29T10:00:02Z"
    last_ts := "2026-11-29T10:00:08Z" }

/-- The state a restore direct response and final response report. -/
private def restoredState : StreamState :=
  { messages := 2
    bytes := 8
    first_seq := 1
    last_seq := 2
    consumer_count := 0
    first_ts := "2026-11-29T10:05:01Z"
    last_ts := "2026-11-29T10:05:02Z" }

/-- The snapshot success `type`. -/
private def snapshotType : String :=
  "io.nats.jetstream.api.v1.stream_snapshot_response"

/-- The restore success `type`. -/
private def restoreType : String :=
  "io.nats.jetstream.api.v1.stream_restore_response"

/-- The stream-create success `type`. -/
private def createType : String :=
  "io.nats.jetstream.api.v1.stream_create_response"

/-- A server-shaped snapshot direct response. -/
private def snapshotDirectJson : String :=
  "{\"type\":\"" ++ snapshotType ++ "\",\"config\":" ++
    (StreamConfig.toJson ordersConfig).compress ++
    ",\"state\":" ++ (StreamState.toJson snapshotState).compress ++ "}"

/-- A server-shaped restore direct response naming `deliverSubject`. -/
private def restoreDirectJson (deliverSubject : String) : String :=
  "{\"type\":\"" ++ restoreType ++ "\",\"deliver_subject\":\"" ++
    deliverSubject ++ "\"}"

/-- A server-shaped stream-create success response. -/
private def createSuccessJson : String :=
  "{\"type\":\"" ++ createType ++ "\",\"config\":" ++
    (StreamConfig.toJson ordersConfig).compress ++
    ",\"created\":\"2026-11-29T10:05:00Z\",\"state\":" ++
    (StreamState.toJson restoredState).compress ++
    ",\"ts\":\"2026-11-29T10:05:01Z\",\"did_create\":true}"

/-- The decoded stream-create response the success fixture carries. -/
private def expectedCreateResponse : StreamCreateResponse :=
  { config := ordersConfig
    created := "2026-11-29T10:05:00Z"
    state := restoredState
    ts := "2026-11-29T10:05:01Z"
    did_create := true }

/-- A snapshot error envelope carrying `error`. -/
private def snapshotErrorJson (error : ApiError) : String :=
  "{\"type\":\"" ++ snapshotType ++ "\",\"error\":" ++
    (Lean.toJson error).compress ++ "}"

/-- A restore error envelope carrying `error`. -/
private def restoreErrorJson (error : ApiError) : String :=
  "{\"type\":\"" ++ restoreType ++ "\",\"error\":" ++
    (Lean.toJson error).compress ++ "}"

/-- A stream-create error envelope carrying `error`. -/
private def createErrorJson (error : ApiError) : String :=
  "{\"type\":\"" ++ createType ++ "\",\"error\":" ++
    (Lean.toJson error).compress ++ "}"

/-- A generic pre-dispatch error envelope carrying `error`. -/
private def systemErrorJson (error : ApiError) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.system_response\",\"error\":" ++
    (Lean.toJson error).compress ++ "}"

private def streamNotFound : ApiError :=
  { code := 404, err_code := some 10059, description := some "stream not found" }

private def streamExists : ApiError :=
  { code := 400, err_code := some 10058
    description := some "stream name already in use with a different configuration" }

private def restoreFailed : ApiError :=
  { code := 500, err_code := some 10055, description := some "stream restore failed" }

private def noResponders : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-! ## Messages and headers -/

/-- A message carrying `payload` as its bytes. -/
private def messagePayload (payload : ByteArray) : Nats.Msg :=
  { subject := viewOfString "inbox", payload := viewOfBytes payload }

/-- A reply message carrying `text` as its payload. -/
private def replyText (text : String) : Nats.Msg :=
  messagePayload text.toUTF8

/-- A header block carrying a status code and description. -/
private def statusBlock (code : Nat) (description : String := "") :
    Nats.Headers.HeaderBlock :=
  { status := some { code := code, description := viewOfString description } }

/-- A header block carrying a status whose description bytes are given
verbatim. -/
private def statusBytesBlock (code : Nat) (description : ByteArray) :
    Nats.Headers.HeaderBlock :=
  { status := some { code := code, description := viewOfBytes description } }

/-- A header block with a field and no status line. -/
private def fieldsOnlyBlock : Nats.Headers.HeaderBlock :=
  { fields := [(viewOfString "Nats-Test", viewOfString "1")] }

/-- A delivery message carrying `payload`, an optional UTF-8 reply subject and
an optional header block. -/
private def messageWith (payload : ByteArray)
    (reply : Option String := none)
    (headers : Option Nats.Headers.HeaderBlock := none) : Nats.Msg :=
  { subject := viewOfString "orders.snap"
    reply := reply.map viewOfString
    headers := headers
    payload := viewOfBytes payload }

/-- A delivery message carrying raw reply-subject bytes. -/
private def messageWithRawReply (payload : ByteArray) (reply : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) : Nats.Msg :=
  { subject := viewOfString "orders.snap"
    reply := some (viewOfBytes reply)
    headers := headers
    payload := viewOfBytes payload }

/-- An empty terminal message with an optional header block. -/
private def terminal (headers : Option Nats.Headers.HeaderBlock := none) :
    Nats.Msg :=
  messageWith ByteArray.empty (headers := headers)

/-! ## Recording fake host -/

/-- One host call, recorded in the order it was made. -/
private inductive Event where
  | subscribe (subject : String)
  | request (exchange : Exchange)
  | publish (subject : String) (payload : ByteArray)
  | nextWithin (timeoutMs : Nat)
  | unsubscribe
  deriving Repr, DecidableEq, BEq

/-- One scripted answer to a host request. -/
private inductive RequestAnswer where
  | transport (error : String)
  | result (result : Nats.RequestResult)

/-- One scripted answer to a bounded receive. -/
private inductive NextAnswer where
  | transport (error : String)
  | arrival (arrival : Arrival)

/-- A deterministic recording fake host: request answers and arrivals are
popped from their scripts, every call is recorded, and publish, subscribe and
unsubscribe failures are configured up front. -/
private structure Fake where
  events : IO.Ref (List Event)
  requests : IO.Ref (List RequestAnswer)
  arrivals : IO.Ref (List NextAnswer)
  publishError : Option String := none
  subscribeError : Option String := none
  unsubscribeResult : Except String Unit := .ok ()

namespace Fake

/-- Create a fake host with the given scripts and configured failures. -/
private def create
    (requests : List RequestAnswer := [])
    (arrivals : List NextAnswer := [])
    (publishError : Option String := none)
    (subscribeError : Option String := none)
    (unsubscribeResult : Except String Unit := .ok ()) :
    IO Fake := do
  let events ← IO.mkRef ([] : List Event)
  let requestsRef ← IO.mkRef requests
  let arrivalsRef ← IO.mkRef arrivals
  pure
    { events := events
      requests := requestsRef
      arrivals := arrivalsRef
      publishError := publishError
      subscribeError := subscribeError
      unsubscribeResult := unsubscribeResult }

/-- The transport host the client exercises. -/
private def host (fake : Fake) : Host String :=
  { request := fun exchange => do
      fake.events.modify (fun recorded => recorded ++ [.request exchange])
      let answers ← fake.requests.get
      match answers with
      | [] => return .error "no scripted request answer"
      | answer :: rest =>
        fake.requests.set rest
        match answer with
        | .transport error => return .error error
        | .result result => return .ok result
    publish := fun subject payload => do
      fake.events.modify (fun recorded => recorded ++ [.publish subject payload])
      match fake.publishError with
      | some error => return .error error
      | none => return .ok ()
    subscribe := fun subject => do
      fake.events.modify (fun recorded => recorded ++ [.subscribe subject])
      match fake.subscribeError with
      | some error => return .error error
      | none =>
        let subscription : Subscription String :=
          { nextWithin := fun timeoutMs => do
              fake.events.modify (fun recorded => recorded ++ [.nextWithin timeoutMs])
              let arrivals ← fake.arrivals.get
              match arrivals with
              | [] => return .error "no scripted arrival"
              | answer :: rest =>
                fake.arrivals.set rest
                match answer with
                | .transport error => return .error error
                | .arrival arrival => return .ok arrival
            unsubscribe := do
              fake.events.modify (fun recorded => recorded ++ [.unsubscribe])
              match fake.unsubscribeResult with
              | .error error => return .error error
              | .ok () => return .ok () }
        return .ok subscription }

end Fake

/-- Run `snapshotStream` over `fake` and return its outcome and recorded host
calls. -/
private def runSnapshot (fake : Fake) (stream : String)
    (options : SnapshotOptions) (timeoutMs : Nat := 4321)
    (apiPrefix : ApiPrefix := .default) :
    IO (Except (Error String) SnapshotCompletion × List Event) := do
  let client : Client String :=
    { host := fake.host, timeoutMs := timeoutMs, apiPrefix := apiPrefix }
  let result ← snapshotStream client stream options
  let events ← fake.events.get
  pure (result, events)

/-- Run `restoreStream` over `fake` and return its outcome and recorded host
calls. -/
private def runRestore (fake : Fake) (stream : String)
    (options : RestoreOptions) (timeoutMs : Nat := 4321)
    (apiPrefix : ApiPrefix := .default) :
    IO (Except (Error String) RestoreCompletion × List Event) := do
  let client : Client String :=
    { host := fake.host, timeoutMs := timeoutMs, apiPrefix := apiPrefix }
  let result ← restoreStream client stream options
  let events ← fake.events.get
  pure (result, events)

/-- A fake host whose direct snapshot request succeeds and whose deliveries
come from `arrivals`. -/
private def fakeSnapshotSuccess (arrivals : List NextAnswer)
    (publishError : Option String := none)
    (subscribeError : Option String := none)
    (unsubscribeResult : Except String Unit := .ok ()) : IO Fake :=
  Fake.create
    (requests := [.result (.ok (replyText snapshotDirectJson))])
    (arrivals := arrivals)
    (publishError := publishError)
    (subscribeError := subscribeError)
    (unsubscribeResult := unsubscribeResult)

/-- A fake host whose direct restore request names `deliverSubject` and whose
chunk and final answers are given in order. -/
private def fakeRestoreScript (deliverSubject : String)
    (afterDirect : List RequestAnswer) : IO Fake :=
  Fake.create
    (requests := .result (.ok (replyText (restoreDirectJson deliverSubject))) :: afterDirect)

/-- The empty flow-acknowledgement reply the server sends for an accepted
restore chunk. -/
private def flowAck : RequestAnswer := .result (.ok (replyText ""))

/-- How many times a recorded event list called unsubscribe. -/
private def unsubscribeCalls (events : List Event) : Nat :=
  events.foldl (fun count event =>
    match event with
    | .unsubscribe => count + 1
    | _ => count) 0

/-- Whether the recorded calls ended with exactly one unsubscribe. -/
private def singleTrailingUnsubscribe (events : List Event) : Bool :=
  unsubscribeCalls events == 1 &&
    (match events.reverse with
     | .unsubscribe :: _ => true
     | _ => false)

/-- Whether any recorded call published a message. -/
private def hasPublish (events : List Event) : Bool :=
  events.any (fun event =>
    match event with
    | .publish _ _ => true
    | _ => false)

/-- Describe a snapshot or restore error for a failure detail. -/
private def describeError : Error String → String
  | .invalidRequest message => s!"invalidRequest ({message})"
  | .request error => s!"request ({repr error})"
  | .transport error => s!"transport ({repr error})"
  | .malformed message => s!"malformed ({message})"
  | .apiError error => s!"apiError ({repr error})"
  | .protocolStatus code description => s!"protocolStatus {code} {repr description}"
  | .incomplete incomplete => s!"incomplete ({repr incomplete})"

/-- Describe a snapshot outcome for a failure detail. -/
private def describeSnapshot :
    Except (Error String) SnapshotCompletion → String
  | .ok completion =>
    s!"ok config={completion.config.name} messages={completion.state.messages} \
       chunks={completion.chunks} bytes={completion.bytes}"
  | .error error => describeError error

/-- Describe a restore outcome for a failure detail. -/
private def describeRestore :
    Except (Error String) RestoreCompletion → String
  | .ok completion =>
    s!"ok name={completion.response.config.name} did_create={completion.response.did_create} \
       chunks={completion.chunks} bytes={completion.bytes}"
  | .error error => describeError error

private def isSnapshotMalformed :
    Except (Error String) SnapshotCompletion → Bool
  | .error (.malformed _) => true
  | _ => false

private def isRestoreMalformed :
    Except (Error String) RestoreCompletion → Bool
  | .error (.malformed _) => true
  | _ => false

private def isSnapshotProtocolStatus (result : Except (Error String) SnapshotCompletion)
    (code : Nat) (description : String) : Bool :=
  match result with
  | .error (.protocolStatus actualCode actualDescription) =>
    actualCode == code && actualDescription == description
  | _ => false

private def isSnapshotApiError (result : Except (Error String) SnapshotCompletion)
    (expected : ApiError) : Bool :=
  match result with
  | .error (.apiError error) => error == expected
  | _ => false

private def isRestoreApiError (result : Except (Error String) RestoreCompletion)
    (expected : ApiError) : Bool :=
  match result with
  | .error (.apiError error) => error == expected
  | _ => false

private def isSnapshotTransport (result : Except (Error String) SnapshotCompletion)
    (expected : String) : Bool :=
  match result with
  | .error (.transport error) => error == expected
  | _ => false

private def isRestoreTransport (result : Except (Error String) RestoreCompletion)
    (expected : String) : Bool :=
  match result with
  | .error (.transport error) => error == expected
  | _ => false

private def isSnapshotRequestError (result : Except (Error String) SnapshotCompletion)
    (expected : Nats.RequestError) : Bool :=
  match result with
  | .error (.request error) => error == expected
  | _ => false

private def isRestoreRequestError (result : Except (Error String) RestoreCompletion)
    (expected : Nats.RequestError) : Bool :=
  match result with
  | .error (.request error) => error == expected
  | _ => false

/-! ## Snapshot client -/

/-- `snapshotStream` subscribes before its request, sends the exact options
body on the stream's snapshot subject with the client deadline, acknowledges a
data chunk on its exact reply subject with an empty payload, leaves a reply-less
trailing chunk unacknowledged, and reports the completion configuration, state,
chunk count and byte total after one release. -/
def snapshotReceiveAcksAndCompletes : IO Result := do
  let name :=
    "snapshotStream subscribes before its request, acks reply-bearing chunks and does not ack a reply-less trailing chunk"
  let fake ← fakeSnapshotSuccess
    [ .arrival (.message (messageWith "hello".toUTF8
        (reply := some "$JS.SNAPSHOT.ACK.ORDERS.nuid7.5.1"))),
      .arrival (.message (messageWith "rest".toUTF8)),
      .arrival (.message (terminal (headers := some (statusBlock 204)))) ]
  let options : SnapshotOptions :=
    { deliver_subject := "orders.snap"
      no_consumers := true
      chunk_size := some 1024
      window_size := some 8192
      jsck := true }
  let (result, events) ← runSnapshot fake "ORDERS" options
  let expectedCompletion : SnapshotCompletion :=
    { config := ordersConfig, state := snapshotState, chunks := 2, bytes := 9 }
  let outcomeOk :=
    match result with
    | .ok completion => completion == expectedCompletion
    | .error _ => false
  let expectedEvents : List Event :=
    [ .subscribe "orders.snap",
      .request
        { subject := "$JS.API.STREAM.SNAPSHOT.ORDERS"
          payload := "{\"chunk_size\":1024,\"deliver_subject\":\"orders.snap\",\"jsck\":true,\"no_consumers\":true,\"window_size\":8192}".toUTF8
          timeoutMs := 4321 },
      .nextWithin 4321,
      .publish "$JS.SNAPSHOT.ACK.ORDERS.nuid7.5.1" ByteArray.empty,
      .nextWithin 4321,
      .nextWithin 4321,
      .unsubscribe ]
  let eventsOk := events == expectedEvents
  check name (outcomeOk && eventsOk)
    s!"outcome {describeSnapshot result}, eventsOk {eventsOk}, events {repr events}"

/-- Under both a domain-configured and a remapped `ApiPrefix`, the snapshot
request is addressed under the prefix while the server-returned ack reply
subject is published verbatim, never rebuilt from the prefix. -/
def snapshotPrefixesKeepAckSubject : IO Result := do
  let name :=
    "snapshotStream addresses its request under a configured prefix and uses the server ack reply subject verbatim"
  match (ApiPrefix.ofDomain? "EU").toOption, (ApiPrefix.ofPrefix? "$JS.MINE.API").toOption with
  | some domainPrefix, some remappedPrefix => do
    let domainFake ← fakeSnapshotSuccess
      [ .arrival (.message (messageWith "abc".toUTF8
          (reply := some "$JS.SNAPSHOT.ACK.ORDERS.euNuid.3.1"))),
        .arrival (.message (terminal)) ]
    let (domainResult, domainEvents) ← runSnapshot domainFake "ORDERS"
      { deliver_subject := "eu.snapshot" } (apiPrefix := domainPrefix)
    let domainExpected : List Event :=
      [ .subscribe "eu.snapshot",
        .request
          { subject := "$JS.EU.API.STREAM.SNAPSHOT.ORDERS"
            payload := "{\"deliver_subject\":\"eu.snapshot\"}".toUTF8
            timeoutMs := 4321 },
        .nextWithin 4321,
        .publish "$JS.SNAPSHOT.ACK.ORDERS.euNuid.3.1" ByteArray.empty,
        .nextWithin 4321,
        .unsubscribe ]
    let domainOutcomeOk :=
      match domainResult with
      | .ok completion =>
        completion.config == ordersConfig && completion.state == snapshotState &&
          completion.chunks == 1 && completion.bytes == 3
      | .error _ => false
    let domainEventsOk := domainEvents == domainExpected
    let remappedFake ← fakeSnapshotSuccess
      [ .arrival (.message (messageWith "mine".toUTF8
          (reply := some "$JS.SNAPSHOT.ACK.ORDERS.mineNuid.4.1"))),
        .arrival (.message (terminal (headers := some (statusBlock 204)))) ]
    let (remappedResult, remappedEvents) ← runSnapshot remappedFake "ORDERS"
      { deliver_subject := "mine.snapshot", chunk_size := some 512 }
      (timeoutMs := 4322) (apiPrefix := remappedPrefix)
    let remappedExpected : List Event :=
      [ .subscribe "mine.snapshot",
        .request
          { subject := "$JS.MINE.API.STREAM.SNAPSHOT.ORDERS"
            payload := "{\"chunk_size\":512,\"deliver_subject\":\"mine.snapshot\"}".toUTF8
            timeoutMs := 4322 },
        .nextWithin 4322,
        .publish "$JS.SNAPSHOT.ACK.ORDERS.mineNuid.4.1" ByteArray.empty,
        .nextWithin 4322,
        .unsubscribe ]
    let remappedOutcomeOk :=
      match remappedResult with
      | .ok completion =>
        completion.config == ordersConfig && completion.state == snapshotState &&
          completion.chunks == 1 && completion.bytes == 4
      | .error _ => false
    let remappedEventsOk := remappedEvents == remappedExpected
    check name
      (domainOutcomeOk && domainEventsOk && remappedOutcomeOk && remappedEventsOk)
      s!"domain outcome {describeSnapshot domainResult}, domain eventsOk {domainEventsOk}, \
        remapped outcome {describeSnapshot remappedResult}, \
        remapped eventsOk {remappedEventsOk}, domain events {repr domainEvents}, \
        remapped events {repr remappedEvents}"
  | _, _ => check name false "prefix fixtures were refused"

/-- A terminal empty payload succeeds when its headers are absent, when its
header block has no status line, and when its status is `204`; the chunk and
byte counts reflect only data chunks. -/
def snapshotTerminalSuccessVariants : IO Result := do
  let name :=
    "snapshotStream treats absent headers, a statusless header block and status 204 terminal messages as success"
  let absentFake ← fakeSnapshotSuccess [.arrival (.message (terminal))]
  let (absentResult, absentEvents) ← runSnapshot absentFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let absentOk :=
    match absentResult with
    | .ok completion =>
      completion.config == ordersConfig && completion.state == snapshotState &&
        completion.chunks == 0 && completion.bytes == 0
    | .error _ => false
  let absentEventsOk := singleTrailingUnsubscribe absentEvents && !hasPublish absentEvents
  let statuslessFake ← fakeSnapshotSuccess
    [ .arrival (.message (messageWith "hello".toUTF8)),
      .arrival (.message (terminal (headers := some fieldsOnlyBlock))) ]
  let (statuslessResult, statuslessEvents) ← runSnapshot statuslessFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let statuslessOk :=
    match statuslessResult with
    | .ok completion =>
      completion.chunks == 1 && completion.bytes == 5
    | .error _ => false
  let statuslessEventsOk := singleTrailingUnsubscribe statuslessEvents
  let noContentFake ← fakeSnapshotSuccess
    [.arrival (.message (terminal (headers := some (statusBlock 204))))]
  let (noContentResult, noContentEvents) ← runSnapshot noContentFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let noContentOk :=
    match noContentResult with
    | .ok completion =>
      completion.chunks == 0 && completion.bytes == 0
    | .error _ => false
  let noContentEventsOk := singleTrailingUnsubscribe noContentEvents
  check name
    (absentOk && absentEventsOk && statuslessOk && statuslessEventsOk &&
      noContentOk && noContentEventsOk)
    s!"absent {describeSnapshot absentResult} (release {absentEventsOk}), \
      statusless {describeSnapshot statuslessResult} (release {statuslessEventsOk}), \
      204 {describeSnapshot noContentResult} (release {noContentEventsOk})"

/-- A terminal non-204 status becomes `.protocolStatus` with the exact code and
description, including `408 No Interest`, `408 No Flow Response`, a `500`
server error, and a non-UTF-8 description decoded as empty. -/
def snapshotTerminalProtocolStatuses : IO Result := do
  let name :=
    "snapshotStream reports the terminal status code and description as protocolStatus"
  let noInterestFake ← fakeSnapshotSuccess
    [.arrival (.message (terminal (headers := some (statusBlock 408 "No Interest"))))]
  let (noInterest, _) ← runSnapshot noInterestFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let noInterestOk := isSnapshotProtocolStatus noInterest 408 "No Interest"
  let noFlowFake ← fakeSnapshotSuccess
    [.arrival (.message (terminal (headers := some (statusBlock 408 "No Flow Response"))))]
  let (noFlow, _) ← runSnapshot noFlowFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let noFlowOk := isSnapshotProtocolStatus noFlow 408 "No Flow Response"
  let serverFailureFake ← fakeSnapshotSuccess
    [ .arrival (.message (messageWith "hello".toUTF8
        (reply := some "$JS.SNAPSHOT.ACK.ORDERS.nuid9.5.1"))),
      .arrival (.message (terminal
        (headers := some (statusBlock 500 "snapshot failed: checksum mismatch")))) ]
  let (serverFailure, serverFailureEvents) ← runSnapshot serverFailureFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let serverFailureOk :=
    isSnapshotProtocolStatus serverFailure 500 "snapshot failed: checksum mismatch"
  let serverFailureAckOk :=
    (serverFailureEvents.filter (fun event =>
      match event with
      | .publish subject payload =>
        subject == "$JS.SNAPSHOT.ACK.ORDERS.nuid9.5.1" && payload.size == 0
      | _ => false)).length == 1
  let serverFailureEventsOk :=
    singleTrailingUnsubscribe serverFailureEvents && serverFailureAckOk
  let undecodableFake ← fakeSnapshotSuccess
    [.arrival (.message (terminal
      (headers := some (statusBytesBlock 500 (ByteArray.empty.push 0xFF)))))]
  let (undecodable, _) ← runSnapshot undecodableFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let undecodableOk := isSnapshotProtocolStatus undecodable 500 ""
  check name
    (noInterestOk && noFlowOk && serverFailureOk && serverFailureEventsOk &&
      undecodableOk)
    s!"no interest {describeSnapshot noInterest}, no flow {describeSnapshot noFlow}, \
      server failure {describeSnapshot serverFailure} (ack/release {serverFailureEventsOk}), \
      undecodable {describeSnapshot undecodable}"

/-- A data chunk carrying a status header, an invalid reply subject or a
non-UTF-8 reply subject is malformed, publishes no acknowledgement and releases
the subscription once. -/
def snapshotMalformedDataChunks : IO Result := do
  let name :=
    "snapshotStream rejects a statused chunk and an invalid or non-UTF-8 reply subject as malformed without acking"
  let runMessage (message : Nats.Msg) :
      IO (Except (Error String) SnapshotCompletion × List Event) := do
    let fake ← fakeSnapshotSuccess [.arrival (.message message)]
    runSnapshot fake "ORDERS" { deliver_subject := "orders.snap" }
  let (statused, statusedEvents) ← runMessage
    (messageWith "hello".toUTF8
      (reply := some "$JS.SNAPSHOT.ACK.ORDERS.n1.5.1")
      (headers := some (statusBlock 204)))
  let statusedOk := isSnapshotMalformed statused &&
    !hasPublish statusedEvents && singleTrailingUnsubscribe statusedEvents
  let (wildcard, wildcardEvents) ← runMessage
    (messageWith "hello".toUTF8 (reply := some "orders.*"))
  let wildcardOk := isSnapshotMalformed wildcard &&
    !hasPublish wildcardEvents && singleTrailingUnsubscribe wildcardEvents
  let (emptyReply, emptyEvents) ← runMessage
    (messageWith "hello".toUTF8 (reply := some ""))
  let emptyOk := isSnapshotMalformed emptyReply &&
    !hasPublish emptyEvents && singleTrailingUnsubscribe emptyEvents
  let (spaced, spacedEvents) ← runMessage
    (messageWith "hello".toUTF8 (reply := some "bad subject"))
  let spacedOk := isSnapshotMalformed spaced &&
    !hasPublish spacedEvents && singleTrailingUnsubscribe spacedEvents
  let (rawReply, rawEvents) ← runMessage
    (messageWithRawReply "hello".toUTF8 (ByteArray.empty.push 0xFF))
  let rawOk := isSnapshotMalformed rawReply &&
    !hasPublish rawEvents && singleTrailingUnsubscribe rawEvents
  check name (statusedOk && wildcardOk && emptyOk && spacedOk && rawOk)
    s!"statused {describeSnapshot statused}, wildcard {describeSnapshot wildcard}, \
      empty {describeSnapshot emptyReply}, spaced {describeSnapshot spaced}, \
      raw {describeSnapshot rawReply}"

/-- A direct snapshot response carrying an API error maps to `.apiError` with
the whole error, a present error wins over a generic type, and a malformed,
wrong-typed or non-UTF-8 direct response maps to `.malformed`; each releases the
subscription once and receives no chunk. -/
def snapshotDirectResponseErrors : IO Result := do
  let name :=
    "snapshotStream maps a direct API error and malformed direct responses while releasing the subscription once"
  let runDirect (answer : RequestAnswer) :
      IO (Except (Error String) SnapshotCompletion × List Event) := do
    let fake ← Fake.create (requests := [answer])
    runSnapshot fake "ORDERS" { deliver_subject := "orders.snap" }
  let directEventsOk (events : List Event) : Bool :=
    match events with
    | [.subscribe "orders.snap",
       .request { subject := "$JS.API.STREAM.SNAPSHOT.ORDERS", payload := payload, timeoutMs := 4321 },
       .unsubscribe] =>
      payload == "{\"deliver_subject\":\"orders.snap\"}".toUTF8
    | _ => false
  let (apiErrorResult, apiErrorEvents) ←
    runDirect (.result (.ok (replyText (snapshotErrorJson streamNotFound))))
  let apiErrorOk :=
    isSnapshotApiError apiErrorResult streamNotFound && directEventsOk apiErrorEvents
  let (genericResult, genericEvents) ←
    runDirect (.result (.ok (replyText (systemErrorJson noResponders))))
  let genericOk :=
    isSnapshotApiError genericResult noResponders && directEventsOk genericEvents
  let (malformedJson, malformedJsonEvents) ←
    runDirect (.result (.ok (replyText "{not json")))
  let malformedJsonOk :=
    isSnapshotMalformed malformedJson && directEventsOk malformedJsonEvents
  let (wrongType, wrongTypeEvents) ← runDirect
    (.result (.ok (replyText
      "{\"type\":\"io.nats.jetstream.api.v1.stream_restore_response\",\"deliver_subject\":\"x\"}")))
  let wrongTypeOk := isSnapshotMalformed wrongType && directEventsOk wrongTypeEvents
  let (nonUtf8, nonUtf8Events) ← runDirect
    (.result (.ok (messagePayload (ByteArray.empty.push 0xFF))))
  let nonUtf8Ok := isSnapshotMalformed nonUtf8 && directEventsOk nonUtf8Events
  check name
    (apiErrorOk && genericOk && malformedJsonOk && wrongTypeOk && nonUtf8Ok)
    s!"apiError {describeSnapshot apiErrorResult}, generic {describeSnapshot genericResult}, \
      malformed json {describeSnapshot malformedJson}, wrong type {describeSnapshot wrongType}, \
      non-UTF-8 {describeSnapshot nonUtf8}"

/-- A direct request transport failure stays `.transport`, a core request error
stays `.request`, and a subscribe failure is `.transport` with no release; the
direct request records the client deadline. -/
def snapshotDirectRequestAndSubscribeFailures : IO Result := do
  let name :=
    "snapshotStream keeps direct transport and request failures distinct and does not release an unsubscribed failed subscribe"
  let runDirect (answer : RequestAnswer)
      (subscribeError : Option String := none) :
      IO (Except (Error String) SnapshotCompletion × List Event) := do
    let fake ← Fake.create (requests := [answer]) (subscribeError := subscribeError)
    runSnapshot fake "ORDERS" { deliver_subject := "orders.snap" }
  let (transportResult, transportEvents) ← runDirect (.transport "snapshot socket down")
  let transportOk := isSnapshotTransport transportResult "snapshot socket down" &&
    singleTrailingUnsubscribe transportEvents
  let (timeoutResult, timeoutEvents) ← runDirect (.result (.error .timeout))
  let timeoutOk := isSnapshotRequestError timeoutResult .timeout &&
    singleTrailingUnsubscribe timeoutEvents
  let (closedResult, closedEvents) ←
    runDirect (.result (.error (.closed (some "server closed"))))
  let closedOk := isSnapshotRequestError closedResult (.closed (some "server closed")) &&
    singleTrailingUnsubscribe closedEvents
  let (subscribeResult, subscribeEvents) ←
    runDirect (.result (.ok (replyText snapshotDirectJson)))
      (subscribeError := some "snapshot subscribe refused")
  let subscribeOk := isSnapshotTransport subscribeResult "snapshot subscribe refused" &&
    subscribeEvents == [.subscribe "orders.snap"]
  check name
    (transportOk && timeoutOk && closedOk && subscribeOk)
    s!"transport {describeSnapshot transportResult} (events {repr transportEvents}), \
      timeout {describeSnapshot timeoutResult}, closed {describeSnapshot closedResult}, \
      subscribe {describeSnapshot subscribeResult} (events {repr subscribeEvents})"

/-- A bounded receive that is silent or whose subscription ended becomes
`.incomplete (.timedOut client.timeoutMs)` or `.incomplete .ended`, a receive
transport failure becomes `.transport`, each releases once, and the client
deadline is the bound passed to `nextWithin`. -/
def snapshotReceiveFailures : IO Result := do
  let name :=
    "snapshotStream distinguishes timed-out and ended incomplete receives from a receive transport failure"
  let runArrivals (arrivals : List NextAnswer) :
      IO (Except (Error String) SnapshotCompletion × List Event) := do
    let fake ← fakeSnapshotSuccess arrivals
    runSnapshot fake "ORDERS" { deliver_subject := "orders.snap" } (timeoutMs := 7654)
  let (silentResult, silentEvents) ← runArrivals [.arrival .silent]
  let silentOk :=
    match silentResult with
    | .error (.incomplete (.timedOut timeoutMs)) => timeoutMs == 7654
    | _ => false
  let silentEventsOk :=
    silentEvents ==
      [ .subscribe "orders.snap",
        .request
          { subject := "$JS.API.STREAM.SNAPSHOT.ORDERS"
            payload := "{\"deliver_subject\":\"orders.snap\"}".toUTF8
            timeoutMs := 7654 },
        .nextWithin 7654,
        .unsubscribe ]
  let (endedResult, endedEvents) ← runArrivals [.arrival .ended]
  let endedOk :=
    match endedResult with
    | .error (.incomplete .ended) => true
    | _ => false
  let endedEventsOk :=
    endedEvents ==
      [ .subscribe "orders.snap",
        .request
          { subject := "$JS.API.STREAM.SNAPSHOT.ORDERS"
            payload := "{\"deliver_subject\":\"orders.snap\"}".toUTF8
            timeoutMs := 7654 },
        .nextWithin 7654,
        .unsubscribe ]
  let (transportResult, transportEvents) ← runArrivals [.transport "receive down"]
  let transportOk := isSnapshotTransport transportResult "receive down" &&
    singleTrailingUnsubscribe transportEvents
  check name
    (silentOk && silentEventsOk && endedOk && endedEventsOk && transportOk)
    s!"silent {describeSnapshot silentResult} (events {repr silentEvents}), \
      ended {describeSnapshot endedResult}, transport {describeSnapshot transportResult}"

/-- An acknowledgement publish failure is `.transport` and stops the receive
loop immediately, so no later chunk receive or acknowledgement occurs and the
subscription is released once. -/
def snapshotAckFailureStops : IO Result := do
  let name :=
    "snapshotStream stops after a failed chunk acknowledgement and releases the subscription once"
  let fake ← fakeSnapshotSuccess
    [ .arrival (.message (messageWith "hello".toUTF8
        (reply := some "$JS.SNAPSHOT.ACK.ORDERS.nuid1.5.1"))),
      .arrival (.message (messageWith "rest".toUTF8
        (reply := some "$JS.SNAPSHOT.ACK.ORDERS.nuid1.4.2"))),
      .arrival (.message (terminal)) ]
    (publishError := some "ack refused")
  let (result, events) ← runSnapshot fake "ORDERS" { deliver_subject := "orders.snap" }
  let outcomeOk := isSnapshotTransport result "ack refused"
  let expectedEvents : List Event :=
    [ .subscribe "orders.snap",
      .request
        { subject := "$JS.API.STREAM.SNAPSHOT.ORDERS"
          payload := "{\"deliver_subject\":\"orders.snap\"}".toUTF8
          timeoutMs := 4321 },
      .nextWithin 4321,
      .publish "$JS.SNAPSHOT.ACK.ORDERS.nuid1.5.1" ByteArray.empty,
      .unsubscribe ]
  let eventsOk := events == expectedEvents
  check name (outcomeOk && eventsOk)
    s!"outcome {describeSnapshot result}, eventsOk {eventsOk}, events {repr events}"

/-- Every snapshot exit path after a successful subscribe releases the
subscription exactly once, and an unsubscribe failure after success becomes
`.transport` while a primary failure is preserved; an invalid stream name or
non-publishable deliver subject is refused as `.invalidRequest` before any
host call. -/
def snapshotReleasePrecedenceAndEveryPath : IO Result := do
  let name :=
    "snapshotStream releases a subscription exactly once on every path and preserves a primary failure over a release failure"
  let releaseOk (events : List Event) : Bool := singleTrailingUnsubscribe events
  let successFake ← fakeSnapshotSuccess [.arrival (.message (terminal))]
  let (successResult, successEvents) ← runSnapshot successFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let successOk :=
    match successResult with | .ok completion => completion.chunks == 0 | _ => false
  let apiErrorFake ← Fake.create
    (requests := [.result (.ok (replyText (snapshotErrorJson streamNotFound)))])
  let (apiErrorResult, apiErrorEvents) ← runSnapshot apiErrorFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let apiErrorOk := isSnapshotApiError apiErrorResult streamNotFound
  let malformedFake ← Fake.create
    (requests := [.result (.ok (replyText "{not json"))])
  let (malformedResult, malformedEvents) ← runSnapshot malformedFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let malformedOk := isSnapshotMalformed malformedResult
  let silentFake ← fakeSnapshotSuccess [.arrival .silent]
  let (silentResult, silentEvents) ← runSnapshot silentFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let silentOk :=
    match silentResult with
    | .error (.incomplete (.timedOut 4321)) => true
    | _ => false
  let endedFake ← fakeSnapshotSuccess [.arrival .ended]
  let (endedResult, endedEvents) ← runSnapshot endedFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let endedOk :=
    match endedResult with
    | .error (.incomplete .ended) => true
    | _ => false
  let receiveFake ← fakeSnapshotSuccess [.transport "receive down"]
  let (receiveResult, receiveEvents) ← runSnapshot receiveFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let receiveOk := isSnapshotTransport receiveResult "receive down"
  let ackFake ← fakeSnapshotSuccess
    [.arrival (.message (messageWith "hello".toUTF8 (reply := some "a.b")))]
    (publishError := some "ack refused")
  let (ackResult, ackEvents) ← runSnapshot ackFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let ackOk := isSnapshotTransport ackResult "ack refused"
  let chunkFake ← fakeSnapshotSuccess
    [.arrival (.message (messageWith "hello".toUTF8 (headers := some (statusBlock 204))))]
  let (chunkResult, chunkEvents) ← runSnapshot chunkFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let chunkOk := isSnapshotMalformed chunkResult
  let statusFake ← fakeSnapshotSuccess
    [.arrival (.message (terminal (headers := some (statusBlock 408 "No Interest"))))]
  let (statusResult, statusEvents) ← runSnapshot statusFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let statusOk := isSnapshotProtocolStatus statusResult 408 "No Interest"
  let allPathsOk :=
    ([releaseOk successEvents, releaseOk apiErrorEvents, releaseOk malformedEvents,
      releaseOk silentEvents, releaseOk endedEvents, releaseOk receiveEvents,
      releaseOk ackEvents, releaseOk chunkEvents, releaseOk statusEvents].all
      (fun ok => ok == true))
  let invalidFake ← Fake.create
  let (invalidResult, invalidEvents) ← runSnapshot invalidFake "OR.DERS"
    { deliver_subject := "orders.snap" }
  let invalidOk :=
    (match invalidResult with
    | .error (.invalidRequest _) => true
    | _ => false) &&
    invalidEvents.isEmpty
  let invalidDeliverFake ← Fake.create
  let (invalidDeliverResult, invalidDeliverEvents) ← runSnapshot invalidDeliverFake "ORDERS"
    { deliver_subject := "orders.*" }
  let invalidDeliverOk :=
    (match invalidDeliverResult with
    | .error (.invalidRequest _) => true
    | _ => false) &&
    invalidDeliverEvents.isEmpty
  let subscribeFake ← Fake.create (subscribeError := some "subscribe refused")
  let (subscribeResult, subscribeEvents) ← runSnapshot subscribeFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let subscribeOk :=
    isSnapshotTransport subscribeResult "subscribe refused" &&
      unsubscribeCalls subscribeEvents == 0 &&
      subscribeEvents == [.subscribe "orders.snap"]
  let noReleaseOk := invalidOk && invalidDeliverOk && subscribeOk
  let releaseFailureFake ← fakeSnapshotSuccess [.arrival (.message (terminal))]
    (unsubscribeResult := .error "release refused")
  let (releaseFailureResult, releaseFailureEvents) ← runSnapshot releaseFailureFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let releaseFailureOk :=
    isSnapshotTransport releaseFailureResult "release refused" &&
      releaseOk releaseFailureEvents
  let protocolReleaseFake ← fakeSnapshotSuccess
    [.arrival (.message (terminal (headers := some (statusBlock 408 "No Interest"))))]
    (unsubscribeResult := .error "release refused")
  let (protocolReleaseResult, protocolReleaseEvents) ← runSnapshot protocolReleaseFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let protocolReleaseOk :=
    isSnapshotProtocolStatus protocolReleaseResult 408 "No Interest" &&
      releaseOk protocolReleaseEvents
  let apiReleaseFake ← Fake.create
    (requests := [.result (.ok (replyText (snapshotErrorJson streamNotFound)))])
    (unsubscribeResult := .error "release refused")
  let (apiReleaseResult, apiReleaseEvents) ← runSnapshot apiReleaseFake "ORDERS"
    { deliver_subject := "orders.snap" }
  let apiReleaseOk :=
    isSnapshotApiError apiReleaseResult streamNotFound && releaseOk apiReleaseEvents
  check name
    (successOk && apiErrorOk && malformedOk && silentOk && endedOk && receiveOk &&
      ackOk && chunkOk && statusOk && allPathsOk && noReleaseOk &&
      releaseFailureOk && protocolReleaseOk && apiReleaseOk)
    s!"success {describeSnapshot successResult}, apiError {describeSnapshot apiErrorResult}, \
      malformed {describeSnapshot malformedResult}, silent {describeSnapshot silentResult}, \
      ended {describeSnapshot endedResult}, receive {describeSnapshot receiveResult}, \
      ack {describeSnapshot ackResult}, chunk {describeSnapshot chunkResult}, \
      status {describeSnapshot statusResult}, all paths release {allPathsOk}, \
      invalid stream {describeSnapshot invalidResult} (events {invalidEvents.isEmpty}), \
      invalid deliver {describeSnapshot invalidDeliverResult} (events {invalidDeliverEvents.isEmpty}), \
      no release before subscribe {noReleaseOk}, \
      release failure {describeSnapshot releaseFailureResult} ({releaseOk releaseFailureEvents}), \
      protocol precedence {describeSnapshot protocolReleaseResult} ({releaseOk protocolReleaseEvents}), \
      api error precedence {describeSnapshot apiReleaseResult} ({releaseOk apiReleaseEvents})"

/-! ## Restore client -/

/-- The exact compressed restore request body for a configuration and state. -/
private def restoreBody (config : StreamConfig) (state : StreamState) : ByteArray :=
  ("{\"config\":" ++ (StreamConfig.toJson config).compress ++
    ",\"state\":" ++ (StreamState.toJson state).compress ++ "}").toUTF8

/-- `restoreStream` sends one request under the default prefix carrying the
configuration and state, sends each chunk as one bounded request on the exact
server-returned deliver subject, treats an empty reply as a flow
acknowledgement, sends the empty terminator request on the same subject, and
returns the decoded stream-create response with the acknowledged chunk and byte
counts. -/
def restoreSuccessAndVerbatimDeliver : IO Result := do
  let name :=
    "restoreStream submits config and state, streams each chunk and the empty terminator on the exact server deliver subject, and returns the create response"
  let deliverSubject := "server.deliver.orders"
  let fake ← fakeRestoreScript deliverSubject
    [ flowAck,
      flowAck,
      .result (.ok (replyText createSuccessJson)) ]
  let options : RestoreOptions :=
    { config := ordersConfig
      state := snapshotState
      chunks := #["abc".toUTF8, "defgh".toUTF8] }
  let (result, events) ← runRestore fake "ORDERS" options
  let outcomeOk :=
    match result with
    | .ok completion =>
      completion.response == expectedCreateResponse &&
        completion.chunks == 2 && completion.bytes == 8
    | .error _ => false
  let expectedEvents : List Event :=
    [ .request
        { subject := "$JS.API.STREAM.RESTORE.ORDERS"
          payload := restoreBody ordersConfig snapshotState
          timeoutMs := 4321 },
      .request
        { subject := deliverSubject
          payload := "abc".toUTF8
          timeoutMs := 4321 },
      .request
        { subject := deliverSubject
          payload := "defgh".toUTF8
          timeoutMs := 4321 },
      .request
        { subject := deliverSubject
          payload := ByteArray.empty
          timeoutMs := 4321 } ]
  let eventsOk := events == expectedEvents
  check name (outcomeOk && eventsOk)
    s!"outcome {describeRestore result}, eventsOk {eventsOk}, events {repr events}"

/-- A restore with an empty chunk array sends the direct request and the empty
terminator request only, on the server-returned deliver subject, and returns
the stream-create response with zero chunks and bytes. -/
def restoreZeroChunks : IO Result := do
  let name :=
    "restoreStream with an empty chunk array sends only the direct request and the empty terminator"
  let deliverSubject := "server.deliver.orders"
  let fake ← fakeRestoreScript deliverSubject
    [.result (.ok (replyText createSuccessJson))]
  let (result, events) ← runRestore fake "ORDERS"
    { config := ordersConfig, chunks := #[] }
  let outcomeOk :=
    match result with
    | .ok completion =>
      completion.response == expectedCreateResponse &&
        completion.chunks == 0 && completion.bytes == 0
    | .error _ => false
  let expectedEvents : List Event :=
    [ .request
        { subject := "$JS.API.STREAM.RESTORE.ORDERS"
          payload := restoreBody ordersConfig StreamState.empty
          timeoutMs := 4321 },
      .request
        { subject := deliverSubject
          payload := ByteArray.empty
          timeoutMs := 4321 } ]
  let eventsOk := events == expectedEvents
  check name (outcomeOk && eventsOk)
    s!"outcome {describeRestore result}, eventsOk {eventsOk}, events {repr events}"

/-- Under both a domain-configured and a remapped `ApiPrefix`, the restore
request is addressed under the prefix while the chunks and terminator still go
to the server-returned deliver subject verbatim; an omitted state defaults to
`StreamState.empty` in the body and every request carries the client deadline. -/
def restorePrefixesAndDefaultState : IO Result := do
  let name :=
    "restoreStream addresses its request under a configured prefix, uses the server deliver subject verbatim and defaults state to empty"
  match (ApiPrefix.ofDomain? "EU").toOption, (ApiPrefix.ofPrefix? "$JS.MINE.API").toOption with
  | some domainPrefix, some remappedPrefix => do
    let domainDeliver := "$JS.SNAPSHOT.RESTORE.ORDERS.euNuid"
    let domainFake ← fakeRestoreScript domainDeliver
      [flowAck, .result (.ok (replyText createSuccessJson))]
    let (domainResult, domainEvents) ← runRestore domainFake "ORDERS"
      { config := ordersConfig, chunks := #["z".toUTF8] }
      (timeoutMs := 6789) (apiPrefix := domainPrefix)
    let domainOutcomeOk :=
      match domainResult with
      | .ok completion =>
        completion.response == expectedCreateResponse &&
          completion.chunks == 1 && completion.bytes == 1
      | .error _ => false
    let domainExpected : List Event :=
      [ .request
          { subject := "$JS.EU.API.STREAM.RESTORE.ORDERS"
            payload := restoreBody ordersConfig StreamState.empty
            timeoutMs := 6789 },
        .request
          { subject := domainDeliver
            payload := "z".toUTF8
            timeoutMs := 6789 },
        .request
          { subject := domainDeliver
            payload := ByteArray.empty
            timeoutMs := 6789 } ]
    let domainEventsOk := domainEvents == domainExpected
    let remappedDeliver := "$JS.SNAPSHOT.RESTORE.ORDERS.mineNuid"
    let remappedFake ← fakeRestoreScript remappedDeliver
      [flowAck, .result (.ok (replyText createSuccessJson))]
    let (remappedResult, remappedEvents) ← runRestore remappedFake "ORDERS"
      { config := ordersConfig, chunks := #["pq".toUTF8] }
      (timeoutMs := 6790) (apiPrefix := remappedPrefix)
    let remappedOutcomeOk :=
      match remappedResult with
      | .ok completion =>
        completion.response == expectedCreateResponse &&
          completion.chunks == 1 && completion.bytes == 2
      | .error _ => false
    let remappedExpected : List Event :=
      [ .request
          { subject := "$JS.MINE.API.STREAM.RESTORE.ORDERS"
            payload := restoreBody ordersConfig StreamState.empty
            timeoutMs := 6790 },
        .request
          { subject := remappedDeliver
            payload := "pq".toUTF8
            timeoutMs := 6790 },
        .request
          { subject := remappedDeliver
            payload := ByteArray.empty
            timeoutMs := 6790 } ]
    let remappedEventsOk := remappedEvents == remappedExpected
    check name
      (domainOutcomeOk && domainEventsOk && remappedOutcomeOk && remappedEventsOk)
      s!"domain {describeRestore domainResult} (events {domainEventsOk}), \
        remapped {describeRestore remappedResult} (events {remappedEventsOk}), \
        domain events {repr domainEvents}, remapped events {repr remappedEvents}"
  | _, _ => check name false "prefix fixtures were refused"

/-- A restore refuses a non-token stream, a configuration whose name is another
stream, and any empty chunk as `.invalidRequest` before any host call, while a
valid restore on the same host proceeds in the same run. -/
def restoreLocalValidation : IO Result := do
  let name :=
    "restoreStream refuses an invalid stream, config mismatch and empty chunk before any host call while a valid restore proceeds"
  let fake ← Fake.create
    (requests :=
      [ .result (.ok (replyText (restoreDirectJson "server.deliver.orders"))),
        flowAck,
        .result (.ok (replyText createSuccessJson)) ])
  let (badStream, badStreamEvents) ← runRestore fake "OR.DERS"
    { config := ordersConfig, chunks := #["abc".toUTF8] }
  let badStreamOk :=
    match badStream with
    | .error (.invalidRequest _) => true
    | _ => false
  let (mismatch, mismatchEvents) ← runRestore fake "ORDERS"
    { config := { ordersConfig with name := "PAYMENTS" }, chunks := #["abc".toUTF8] }
  let mismatchOk :=
    match mismatch with
    | .error (.invalidRequest _) => true
    | _ => false
  let (emptyChunk, emptyChunkEvents) ← runRestore fake "ORDERS"
    { config := ordersConfig, chunks := #["abc".toUTF8, ByteArray.empty] }
  let emptyChunkOk :=
    match emptyChunk with
    | .error (.invalidRequest _) => true
    | _ => false
  let refusedEventsOk :=
    badStreamEvents.isEmpty && mismatchEvents.isEmpty && emptyChunkEvents.isEmpty
  let (control, controlEvents) ← runRestore fake "ORDERS"
    { config := ordersConfig, chunks := #["abc".toUTF8] }
  let controlOk :=
    match control with
    | .ok completion =>
      completion.response == expectedCreateResponse &&
        completion.chunks == 1 && completion.bytes == 3
    | .error _ => false
  let controlEventsOk :=
    match controlEvents with
    | [.request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := payload, timeoutMs := 4321 },
       .request { subject := "server.deliver.orders", payload := chunk, timeoutMs := 4321 },
       .request { subject := "server.deliver.orders", payload := terminator, timeoutMs := 4321 }] =>
      payload == restoreBody ordersConfig StreamState.empty &&
        chunk == "abc".toUTF8 && terminator == ByteArray.empty
    | _ => false
  check name
    (badStreamOk && mismatchOk && emptyChunkOk && refusedEventsOk &&
      controlOk && controlEventsOk)
    s!"bad stream {describeRestore badStream}, mismatch {describeRestore mismatch}, \
      empty chunk {describeRestore emptyChunk}, refused events {repr refusedEventsOk}, \
      control {describeRestore control} (events {controlEventsOk}, {repr controlEvents})"

/-- A direct restore API error becomes `.apiError` with no chunks sent; a
malformed, wrong-typed or non-UTF-8 direct response becomes `.malformed`; a
direct response carrying a missing or non-publishable deliver subject is
`.malformed` with no chunks sent, while a valid deliver subject proceeds in the
same run. -/
def restoreDirectResponseErrors : IO Result := do
  let name :=
    "restoreStream rejects direct API errors, malformed responses and missing or non-publishable deliver subjects without sending chunks"
  let options : RestoreOptions :=
    { config := ordersConfig, chunks := #["abc".toUTF8, "def".toUTF8] }
  let runAnswer (answer : RequestAnswer) :
      IO (Except (Error String) RestoreCompletion × List Event) := do
    let fake ← Fake.create (requests := [answer])
    runRestore fake "ORDERS" options
  let directOnlyOk (events : List Event) : Bool :=
    match events with
    | [.request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := payload, timeoutMs := 4321 }] =>
      payload == restoreBody ordersConfig StreamState.empty
    | _ => false
  let (apiErrorResult, apiErrorEvents) ← runAnswer
    (.result (.ok (replyText (restoreErrorJson streamExists))))
  let apiErrorOk :=
    isRestoreApiError apiErrorResult streamExists && directOnlyOk apiErrorEvents
  let (malformedJson, malformedJsonEvents) ← runAnswer
    (.result (.ok (replyText "{bad")))
  let malformedJsonOk :=
    isRestoreMalformed malformedJson && directOnlyOk malformedJsonEvents
  let (wrongType, wrongTypeEvents) ← runAnswer
    (.result (.ok (replyText snapshotDirectJson)))
  let wrongTypeOk := isRestoreMalformed wrongType && directOnlyOk wrongTypeEvents
  let (nonUtf8, nonUtf8Events) ← runAnswer
    (.result (.ok (messagePayload (ByteArray.empty.push 0xFF))))
  let nonUtf8Ok := isRestoreMalformed nonUtf8 && directOnlyOk nonUtf8Events
  let invalidDeliver := ["", "*", "orders.*", "orders.>", "bad subject"]
  let invalidDeliverResults ← invalidDeliver.mapM fun deliverSubject => do
    let (result, events) ← runAnswer
      (.result (.ok (replyText (restoreDirectJson deliverSubject))))
    pure (isRestoreMalformed result && directOnlyOk events)
  let invalidDeliverOk := invalidDeliverResults.all (· == true)
  let controlFake ← fakeRestoreScript "server.deliver.orders"
    [flowAck, flowAck, .result (.ok (replyText createSuccessJson))]
  let (controlResult, controlEvents) ← runRestore controlFake "ORDERS" options
  let controlOk :=
    match controlResult with
    | .ok completion =>
      completion.response == expectedCreateResponse &&
        completion.chunks == 2 && completion.bytes == 6
    | .error _ => false
  let controlEventsOk :=
    match controlEvents with
    | [.request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := _, timeoutMs := _ },
       .request { subject := "server.deliver.orders", payload := first, timeoutMs := _ },
       .request { subject := "server.deliver.orders", payload := second, timeoutMs := _ },
       .request { subject := "server.deliver.orders", payload := terminator, timeoutMs := _ }] =>
      first == "abc".toUTF8 && second == "def".toUTF8 &&
        terminator == ByteArray.empty
    | _ => false
  check name
    (apiErrorOk && malformedJsonOk && wrongTypeOk && nonUtf8Ok &&
      invalidDeliverOk && controlOk && controlEventsOk)
    s!"apiError {describeRestore apiErrorResult}, malformed json {describeRestore malformedJson}, \
      wrong type {describeRestore wrongType}, non-UTF-8 {describeRestore nonUtf8}, \
      invalid deliver {invalidDeliverOk}, control {describeRestore controlResult} \
      (events {controlEventsOk})"

/-- A direct restore transport or request failure stays `.transport` or
`.request` and sends no chunks; a direct request records the client deadline. -/
def restoreDirectRequestFailures : IO Result := do
  let name :=
    "restoreStream keeps direct transport and request failures distinct without sending chunks"
  let options : RestoreOptions :=
    { config := ordersConfig, chunks := #["abc".toUTF8] }
  let runAnswer (answer : RequestAnswer) :
      IO (Except (Error String) RestoreCompletion × List Event) := do
    let fake ← Fake.create (requests := [answer])
    runRestore fake "ORDERS" options (timeoutMs := 6432)
  let directOnlyOk (events : List Event) : Bool :=
    match events with
    | [.request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := payload, timeoutMs := 6432 }] =>
      payload == restoreBody ordersConfig StreamState.empty
    | _ => false
  let (transportResult, transportEvents) ← runAnswer (.transport "restore socket down")
  let transportOk :=
    isRestoreTransport transportResult "restore socket down" && directOnlyOk transportEvents
  let (timeoutResult, timeoutEvents) ← runAnswer (.result (.error .timeout))
  let timeoutOk :=
    isRestoreRequestError timeoutResult .timeout && directOnlyOk timeoutEvents
  let (noRespondersResult, noRespondersEvents) ←
    runAnswer (.result (.error .noResponders))
  let noRespondersOk :=
    isRestoreRequestError noRespondersResult .noResponders &&
      directOnlyOk noRespondersEvents
  check name (transportOk && timeoutOk && noRespondersOk)
    s!"transport {describeRestore transportResult}, timeout {describeRestore timeoutResult}, \
      no responders {describeRestore noRespondersResult}"

/-- A chunk reply carrying an API error envelope stops the restore with
`.apiError` and sends neither a remaining chunk nor the terminator; a malformed,
wrong-typed, unexpected-success or non-UTF-8 chunk reply is `.malformed` and
also stops immediately. -/
def restoreChunkReplyErrorsAndMalformed : IO Result := do
  let name :=
    "restoreStream stops on an API error or malformed chunk reply without sending remaining chunks or the terminator"
  let runChunkReply (firstChunkReply : RequestAnswer) :
      IO (Except (Error String) RestoreCompletion × List Event) := do
    let fake ← fakeRestoreScript "server.deliver.orders" [firstChunkReply]
    runRestore fake "ORDERS"
      { config := ordersConfig, chunks := #["abc".toUTF8, "def".toUTF8] }
  let stoppedOk (events : List Event) : Bool :=
    match events with
    | [ .request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := _, timeoutMs := _ },
        .request { subject := "server.deliver.orders", payload := chunk, timeoutMs := 4321 }] =>
      chunk == "abc".toUTF8
    | _ => false
  let (apiErrorResult, apiErrorEvents) ← runChunkReply
    (.result (.ok (replyText (createErrorJson restoreFailed))))
  let apiErrorOk :=
    isRestoreApiError apiErrorResult restoreFailed && stoppedOk apiErrorEvents
  let (malformedJson, malformedJsonEvents) ←
    runChunkReply (.result (.ok (replyText "not json")))
  let malformedJsonOk :=
    isRestoreMalformed malformedJson && stoppedOk malformedJsonEvents
  let (wrongType, wrongTypeEvents) ← runChunkReply
    (.result (.ok (replyText snapshotDirectJson)))
  let wrongTypeOk := isRestoreMalformed wrongType && stoppedOk wrongTypeEvents
  let (unexpectedSuccess, unexpectedSuccessEvents) ←
    runChunkReply (.result (.ok (replyText createSuccessJson)))
  let unexpectedSuccessOk :=
    isRestoreMalformed unexpectedSuccess && stoppedOk unexpectedSuccessEvents
  let (nonUtf8, nonUtf8Events) ←
    runChunkReply (.result (.ok (messagePayload (ByteArray.empty.push 0xFF))))
  let nonUtf8Ok := isRestoreMalformed nonUtf8 && stoppedOk nonUtf8Events
  let (secondChunkError, secondChunkEvents) ← do
    let fake ← fakeRestoreScript "server.deliver.orders"
      [flowAck, .result (.ok (replyText (createErrorJson restoreFailed)))]
    let (result, events) ← runRestore fake "ORDERS"
      { config := ordersConfig, chunks := #["abc".toUTF8, "def".toUTF8, "ghi".toUTF8] }
    pure (result, events)
  let secondChunkOk :=
    isRestoreApiError secondChunkError restoreFailed &&
      match secondChunkEvents with
      | [ .request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := _, timeoutMs := _ },
          .request { subject := "server.deliver.orders", payload := first, timeoutMs := _ },
          .request { subject := "server.deliver.orders", payload := second, timeoutMs := _ }] =>
        first == "abc".toUTF8 && second == "def".toUTF8
      | _ => false
  check name
    (apiErrorOk && malformedJsonOk && wrongTypeOk && unexpectedSuccessOk &&
      nonUtf8Ok && secondChunkOk)
    s!"apiError {describeRestore apiErrorResult}, malformed json {describeRestore malformedJson}, \
      wrong type {describeRestore wrongType}, unexpected success {describeRestore unexpectedSuccess}, \
      non-UTF-8 {describeRestore nonUtf8}, second chunk {describeRestore secondChunkError} \
      (events {repr secondChunkEvents})"

/-- A restore chunk request transport failure or settled request error is
reported unchanged and stops the restore without sending remaining chunks or
the terminator. -/
def restoreChunkTransportAndRequestFailures : IO Result := do
  let name :=
    "restoreStream propagates a chunk transport or request failure without sending remaining chunks or the terminator"
  let runChunkFailure (answer : RequestAnswer) :
      IO (Except (Error String) RestoreCompletion × List Event) := do
    let fake ← fakeRestoreScript "server.deliver.orders" [answer]
    runRestore fake "ORDERS"
      { config := ordersConfig, chunks := #["abc".toUTF8, "def".toUTF8] }
  let stoppedOk (events : List Event) : Bool :=
    match events with
    | [ .request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := _, timeoutMs := _ },
        .request { subject := "server.deliver.orders", payload := chunk, timeoutMs := 4321 }] =>
      chunk == "abc".toUTF8
    | _ => false
  let (transportResult, transportEvents) ← runChunkFailure (.transport "chunk transport down")
  let transportOk :=
    isRestoreTransport transportResult "chunk transport down" && stoppedOk transportEvents
  let (requestResult, requestEvents) ← runChunkFailure (.result (.error .timeout))
  let requestOk :=
    isRestoreRequestError requestResult .timeout && stoppedOk requestEvents
  check name (transportOk && requestOk)
    s!"transport {describeRestore transportResult}, timeout {describeRestore requestResult}, \
      transport events {repr transportEvents}, timeout events {repr requestEvents}"

/-- The final restore request's reply is decoded as a stream-create response:
an error envelope becomes `.apiError` with the whole error, and malformed,
wrong-typed, non-UTF-8 or empty replies become `.malformed`; transport and
request failures stay `.transport` and `.request`. -/
def restoreFinalReplyErrors : IO Result := do
  let name :=
    "restoreStream decodes the final reply as a stream-create response and maps its API error and malformed failures"
  let runFinal (finalAnswer : RequestAnswer) :
      IO (Except (Error String) RestoreCompletion × List Event) := do
    let fake ← fakeRestoreScript "server.deliver.orders"
      [flowAck, finalAnswer]
    runRestore fake "ORDERS"
      { config := ordersConfig, chunks := #["abc".toUTF8] }
  let finalEventsOk (events : List Event) : Bool :=
    match events with
    | [ .request { subject := "$JS.API.STREAM.RESTORE.ORDERS", payload := _, timeoutMs := _ },
        .request { subject := "server.deliver.orders", payload := chunk, timeoutMs := _ },
        .request { subject := "server.deliver.orders", payload := terminator, timeoutMs := _ }] =>
      chunk == "abc".toUTF8 && terminator == ByteArray.empty
    | _ => false
  let (apiErrorResult, apiErrorEvents) ← runFinal
    (.result (.ok (replyText (createErrorJson restoreFailed))))
  let apiErrorOk :=
    isRestoreApiError apiErrorResult restoreFailed && finalEventsOk apiErrorEvents
  let (malformedJson, malformedJsonEvents) ←
    runFinal (.result (.ok (replyText "{not json")))
  let malformedJsonOk :=
    isRestoreMalformed malformedJson && finalEventsOk malformedJsonEvents
  let (wrongType, wrongTypeEvents) ← runFinal
    (.result (.ok (replyText snapshotDirectJson)))
  let wrongTypeOk := isRestoreMalformed wrongType && finalEventsOk wrongTypeEvents
  let (nonUtf8, nonUtf8Events) ← runFinal
    (.result (.ok (messagePayload (ByteArray.empty.push 0xFF))))
  let nonUtf8Ok := isRestoreMalformed nonUtf8 && finalEventsOk nonUtf8Events
  let (emptyReply, emptyReplyEvents) ← runFinal (.result (.ok (replyText "")))
  let emptyReplyOk :=
    isRestoreMalformed emptyReply && finalEventsOk emptyReplyEvents
  let (transportResult, transportEvents) ←
    runFinal (.transport "final transport down")
  let transportOk :=
    isRestoreTransport transportResult "final transport down" &&
      finalEventsOk transportEvents
  let (requestResult, requestEvents) ← runFinal (.result (.error .noResponders))
  let requestOk :=
    isRestoreRequestError requestResult .noResponders && finalEventsOk requestEvents
  check name
    (apiErrorOk && malformedJsonOk && wrongTypeOk && nonUtf8Ok && emptyReplyOk &&
      transportOk && requestOk)
    s!"apiError {describeRestore apiErrorResult}, malformed json {describeRestore malformedJson}, \
      wrong type {describeRestore wrongType}, non-UTF-8 {describeRestore nonUtf8}, \
      empty reply {describeRestore emptyReply}, transport {describeRestore transportResult}, \
      request {describeRestore requestResult}"

/-! ## Existing surfaces -/

/-- The existing `Nats.JetStream.Api.Stream` purge subject builder and
`Nats.JetStream.Admin.Client` purge operation remain usable beside the new
snapshot and restore module. -/
def existingSurfacesControl : IO Result := do
  let name :=
    "the existing Api.Stream purge subject and Admin.Client purgeStream remain usable beside the snapshot client"
  let subjectOk :=
    (StreamSubject.purge? "ORDERS").toOption == some "$JS.API.STREAM.PURGE.ORDERS"
  let exchanges ← IO.mkRef ([] : List Nats.JetStream.Admin.Client.Exchange)
  let purgeJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_purge_response\"," ++
      "\"success\":true,\"purged\":3}"
  let adminHost : Nats.JetStream.Admin.Client.Host String :=
    { request := fun exchange => do
        exchanges.modify (fun recorded => recorded ++ [exchange])
        return .ok (.ok (replyText purgeJson)) }
  let adminClient : Nats.JetStream.Admin.Client String :=
    { host := adminHost, timeoutMs := 2345 }
  let purgeResult ← Nats.JetStream.Admin.Client.purgeStream adminClient "ORDERS"
  let recorded ← exchanges.get
  let outcomeOk :=
    match purgeResult with
    | .ok response => response.success && response.purged == 3
    | .error _ => false
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$JS.API.STREAM.PURGE.ORDERS" &&
        exchange.timeoutMs == 2345 &&
        String.fromUTF8? exchange.payload == some "{}"
    | _ => false
  check name (subjectOk && outcomeOk && exchangeOk)
    s!"subject {subjectOk}, outcome {outcomeOk}, exchange {exchangeOk}, \
      recorded {recorded.length}"

/-- The snapshot delivery subscription capacity bound is the server's
worst-case offered burst `maxInflight + 1`: nats-server v2.15.3 clamps
`window_size` to at most 32 MiB and `chunk_size` to at least 1 KiB, so
`maxInflight = wndSize / chunk_size ≤ 32768`, plus the empty terminal message;
a queue of that capacity accepts the burst and is a valid `Nats.Options`. -/
def subscriptionCapacityBound : IO Result := do
  let name :=
    "the snapshot delivery subscription capacity bound is 32769 messages: the server's worst-case 32768 in-flight chunks plus the terminal message"
  let bound := Nats.JetStream.Snapshot.maxSubscriptionCapacity
  let serverMaxInflight := 32768
  let serverWorstCaseBurst := serverMaxInflight + 1
  let options : Nats.Options := { queueCapacity := bound }
  let fits : Bool := decide (options.queueCapacity ≥ serverWorstCaseBurst)
  let valid := options.valid && options.queuePolicy == .dropNewest
  check name (bound == 32769 && bound == serverWorstCaseBurst && fits && valid)
    s!"bound {bound}, expected 32769, worst-case burst {serverWorstCaseBurst}, \
      fits {fits}, valid {options.valid}, policy {repr options.queuePolicy}"

/-- Every snapshot client check. -/
def run : IO (List Result) := do
  let receive ← snapshotReceiveAcksAndCompletes
  let prefixes ← snapshotPrefixesKeepAckSubject
  let terminals ← snapshotTerminalSuccessVariants
  let statuses ← snapshotTerminalProtocolStatuses
  let malformedChunks ← snapshotMalformedDataChunks
  let directErrors ← snapshotDirectResponseErrors
  let directFailures ← snapshotDirectRequestAndSubscribeFailures
  let receiveFailures ← snapshotReceiveFailures
  let ackFailure ← snapshotAckFailureStops
  let release ← snapshotReleasePrecedenceAndEveryPath
  let restoreSuccess ← restoreSuccessAndVerbatimDeliver
  let restoreZero ← restoreZeroChunks
  let restorePrefixes ← restorePrefixesAndDefaultState
  let restoreValidation ← restoreLocalValidation
  let restoreDirect ← restoreDirectResponseErrors
  let restoreDirectFailures ← restoreDirectRequestFailures
  let restoreChunkErrors ← restoreChunkReplyErrorsAndMalformed
  let restoreChunkFailures ← restoreChunkTransportAndRequestFailures
  let restoreFinal ← restoreFinalReplyErrors
  let existing ← existingSurfacesControl
  let capacity ← subscriptionCapacityBound
  return [receive, prefixes, terminals, statuses, malformedChunks, directErrors,
    directFailures, receiveFailures, ackFailure, release, restoreSuccess,
    restoreZero, restorePrefixes, restoreValidation, restoreDirect,
    restoreDirectFailures, restoreChunkErrors, restoreChunkFailures,
    restoreFinal, existing, capacity]

end NatsTest.JetStream.SnapshotClient
