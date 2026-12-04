/-
  The NATS micro service protocol: a service definition answering the discovery
  and status subjects.

  <https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-32.md>

  This API's discovery surface is the root subjects `$SRV.PING`, `$SRV.INFO`,
  and `$SRV.STATS`. The responder handles exact keys and uses no wildcard
  subscription. The configuration is a definition — name, version, description,
  string metadata and endpoints — plus runtime statistics its handlers feed.

  Each response carries the standard fields `type`, `name`, `id`, `version` and
  `metadata`. ADR-32 assigns the instance `id` at startup, so `build` generates
  it rather than taking it from the definition; all three responses report that
  one value. `INFO` adds `description` and one entry per endpoint, each stating
  the endpoint's `name`, its actual `subject`, its `queue_group` and its
  `metadata`; `PING` deliberately has no endpoint array.
  `STATS` adds `started` — an RFC3339 UTC timestamp — and one entry per
  endpoint with `num_requests`, `num_errors`, `last_error`, `processing_time`
  and `average_processing_time` in nanoseconds. `average_processing_time` is
  the total divided by the request count, truncated, and zero when no request
  ran, as ADR-32 defines it.

  ADR-32 permits an endpoint's `data` member to carry implementation-specific
  JSON and defines no in-flight member.  The in-flight count this module
  tracks is therefore reported as `data.in_flight`, never as a standard field.

  The exact-key responder runtime exposes no queue-group argument, so an
  endpoint is served on its own single subscription and reports an empty
  `queue_group`; advertising a group the responder does not join would be a
  claim about routing the service does not make.

  Counting happens in the endpoint handler the responder calls.  The runtime
  invokes `Handler.respond` only after the pure session accepted the request
  and scheduled its pending entry, so a counted request is accepted work, and
  the handler's exception is the runtime's own error path.  Discovery requests
  are answered by separate handlers and never enter an endpoint's counters.

  The clock is injectable: a caller supplies both a wall clock, read once for
  `STATS.started`, and a monotonic clock, read around each endpoint handler to
  measure processing time.  `Clock.production` uses the standard library's
  clocks; a test supplies its own.
-/
import Nats.Service.Session
import Std.Sync.Mutex
import Std.Time

namespace Nats.Service
namespace Micro

open Nats.Wire

/-- One configured endpoint: the name `INFO` and `STATS` report, its metadata,
and the handler that answers its subject.

The endpoint's subject is its handler's subject.  Carrying the handler rather
than a subject string keeps the reported subject and the subscribed key the
same value, so `INFO` cannot describe one key while the responder answers
another. -/
structure Endpoint where
  /-- The endpoint name `INFO` and `STATS` report. -/
  name : String
  /-- The endpoint's metadata, an object of string values. -/
  metadata : List (String × String) := []
  /-- The handler answering the endpoint's exact subject. -/
  handler : Handler

/-- The service definition the three verbs describe.

`name` is the kind of service, shared by every instance. `metadata` is an
object of string values. The instance `id` is not part of the definition:
ADR-32 assigns it at startup, and `build` generates it. Every field is part of
the definition the responses report, so a change to any of them is a new
definition rather than a mutation of a running one. -/
structure Definition where
  /-- The kind of service, shared by every instance of it. -/
  name : String
  /-- The service version. -/
  version : String
  /-- A human-readable description of the service. -/
  description : String := ""
  /-- The service's metadata, an object of string values. -/
  metadata : List (String × String) := []
  /-- The endpoints the service answers, in the order `INFO` and `STATS`
  report them. -/
  endpoints : List Endpoint := []

/-- The times the service reads: the wall clock for its start time and a
monotonic clock for handler duration.

The wall clock is read once, when the service is built.  The monotonic clock is
read before and after each endpoint handler's work, so its differences are
durations no wall-clock adjustment can make negative. -/
structure Clock where
  /-- The current wall time. -/
  wallNow : IO Std.Time.Timestamp
  /-- A monotonically nondecreasing count of nanoseconds. -/
  monotonicNanos : IO Nat

/-- The production clocks: the standard library's wall clock and monotonic
nanosecond counter. -/
def Clock.production : Clock where
  wallNow := Std.Time.Timestamp.now
  monotonicNanos := IO.monoNanosNow

/-- `timestamp` as an RFC3339 UTC string, which is the form `STATS.started`
uses.

The pattern is the CLDR/Java-style language `Std.Time.DateTime.format` reads,
not strftime: `yyyy`, `MM`, `dd`, `HH`, `mm` and `ss` are fields, and a quoted
literal such as `'T'` or `'Z'` is emitted unchanged.  The rendering is second
precision. -/
def formatUtc (timestamp : Std.Time.Timestamp) : String :=
  (Std.Time.DateTime.ofTimestamp timestamp Std.Time.TimeZone.ZoneRules.UTC).format
    "yyyy-MM-dd'T'HH:mm:ss'Z'"

/-- One endpoint's counters and timing, as `STATS` reports them.

`lastError` is the last handler exception's message; `STATS` renders it as an
empty string when there has been none, as ADR-32 specifies.  `processingNanos`
is the total time spent inside the handler, in nanoseconds, including the time
a failed handler spent before it raised. -/
structure EndpointStats where
  /-- Accepted requests the handler was invoked for. -/
  numRequests : Nat := 0
  /-- Handler invocations that raised. -/
  numErrors : Nat := 0
  /-- The last handler exception's message, when one raised. -/
  lastError : Option String := none
  /-- Total handler time, in nanoseconds. -/
  processingNanos : Nat := 0
  /-- Handlers currently running. -/
  inFlight : Nat := 0
  deriving Repr, Inhabited

/-- The ADR-32 average: total processing time divided by the request count,
truncated to a whole number, and zero when no request ran. -/
def EndpointStats.averageProcessingNanos (stats : EndpointStats) : Nat :=
  if stats.numRequests = 0 then 0
  else stats.processingNanos / stats.numRequests

/-- Why a definition cannot be served.

The constructors name the offending subject, so a caller can report or branch on
the condition without matching message text. -/
inductive BuildError where
  /-- A configured endpoint uses a subject reserved for service discovery. -/
  | reservedSubject (subject : String)
  /-- Two configured endpoints claim the same subject. -/
  | duplicateSubject (subject : String)
  deriving Repr, DecidableEq

/-- A build error in words, for a caller that reports it. -/
def BuildError.message : BuildError → String
  | .reservedSubject subject =>
    s!"the endpoint subject {subject} is reserved for service discovery"
  | .duplicateSubject subject =>
    s!"the endpoint subject {subject} is claimed by more than one endpoint"

/-- A running micro service: the exact-key routing, the exact subjects the
responder subscribes to, the generated instance identifier, and the start time
`STATS` reports. -/
structure Micro where
  /-- The service mapping each exact key to its handler. -/
  service : Service
  /-- The exact subjects to subscribe. -/
  subjects : List String
  /-- The instance identifier the three response objects report. -/
  id : String
  /-- The RFC3339 UTC start time `STATS` reports. -/
  started : String

/-! ## JSON rendering -/

/-- `text` as the inside of a JSON string literal: quotes, backslashes and
control characters escaped, everything else unchanged.

A control character below U+0020 is written as `\n`, `\r` or `\t` where one of
those names it, and as a four-digit `\uXXXX` escape otherwise, so every value
yields valid JSON.  Quotes and backslashes use their two-character escapes.

The rule is the one `Nats.Connection.escapeJson` states for `CONNECT`; it is
restated here so the service protocol does not depend on the client connection
machine, which is outside the service layer's dependencies. -/
private def escapeJson (text : String) : String :=
  let step (acc : List Char) (char : Char) : List Char :=
    match char with
    | '"' => '"' :: '\\' :: acc
    | '\\' => '\\' :: '\\' :: acc
    | '\n' => 'n' :: '\\' :: acc
    | '\r' => 'r' :: '\\' :: acc
    | '\t' => 't' :: '\\' :: acc
    | char =>
      if char.toNat < 0x20 then
        -- `\u` takes four hex digits.  These controls are all below U+0020, so
        -- the two leading digits are zero and the value fits the trailing two.
        hexDigit (char.toNat % 16) :: hexDigit (char.toNat / 16) ::
          '0' :: '0' :: 'u' :: '\\' :: acc
      else
        char :: acc
  String.ofList ((text.toList.foldl step []).reverse)

/-- `text` as a JSON string literal. -/
private def jsonString (text : String) : String :=
  "\"" ++ escapeJson text ++ "\""

/-- A JSON object from already-rendered member values, in the given order. -/
private def jsonObject (members : List (String × String)) : String :=
  "{" ++ String.intercalate "," (members.map fun member =>
    jsonString member.1 ++ ":" ++ member.2) ++ "}"

/-- A metadata object: string keys with string values. -/
private def metadataJson (metadata : List (String × String)) : String :=
  jsonObject (metadata.map fun member => (member.1, jsonString member.2))

/-- The `PING` response for a definition and its instance id: the standard
fields only. -/
def encodePing (definition : Definition) (id : String) : String :=
  jsonObject [
    ("type", jsonString "io.nats.micro.v1.ping_response"),
    ("name", jsonString definition.name),
    ("id", jsonString id),
    ("version", jsonString definition.version),
    ("metadata", metadataJson definition.metadata)
  ]

/-- One `INFO` endpoint entry. -/
private def endpointInfoJson (endpoint : Endpoint) : String :=
  jsonObject [
    ("name", jsonString endpoint.name),
    ("subject", jsonString endpoint.handler.subject),
    ("queue_group", jsonString ""),
    ("metadata", metadataJson endpoint.metadata)
  ]

/-- The `INFO` response for a definition and its instance id: the standard
fields, the description, and every endpoint's name, subject, queue group and
metadata. -/
def encodeInfo (definition : Definition) (id : String) : String :=
  jsonObject [
    ("type", jsonString "io.nats.micro.v1.info_response"),
    ("name", jsonString definition.name),
    ("id", jsonString id),
    ("version", jsonString definition.version),
    ("metadata", metadataJson definition.metadata),
    ("description", jsonString definition.description),
    ("endpoints", "[" ++ String.intercalate ","
      (definition.endpoints.map endpointInfoJson) ++ "]")
  ]

/-- One `STATS` endpoint entry.  The in-flight count sits in the permitted
`data` object; the counters and timings are the standard members. -/
private def endpointStatsJson (endpoint : Endpoint) (stats : EndpointStats) : String :=
  jsonObject [
    ("name", jsonString endpoint.name),
    ("subject", jsonString endpoint.handler.subject),
    ("queue_group", jsonString ""),
    ("num_requests", toString stats.numRequests),
    ("num_errors", toString stats.numErrors),
    ("last_error", jsonString (stats.lastError.getD "")),
    ("data", jsonObject [("in_flight", toString stats.inFlight)]),
    ("processing_time", toString stats.processingNanos),
    ("average_processing_time", toString stats.averageProcessingNanos)
  ]

/-- The `STATS` response for a definition, its instance id, its start time and
one stats entry per endpoint: the standard fields, every endpoint's counters and
timings, and the RFC3339 UTC start time. -/
def encodeStats (definition : Definition) (id : String) (started : String)
    (stats : List EndpointStats) : String :=
  let entries := (definition.endpoints.zip stats).map fun pair =>
    endpointStatsJson pair.1 pair.2
  jsonObject [
    ("type", jsonString "io.nats.micro.v1.stats_response"),
    ("name", jsonString definition.name),
    ("id", jsonString id),
    ("version", jsonString definition.version),
    ("metadata", metadataJson definition.metadata),
    ("endpoints", "[" ++ String.intercalate "," entries ++ "]"),
    ("started", jsonString started)
  ]

/-! ## Handlers -/

/-- The `PING` response bytes for a definition and its instance id. -/
private def pingBytes (definition : Definition) (id : String) : Wire.Bytes :=
  (encodePing definition id).toUTF8

/-- The `INFO` response bytes for a definition and its instance id. -/
private def infoBytes (definition : Definition) (id : String) : Wire.Bytes :=
  (encodeInfo definition id).toUTF8

/-- The `STATS` response bytes for a definition, its instance id, its start time
and one stats entry per endpoint, in the definition's endpoint order. -/
private def statsBytes (definition : Definition) (id : String) (started : String)
    (stats : List EndpointStats) : Wire.Bytes :=
  (encodeStats definition id started stats).toUTF8

private def pingContract (definition : Definition) (id : String) : Contract where
  accepts := fun _ => true
  relates := fun _ _ response => response = pingBytes definition id

private def infoContract (definition : Definition) (id : String) : Contract where
  accepts := fun _ => true
  relates := fun _ _ response => response = infoBytes definition id

private def statsContract (definition : Definition) (id : String) (started : String) :
    Contract where
  accepts := fun _ => true
  relates := fun _ _ response => ∃ stats : List EndpointStats,
    response = statsBytes definition id started stats

private def pingHandler (definition : Definition) (id : String)
    (subject : String) : Handler where
  subject := subject
  contract := pingContract definition id
  respond := fun _ _ _ =>
    pure ⟨{ headers := none, bytes := pingBytes definition id }, rfl⟩

private def infoHandler (definition : Definition) (id : String)
    (subject : String) : Handler where
  subject := subject
  contract := infoContract definition id
  respond := fun _ _ _ =>
    pure ⟨{ headers := none, bytes := infoBytes definition id }, rfl⟩

private def statsHandler (definition : Definition) (id : String) (started : String)
    (snapshot : IO (List EndpointStats)) (subject : String) : Handler where
  subject := subject
  contract := statsContract definition id started
  respond := fun _ _ _ => do
    let current ← snapshot
    pure ⟨{ headers := none, bytes := statsBytes definition id started current },
      ⟨current, rfl⟩⟩

/-- The three discovery verbs. -/
private inductive Verb where
  | ping
  | info
  | stats

/-- The protocol's spelling of a verb. -/
private def Verb.text : Verb → String
  | .ping => "PING"
  | .info => "INFO"
  | .stats => "STATS"

/-- The first subject that occurs more than once in the list, when one does. -/
private def duplicateSubject? : List String → Option String
  | [] => none
  | subject :: rest =>
    if rest.contains subject then some subject
    else duplicateSubject? rest

/-- A fresh service instance identifier: the monotonic clock and eight random
bytes, the composition `Nats.JetStream.Object` uses for a fresh chunk-group
identifier. It is included in the service responses and is not a
cryptographic-security promise. -/
private def freshInstanceId : IO String := do
  let nanos ← IO.monoNanosNow
  let random ← IO.getRandomBytes 8
  return s!"{nanos}{hexOf random}"

/-- The discovery subjects built for a definition and its generated response id. -/
private def discoveryKeys (definition : Definition) (id : String) :
    List (Verb × String) :=
  let keysFor (verb : Verb) : List (Verb × String) :=
    let verbText := verb.text
    [ (verb, s!"$SRV.{verbText}")
    , (verb, s!"$SRV.{verbText}.{definition.name}")
    , (verb, s!"$SRV.{verbText}.{definition.name}.{id}") ]
  ([Verb.ping, Verb.info, Verb.stats] : List Verb).flatMap keysFor

private def discoveryHandler (definition : Definition) (id : String)
    (started : String) (snapshot : IO (List EndpointStats)) :
    Verb × String → Handler
  | (verb, subject) =>
    match verb with
    | .ping => pingHandler definition id subject
    | .info => infoHandler definition id subject
    | .stats => statsHandler definition id started snapshot subject

/-- One endpoint with its counters.  Each endpoint owns its own mutex, so two
endpoints' handler work does not serialize on one counter lock. -/
private structure EndpointRuntime where
  endpoint : Endpoint
  stats : Std.Mutex EndpointStats

/-- Wrap an endpoint handler so its accepted work updates that endpoint's
counters.

The request count and the in-flight increment happen before the handler is
invoked; the in-flight decrement and the duration happen after it returns or
raises.  A handler that raises is counted as an error with its message, and the
exception is re-raised so the responder's own fault path still reports it and
releases the pending entry.  The handler's contract and subject are unchanged:
the wrapper measures the work, it does not alter what the answer promises. -/
private def instrument (clock : Clock) (stats : Std.Mutex EndpointStats)
    (handler : Handler) : Handler where
  subject := handler.subject
  contract := handler.contract
  respond := fun payload headers accepted => do
    let start ← clock.monotonicNanos
    stats.atomically (modify fun current => { current with
      numRequests := current.numRequests + 1
      inFlight := current.inFlight + 1 })
    try
      let answer ← handler.respond payload headers accepted
      let stop ← clock.monotonicNanos
      stats.atomically (modify fun current => { current with
        inFlight := current.inFlight - 1
        processingNanos := current.processingNanos + (stop - start) })
      return answer
    catch error =>
      let stop ← clock.monotonicNanos
      stats.atomically (modify fun current => { current with
        inFlight := current.inFlight - 1
        numErrors := current.numErrors + 1
        lastError := some (toString error)
        processingNanos := current.processingNanos + (stop - start) })
      throw error

/-- A handler returned for a key owns that key: the lookup compares the
handler's own subject with the requested key. -/
private theorem find?_subject_eq {handlers : List Handler} {subject : String}
    {handler : Handler}
    (found : handlers.find? (fun candidate => candidate.subject == subject) =
      some handler) :
    handler.subject = subject := by
  have compared : (handler.subject == subject) = true :=
    List.find?_some (p := fun candidate => candidate.subject == subject)
      (l := handlers) (a := handler) found
  exact beq_iff_eq.mp compared

/-- The service routing every given handler by its exact key.

`build` refuses a discovery-key endpoint and a repeated endpoint subject before
calling this, so every key here is distinct. -/
private def serviceOf (handlers : List Handler) : Service where
  handlerFor := fun subject =>
    handlers.find? (fun candidate => candidate.subject == subject)
  handlerFor_is_keyed := by
    intro subject handler found
    exact find?_subject_eq found

/-- Build the micro service for a definition: subscribe to the root discovery
subjects and every configured endpoint, and answer the verbs from the
definition.

The instance id is generated once, before the handlers are built, and the same
value is reported by all three verbs.

The endpoint set must be servable as configured.  A subject reserved for
discovery is refused with `reservedSubject`, and a subject two endpoints claim is
refused with `duplicateSubject`, naming the subject; both checks run before the
start time is read, so a refused definition has no responder.  A valid
definition's start time is read once from the wall clock. -/
def build (clock : Clock) (definition : Definition) : IO (Except BuildError Micro) := do
  let id ← freshInstanceId
  let discovery := discoveryKeys definition id
  let discoverySubjects := discovery.map fun entry => entry.2
  let endpointSubjects := definition.endpoints.map fun endpoint => endpoint.handler.subject
  match endpointSubjects.find? (fun subject => discoverySubjects.contains subject) with
  | some subject => return .error (.reservedSubject subject)
  | none =>
    match duplicateSubject? endpointSubjects with
    | some subject => return .error (.duplicateSubject subject)
    | none =>
      let started ← clock.wallNow
      let started := formatUtc started
      let runtimes ← definition.endpoints.mapM fun endpoint => do
        let stats ← Std.Mutex.new ({} : EndpointStats)
        pure ({ endpoint := endpoint, stats := stats } : EndpointRuntime)
      let snapshot : IO (List EndpointStats) :=
        runtimes.mapM fun runtime => runtime.stats.atomically do get
      let endpointHandlers := runtimes.map fun runtime =>
        instrument clock runtime.stats runtime.endpoint.handler
      let discoveryHandlers :=
        discovery.map (discoveryHandler definition id started snapshot)
      let subjects := discoverySubjects ++ endpointSubjects
      return .ok
        { service := serviceOf (discoveryHandlers ++ endpointHandlers)
          subjects
          id
          started }

end Micro
end Nats.Service
