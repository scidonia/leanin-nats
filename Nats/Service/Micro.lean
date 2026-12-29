/-
  The NATS micro service protocol: a service definition answering the discovery
  and status subjects.

  <https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-32.md>

  This API's discovery surface is the root subjects `<prefix>.PING`,
  `<prefix>.INFO` and `<prefix>.STATS`, where `<prefix>` is the definition's
  configurable `discoveryPrefix` and defaults to `$SRV`. A configured
  `queueGroup` is reported per endpoint in `INFO` and `STATS` and defaults to no
  queue group (`""`). The responder handles exact keys and uses no wildcard
  subscription. The configuration is a definition — name, version, description,
  string metadata, discovery prefix, queue group and endpoints — plus runtime
  statistics its handlers feed.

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

  The exact-key responder runtime takes no queue-group argument, so the core
  model records the configured `queueGroup` and reports it in `INFO` and
  `STATS` (empty when unset); joining the configured group on an endpoint's
  subscription belongs to the serving layer that subscribes the subjects.

  `build` refuses an invalid name, version, discovery prefix or configured queue
  group before generating the id, and reserved or duplicate endpoint subjects
  after it; every refusal returns before the start time is read or a responder
  is created. The `name` is 1–64 characters from `[A-Za-z0-9_-]`; the `version`
  is SemVer 2.0, the `discoveryPrefix` a publish subject and the `queueGroup` a
  NATS token; each refusal names the offending value in a typed `BuildError`.

  Counting follows ADR-32's handler-return timing in the endpoint handler the
  responder calls.  The runtime invokes the handler only after the pure session
  accepted the request and scheduled its pending entry, so a counted request is
  accepted work.  While a handler runs only `inFlight` is raised; when it
  returns, `num_requests`, `processing_time` and the in-flight decrement are
  recorded; when it raises, those return updates also record `num_errors` and
  `last_error` and the endpoint answers with an ADR-32 service-error response
  (`formatErrorHeaders` with code `500` and an empty payload) instead of
  propagating the exception.  The wrapped handler's contract keeps the original
  relation for normal answers and additionally admits exactly those formatted
  error responses.  Discovery requests are answered by separate handlers and
  never enter an endpoint's counters.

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
  /-- The service version, a SemVer 2.0 version. -/
  version : String
  /-- A human-readable description of the service. -/
  description : String := ""
  /-- The service's metadata, an object of string values. -/
  metadata : List (String × String) := []
  /-- The endpoints the service answers, in the order `INFO` and `STATS`
  report them. -/
  endpoints : List Endpoint := []
  /-- The discovery subject prefix, used verbatim including case. -/
  discoveryPrefix : String := "$SRV"
  /-- The queue group endpoint subscriptions join, or `none` for no group. -/
  queueGroup : Option String := none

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

`lastError` is the last handler exception's message, recorded when the handler
returned with an error; `STATS` renders it as an empty string when there has
been none, as ADR-32 specifies.  `processingNanos` is the total time spent
inside the handler, in nanoseconds, including the time a failed handler spent
before it raised; counters and timing update when the handler returns or
raises. -/
structure EndpointStats where
  /-- Accepted requests whose handler returned or raised. -/
  numRequests : Nat := 0
  /-- Handler invocations that raised, recorded on the handler's error return. -/
  numErrors : Nat := 0
  /-- The last handler exception's message, recorded on the handler's error
  return, when one raised. -/
  lastError : Option String := none
  /-- Total handler time, in nanoseconds, recorded when the handler returns or
  raises. -/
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

The constructors name the offending value, so a caller can report or branch on
the condition without matching message text. -/
inductive BuildError where
  /-- The service name is not 1–64 characters from the accepted set. -/
  | invalidName (name : String)
  /-- The service version is not a valid semantic version. -/
  | invalidVersion (version : String)
  /-- The discovery subject prefix is not a publish subject. -/
  | invalidDiscoveryPrefix (subjectPrefix : String)
  /-- The configured queue group is not a single NATS token. -/
  | invalidQueueGroup (group : String)
  /-- A configured endpoint uses a subject reserved for service discovery. -/
  | reservedSubject (subject : String)
  /-- Two configured endpoints claim the same subject. -/
  | duplicateSubject (subject : String)
  deriving Repr, DecidableEq

/-- A build error in words, for a caller that reports it. -/
def BuildError.message : BuildError → String
  | .invalidName name =>
    s!"the service name {name} must be 1 to 64 characters from [A-Za-z0-9_-]"
  | .invalidVersion version =>
    s!"the service version {version} is not a valid semantic version"
  | .invalidDiscoveryPrefix subjectPrefix =>
    s!"the discovery subject prefix {subjectPrefix} is not a valid publish subject"
  | .invalidQueueGroup group =>
    s!"the queue group {group} is not a valid single-token queue-group name"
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
  /-- The configured endpoint queue group, or `none` when no group is joined. -/
  queueGroup : Option String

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

/-- One `INFO` endpoint entry, reporting `queueGroup` as the endpoint's queue
group (empty when none is configured). -/
private def endpointInfoJson (queueGroup : String) (endpoint : Endpoint) : String :=
  jsonObject [
    ("name", jsonString endpoint.name),
    ("subject", jsonString endpoint.handler.subject),
    ("queue_group", jsonString queueGroup),
    ("metadata", metadataJson endpoint.metadata)
  ]

/-- The `INFO` response for a definition and its instance id: the standard
fields, the description, and every endpoint's name, subject, queue group and
metadata. -/
def encodeInfo (definition : Definition) (id : String) : String :=
  let queueGroup := definition.queueGroup.getD ""
  jsonObject [
    ("type", jsonString "io.nats.micro.v1.info_response"),
    ("name", jsonString definition.name),
    ("id", jsonString id),
    ("version", jsonString definition.version),
    ("metadata", metadataJson definition.metadata),
    ("description", jsonString definition.description),
    ("endpoints", "[" ++ String.intercalate ","
      (definition.endpoints.map (endpointInfoJson queueGroup)) ++ "]")
  ]

/-- One `STATS` endpoint entry.  The in-flight count sits in the permitted
`data` object; the counters and timings are the standard members. -/
private def endpointStatsJson (queueGroup : String) (endpoint : Endpoint)
    (stats : EndpointStats) : String :=
  jsonObject [
    ("name", jsonString endpoint.name),
    ("subject", jsonString endpoint.handler.subject),
    ("queue_group", jsonString queueGroup),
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
  let queueGroup := definition.queueGroup.getD ""
  let entries := (definition.endpoints.zip stats).map fun pair =>
    endpointStatsJson queueGroup pair.1 pair.2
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

/-! ## Definition validation -/

/-- A character allowed in a service name: ASCII `A-Z`, `a-z`, `0-9`, `_` or
`-`. -/
private def isNameChar (char : Char) : Bool :=
  let code := char.toNat
  decide (65 ≤ code ∧ code ≤ 90) ||
    decide (97 ≤ code ∧ code ≤ 122) ||
    decide (48 ≤ code ∧ code ≤ 57) ||
    char == '_' || char == '-'

/-- A service name is 1–64 characters from the accepted set. -/
private def isValidServiceName (name : String) : Bool :=
  let chars := name.toList
  decide (1 ≤ chars.length ∧ chars.length ≤ 64) && chars.all isNameChar

private def isAsciiDigitChar (char : Char) : Bool :=
  let code := char.toNat
  decide (48 ≤ code ∧ code ≤ 57)

private def isAsciiAlphaChar (char : Char) : Bool :=
  let code := char.toNat
  decide ((65 ≤ code ∧ code ≤ 90) ∨ (97 ≤ code ∧ code ≤ 122))

/-- A character allowed in a SemVer prerelease or build identifier. -/
private def isSemVerIdentifierChar (char : Char) : Bool :=
  isAsciiDigitChar char || isAsciiAlphaChar char || char == '-'

/-- A core numeric identifier: `0`, or a nonzero digit followed by digits. -/
private def isCoreNumericIdentifier (chars : List Char) : Bool :=
  match chars with
  | [] => false
  | '0' :: [] => true
  | first :: rest =>
    let code := first.toNat
    decide (49 ≤ code ∧ code ≤ 57) && rest.all isAsciiDigitChar

/-- A SemVer prerelease identifier: a nonempty run of ASCII alphanumerics and
hyphens that is not an all-digit run with a leading zero. -/
private def isPrereleaseIdentifier (chars : List Char) : Bool :=
  match chars with
  | [] => false
  | head :: rest =>
    chars.all isSemVerIdentifierChar &&
      !(chars.all isAsciiDigitChar && !rest.isEmpty && head == '0')

/-- A SemVer build identifier: any nonempty run of ASCII alphanumerics and
hyphens. -/
private def isBuildIdentifier (chars : List Char) : Bool :=
  !chars.isEmpty && chars.all isSemVerIdentifierChar

/-- Split a character list at every occurrence of `delimiter`, keeping empty
pieces. -/
private def splitOnChar (delimiter : Char) : List Char → List (List Char)
  | [] => [[]]
  | char :: rest =>
    if char = delimiter then
      [] :: splitOnChar delimiter rest
    else
      match splitOnChar delimiter rest with
      | [] => [[char]]
      | token :: tokens => (char :: token) :: tokens

/-- Split a character list at the first occurrence of `delimiter`, if any. -/
private def splitFirstChar (delimiter : Char) :
    List Char → Option (List Char × List Char)
  | [] => none
  | char :: rest =>
    if char = delimiter then
      some ([], rest)
    else
      match splitFirstChar delimiter rest with
      | none => none
      | some (before, after) => some (char :: before, after)

/-- Three dot-separated core numeric identifiers. -/
private def hasValidSemVerCore (core : List Char) : Bool :=
  match splitOnChar '.' core with
  | [major, minor, patch] =>
    isCoreNumericIdentifier major &&
      isCoreNumericIdentifier minor &&
      isCoreNumericIdentifier patch
  | _ => false

/-- Every dot-separated identifier of a section satisfies `valid`. -/
private def allValidIdentifiers (valid : List Char → Bool)
    (identifiers : List Char) : Bool :=
  (splitOnChar '.' identifiers).all valid

/-- The SemVer 2.0 grammar used by ADR-32 clients: `major.minor.patch`,
optionally followed by a `-` prerelease and/or a `+` build metadata section,
with no leading `v`. -/
private def isValidSemVer (version : String) : Bool :=
  let chars := version.toList
  let (beforeBuild, build) :=
    match splitFirstChar '+' chars with
    | some (before, after) => (before, some after)
    | none => (chars, none)
  let (core, prerelease) :=
    match splitFirstChar '-' beforeBuild with
    | some (before, after) => (before, some after)
    | none => (beforeBuild, none)
  hasValidSemVerCore core &&
    (match prerelease with
      | none => true
      | some identifiers => allValidIdentifiers isPrereleaseIdentifier identifiers) &&
    (match build with
      | none => true
      | some identifiers => allValidIdentifiers isBuildIdentifier identifiers)

/-- A fresh service instance identifier: the monotonic clock and eight random
bytes, the composition `Nats.JetStream.Object` uses for a fresh chunk-group
identifier. It is included in the service responses and is not a
cryptographic-security promise. -/
private def freshInstanceId : IO String := do
  let nanos ← IO.monoNanosNow
  let random ← IO.getRandomBytes 8
  return s!"{nanos}{hexOf random}"

/-- The discovery subjects built for a definition and its generated response id,
under the definition's configured discovery prefix. -/
private def discoveryKeys (definition : Definition) (id : String) :
    List (Verb × String) :=
  let subjectPrefix := definition.discoveryPrefix
  let keysFor (verb : Verb) : List (Verb × String) :=
    let verbText := verb.text
    [ (verb, s!"{subjectPrefix}.{verbText}")
    , (verb, s!"{subjectPrefix}.{verbText}.{definition.name}")
    , (verb, s!"{subjectPrefix}.{verbText}.{definition.name}.{id}") ]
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

/-- The relation an instrumented endpoint handler's contract admits beyond its
original contract: an ADR-32 service-error response, whose header block is
`formatErrorHeaders`'s output for some code and description and whose payload
is empty. -/
private def relatesErrorResponse (headers : Option Headers.HeaderBlock)
    (bytes : Wire.Bytes) : Prop :=
  bytes = ByteArray.empty ∧
    ∃ code description, headers = some (formatErrorHeaders code description)

/-- The error-tolerant contract an endpoint wrapper carries: it accepts what
the original contract accepts, relates normal answers exactly as the original
contract does, and additionally admits exactly the formatted ADR-32 error
responses. -/
private def errorTolerantContract (contract : Contract) : Contract where
  accepts := contract.accepts
  relates := fun payload headers bytes =>
    contract.relates payload headers bytes ∨ relatesErrorResponse headers bytes

/-- Run one handler invocation under the endpoint's ADR-32 accounting and error
conversion.

While the work runs only `inFlight` is raised.  On return or failure the
in-flight decrement, the request count and the duration are recorded; a failure
additionally records the error count and last-error message, and its answer is
the formatted ADR-32 error response with code `500` and an empty payload under
the error-tolerant contract.  A normal answer keeps the original relation's
proof. -/
private def account {contract : Contract} {payload : Wire.Bytes}
    (clock : Clock) (stats : Std.Mutex EndpointStats)
    (work : IO (Answer contract payload)) :
    IO (Answer (errorTolerantContract contract) payload) := do
  let start ← clock.monotonicNanos
  stats.atomically (modify fun current => { current with
    inFlight := current.inFlight + 1 })
  try
    let answer ← work
    let stop ← clock.monotonicNanos
    stats.atomically (modify fun current => { current with
      inFlight := current.inFlight - 1
      numRequests := current.numRequests + 1
      processingNanos := current.processingNanos + (stop - start) })
    return ⟨answer.response, Or.inl answer.satisfies⟩
  catch error =>
    let stop ← clock.monotonicNanos
    let message := toString error
    stats.atomically (modify fun current => { current with
      inFlight := current.inFlight - 1
      numRequests := current.numRequests + 1
      numErrors := current.numErrors + 1
      lastError := some message
      processingNanos := current.processingNanos + (stop - start) })
    return ⟨serviceErrorResponse 500 message,
      Or.inr ⟨rfl, 500, message, rfl⟩⟩

/-- Wrap an endpoint handler so its accepted work updates that endpoint's
counters and its failures answer with an ADR-32 service error.

Both `respond` and `respondWithPublish` are wrapped through the same accounting
and error conversion; `respondWithPublish` passes the caller's publish action
through to the wrapped handler, so a handler overriding either entry point is
covered.  The handler's subject is unchanged, and its contract is the
error-tolerant wrapper contract: normal answers uphold the original relation
and failures answer with the formatted service-error response. -/
private def instrument (clock : Clock) (stats : Std.Mutex EndpointStats)
    (handler : Handler) : Handler where
  subject := handler.subject
  contract := errorTolerantContract handler.contract
  respond := fun payload headers accepted =>
    account clock stats (handler.respond payload headers accepted)
  respondWithPublish := fun publish payload headers accepted =>
    account clock stats
      (handler.respondWithPublish publish payload headers accepted)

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

/-- Build the micro service for a definition: subscribe to the discovery
subjects under the configured prefix and every configured endpoint, and answer
the verbs from the definition.

The checks run in this order: the name (`invalidName`), the SemVer version
(`invalidVersion`), the discovery prefix (`invalidDiscoveryPrefix`), the
configured queue group (`invalidQueueGroup`), an endpoint subject reserved for
discovery (`reservedSubject`), and a subject two endpoints claim
(`duplicateSubject`), each naming the offending value. The first four checks
return before the instance id is generated, the reserved and duplicate subject
checks after it, and every refusal returns before the start time is read or a
responder is created. The instance id is generated once, before the reserved
and duplicate checks and the handlers, and the same value is reported by all
three verbs. A valid definition's start time is read once from the wall
clock. -/
def build (clock : Clock) (definition : Definition) : IO (Except BuildError Micro) := do
  if !isValidServiceName definition.name then
    return .error (.invalidName definition.name)
  if !isValidSemVer definition.version then
    return .error (.invalidVersion definition.version)
  if !Nats.isPublishSubject definition.discoveryPrefix then
    return .error (.invalidDiscoveryPrefix definition.discoveryPrefix)
  match definition.queueGroup with
  | some group =>
    if !Nats.isQueueGroup group then
      return .error (.invalidQueueGroup group)
  | none => pure ()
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
          started
          queueGroup := definition.queueGroup }

end Micro
end Nats.Service
