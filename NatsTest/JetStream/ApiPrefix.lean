/-
  Checks for `Nats.JetStream.ApiPrefix` and the API-prefix parameter of the
  JetStream subject and request builders.

  The prefix checks pin the default `$JS.API`, the `$JS.<domain>.API` and
  custom-prefix construction, and the refusals of malformed domains and
  prefixes, pairing every refusal with an accepted control in the same run.

  The subject checks drive every leaf subject builder through the default, a
  domain prefix and a custom prefix, asserting the exact subject for each
  route: stream create, info, update, delete, purge, list and names; consumer
  create, info, delete, pause, list and names; message delete; direct get;
  account info; stream message get; and KV bucket purge.  The request checks
  drive every request `make?` through the same three prefixes and assert the
  exact prefixed subject and exact compressed body, so a request builder that
  dropped the prefix or altered a body under a configured prefix fails.

  Configured prefixes keep the existing name and configuration refusals: a
  malformed stream, consumer or bucket name, a configuration naming another
  stream or consumer, and a refused selector are refused under the domain and
  custom prefixes as well as the default, paired with valid controls in the
  same run.  The account checks keep `accountSubject` and the default
  `InfoRequest` at `$JS.API.INFO` while `InfoRequest.make?` accepts a
  configured prefix.
-/
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Msg
import Nats.JetStream.Api.Direct
import Nats.JetStream.Api.Account
import Nats.JetStream.Get
import Nats.JetStream.Kv.Purge
import NatsTest.Harness

namespace NatsTest.JetStream.ApiPrefix

open NatsTest
open Lean
open Nats
open Nats.JetStream
open Nats.JetStream.Api.Stream
open Nats.JetStream.Api.Consumer
open Nats.JetStream.Api.Msg
open Nats.JetStream.Api.Direct
open Nats.JetStream.Api.Account
open Nats.JetStream.Get
open Nats.JetStream.Kv

/-- The domain prefix the subject checks use, falling back to the default so a
broken constructor fails the exact-subject comparison rather than panicking. -/
private def domainPrefix : Nats.JetStream.ApiPrefix :=
  match Nats.JetStream.ApiPrefix.ofDomain? "X" with
  | .ok p => p
  | .error _ => Nats.JetStream.ApiPrefix.default

/-- The custom prefix the subject checks use, with the same fallback. -/
private def customPrefix : Nats.JetStream.ApiPrefix :=
  match Nats.JetStream.ApiPrefix.ofPrefix? "$JS.MINE.API" with
  | .ok p => p
  | .error _ => Nats.JetStream.ApiPrefix.default

/-- The three prefix forms every builder is checked against, with the root
subject each stands for. -/
private def prefixForms : List (String × Nats.JetStream.ApiPrefix × String) :=
  [ ("default", Nats.JetStream.ApiPrefix.default, "$JS.API"),
    ("domain", domainPrefix, "$JS.X.API"),
    ("custom", customPrefix, "$JS.MINE.API") ]

/-- Whether a builder refused its input with an `Except.error`. -/
private def isRefused {α : Type} (result : Except String α) : Bool :=
  match result with
  | .error _ => true
  | .ok _ => false

/-- Whether a builder refuses its input under both configured prefixes. -/
private def refusedBoth {α : Type}
    (build : Nats.JetStream.ApiPrefix → Except String α) : Bool :=
  isRefused (build domainPrefix) && isRefused (build customPrefix)

/-- Whether a builder accepts its input under all three prefix forms. -/
private def acceptedAll {α : Type}
    (build : Nats.JetStream.ApiPrefix → Except String α) : Bool :=
  prefixForms.all fun (_, apiPrefix, _) =>
    match build apiPrefix with
    | .ok _ => true
    | .error _ => false

/-- A minimal stream configuration whose name is `name`. -/
private def streamConfig (name : String) : StreamConfig :=
  { name := name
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
    duplicate_window := 0 }

/-- A minimal pull consumer configuration named `worker`. -/
private def consumerConfig : ConsumerConfig :=
  { name := some "worker"
    durable_name := some "worker"
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := some 30000000000
    max_deliver := some 5
    replay_policy := .instant
    filter_subject := none
    deliver_subject := none
    deliver_group := none
    max_ack_pending := some 100
    max_waiting := some 512 }

/-- The exact compressed body `streamConfig "ORDERS"` encodes to. -/
private def ordersStreamBody : String :=
  "{\"allow_direct\":false,\"allow_msg_ttl\":false,\"compression\":\"none\"," ++
  "\"discard\":\"old\",\"duplicate_window\":0,\"max_age\":0,\"max_bytes\":-1," ++
  "\"max_consumers\":-1,\"max_msg_size\":-1,\"max_msgs\":-1," ++
  "\"max_msgs_per_subject\":-1,\"mirror_direct\":false,\"name\":\"ORDERS\"," ++
  "\"no_ack\":false,\"num_replicas\":1,\"retention\":\"limits\"," ++
  "\"storage\":\"file\",\"subjects\":[\"orders.>\"]}"

/-- The exact compressed body `consumerConfig` encodes to inside a create
request. -/
private def workerConsumerBody : String :=
  "{\"ack_policy\":\"explicit\",\"ack_wait\":30000000000," ++
  "\"deliver_policy\":\"all\",\"durable_name\":\"worker\",\"flow_control\":false," ++
  "\"max_ack_pending\":100,\"max_deliver\":5,\"max_waiting\":512," ++
  "\"name\":\"worker\",\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"

/-- The exact compressed body of a create request for stream `ORDERS` and
consumer `worker` carrying `consumerConfig`. -/
private def workerCreateBody : String :=
  "{\"action\":\"create\",\"config\":" ++ workerConsumerBody ++
  ",\"stream_name\":\"ORDERS\"}"

/-- Check a group of subject builders: every route produces the prefix root,
a period and the route suffix for all three prefix forms. -/
private def checkSubjectGroup (name : String)
    (routes : List (String × String ×
      (Nats.JetStream.ApiPrefix → Except String String))) : IO Result :=
  let failures := routes.flatMap fun (label, suffix, build) =>
    prefixForms.filterMap fun (form, apiPrefix, root) =>
      let expected := root ++ "." ++ suffix
      match build apiPrefix with
      | .ok actual =>
        if actual == expected then none
        else some s!"{label}/{form}: got {repr actual}, expected {repr expected}"
      | .error _ => some s!"{label}/{form}: refused"
  check name failures.isEmpty s!"{repr failures}"

/-- A request-builder case: its label, the route suffix under the prefix, the
exact compressed body it must produce, and the builder returning the request's
subject and compressed body. -/
private def checkRequestCases (name : String)
    (cases : List (String × String × String ×
      (Nats.JetStream.ApiPrefix → Except String (String × String)))) :
    IO Result :=
  let failures := cases.flatMap fun (label, suffix, expectedBody, build) =>
    prefixForms.filterMap fun (form, apiPrefix, root) =>
      let expectedSubject := root ++ "." ++ suffix
      match build apiPrefix with
      | .error _ => some s!"{label}/{form}: refused"
      | .ok (subject, body) =>
        if subject == expectedSubject && body == expectedBody then none
        else
          some s!"{label}/{form}: subject {repr subject} \
            (expected {repr expectedSubject}), body {repr body} \
            (expected {repr expectedBody})"
  check name failures.isEmpty s!"{repr failures}"

/-! ## Prefix values -/

/-- The default prefix is `$JS.API`, its subject helper appends a route suffix,
and the value has its representation, equality, decidable equality and default
inhabitant. -/
def apiPrefixDefaults : IO Result :=
  let name :=
    "the default API prefix is $JS.API and the subject helper appends the route suffix"
  let defaultPrefix : Nats.JetStream.ApiPrefix := Nats.JetStream.ApiPrefix.default
  let inhabited : Nats.JetStream.ApiPrefix := (Inhabited.default : Nats.JetStream.ApiPrefix)
  let beqDiffers := Nats.JetStream.ApiPrefix.default != domainPrefix
  let decDiffers : Bool := decide (Nats.JetStream.ApiPrefix.default ≠ customPrefix)
  let reprMatches :=
    toString (repr Nats.JetStream.ApiPrefix.default) == toString (repr "$JS.API")
  check name
    (Nats.JetStream.ApiPrefix.default.prefix == "$JS.API" &&
      Nats.JetStream.ApiPrefix.default.subject "STREAM.CREATE.ORDERS" ==
        "$JS.API.STREAM.CREATE.ORDERS" &&
      defaultPrefix == Nats.JetStream.ApiPrefix.default &&
      inhabited == Nats.JetStream.ApiPrefix.default &&
      beqDiffers && decDiffers && reprMatches)
    s!"prefix {repr Nats.JetStream.ApiPrefix.default.prefix}, \
      subject {repr (Nats.JetStream.ApiPrefix.default.subject "STREAM.CREATE.ORDERS")}, \
      inhabited {repr inhabited}, beq differs {beqDiffers}, \
      decidable differs {decDiffers}, repr matches {reprMatches}, \
      repr {repr (toString (repr Nats.JetStream.ApiPrefix.default))}"

/-- A domain builds `$JS.<domain>.API` and a domain that is not one subject
token is refused, while valid domains are accepted in the same run.  A
reserved server name is accepted here and left to the server. -/
def domainValidation : IO Result :=
  let name :=
    "a domain builds the $JS.<domain>.API prefix and refuses a domain that is not one subject token"
  let accepted : List (String × String) :=
    [ ("X", "$JS.X.API"),
      ("my-domain", "$JS.my-domain.API"),
      ("dom_1", "$JS.dom_1.API"),
      ("123", "$JS.123.API"),
      ("ACK", "$JS.ACK.API") ]
  let acceptedOk := accepted.all fun (domain, expected) =>
    match Nats.JetStream.ApiPrefix.ofDomain? domain with
    | .ok p => p.prefix == expected
    | .error _ => false
  let invalid := ["", "a.b", "a b", "*", ">", "a\nb", "a\tb"]
  let refusedInputs := invalid.all fun domain =>
    isRefused (Nats.JetStream.ApiPrefix.ofDomain? domain)
  check name (acceptedOk && refusedInputs)
    s!"accepted {acceptedOk}, refused {refusedInputs}"

/-- A custom prefix accepts one or more dot-separated subject tokens, including
the default and domain forms; an empty or malformed prefix is refused, while
valid prefixes are accepted in the same run. -/
def prefixValidation : IO Result :=
  let name :=
    "a custom API prefix accepts dot-separated tokens and refuses empty or malformed tokens"
  let accepted : List (String × String) :=
    [ ("$JS.API", "$JS.API"),
      ("$JS.X.API", "$JS.X.API"),
      ("$JS.MINE.API", "$JS.MINE.API") ]
  let acceptedOk := accepted.all fun (candidate, expected) =>
    match Nats.JetStream.ApiPrefix.ofPrefix? candidate with
    | .ok p => p.prefix == expected
    | .error _ => false
  let defaultAccepted :=
    match Nats.JetStream.ApiPrefix.ofPrefix? "$JS.API" with
    | .ok p => p == Nats.JetStream.ApiPrefix.default
    | .error _ => false
  let invalid :=
    [ "", ".", "a.", ".a", "a..b", "a b.c", "$JS.*.API", "$JS.>.API",
      "$JS.API ", " $JS.API", "a\nb" ]
  let refusedInputs := invalid.all fun candidate =>
    isRefused (Nats.JetStream.ApiPrefix.ofPrefix? candidate)
  check name (acceptedOk && defaultAccepted && refusedInputs)
    s!"accepted {acceptedOk}, default equals default prefix {defaultAccepted}, \
      refused {refusedInputs}"

/-! ## Subject builders -/

/-- Every stream subject builder derives its route from the default, domain and
custom prefixes. -/
def streamSubjects : IO Result :=
  checkSubjectGroup
    "stream subject builders derive their routes from the default, domain and custom API prefixes"
    [ ("create", "STREAM.CREATE.ORDERS", fun p => StreamSubject.create? "ORDERS" p),
      ("info", "STREAM.INFO.PAYMENTS", fun p => StreamSubject.info? "PAYMENTS" p),
      ("update", "STREAM.UPDATE.ORDERS", fun p => StreamSubject.update? "ORDERS" p),
      ("delete", "STREAM.DELETE.INVOICES", fun p => StreamSubject.delete? "INVOICES" p),
      ("purge", "STREAM.PURGE.ORDERS", fun p => StreamSubject.purge? "ORDERS" p),
      ("list", "STREAM.LIST", fun p => StreamSubject.list? p),
      ("names", "STREAM.NAMES", fun p => StreamSubject.names? p) ]

/-- Every consumer subject builder derives its route from the default, domain
and custom prefixes. -/
def consumerSubjects : IO Result :=
  checkSubjectGroup
    "consumer subject builders derive their routes from the default, domain and custom API prefixes"
    [ ("create", "CONSUMER.CREATE.ORDERS.worker",
        fun p => ConsumerSubject.create? "ORDERS" "worker" p),
      ("info", "CONSUMER.INFO.PAYMENTS.auditor",
        fun p => ConsumerSubject.info? "PAYMENTS" "auditor" p),
      ("delete", "CONSUMER.DELETE.INVOICES.reaper",
        fun p => ConsumerSubject.delete? "INVOICES" "reaper" p),
      ("pause", "CONSUMER.PAUSE.ACCOUNTS.pauser",
        fun p => ConsumerSubject.pause? "ACCOUNTS" "pauser" p),
      ("list", "CONSUMER.LIST.ORDERS", fun p => ConsumerSubject.list? "ORDERS" p),
      ("names", "CONSUMER.NAMES.ORDERS", fun p => ConsumerSubject.names? "ORDERS" p) ]

/-- The stream-message delete subject derives its route from the three
prefixes. -/
def msgSubject : IO Result :=
  checkSubjectGroup
    "the stream message delete subject derives its route from the default, domain and custom prefixes"
    [ ("delete", "STREAM.MSG.DELETE.ORDERS",
        fun p => MsgDeleteSubject.delete? "ORDERS" p) ]

/-- The direct-get subject derives its route from the three prefixes. -/
def directSubject : IO Result :=
  checkSubjectGroup
    "the direct get subject derives its route from the default, domain and custom prefixes"
    [ ("get", "DIRECT.GET.ORDERS", fun p => DirectSubject.get? "ORDERS" p) ]

/-- The stream-message get subject derives its route from the three prefixes. -/
def getSubject : IO Result :=
  checkSubjectGroup
    "the stream message get subject derives its route from the default, domain and custom prefixes"
    [ ("get", "STREAM.MSG.GET.ORDERS", fun p => GetSubject.get? "ORDERS" p) ]

/-- The account-info subject derives its route from the three prefixes. -/
def accountSubjectRoutes : IO Result :=
  checkSubjectGroup
    "the account info subject derives its route from the default, domain and custom prefixes"
    [ ("info", "INFO", fun p => AccountSubject.info? p) ]

/-- The account-info subject constant and a default `InfoRequest` stay
`$JS.API.INFO`, while an explicitly set request subject is kept. -/
def accountSubjectDefaults : IO Result :=
  let name :=
    "account info keeps $JS.API.INFO as its default subject constant and InfoRequest default"
  let defaultRequest : Nats.JetStream.Api.Account.InfoRequest := {}
  let explicitRequest : Nats.JetStream.Api.Account.InfoRequest :=
    { subject := "$JS.MINE.API.INFO" }
  check name
    (accountSubject == "$JS.API.INFO" &&
      (AccountSubject.info?).toOption == some "$JS.API.INFO" &&
      defaultRequest.subject == "$JS.API.INFO" &&
      explicitRequest.subject == "$JS.MINE.API.INFO" &&
      (Nats.JetStream.Api.Account.InfoRequest.body explicitRequest).compress == "{}")
    s!"constant {repr accountSubject}, default {repr defaultRequest.subject}, \
      explicit {repr explicitRequest.subject}"

/-- The KV bucket-purge subject derives its route from the three prefixes. -/
def bucketPurgeSubject : IO Result :=
  checkSubjectGroup
    "the KV bucket purge subject derives its route from the default, domain and custom prefixes"
    [ ("purge", "STREAM.PURGE.KV_orders",
        fun p => do
          let request ← BucketPurgeRequest.make? "orders" p
          pure request.subject) ]

/-! ## Request builders -/

/-- Every stream request `make?` derives its subject from the three prefixes
and keeps its exact compressed body. -/
def streamRequests : IO Result :=
  let ordersConfig := streamConfig "ORDERS"
  let namesBody := "{\"offset\":5,\"subject\":\"orders.>\"}"
  checkRequestCases
    "stream request builders keep their bodies and derive their subjects from the configured API prefix"
    [ ("create", "STREAM.CREATE.ORDERS", ordersStreamBody,
        fun p => do
          let r ← Nats.JetStream.Api.Stream.CreateRequest.make? "ORDERS" ordersConfig p
          pure (r.subject, (Nats.JetStream.Api.Stream.CreateRequest.body r).compress)),
      ("update", "STREAM.UPDATE.ORDERS", ordersStreamBody,
        fun p => do
          let r ← Nats.JetStream.Api.Stream.UpdateRequest.make? "ORDERS" ordersConfig p
          pure (r.subject, (Nats.JetStream.Api.Stream.UpdateRequest.body r).compress)),
      ("info", "STREAM.INFO.ORDERS", "{}",
        fun p => do
          let r ← Nats.JetStream.Api.Stream.InfoRequest.make? "ORDERS" none p
          pure (r.subject, (Nats.JetStream.Api.Stream.InfoRequest.body r).compress)),
      ("list", "STREAM.LIST", namesBody,
        fun p => do
          let r ← Nats.JetStream.Api.Stream.ListRequest.make? (some 5) (some "orders.>") p
          pure (r.subject, (Nats.JetStream.Api.Stream.ListRequest.body r).compress)),
      ("names", "STREAM.NAMES", namesBody,
        fun p => do
          let r ← Nats.JetStream.Api.Stream.NamesRequest.make? (some 5) (some "orders.>") p
          pure (r.subject, (Nats.JetStream.Api.Stream.NamesRequest.body r).compress)),
      ("delete", "STREAM.DELETE.ORDERS", "{}",
        fun p => do
          let r ← Nats.JetStream.Api.Stream.DeleteRequest.make? "ORDERS" p
          pure (r.subject, (Nats.JetStream.Api.Stream.DeleteRequest.body r).compress)),
      ("purge", "STREAM.PURGE.ORDERS", "{\"filter\":\"orders.>\",\"seq\":7}",
        fun p => do
          let r ← Nats.JetStream.Api.Stream.StreamPurgeRequest.make?
            "ORDERS" (seq := some 7) (filter := some "orders.>") (apiPrefix := p)
          pure (r.subject, (Nats.JetStream.Api.Stream.StreamPurgeRequest.body r).compress)) ]

/-- Every consumer request `make?` derives its subject from the three prefixes
and keeps its exact compressed body. -/
def consumerRequests : IO Result :=
  checkRequestCases
    "consumer request builders keep their bodies and derive their subjects from the configured API prefix"
    [ ("create", "CONSUMER.CREATE.ORDERS.worker", workerCreateBody,
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.CreateRequest.make?
            "ORDERS" "worker" "ORDERS" consumerConfig p
          pure (r.subject, (Nats.JetStream.Api.Consumer.CreateRequest.body r).compress)),
      ("info", "CONSUMER.INFO.ORDERS.worker", "{}",
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.InfoRequest.make? "ORDERS" "worker" p
          pure (r.subject, (Nats.JetStream.Api.Consumer.InfoRequest.body r).compress)),
      ("list", "CONSUMER.LIST.ORDERS", "{\"offset\":5}",
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.ListRequest.make? "ORDERS" (some 5) p
          pure (r.subject, (Nats.JetStream.Api.Consumer.ListRequest.body r).compress)),
      ("names", "CONSUMER.NAMES.ORDERS", "{\"offset\":5}",
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.NamesRequest.make? "ORDERS" (some 5) p
          pure (r.subject, (Nats.JetStream.Api.Consumer.NamesRequest.body r).compress)),
      ("delete", "CONSUMER.DELETE.ORDERS.worker", "{}",
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.DeleteRequest.make? "ORDERS" "worker" p
          pure (r.subject, (Nats.JetStream.Api.Consumer.DeleteRequest.body r).compress)),
      ("resume", "CONSUMER.PAUSE.ORDERS.worker", "{}",
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.PauseRequest.make? "ORDERS" "worker" none p
          pure (r.subject, (Nats.JetStream.Api.Consumer.PauseRequest.body r).compress)),
      ("pause", "CONSUMER.PAUSE.ORDERS.worker",
        "{\"pause_until\":\"2099-01-01T00:00:00Z\"}",
        fun p => do
          let r ← Nats.JetStream.Api.Consumer.PauseRequest.make?
            "ORDERS" "worker" (some "2099-01-01T00:00:00Z") p
          pure (r.subject, (Nats.JetStream.Api.Consumer.PauseRequest.body r).compress)) ]

/-- The stream-message delete request derives its subject from the three
prefixes and keeps its exact compressed body. -/
def msgRequests : IO Result :=
  checkRequestCases
    "stream message delete requests keep their bodies and derive their subjects from the configured API prefix"
    [ ("delete", "STREAM.MSG.DELETE.ORDERS", "{\"no_erase\":true,\"seq\":42}",
        fun p => do
          let r ← Nats.JetStream.Api.Msg.MsgDeleteRequest.make? "ORDERS" 42 true p
          pure (r.subject, (Nats.JetStream.Api.Msg.MsgDeleteRequest.body r).compress)) ]

/-- The direct-get request derives its subject from the three prefixes and
keeps its exact compressed body. -/
def directRequests : IO Result :=
  checkRequestCases
    "direct get requests keep their bodies and derive their subjects from the configured API prefix"
    [ ("get", "DIRECT.GET.ORDERS", "{\"seq\":42}",
        fun p => do
          let r ← Nats.JetStream.Api.Direct.DirectGetRequest.make?
            "ORDERS" { seq := some 42 } p
          let body ← Nats.JetStream.Api.Direct.DirectGetRequest.body? r
          pure (r.subject, body.compress)) ]

/-- The stream-message get request derives its subject from the three prefixes
and keeps its exact compressed body. -/
def getRequests : IO Result :=
  checkRequestCases
    "stream message get requests keep their bodies and derive their subjects from the configured API prefix"
    [ ("get", "STREAM.MSG.GET.ORDERS", "{\"seq\":42}",
        fun p => do
          let r ← Nats.JetStream.Get.GetRequest.make? "ORDERS" { seq := some 42 } p
          let body ← Nats.JetStream.Get.GetRequest.body? r
          pure (r.subject, body.compress)) ]

/-- The account-info request derives its subject from the three prefixes and
keeps its empty body. -/
def accountRequests : IO Result :=
  checkRequestCases
    "account info requests keep their empty body and derive their subjects from the configured API prefix"
    [ ("info", "INFO", "{}",
        fun p => do
          let r ← Nats.JetStream.Api.Account.InfoRequest.make? p
          pure (r.subject, (Nats.JetStream.Api.Account.InfoRequest.body r).compress)) ]

/-- The KV bucket-purge request derives its subject from the three prefixes and
keeps its `$KV.<bucket>.>` filter body. -/
def bucketPurgeRequests : IO Result :=
  checkRequestCases
    "KV bucket purge requests keep their filter body and derive their subjects from the configured API prefix"
    [ ("purge", "STREAM.PURGE.KV_orders", "{\"filter\":\"$KV.orders.>\"}",
        fun p => do
          let r ← BucketPurgeRequest.make? "orders" p
          pure (r.subject, (BucketPurgeRequest.body r).compress)) ]

/-- Configured prefixes keep the existing name and configuration refusals:
every malformed stream, consumer and bucket name, every configuration naming
another stream or consumer, a purge request setting both bounds and a refused
direct-get or get selector are refused under the domain and custom prefixes,
while valid controls are accepted in the same run. -/
def configuredRefusals : IO Result :=
  let name :=
    "configured API prefixes keep malformed name and configuration refusals while accepting valid ones"
  let invalidStreams := ["", "OR.DERS", "*", ">", "OR DERS"]
  let invalidConsumers := ["", "wor.ker", "*", ">", "wor ker"]
  let invalidBuckets :=
    ["bad.bucket", "bad bucket", "a*b", "a>b", "a\nb", "a\tb"]
  let streamRefusals := invalidStreams.all fun stream =>
    refusedBoth (fun p => StreamSubject.create? stream p) &&
      refusedBoth (fun p => StreamSubject.info? stream p) &&
      refusedBoth (fun p => StreamSubject.update? stream p) &&
      refusedBoth (fun p => StreamSubject.delete? stream p) &&
      refusedBoth (fun p => StreamSubject.purge? stream p) &&
      refusedBoth (fun p => MsgDeleteSubject.delete? stream p) &&
      refusedBoth (fun p => DirectSubject.get? stream p) &&
      refusedBoth (fun p => GetSubject.get? stream p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Stream.CreateRequest.make? stream
          { (streamConfig "ORDERS") with name := stream } p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Stream.UpdateRequest.make? stream
          { (streamConfig "ORDERS") with name := stream } p)
  let consumerRefusals :=
    invalidStreams.all (fun stream =>
      refusedBoth (fun p => ConsumerSubject.list? stream p) &&
        refusedBoth (fun p => ConsumerSubject.names? stream p) &&
        refusedBoth (fun p => ConsumerSubject.create? stream "worker" p) &&
        refusedBoth (fun p => ConsumerSubject.info? stream "worker" p) &&
        refusedBoth (fun p => ConsumerSubject.delete? stream "worker" p) &&
        refusedBoth (fun p => ConsumerSubject.pause? stream "worker" p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.CreateRequest.make?
            stream "worker" stream consumerConfig p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.InfoRequest.make? stream "worker" p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.ListRequest.make? stream none p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.NamesRequest.make? stream none p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.DeleteRequest.make? stream "worker" p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.PauseRequest.make? stream "worker" none p)) &&
    invalidConsumers.all fun consumer =>
      refusedBoth (fun p => ConsumerSubject.create? "ORDERS" consumer p) &&
        refusedBoth (fun p => ConsumerSubject.info? "ORDERS" consumer p) &&
        refusedBoth (fun p => ConsumerSubject.delete? "ORDERS" consumer p) &&
        refusedBoth (fun p => ConsumerSubject.pause? "ORDERS" consumer p) &&
        refusedBoth (fun p =>
          Nats.JetStream.Api.Consumer.CreateRequest.make?
            "ORDERS" consumer "ORDERS"
            { consumerConfig with
              name := some consumer
              durable_name := some consumer } p)
  let bucketRefusals := invalidBuckets.all fun bucket =>
    refusedBoth (fun p => BucketPurgeRequest.make? bucket p)
  let configurationRefusals :=
    refusedBoth (fun p =>
      Nats.JetStream.Api.Stream.CreateRequest.make? "ORDERS"
        { streamConfig "ORDERS" with name := "PAYMENTS" } p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Stream.UpdateRequest.make? "ORDERS"
          { streamConfig "ORDERS" with name := "PAYMENTS" } p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Stream.StreamPurgeRequest.make?
          "ORDERS" (seq := some 7) (keep := some 3) (apiPrefix := p)) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Consumer.CreateRequest.make?
          "ORDERS" "worker" "PAYMENTS" consumerConfig p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Consumer.CreateRequest.make?
          "ORDERS" "worker" "ORDERS"
          { consumerConfig with
            name := some "clerk"
            durable_name := some "clerk" } p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Direct.DirectGetRequest.make? "ORDERS" {} p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Api.Direct.DirectGetRequest.make? "ORDERS"
          { seq := some 42, last_by_subj := some "orders.created" } p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Get.GetRequest.make? "ORDERS" {} p) &&
      refusedBoth (fun p =>
        Nats.JetStream.Get.GetRequest.make? "ORDERS"
          { seq := some 42, last_by_subj := some "orders.created" } p)
  let validControls :=
    acceptedAll (fun p => StreamSubject.create? "ORDERS" p) &&
      acceptedAll (fun p => MsgDeleteSubject.delete? "ORDERS" p) &&
      acceptedAll (fun p => DirectSubject.get? "ORDERS" p) &&
      acceptedAll (fun p => GetSubject.get? "ORDERS" p) &&
      acceptedAll (fun p =>
        Nats.JetStream.Api.Stream.CreateRequest.make? "ORDERS"
          (streamConfig "ORDERS") p) &&
      acceptedAll (fun p =>
        Nats.JetStream.Api.Stream.StreamPurgeRequest.make?
          "ORDERS" (seq := some 7) (filter := some "orders.>") (apiPrefix := p)) &&
      acceptedAll (fun p => ConsumerSubject.info? "ORDERS" "worker" p) &&
      acceptedAll (fun p =>
        Nats.JetStream.Api.Consumer.CreateRequest.make?
          "ORDERS" "worker" "ORDERS" consumerConfig p) &&
      acceptedAll (fun p => BucketPurgeRequest.make? "orders" p) &&
      acceptedAll (fun p =>
        Nats.JetStream.Api.Direct.DirectGetRequest.make?
          "ORDERS" { seq := some 42 } p) &&
      acceptedAll (fun p =>
        Nats.JetStream.Get.GetRequest.make? "ORDERS" { seq := some 42 } p)
  check name
    (streamRefusals && consumerRefusals && bucketRefusals &&
      configurationRefusals && validControls)
    s!"stream refusals {streamRefusals}, consumer refusals {consumerRefusals}, \
      bucket refusals {bucketRefusals}, configuration refusals {configurationRefusals}, \
      valid controls {validControls}"

/-- Every API-prefix check. -/
def run : IO (List Result) := do
  let defaults ← apiPrefixDefaults
  let domain ← domainValidation
  let prefixCheck ← prefixValidation
  let streamRate ← streamSubjects
  let streamReq ← streamRequests
  let consumerRate ← consumerSubjects
  let consumerReq ← consumerRequests
  let msgSubj ← msgSubject
  let msgReq ← msgRequests
  let directSubj ← directSubject
  let directReq ← directRequests
  let getSubj ← getSubject
  let getReq ← getRequests
  let accountSubj ← accountSubjectRoutes
  let accountDefaults ← accountSubjectDefaults
  let accountReq ← accountRequests
  let purgeSubj ← bucketPurgeSubject
  let purgeReq ← bucketPurgeRequests
  let refusals ← configuredRefusals
  return [defaults, domain, prefixCheck, streamRate, streamReq, consumerRate, consumerReq,
    msgSubj, msgReq, directSubj, directReq, getSubj, getReq, accountSubj,
    accountDefaults, accountReq, purgeSubj, purgeReq, refusals]

end NatsTest.JetStream.ApiPrefix
