/-
  Checks for `Nats.Connection`: every phase transition and every refusal, driven
  by scripted server bytes and by caller commands.

  Nothing here opens a socket.  Every machine operation is a total function from
  a state and bytes to a state and effects, and this module imports no
  transport, so the byte literals below are the whole server a check ever talks
  to.
-/
import Nats.Connection
import NatsTest.Harness

namespace NatsTest.Connection

open NatsTest
open Nats.Connection
open Nats.Wire

/-! ## Reading outcomes -/

/-- A string's bytes, spelled the way a check reads its input. -/
def bytes (s : String) : Bytes := s.toUTF8

/-- The bytes the machine asked a transport to send, in order. -/
def sends (outcome : Outcome) : List Bytes :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .send frame => some frame
    | _ => none)

/-- The messages the machine delivered, in order. -/
def deliveries (outcome : Outcome) : List Delivery :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .deliver message => some message
    | _ => none)

/-- The flush numbers the machine acknowledged, in order. -/
def acks (outcome : Outcome) : List Nat :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .flushAcked id => some id
    | _ => none)

/-- What the machine reported without ending the connection, in order. -/
def reports (outcome : Outcome) : List String :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .report message => some message
    | _ => none)

/-- The authorization violations the machine reported for a one-time retry. -/
def authFailures (outcome : Outcome) : List String :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .authFailure message => some message
    | _ => none)

/-- The causes of the connection's endings, in order. -/
def closes (outcome : Outcome) : List (Option String) :=
  outcome.effects.filterMap (fun effect =>
    match effect with
    | .closed cause => some cause
    | _ => none)

/-- A phase as a failure message names it. -/
def phaseName : Phase → String
  | .awaitingInfo => "awaiting INFO"
  | .connected => "connected"
  | .draining => "draining"
  | .closed => "closed"
  | .failed cause => s!"failed ({cause})"

/-- Whether `needle` occurs in `haystack`. -/
def mentions (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

/-- Whether a caller command or a feed was refused. -/
def refused : Except String Outcome → Bool
  | .error _ => true
  | .ok _ => false

/-- Whether a refusal names `needle` as its reason. -/
def refusedMentioning (needle : String) (result : Except String Outcome) : Bool :=
  match result with
  | .error message => mentions message needle
  | .ok _ => false

/-- Report that a command was refused for a reason naming `needle`. -/
def checkRefused (name : String) (needle : String) (result : Except String Outcome) :
    IO Result :=
  match result with
  | .error message =>
    check name (mentions message needle)
      s!"the refusal does not name {repr needle}: {message}"
  | .ok outcome =>
    check name false s!"expected a refusal, got {repr (sends outcome)}"

/-- The `CONNECT` options object, with `extra` members after the mandatory ones.

Spelled out here rather than taken from the machine, so an expectation cannot
agree with a wrong implementation by construction. -/
def options (extra : String) : String :=
  "{\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\"name\":\"\",\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1" ++ extra ++ "}"

/-- The `CONNECT` command carrying `options`. -/
def connectCommand (extra : String) : Bytes :=
  bytes ("CONNECT " ++ options extra ++ "\r\n")

/-- The `CONNECT` options object over a verified TLS carrier: the same mandatory
members, with `tls_required` true, then `extra`. -/
def optionsOverTls (extra : String) : String :=
  "{\"verbose\":false,\"pedantic\":false,\"tls_required\":true,\"name\":\"\",\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1" ++ extra ++ "}"

/-- The `CONNECT` command over a verified TLS carrier. -/
def connectCommandOverTls (extra : String) : Bytes :=
  bytes ("CONNECT " ++ optionsOverTls extra ++ "\r\n")

/-! ## Scripted servers -/

/-- A greeting with the fields a 2.15 server sends a plaintext client. -/
def serverInfo : String :=
  "{\"server_id\":\"NDTEST\",\"server_name\":\"n1\",\"version\":\"2.15.3\",\"proto\":1,\
  \"headers\":true,\"max_payload\":1048576}"

/-- A greeting that announces nothing beyond an identity, as an older server may. -/
def minimalInfo : String := "{\"server_id\":\"NDTEST\"}"

/-- A greeting with protocol one, no header support, and a small payload limit. -/
def smallInfo : String := "{\"proto\":1,\"max_payload\":4}"

/-- A greeting with header support and a limit one byte short of the empty
header block plus a two-byte payload. -/
def headerLimit13Info : String := "{\"proto\":1,\"headers\":true,\"max_payload\":13}"

/-- A greeting with header support and a limit of exactly the empty header
block plus a two-byte payload. -/
def headerLimit14Info : String := "{\"proto\":1,\"headers\":true,\"max_payload\":14}"

/-- A greeting that demands a credential and carries the nonce to sign. -/
def authInfo : String :=
  "{\"auth_required\":true,\"nonce\":\"nonce1\",\"proto\":1,\"max_payload\":100}"

/-- A JWT whose payload names `UABC`.  The CONNECT binding sends it as text and
does not parse it, so the payload is illustrative only. -/
def jwtFixture : String :=
  "eyJhbGciOiJlZDI1NTE5IiwidHlwIjoiSldUIn0.eyJzdWIiOiJVQUJDIn0.AAAA"

/-- The 32 key bytes a seed carries. -/
def seedFixture : Nats.Auth.Seed :=
  { seedType := 160, seed := "0123456789abcdef0123456789abcdef".toUTF8 }

/-- A signer that signs nothing and reports the nonce it was handed, which is
enough to tell whether the greeting's nonce reached it. -/
def signer : Nats.Auth.Signer := fun _ nonce => .ok ("sig:" ++ nonce)

/-- A machine waiting for the server's greeting, with no credential. -/
def waiting : State := start none noSigner

/-- Serve one greeting to a waiting machine. -/
def runHandshake (json : String) (credential : Option Credential := none)
    (signer : Nats.Auth.Signer := noSigner) : Except String Outcome :=
  feed (start credential signer) (bytes s!"INFO {json}\r\n")

/-- Serve one greeting to a machine whose carrier has, or has not, established
verified TLS.  The plaintext `runHandshake` above leaves the fact false, so the
two helpers differ only in what the transport told the machine. -/
def runHandshakeOver (carrierTlsEstablished : Bool) (json : String)
    (credential : Option Credential := none)
    (signer : Nats.Auth.Signer := noSigner) : Except String Outcome :=
  feed { start credential signer with carrierTlsEstablished } (bytes s!"INFO {json}\r\n")

/-- Hand the greeting over, then apply `next` to the machine it produced. -/
def afterGreeting (json : String) (next : State → Except String Outcome)
    (credential : Option Credential := none) (signer : Nats.Auth.Signer := noSigner) :
    Except String Outcome :=
  match runHandshake json credential signer with
  | .error message => .error s!"the handshake failed: {message}"
  | .ok outcome => next outcome.state

/-- Feed server bytes to a machine that has completed a handshake. -/
def afterGreetingFeed (json : String) (frame : String) : Except String Outcome :=
  afterGreeting json (fun state => feed state (bytes frame))

/-- A machine that has completed the handshake with `json`. -/
def connectedState (json : String) (credential : Option Credential := none) :
    Except String State :=
  match runHandshake json credential with
  | .error message => .error s!"the handshake failed: {message}"
  | .ok outcome => .ok outcome.state

/-- A connected machine with one subscription, ready to receive. -/
def subscribed (subject sid : String) : Except String State :=
  match afterGreeting serverInfo (fun state => subscribe state subject none sid) with
  | .error message => .error message
  | .ok outcome => .ok outcome.state

/-- Whether the connection failed with a cause naming `needle`. -/
def matchesFailure (outcome : Outcome) (needle : String) : Bool :=
  match outcome.state.phase with
  | .failed cause => mentions cause needle
  | _ => false

/-- Report that an outcome ended the connection with a cause naming `needle` and
that nothing was sent. -/
def checkEnded (name : String) (outcome : Outcome) (needle : String) : IO Result :=
  match outcome.state.phase with
  | .failed cause =>
    check name
      (mentions cause needle && sends outcome == [] && closes outcome == [some cause])
      s!"cause {repr cause}, sends {repr (sends outcome)}, closes {repr (closes outcome)}"
  | phase => check name false s!"expected a failed connection, got {phaseName phase}"

/-- Serve one `-ERR` to a connected machine. -/
def serveError (text : String) : Except String Outcome :=
  afterGreetingFeed serverInfo s!"-ERR '{text}'\r\n"

/-! ## The handshake -/

def connectSendsTheClientsOptionsAsSoonAsTheGreetingArrives : IO Result :=
  let name := "the first INFO is answered with CONNECT carrying the client's options"
  match runHandshake serverInfo with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [.send (connectCommand ",\"echo\":false,\"headers\":true,\"no_responders\":true")]
        && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def connectOmitsEchoWhenTheServerSpeaksNoProtocolGeneration : IO Result :=
  let name := "CONNECT leaves out echo and headers when the server announced neither"
  match runHandshake minimalInfo with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [.send (connectCommand "")])
      s!"effects {repr outcome.effects}"

def connectOffersHeadersOnlyWhenTheServerAnnouncesThem : IO Result :=
  let name := "CONNECT asks for headers only when the greeting announced them"
  match runHandshake "{\"proto\":1}" with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [.send (connectCommand ",\"echo\":false")])
      s!"effects {repr outcome.effects}"

def connectAdvertisesHeadersAndNoResponders : IO Result :=
  let name := "CONNECT advertises headers and no_responders when the server announced headers"
  match runHandshake serverInfo with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    match sends outcome with
    | [command] =>
      let text := render command
      check name
        (mentions text "\"headers\":true" && mentions text "\"no_responders\":true")
        s!"the command was {repr text}"
    | other => check name false s!"expected one command, got {repr other}"

def connectOmitsHeadersAndNoRespondersWhenNotAnnounced : IO Result :=
  let name := "CONNECT names neither headers nor no_responders when the server announced no headers"
  match runHandshake "{\"proto\":1}" with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    match sends outcome with
    | [command] =>
      let text := render command
      check name
        (!mentions text "\"headers\":true" && !mentions text "\"no_responders\":true")
        s!"the command was {repr text}"
    | other => check name false s!"expected one command, got {repr other}"

def connectCarriesTheCredentialsAuthFields : IO Result :=
  let name := "CONNECT carries the auth fields a supplied credential binds"
  match runHandshake authInfo (some (.token "s3cret")) with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [.send (connectCommand ",\"echo\":false,\"auth_token\":\"s3cret\"")])
      s!"effects {repr outcome.effects}"

def connectEscapesQuotesAndBackslashesInAuthValues : IO Result :=
  let name := "CONNECT escapes quotes and backslashes in the credential's text"
  match runHandshake authInfo (some (.token "quo\"te\\slash")) with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects ==
          [.send (connectCommand ",\"echo\":false,\"auth_token\":\"quo\\\"te\\\\slash\"")]
        && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def connectSignsTheNonceTheGreetingCarries : IO Result :=
  let name := "CONNECT sends the JWT and the signature over the greeting's nonce, with no nkey"
  match runHandshake authInfo (some (.jwt jwtFixture (some seedFixture))) signer with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects ==
        [.send (connectCommand
          s!",\"echo\":false,\"jwt\":\"{jwtFixture}\",\"sig\":\"sig:nonce1\"")])
      s!"effects {repr outcome.effects}"

def connectSendsOnlyTheJwtForABearerCredential : IO Result :=
  let name := "CONNECT sends only the JWT for a credential with no seed, calling no signer"
  match runHandshake authInfo (some (.jwt jwtFixture none)) with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects ==
          [.send (connectCommand s!",\"echo\":false,\"jwt\":\"{jwtFixture}\"")]
        && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def connectSendsOnlyTheJwtWithoutANonceForABearerCredential : IO Result :=
  let name := "CONNECT sends only the JWT for a bearer credential and needs no greeting nonce"
  match runHandshake "{\"auth_required\":true,\"proto\":1,\"max_payload\":100}"
      (some (.jwt jwtFixture none)) with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects ==
          [.send (connectCommand s!",\"echo\":false,\"jwt\":\"{jwtFixture}\"")]
        && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def aGreetingThatRequiresTlsIsRefusedWithItsCause : IO Result :=
  let name := "a greeting that requires TLS ends the connection instead of a plaintext CONNECT"
  match runHandshake "{\"tls_required\":true}" with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "TLS"

def aGreetingThatRequiresTlsIsAcceptedOverAVerifiedCarrier : IO Result :=
  let name :=
    "a greeting that requires TLS is answered over a verified TLS carrier, and CONNECT declares it"
  match runHandshakeOver true "{\"tls_required\":true}" with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [.send (connectCommandOverTls "")]
        && outcome.state.phase == .connected
        && outcome.state.carrierTlsEstablished)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def aGreetingThatRequiresAuthenticationWithoutACredentialIsRefused : IO Result :=
  let name := "a greeting that requires authentication with no credential ends the connection"
  match runHandshake "{\"auth_required\":true}" with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "authentication"

def aSignerFailureEndsTheHandshakeWithItsReason : IO Result :=
  let name := "a signer that fails ends the handshake with the signer's reason"
  let failing : Nats.Auth.Signer := fun _ _ => .error "the key service is down"
  match runHandshake authInfo (some (.jwt jwtFixture (some seedFixture))) failing with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "the key service is down"

def aMalformedGreetingIsRefused : IO Result :=
  let name := "a malformed INFO ends the connection naming INFO"
  match runHandshake "{\"max_payload\":\"1048576\"}" with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "INFO"

def anAcknowledgementNobodyAskedForIsDropped : IO Result :=
  let name := "a +OK is dropped, because CONNECT asks for none"
  match afterGreetingFeed serverInfo "+OK\r\n" with
  | .error message => check name false s!"expected tolerance, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [] && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def aFrameSplitAcrossTwoReadsIsAppliedOnceItCompletes : IO Result :=
  let name := "a frame split across two reads is buffered and delivered once"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match feed state (bytes "MSG news 1 5\r\nhel") with
    | .error message => check name false message
    | .ok buffered =>
      if !buffered.effects.isEmpty then
        check name false s!"the incomplete frame produced {repr buffered.effects}"
      else
        match feed buffered.state (bytes "lo\r\n") with
        | .error message => check name false message
        | .ok outcome =>
          check name
            (deliveries outcome == [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "hello" }])
            s!"deliveries {repr (deliveries outcome)}"

def aGreetingSplitAcrossTwoReadsStillProducesOneConnect : IO Result :=
  let name := "a greeting split across two reads still produces one CONNECT"
  match feed waiting (bytes "INFO {\"proto\":1}") with
  | .error message => check name false message
  | .ok incomplete =>
    if !incomplete.effects.isEmpty then
      check name false s!"the incomplete greeting produced {repr incomplete.effects}"
    else
      match feed incomplete.state (bytes "\r\n") with
      | .error message => check name false message
      | .ok outcome =>
        check name
          (sends outcome == [connectCommand ",\"echo\":false"]
            && outcome.state.phase == .connected)
          s!"sends {repr (sends outcome)}, phase {phaseName outcome.state.phase}"

def aGreetingAndTheFrameAfterItAreAppliedInOneRead : IO Result :=
  let name := "a greeting and the frame after it are applied in order from one read"
  match feed waiting (bytes "INFO {\"proto\":1}\r\nPING\r\n") with
  | .error message => check name false s!"expected both frames, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [.send (connectCommand ",\"echo\":false"), .send (bytes "PONG\r\n")]
        && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def aGoodFrameBeforeAMalformedOneIsStillApplied : IO Result :=
  let name := "a frame before a malformed one is applied before the connection fails"
  match feed waiting (bytes "INFO {\"proto\":1}\r\nBOGUS\r\n") with
  | .error message => check name false s!"expected the greeting to be applied: {message}"
  | .ok outcome =>
    check name
      (sends outcome == [connectCommand ",\"echo\":false"] && matchesFailure outcome "malformed")
      s!"sends {repr (sends outcome)}, phase {phaseName outcome.state.phase}"

def aMalformedFrameEndsTheConnection : IO Result :=
  let name := "a frame that can never become valid ends the connection"
  match afterGreetingFeed serverInfo "BOGUS\r\n" with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "malformed server frame"

def aMessageBeforeTheGreetingEndsTheConnection : IO Result :=
  let name := "a message before the handshake ends the connection"
  match feed waiting (bytes "MSG news 1 2\r\nhi\r\n") with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "before the handshake"

def aPingBeforeTheGreetingEndsTheConnection : IO Result :=
  let name := "a PING before the handshake ends the connection, because CONNECT comes first"
  match feed waiting (bytes "PING\r\n") with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome => checkEnded name outcome "before the handshake"

def nothingIsPublishedBeforeTheGreeting : IO Result :=
  checkRefused "a publish before the server's INFO is refused instead of sent" "INFO"
    (publish waiting "news" none (bytes "hi"))

def nothingIsSubscribedBeforeTheGreeting : IO Result :=
  checkRefused "a subscribe before the server's INFO is refused instead of sent" "INFO"
    (subscribe waiting "news" none "1")

def nothingIsFlushedBeforeTheGreeting : IO Result :=
  checkRefused "a flush before the server's INFO is refused instead of sent" "INFO"
    (flush waiting)

/-! ## INFO after the handshake -/

def aGreetingRepeatedAfterTheHandshakeKeepsTheConnectionAndSendsNothing : IO Result :=
  let name := "a second INFO keeps the connection and sends nothing"
  match afterGreetingFeed serverInfo "INFO {\"max_payload\":1048576}\r\n" with
  | .error message => check name false s!"expected tolerance, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [] && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def aGreetingRepeatedAfterTheHandshakeIsNotFollowedToItsUrls : IO Result :=
  let name := "a second INFO's connect_urls and ws_connect_urls are not followed"
  match afterGreetingFeed serverInfo
      "INFO {\"connect_urls\":[\"10.0.0.1:4222\"],\"ws_connect_urls\":[\"10.0.0.1:443\"],\"max_payload\":1048576}\r\n" with
  | .error message => check name false s!"expected tolerance, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [] && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

def aGreetingCarriesConnectUrls : IO Result :=
  let name := "a greeting's connect_urls is carried on the connection state"
  match runHandshake "{\"proto\":1,\"connect_urls\":[\"127.0.0.1:4222\",\"127.0.0.1:4223\"]}" with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.state.phase == .connected
        && outcome.state.connectUrls == ["127.0.0.1:4222", "127.0.0.1:4223"])
      s!"phase {phaseName outcome.state.phase}, connectUrls {repr outcome.state.connectUrls}"

def aGreetingWithoutConnectUrlsCarriesNoAddresses : IO Result :=
  let name := "a greeting without connect_urls carries an empty address list"
  match runHandshake serverInfo with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.state.connectUrls == [])
      s!"connectUrls {repr outcome.state.connectUrls}"

def aLaterInfoReplacesTheAdvertisedAddresses : IO Result :=
  let name := "a later INFO replaces the carried connect_urls"
  match afterGreetingFeed serverInfo
      "INFO {\"connect_urls\":[\"10.0.0.2:4222\"],\"max_payload\":1048576}\r\n" with
  | .error message => check name false s!"expected tolerance, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [] && outcome.state.phase == .connected
        && outcome.state.connectUrls == ["10.0.0.2:4222"])
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}, connectUrls {repr outcome.state.connectUrls}"

def aLaterInfoOmittingConnectUrlsKeepsTheAdvertisedAddresses : IO Result :=
  let name := "a later INFO omitting connect_urls keeps the carried address list"
  match afterGreeting "{\"proto\":1,\"connect_urls\":[\"a:1\"]}"
      (fun state => feed state (bytes "INFO {\"max_payload\":1048576}\r\n")) with
  | .error message => check name false s!"expected tolerance, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [] && outcome.state.connectUrls == ["a:1"]
        && outcome.state.policy.maxPayload == some 1048576)
      s!"effects {repr outcome.effects}, connectUrls {repr outcome.state.connectUrls}, maxPayload {repr outcome.state.policy.maxPayload}"

def aMalformedLaterConnectUrlsEndsTheConnection : IO Result :=
  let name := "a later INFO with a malformed connect_urls ends the connection"
  match afterGreetingFeed serverInfo "INFO {\"connect_urls\":\"a:1\"}\r\n" with
  | .error message => check name false s!"expected a failed outcome, got error: {message}"
  | .ok outcome => checkEnded name outcome "malformed INFO"

def disconnectClearsTheAdvertisedAddresses : IO Result :=
  let name := "disconnect clears the carried connect_urls"
  match connectedState "{\"proto\":1,\"connect_urls\":[\"a:1\"]}" with
  | .error message => check name false message
  | .ok state =>
    check name
      (state.connectUrls == ["a:1"] && (disconnect state).state.connectUrls == [])
      s!"before {repr state.connectUrls}, after {repr (disconnect state).state.connectUrls}"

def aLaterGreetingReplacesTheEnforcedPayloadLimit : IO Result :=
  let name := "a later INFO replaces the payload limit the machine enforces"
  match afterGreetingFeed serverInfo "INFO {\"max_payload\":4}\r\n" with
  | .error message => check name false message
  | .ok updated =>
    match publish updated.state "news" none (bytes "hello") with
    | .ok _ => check name false "the oversize publish was sent"
    | .error _ =>
      match publish updated.state "news" none (bytes "hiya") with
      | .error message => check name false s!"the publish within the new limit was refused: {message}"
      | .ok outcome =>
        check name
          (sends outcome == [bytes "PUB news 4\r\nhiya\r\n"])
          s!"sends {repr (sends outcome)}"

/-! ## Subscriptions -/

def subjectSubscriptionIsRecordedAndAnnounced : IO Result :=
  let name := "a subscription is announced with SUB and kept under its sid"
  match afterGreeting serverInfo (fun state => subscribe state "news" none "1") with
  | .error message => check name false message
  | .ok outcome =>
    check name
      (sends outcome == [bytes "SUB news 1\r\n"]
        && outcome.state.subscriptions == [{ subject := "news", sid := "1" }])
      s!"sends {repr (sends outcome)}, subscriptions {repr outcome.state.subscriptions}"

def aQueueGroupIsAnnouncedWithItsSubject : IO Result :=
  let name := "a queue group is announced between the subject and the sid"
  match afterGreeting serverInfo (fun state => subscribe state "news" (some "workers") "2") with
  | .error message => check name false message
  | .ok outcome =>
    check name
      (sends outcome == [bytes "SUB news workers 2\r\n"]
        && outcome.state.subscriptions == [{ subject := "news", queueGroup := some "workers", sid := "2" }])
      s!"sends {repr (sends outcome)}, subscriptions {repr outcome.state.subscriptions}"

def aDuplicateSubscriptionIdIsRefused : IO Result :=
  match subscribed "news" "1" with
  | .error message => check "a second subscription with a live sid is refused" false message
  | .ok state =>
    checkRefused "a second subscription with a live sid is refused" "already live"
      (subscribe state "other" none "1")

def anEmptySubscriptionIdIsRefused : IO Result :=
  let name := "a subscription with an empty sid is refused, because nothing could address it"
  match connectedState serverInfo with
  | .error message => check name false message
  | .ok state => checkRefused name "empty" (subscribe state "news" none "")

def unsubscribeIsAnnouncedAndDropsTheSubscription : IO Result :=
  let name := "an unsubscribe is announced with UNSUB and drops the subscription"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match unsubscribe state "1" none with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (sends outcome == [bytes "UNSUB 1\r\n"] && outcome.state.subscriptions == [])
        s!"sends {repr (sends outcome)}, subscriptions {repr outcome.state.subscriptions}"

def anUnsubscribeLimitIsRetainedUntilItIsReached : IO Result :=
  let name := "an unsubscribe limit is kept as data on the live subscription"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match unsubscribe state "1" (some 2) with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (sends outcome == [bytes "UNSUB 1 2\r\n"]
          && outcome.state.subscriptions == [{ subject := "news", sid := "1", maxMsgs := some 2 }])
        s!"sends {repr (sends outcome)}, subscriptions {repr outcome.state.subscriptions}"

def aDeliveryNamesTheSubscriptionAndItsPayload : IO Result :=
  let name := "a MSG is delivered to the subscription its sid names"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match feed state (bytes "MSG news 1 2\r\nhi\r\n") with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (deliveries outcome == [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "hi" }]
          && outcome.state.phase == .connected)
        s!"deliveries {repr (deliveries outcome)}, phase {phaseName outcome.state.phase}"

def aDeliveryKeepsTheReplySubject : IO Result :=
  let name := "a MSG's reply subject is delivered with it"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match feed state (bytes "MSG news 1 answer.here 2\r\nhi\r\n") with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (deliveries outcome ==
          [{ subject := viewOfString "news", sid := viewOfString "1", replyTo := some (viewOfString "answer.here"), payload := viewOfString "hi" }])
        s!"deliveries {repr (deliveries outcome)}"

def aHeaderDeliveryKeepsHeaderAndPayloadApart : IO Result :=
  let name := "an HMSG is delivered with its header and payload kept apart"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match feed state (bytes "HMSG news 1 12 14\r\nNATS/1.0\r\n\r\nhi\r\n") with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (deliveries outcome ==
          [{ subject := viewOfString "news", sid := viewOfString "1", header := some (viewOfString "NATS/1.0\r\n\r\n"), payload := viewOfString "hi" }])
        s!"deliveries {repr (deliveries outcome)}"

def aDeliveryForASubscriptionThatIsNotLiveEndsTheConnection : IO Result :=
  let name := "a message for a sid that is not live ends the connection"
  match afterGreetingFeed serverInfo "MSG news 9 2\r\nhi\r\n" with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok outcome =>
    check name
      (deliveries outcome == [] && matchesFailure outcome "9")
      s!"deliveries {repr (deliveries outcome)}, phase {phaseName outcome.state.phase}"

def aDeliveryAfterUnsubscribeEndsTheConnection : IO Result :=
  let name := "a message after the subscription was dropped ends the connection"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match unsubscribe state "1" none with
    | .error message => check name false message
    | .ok dropped =>
      match feed dropped.state (bytes "MSG news 1 2\r\nhi\r\n") with
      | .error message => check name false s!"expected a recorded failure, got error: {message}"
      | .ok outcome => checkEnded name outcome "1"

def theLastMessageUnderAnUnsubscribeLimitRetiresTheSubscription : IO Result :=
  let name := "the last message under an unsubscribe limit retires the subscription"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match unsubscribe state "1" (some 2) with
    | .error message => check name false message
    | .ok limited =>
      match feed limited.state (bytes "MSG news 1 1\r\na\r\n") with
      | .error message => check name false message
      | .ok first =>
        match feed first.state (bytes "MSG news 1 1\r\nb\r\n") with
        | .error message => check name false message
        | .ok second =>
          check name
            ((deliveries first ++ deliveries second).length == 2
              && second.state.subscriptions == [])
            s!"deliveries {(deliveries first ++ deliveries second).length}, subscriptions {repr second.state.subscriptions}"

/-! ## Flushes -/

def aFlushPingsAndWaitsForItsAnswer : IO Result :=
  let name := "a flush sends PING and records one outstanding flush"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok outcome =>
    check name
      (sends outcome == [bytes "PING\r\n"] && outcome.state.pendingFlushes == [1])
      s!"sends {repr (sends outcome)}, pending {repr outcome.state.pendingFlushes}"

def eachPongSettlesOneFlushInIssueOrder : IO Result :=
  let name := "each PONG settles exactly one outstanding flush, in issue order"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok first =>
    match flush first.state with
    | .error message => check name false message
    | .ok second =>
      match feed second.state (bytes "PONG\r\n") with
      | .error message => check name false message
      | .ok third =>
        match feed third.state (bytes "PONG\r\n") with
        | .error message => check name false message
        | .ok fourth =>
          check name
            (first.state.pendingFlushes == [1] && second.state.pendingFlushes == [1, 2]
              && acks third == [1] && third.state.pendingFlushes == [2]
              && acks fourth == [2] && fourth.state.pendingFlushes == [])
            s!"acknowledged {repr (acks third)} then {repr (acks fourth)}, pending {repr fourth.state.pendingFlushes}"

def theServersPingIsAnsweredAndSettlesNoFlush : IO Result :=
  let name := "the server's PING is answered with PONG and settles no flush"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok flushed =>
    match feed flushed.state (bytes "PING\r\n") with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (sends outcome == [bytes "PONG\r\n"] && acks outcome == []
          && outcome.state.pendingFlushes == [1])
        s!"sends {repr (sends outcome)}, acknowledged {repr (acks outcome)}"

def aPongWithoutAFlushOutstandingSettlesNothing : IO Result :=
  let name := "a PONG with no flush outstanding settles nothing and changes nothing"
  match afterGreetingFeed serverInfo "PONG\r\n" with
  | .error message => check name false s!"expected tolerance, got error: {message}"
  | .ok outcome =>
    check name
      (outcome.effects == [] && outcome.state.phase == .connected)
      s!"effects {repr outcome.effects}, phase {phaseName outcome.state.phase}"

/-! ## Payload limits -/

def aPayloadOverTheLimitIsRefusedBeforeAnythingIsSent : IO Result :=
  let name := "a payload larger than max_payload is refused before any bytes are sent"
  match afterGreeting smallInfo (fun state => publish state "news" none (bytes "hello")) with
  | .error message =>
    check name (mentions message "5 bytes" && mentions message "at most 4")
      s!"the refusal does not name the sizes: {message}"
  | .ok outcome => check name false s!"the oversize publish was sent: {repr (sends outcome)}"

def aPayloadOfExactlyTheLimitIsSent : IO Result :=
  let name := "a payload of exactly max_payload is sent"
  match afterGreeting smallInfo (fun state => publish state "news" none (bytes "hiya")) with
  | .error message => check name false s!"the publish was refused: {message}"
  | .ok outcome =>
    check name
      (sends outcome == [bytes "PUB news 4\r\nhiya\r\n"])
      s!"sends {repr (sends outcome)}"

def theConnectionPublishesAgainAfterARefusedPayload : IO Result :=
  let name := "the same connection still publishes after an oversized publish is refused"
  match connectedState smallInfo with
  | .error message => check name false message
  | .ok state =>
    let oversizedRefused := refused (publish state "news" none (bytes "hello"))
    match publish state "news" none (bytes "hiya") with
    | .error message => check name false s!"the publish within the limit was refused: {message}"
    | .ok outcome =>
      check name
        (oversizedRefused && sends outcome == [bytes "PUB news 4\r\nhiya\r\n"])
        s!"the oversize publish was refused: {oversizedRefused}, sends {repr (sends outcome)}"

/-! ## Header-bearing publishes -/

/-- The empty header block: its canonical bytes are `NATS/1.0\r\n\r\n`, so it
measures twelve bytes and a two-byte payload fills fourteen. -/
def emptyHeaders : Nats.Headers.HeaderBlock := {}

/-- The block with one `X-Test: yes` field: twenty-five canonical bytes. -/
def xTestHeaders : Nats.Headers.HeaderBlock :=
  { fields := [(viewOfString "X-Test", viewOfString "yes")] }

def aHeaderPublishIsEmittedAsExactHpub : IO Result :=
  let name := "a header publish is emitted as the exact HPUB frame"
  match afterGreeting serverInfo
      (fun state =>
        publish state "events" (some "reply.inbox") (bytes "hi") (some xTestHeaders)) with
  | .error message => check name false s!"the publish was refused: {message}"
  | .ok outcome =>
    check name
      (sends outcome ==
        [bytes "HPUB events reply.inbox 25 27\r\nNATS/1.0\r\nX-Test: yes\r\n\r\nhi\r\n"])
      s!"sends {repr (sends outcome)}"

def aHeaderPublishWithoutSupportIsRefusedBeforeSizeValidation : IO Result :=
  let name := "a header publish without header support is refused before the size check"
  match afterGreeting smallInfo
      (fun state => publish state "events" none (bytes "hello") (some xTestHeaders)) with
  | .error message =>
    check name (mentions message "does not advertise header support")
      s!"the refusal does not name the missing capability: {message}"
  | .ok outcome => check name false s!"the header publish was sent: {repr (sends outcome)}"

def aHeaderPublishOverCombinedLimitIsRefusedWithoutSend : IO Result :=
  let name := "a header block and payload over max_payload are refused without sending"
  match afterGreeting headerLimit13Info
      (fun state => publish state "events" none (bytes "hi") (some emptyHeaders)) with
  | .error message =>
    check name (mentions message "14 bytes" && mentions message "at most 13")
      s!"the refusal does not name the sizes: {message}"
  | .ok outcome => check name false s!"the header publish was sent: {repr (sends outcome)}"

def aHeaderPublishAtCombinedLimitIsSent : IO Result :=
  let name := "a header block and payload of exactly max_payload are sent"
  match afterGreeting headerLimit14Info
      (fun state =>
        publish state "events" (some "reply.inbox") (bytes "hi") (some emptyHeaders)) with
  | .error message => check name false s!"the publish was refused: {message}"
  | .ok outcome =>
    check name
      (sends outcome == [bytes "HPUB events reply.inbox 12 14\r\nNATS/1.0\r\n\r\nhi\r\n"])
      s!"sends {repr (sends outcome)}"

def anInvalidHeaderBlockIsRefusedWithoutSend : IO Result :=
  let name := "an invalid header block is refused by the encoder without sending"
  let invalid : Nats.Headers.HeaderBlock :=
    { fields := [(viewOfString "", viewOfString "x")] }
  match afterGreeting serverInfo
      (fun state => publish state "events" none (bytes "hi") (some invalid)) with
  | .error message =>
    check name (mentions message "invalid header block" && mentions message "emptyKey")
      s!"the refusal does not name the encoder error: {message}"
  | .ok outcome => check name false s!"the header publish was sent: {repr (sends outcome)}"

/-! ## Server errors -/

def invalidSubjectIsReportedAndTheConnectionContinues : IO Result :=
  let name := "Invalid Subject is reported and the connection continues"
  match serveError "Invalid Subject" with
  | .error message => check name false s!"the machine refused the bytes: {message}"
  | .ok outcome =>
    check name
      (outcome.state.phase == .connected && reports outcome == ["Invalid Subject"])
      s!"phase {phaseName outcome.state.phase}, reports {repr (reports outcome)}"

def aPublishPermissionViolationIsReportedAndTheConnectionContinues : IO Result :=
  let name := "a publish permission violation is reported and the connection continues"
  match serveError "Permissions Violation for Publish to \"news\"" with
  | .error message => check name false s!"the machine refused the bytes: {message}"
  | .ok outcome =>
    check name
      (outcome.state.phase == .connected
        && reports outcome == ["Permissions Violation for Publish to \"news\""])
      s!"phase {phaseName outcome.state.phase}, reports {repr (reports outcome)}"

def aSubscriptionPermissionViolationIsReportedAndTheConnectionContinues : IO Result :=
  let name := "a subscription permission violation is reported and the connection continues"
  match serveError "Permissions Violation for Subscription to \"news\"" with
  | .error message => check name false s!"the machine refused the bytes: {message}"
  | .ok outcome =>
    check name
      (outcome.state.phase == .connected
        && reports outcome == ["Permissions Violation for Subscription to \"news\""])
      s!"phase {phaseName outcome.state.phase}, reports {repr (reports outcome)}"

/-- Report that this error text ends the connection with the server's own wording. -/
def checkFatalError (name : String) (text : String) : IO Result :=
  match serveError text with
  | .error message => check name false s!"the machine refused the bytes: {message}"
  | .ok outcome => checkEnded name outcome text

def unknownProtocolOperationEndsTheConnection : IO Result :=
  checkFatalError "Unknown Protocol Operation ends the connection" "Unknown Protocol Operation"

def authorizationViolationIsReportedForOneRetry : IO Result :=
  let name := "Authorization Violation is reported for one retry instead of ending"
  match serveError "Authorization Violation" with
  | .error message => check name false s!"the machine refused the bytes: {message}"
  | .ok outcome =>
    check name
      (outcome.state.phase == .connected
        && authFailures outcome == ["Authorization Violation"]
        && closes outcome == [])
      s!"phase {phaseName outcome.state.phase}, authorization reports {repr (authFailures outcome)}, closes {repr (closes outcome)}"

def authorizationTimeoutEndsTheConnection : IO Result :=
  checkFatalError "Authorization Timeout ends the connection" "Authorization Timeout"

def invalidClientProtocolEndsTheConnection : IO Result :=
  checkFatalError "Invalid Client Protocol ends the connection" "Invalid Client Protocol"

def maximumControlLineExceededEndsTheConnection : IO Result :=
  checkFatalError "Maximum Control Line Exceeded ends the connection" "Maximum Control Line Exceeded"

def parserErrorEndsTheConnection : IO Result :=
  checkFatalError "Parser Error ends the connection" "Parser Error"

def secureConnectionTlsRequiredEndsTheConnection : IO Result :=
  checkFatalError "Secure Connection - TLS Required ends the connection" "Secure Connection - TLS Required"

def staleConnectionEndsTheConnection : IO Result :=
  checkFatalError "Stale Connection ends the connection" "Stale Connection"

def maximumConnectionsExceededEndsTheConnection : IO Result :=
  checkFatalError "Maximum Connections Exceeded ends the connection" "Maximum Connections Exceeded"

def slowConsumerEndsTheConnection : IO Result :=
  checkFatalError "Slow Consumer ends the connection" "Slow Consumer"

def maximumPayloadViolationEndsTheConnection : IO Result :=
  checkFatalError "Maximum Payload Violation ends the connection" "Maximum Payload Violation"

def anUnclassifiedErrorEndsTheConnection : IO Result :=
  checkFatalError "an error this client does not classify ends the connection" "Something Unheard Of"

def theSubscriptionTableSurvivesTheFailureThatEndedTheConnection : IO Result :=
  let name := "the subscription table survives the failure that ended the connection"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match feed state (bytes "-ERR 'Stale Connection'\r\n") with
    | .error message => check name false s!"expected a recorded failure, got error: {message}"
    | .ok outcome =>
      check name
        (outcome.state.subscriptions == [{ subject := "news", sid := "1" }])
        s!"subscriptions {repr outcome.state.subscriptions}"

def nothingIsSentAfterAFatalError : IO Result :=
  let name := "no command is accepted after a fatal error"
  match afterGreetingFeed serverInfo "-ERR 'Slow Consumer'\r\n" with
  | .error message => check name false s!"expected a recorded failure, got error: {message}"
  | .ok failed =>
    check name
      (refused (publish failed.state "news" none (bytes "hi"))
        && refused (subscribe failed.state "news" none "1")
        && refused (flush failed.state)
        && refused (close failed.state)
        && refused (feed failed.state (bytes "PING\r\n")))
      "a command was accepted after the fatal error"

/-! ## Closing -/

def closeClosesWithoutSendingACommand : IO Result :=
  let name := "a close sends nothing and ends the connection"
  match afterGreeting serverInfo (fun state => close state) with
  | .error message => check name false message
  | .ok outcome =>
    check name
      (closes outcome == [none] && sends outcome == [] && outcome.state.phase == .closed)
      s!"closes {repr (closes outcome)}, sends {repr (sends outcome)}, phase {phaseName outcome.state.phase}"

def closeBeforeTheGreetingClosesWithoutSendingAnything : IO Result :=
  let name := "a close before the greeting ends the connection without a command"
  match close waiting with
  | .error message => check name false message
  | .ok outcome =>
    check name
      (closes outcome == [none] && sends outcome == [] && outcome.state.phase == .closed)
      s!"closes {repr (closes outcome)}, sends {repr (sends outcome)}"

def aCloseWithAFlushOutstandingDrainsFirst : IO Result :=
  let name := "a close with a flush outstanding drains instead of ending at once"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok flushed =>
    match close flushed.state with
    | .error message => check name false message
    | .ok outcome =>
      check name
        (outcome.state.phase == .draining && closes outcome == [] && sends outcome == [])
        s!"phase {phaseName outcome.state.phase}, effects {repr outcome.effects}"

def drainingClosesWhenTheLastFlushIsAcknowledged : IO Result :=
  let name := "a draining connection closes when its last flush is acknowledged"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok flushed =>
    match close flushed.state with
    | .error message => check name false message
    | .ok draining =>
      match feed draining.state (bytes "PONG\r\n") with
      | .error message => check name false message
      | .ok outcome =>
        check name
          (outcome.state.phase == .closed && acks outcome == [1] && closes outcome == [none])
          s!"phase {phaseName outcome.state.phase}, acknowledged {repr (acks outcome)}, closes {repr (closes outcome)}"

def aDrainingConnectionRefusesNewCommands : IO Result :=
  let name := "a draining connection refuses every new command"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok flushed =>
    match close flushed.state with
    | .error message => check name false message
    | .ok draining =>
      check name
        (refusedMentioning "closing" (publish draining.state "news" none (bytes "hi"))
          && refusedMentioning "closing" (subscribe draining.state "news" none "1")
          && refusedMentioning "closing" (flush draining.state))
        "a command was accepted, or refused for another reason, while draining"

def aDrainingConnectionStillAnswersTheServersPing : IO Result :=
  let name := "a draining connection still answers the server's PING"
  match afterGreeting serverInfo (fun state => flush state) with
  | .error message => check name false message
  | .ok flushed =>
    match close flushed.state with
    | .error message => check name false message
    | .ok draining =>
      match feed draining.state (bytes "PING\r\n") with
      | .error message => check name false message
      | .ok outcome =>
        check name
          (sends outcome == [bytes "PONG\r\n"] && outcome.state.phase == .draining)
          s!"sends {repr (sends outcome)}, phase {phaseName outcome.state.phase}"

def aDrainingConnectionStillDelivers : IO Result :=
  let name := "a draining connection still delivers a message already on the wire"
  match subscribed "news" "1" with
  | .error message => check name false message
  | .ok state =>
    match flush state with
    | .error message => check name false message
    | .ok flushed =>
      match close flushed.state with
      | .error message => check name false message
      | .ok draining =>
        match feed draining.state (bytes "MSG news 1 2\r\nhi\r\n") with
        | .error message => check name false message
        | .ok outcome =>
          check name
            (deliveries outcome == [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "hi" }])
            s!"deliveries {repr (deliveries outcome)}"

def aClosedConnectionRefusesBytes : IO Result :=
  let name := "a closed connection refuses more server bytes"
  match close waiting with
  | .error message => check name false message
  | .ok outcome => checkRefused name "closed" (feed outcome.state (bytes "PING\r\n"))

def aSecondCloseIsRefused : IO Result :=
  let name := "a second close is refused"
  match afterGreeting serverInfo (fun state => close state) with
  | .error message => check name false message
  | .ok outcome => checkRefused name "already closed" (close outcome.state)

/-! ## The whole closing exchange, in order -/

def closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged : IO Result :=
  let name :=
    "close is immediate when idle and drains until the last outstanding flush is acknowledged"
  match runHandshake serverInfo with
  | .error message => check name false s!"the greeting was refused: {message}"
  | .ok greeted =>
    match close greeted.state with
    | .error message => check name false s!"the idle close was refused: {message}"
    | .ok idle =>
      match subscribe greeted.state "news" none "1" with
      | .error message => check name false s!"the subscription was refused: {message}"
      | .ok subscribed =>
        match flush subscribed.state with
        | .error message => check name false s!"the first flush was refused: {message}"
        | .ok first =>
          match flush first.state with
          | .error message => check name false s!"the second flush was refused: {message}"
          | .ok second =>
            match close second.state with
            | .error message => check name false s!"the close while flushing was refused: {message}"
            | .ok draining =>
              if draining.state.phase != .draining || !draining.effects.isEmpty then
                check name false
                  s!"a close with two flushes outstanding did not enter draining: phase {phaseName draining.state.phase}, effects {repr draining.effects}"
              else
                match feed draining.state (bytes "PING\r\n") with
                | .error message => check name false s!"the draining connection refused PING: {message}"
                | .ok pinged =>
                  match feed pinged.state (bytes "MSG news 1 2\r\nhi\r\n") with
                  | .error message =>
                    check name false s!"the draining connection refused a message: {message}"
                  | .ok delivered =>
                    match feed delivered.state (bytes "PONG\r\n") with
                    | .error message => check name false s!"the first PONG was refused: {message}"
                    | .ok oneAcked =>
                      match feed oneAcked.state (bytes "PONG\r\n") with
                      | .error message => check name false s!"the last PONG was refused: {message}"
                      | .ok lastAcked =>
                        let unsubscribeRefused :=
                          refusedMentioning "closing"
                            (unsubscribe draining.state "1" none)
                        check name
                          (closes idle == [none] && idle.state.phase == .closed
                            && sends idle == []
                            && draining.state.phase == .draining
                            && draining.effects == []
                            && sends pinged == [bytes "PONG\r\n"] && acks pinged == []
                            && pinged.state.phase == .draining
                            && deliveries delivered ==
                              [{ subject := viewOfString "news", sid := viewOfString "1", payload := viewOfString "hi" }]
                            && refusedMentioning "closing"
                              (publish draining.state "news" none (bytes "hi"))
                            && refusedMentioning "closing"
                              (subscribe draining.state "news" none "2")
                            && refusedMentioning "closing" (flush draining.state)
                            && unsubscribeRefused
                            && acks oneAcked == [1] && oneAcked.state.phase == .draining
                            && closes oneAcked == []
                            && acks lastAcked == [2] && lastAcked.state.phase == .closed
                            && closes lastAcked == [none])
                          s!"idle closes {repr (closes idle)} phase {phaseName idle.state.phase}, pending close phase {phaseName draining.state.phase} effects {repr draining.effects}, PING sends {repr (sends pinged)} acks {repr (acks pinged)}, deliveries {repr (deliveries delivered)}, unsubscribe-refused {unsubscribeRefused}, first PONG acks {repr (acks oneAcked)} phase {phaseName oneAcked.state.phase}, last PONG acks {repr (acks lastAcked)} closes {repr (closes lastAcked)} phase {phaseName lastAcked.state.phase}"

/-- A delivery's fields are the decoded message's own frame bytes: the decoder
copies each completed frame once, and the delivery hands the subscriber views of
that copy rather than of the read. -/
def aDeliveryKeepsTheDecodedFramesBytes : IO Result :=
  let name := "a delivery's fields are the decoded message's own frame bytes"
  let firstFrame : Bytes := "MSG orders.created 7 5\r\nhello\r\n".toUTF8
  let secondFrame : Bytes :=
    "HMSG orders.created 7 33 38\r\nNATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\nAAAAA\r\n".toUTF8
  let read := firstFrame ++ secondFrame
  match decodeSlice (viewOfBytes read) with
  | .ok (some (.msg wire1, rest1)) =>
    match decodeSlice rest1.1 with
    | .ok (some (.hmsg wire2, _)) =>
      match subscribed "orders.created" "7" with
      | .error message => check name false message
      | .ok state =>
        match feed state read with
        | .error message => check name false message
        | .ok outcome =>
          match deliveries outcome with
          | [delivery1, delivery2] =>
            let noHeader : Bool :=
              match delivery1.header with
              | none => true
              | some _ => false
            let header : Bool :=
              match delivery2.header with
              | some delivered =>
                delivered.byteArray == wire2.header.byteArray
                  && delivered.start == 29 && delivered.stop == 62
              | none => false
            check name
              (noHeader
                && delivery1.subject.byteArray == wire1.subject.byteArray
                && delivery1.sid.byteArray == wire1.sid.byteArray
                && delivery1.payload.byteArray == wire1.payload.byteArray
                && delivery2.subject.byteArray == wire2.subject.byteArray
                && delivery2.sid.byteArray == wire2.sid.byteArray
                && delivery2.payload.byteArray == wire2.payload.byteArray
                && header
                && delivery1.subject.byteArray == firstFrame
                && delivery2.subject.byteArray == secondFrame
                && delivery1.subject.byteArray != read)
              "a delivery's backing is not the decoded message's frame"
          | _ => check name false "expected two deliveries"
    | _ => check name false "the second frame did not decode as an HMSG"
  | _ => check name false "the first frame did not decode as a MSG"

/-! ## Every check -/

def run : IO (List Result) :=
  [ connectSendsTheClientsOptionsAsSoonAsTheGreetingArrives
  , connectOmitsEchoWhenTheServerSpeaksNoProtocolGeneration
  , connectOffersHeadersOnlyWhenTheServerAnnouncesThem
  , connectAdvertisesHeadersAndNoResponders
  , connectOmitsHeadersAndNoRespondersWhenNotAnnounced
  , connectCarriesTheCredentialsAuthFields
  , connectEscapesQuotesAndBackslashesInAuthValues
  , connectSignsTheNonceTheGreetingCarries
  , connectSendsOnlyTheJwtForABearerCredential
  , connectSendsOnlyTheJwtWithoutANonceForABearerCredential
  , aGreetingThatRequiresTlsIsRefusedWithItsCause
  , aGreetingThatRequiresTlsIsAcceptedOverAVerifiedCarrier
  , aGreetingThatRequiresAuthenticationWithoutACredentialIsRefused
  , aSignerFailureEndsTheHandshakeWithItsReason
  , aMalformedGreetingIsRefused
  , anAcknowledgementNobodyAskedForIsDropped
  , aFrameSplitAcrossTwoReadsIsAppliedOnceItCompletes
  , aGreetingSplitAcrossTwoReadsStillProducesOneConnect
  , aGreetingAndTheFrameAfterItAreAppliedInOneRead
  , aGoodFrameBeforeAMalformedOneIsStillApplied
  , aMalformedFrameEndsTheConnection
  , aMessageBeforeTheGreetingEndsTheConnection
  , aPingBeforeTheGreetingEndsTheConnection
  , nothingIsPublishedBeforeTheGreeting
  , nothingIsSubscribedBeforeTheGreeting
  , nothingIsFlushedBeforeTheGreeting
  , aGreetingRepeatedAfterTheHandshakeKeepsTheConnectionAndSendsNothing
  , aGreetingRepeatedAfterTheHandshakeIsNotFollowedToItsUrls
  , aGreetingCarriesConnectUrls
  , aGreetingWithoutConnectUrlsCarriesNoAddresses
  , aLaterInfoReplacesTheAdvertisedAddresses
  , aLaterInfoOmittingConnectUrlsKeepsTheAdvertisedAddresses
  , aMalformedLaterConnectUrlsEndsTheConnection
  , disconnectClearsTheAdvertisedAddresses
  , aLaterGreetingReplacesTheEnforcedPayloadLimit
  , subjectSubscriptionIsRecordedAndAnnounced
  , aQueueGroupIsAnnouncedWithItsSubject
  , aDuplicateSubscriptionIdIsRefused
  , anEmptySubscriptionIdIsRefused
  , unsubscribeIsAnnouncedAndDropsTheSubscription
  , anUnsubscribeLimitIsRetainedUntilItIsReached
  , aDeliveryNamesTheSubscriptionAndItsPayload
  , aDeliveryKeepsTheReplySubject
  , aHeaderDeliveryKeepsHeaderAndPayloadApart
  , aDeliveryForASubscriptionThatIsNotLiveEndsTheConnection
  , aDeliveryAfterUnsubscribeEndsTheConnection
  , theLastMessageUnderAnUnsubscribeLimitRetiresTheSubscription
  , aFlushPingsAndWaitsForItsAnswer
  , eachPongSettlesOneFlushInIssueOrder
  , theServersPingIsAnsweredAndSettlesNoFlush
  , aPongWithoutAFlushOutstandingSettlesNothing
  , aPayloadOverTheLimitIsRefusedBeforeAnythingIsSent
  , aPayloadOfExactlyTheLimitIsSent
  , theConnectionPublishesAgainAfterARefusedPayload
  , aHeaderPublishIsEmittedAsExactHpub
  , aHeaderPublishWithoutSupportIsRefusedBeforeSizeValidation
  , aHeaderPublishOverCombinedLimitIsRefusedWithoutSend
  , aHeaderPublishAtCombinedLimitIsSent
  , anInvalidHeaderBlockIsRefusedWithoutSend
  , invalidSubjectIsReportedAndTheConnectionContinues
  , aPublishPermissionViolationIsReportedAndTheConnectionContinues
  , aSubscriptionPermissionViolationIsReportedAndTheConnectionContinues
  , unknownProtocolOperationEndsTheConnection
  , authorizationViolationIsReportedForOneRetry
  , authorizationTimeoutEndsTheConnection
  , invalidClientProtocolEndsTheConnection
  , maximumControlLineExceededEndsTheConnection
  , parserErrorEndsTheConnection
  , secureConnectionTlsRequiredEndsTheConnection
  , staleConnectionEndsTheConnection
  , maximumConnectionsExceededEndsTheConnection
  , slowConsumerEndsTheConnection
  , maximumPayloadViolationEndsTheConnection
  , anUnclassifiedErrorEndsTheConnection
  , theSubscriptionTableSurvivesTheFailureThatEndedTheConnection
  , nothingIsSentAfterAFatalError
  , closeClosesWithoutSendingACommand
  , closeBeforeTheGreetingClosesWithoutSendingAnything
  , aCloseWithAFlushOutstandingDrainsFirst
  , drainingClosesWhenTheLastFlushIsAcknowledged
  , aDrainingConnectionRefusesNewCommands
  , aDrainingConnectionStillAnswersTheServersPing
  , aDrainingConnectionStillDelivers
  , aClosedConnectionRefusesBytes
  , aSecondCloseIsRefused
  , closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged
  , aDeliveryKeepsTheDecodedFramesBytes
  ].mapM id

end NatsTest.Connection
