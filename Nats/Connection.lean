/-
  The client's half of a NATS exchange, as data.

  <https://docs.nats.io/reference/reference-protocols/nats-protocol>

  The machine consumes the bytes a server sends and the commands a caller asks
  for, and returns the next `State` together with the `Effect`s a transport and
  the caller's subscribers would carry out.  It is pure: no socket, no clock, no
  thread, no filesystem.  Every operation takes values and returns values, so a
  check can drive a whole handshake, a delivery and a failure from byte literals.

  What the machine does not do is equally deliberate.  It does not redial, read
  a clock, schedule timers, carry bytes, or buffer publishes: retry timing,
  heartbeat scheduling and socket orchestration belong to the transport phases.
  What it does model is the connection-local half of a recovery: `disconnect`
  resets the parser, INFO-derived policy, carrier TLS fact, outstanding PINGs
  and missed-PONG count while retaining the credential, signer and subscription
  table; `replay` re-establishes that table after a replacement handshake in
  current-state order, including an active finite limit's remaining count; and
  `heartbeat` advances the missed-PONG counter exactly as the Go policy does.
  A transport drives those transitions; the machine decides their meaning.

  Two `INFO` readings are load-bearing:

  * The greeting is the only place the machine learns what the server can do.
    `CONNECT` is built from it — `verbose:false` and `pedantic:false` so no `+OK`
    is expected, `tls_required` true exactly when the transport carrying this
    connection established verified TLS (the machine speaks no TLS itself, so
    the flag states what the carrier provides), `lang:"Lean"`, the package
    `version`, `protocol:1`, `echo:false` only when the server speaks protocol 1
    or later (the option is not defined before that), and `headers:true` with
    `no_responders:true` only when the server announced header support: the
    session's request layer reads the 503 that settles a request as
    `noResponders`, and a server sends it only when the option is advertised.
    Advertising `headers` is safe because the machine already routes an `HMSG`
    to the subscription its sid names.
  * `INFO` may arrive again at any time, so a later one is applied rather than
    treated as a violation.  It replaces the payload limit the machine enforces
    and, when it carries `connect_urls`, replaces the advertised address list
    the machine retains as data.  The machine never dials or follows an
    advertised address; deciding what to do with the list belongs to a
    transport.

  A caller command is refused when the phase forbids it, and a refusal returns
  no `Outcome`, so nothing reaches `Send`: a publish before the greeting, an
  oversized publish, a publish while draining.  The connection is unchanged by a
  refusal and stays usable.

  Server errors follow the protocol's own table.  `Invalid Subject` and the
  subscription and publish permission violations are recoverable: they are
  reported and the connection continues.  An authorization violation is
  reported through the typed `authFailure` path, which identifies the
  authorization class; the session retries the first occurrence, terminates on
  a repeat in that class regardless of its raw wording, and clears the marker
  after a successful recovery.  Every other text — including one this client
  does not classify — ends the connection carrying the server's text, because
  continuing on an error whose meaning is unknown would act on a connection the
  server has already given up on.
-/
import Nats.Auth
import Nats.Connection.Invariants.Wire
import Nats.Headers

namespace Nats
namespace Connection

open Nats.Wire

/-! ## Phases -/

/-- Where the machine is in the connection's life.

`awaitingInfo` is where a connection starts: the server has not greeted it, so
`CONNECT` has not gone out and no other command is legal — the protocol makes
`CONNECT` the client's first command.  `draining` is a close that is waiting for
the flushes the caller had already asked for; the connection still answers the
server and still delivers, but accepts no new command.  `closed` and `failed`
are terminal, and a terminal machine ignores every further frame. -/
inductive Phase where
  /-- The server's first `INFO` has not arrived. -/
  | awaitingInfo
  /-- `CONNECT` was sent and the connection is usable. -/
  | connected
  /-- A close asked for while flushes were outstanding; it closes once the last
  of them is acknowledged. -/
  | draining
  /-- The caller closed the connection. -/
  | closed
  /-- The connection ended on a protocol or server error, with its cause. -/
  | failed (cause : String)
  deriving Repr, BEq, Inhabited

/-! ## The state a later reconnect would retain -/

/-- One live subscription: what the sid table holds and what `UNSUB` reports.

`delivered` counts the messages delivered against this sid.  `maxMsgs` is the
limit a caller's `UNSUB` set: the server stops after that many messages in
total, so the machine drops the subscription once the count reaches it. -/
structure Subscription where
  /-- The subject the subscription was made on. -/
  subject : String
  /-- The queue group it joined, when it joined one. -/
  queueGroup : Option String := none
  /-- The id the server names this subscription by. -/
  sid : String
  /-- Messages delivered against the sid so far. -/
  delivered : Nat := 0
  /-- The `UNSUB` limit, when the caller set one. -/
  maxMsgs : Option Nat := none
  deriving Repr, BEq, Inhabited

/-- One delivered message.

`header` is `HMSG`'s header block, kept apart from the payload the way the wire
gives their two sizes; it is absent for a plain `MSG`.  Every field is a view of
the decoded message's own frame bytes, so the delivery copies nothing and keeps
no reference to the read buffer. -/
structure Delivery where
  /-- The subject the message was published on, as a view. -/
  subject : View
  /-- The subscription id it was delivered for, as a view. -/
  sid : View
  /-- The subject to answer on, when the publisher asked for an answer. -/
  replyTo : Option View := none
  /-- The header block, for an `HMSG`, as a view. -/
  header : Option View := none
  /-- The message body, as a view. -/
  payload : View := default
  deriving Repr, BEq, Inhabited

/-- Why an outbound `PING` is outstanding.

Every `PING` — a caller's numbered flush or the connection's periodic heartbeat
— appends one entry to the machine's single ordered queue before its bytes are
written.  A `PONG` consumes the head, so its purpose decides whether it
acknowledges a flush; the heartbeat marker exists so a heartbeat's `PONG` can
never settle a later flush. -/
inductive PingPurpose where
  /-- A periodic heartbeat `PING`, which settles no flush. -/
  | heartbeat
  /-- The `PING` of the numbered flush it names. -/
  | flush (id : Nat)
  deriving Repr, BEq, DecidableEq, Inhabited

/-- What the machine asks of the world after one operation, in order.

`send` is bytes for the transport; `deliver` is a message for the subscriber the
sid names; `flushAcked` names the flush a `PONG` has just settled, by the number
`flush` gave it, so acknowledgements arrive in the order the flushes were
issued; `report` is something the caller should know about that does not end the
connection; `closed` is the end of the connection, with the cause when there is
one (`none` is the caller's own close). -/
inductive Effect where
  /-- Bytes to put on the wire. -/
  | send (bytes : Bytes)
  /-- A message for the subscription whose sid it names. -/
  | deliver (message : Delivery)
  /-- The flush with this number is acknowledged. -/
  | flushAcked (id : Nat)
  /-- The flush with this number failed with `nats: connection closed` because
  the connection was lost before its `PONG`; it is not re-armed. -/
  | flushClosed (id : Nat)
  /-- The heartbeat allowance was exceeded: this connection is stale and the
  transport should treat it as a recoverable loss. -/
  | stale
  /-- A server authorization violation: this typed effect identifies the
  authorization class.  The session retries the first occurrence, terminates a
  repeat in that class regardless of its raw wording, and clears its marker
  after a successful recovery. -/
  | authFailure (message : String)
  /-- A server `-ERR` the protocol classes as recoverable, reported while the
  connection stays usable.  It is the only way a server complaint reaches the
  caller without ending the connection. -/
  | report (message : String)
  /-- The connection ended; `none` means the caller asked for it. -/
  | closed (cause : Option String)
  deriving Repr, BEq

/-! ## Credentials -/

/-- The credential a caller supplies, before it becomes `CONNECT`'s auth fields.

Four constructors cover five authentication styles: a token, a user and
password, an NKey, and a JWT in either its seeded form, which signs the
greeting's nonce, or its bearer form, which carries no seed and needs no nonce.
Each carries exactly the inputs `Nats.Auth` needs to bind its fields, so the
machine holds a credential as data across a reconnect instead of re-reading a
file. -/
inductive Credential where
  /-- A bare token. -/
  | token (token : String)
  /-- A user name and, when the caller has one, a password. -/
  | userPassword (user : String) (password : Option String)
  /-- A public NKey and the seed that signs the greeting's nonce. -/
  | nkey (publicKey : String) (seed : Auth.Seed)
  /-- A JWT credential: the client sends `jwt` and, when `seed` is present,
  `sig`, the signer's signature over the greeting's nonce.  The server verifies
  the JWT against the `sub` it names, and no `nkey` field is sent.  With no
  seed it is a bearer JWT: no signature is sent and no nonce is needed. -/
  | jwt (jwt : String) (seed : Option Auth.Seed)
  deriving Repr, BEq, Inhabited

/-- Whether the server's `-ERR` text is one the protocol classes as recoverable.

The protocol's error table separates the errors a client may continue past —
`Invalid Subject` and the subscription and publish permission violations — from
the ones that end the connection.  The recoverable class is listed rather than
the fatal one, so an error this client does not know is fatal: that is the safe
direction, because continuing past an error whose meaning is unknown acts on a
connection the server has already given up on.
-/
def isRecoverable (message : String) : Bool :=
  Wire.hasPrefix message "Invalid Subject"
    || Wire.hasPrefix message "Permissions Violation"
    || Wire.hasPrefix message "Maximum Subscriptions Exceeded"

/-- Whether the server's `-ERR` text names an authorization violation.

A violation is reported through the typed `.authFailure` effect, which
identifies the authorization class; the session retries the first occurrence,
terminates a repeat in that class regardless of its raw wording, and clears the
marker after a successful recovery. -/
def isAuthorizationViolation (message : String) : Bool :=
  Wire.hasPrefix message "Authorization Violation"

/-! ## `CONNECT` -/

/-- The client's version, as `CONNECT`'s `version` reports it: the Lake package's
own version, which is what `lakefile.toml` sets. -/
def clientVersion : String := "0.1.0"

/-- `text` as the inside of a JSON string: quotes, backslashes and control
characters escaped, everything else unchanged.

Auth values are a caller's own text — a token or password may carry a quote —
and `CONNECT` is a JSON object, so a value that is not escaped would end the
object early and put a different command on the wire. -/
def escapeJson (text : String) : String :=
  let step (acc : List Char) (char : Char) : List Char :=
    match char with
    | '"' => '"' :: '\\' :: acc
    | '\\' => '\\' :: '\\' :: acc
    | '\n' => 'n' :: '\\' :: acc
    | '\r' => 'r' :: '\\' :: acc
    | '\t' => 't' :: '\\' :: acc
    | char =>
      if char.toNat < 0x20 then
        hexDigit (char.toNat % 16) :: hexDigit (char.toNat / 16) :: 'u' :: '\\' :: acc
      else
        char :: acc
  String.ofList ((text.toList.foldl step []).reverse)

/-- `text` as a JSON string literal. -/
def jsonString (text : String) : String := "\"" ++ escapeJson text ++ "\""

/-- What the machine retains about the server: the `INFO` reading that decides
what it may send.

Kept as data rather than recomputed, so a later reconnect builds `CONNECT` from
the same values.  A later `INFO` replaces `maxPayload`; `proto` and `headers`
record what the `CONNECT` already on the wire said, which a later `INFO` cannot
retract. -/
structure OutboundPolicy where
  /-- The largest payload the server accepts, in bytes; `none` means it stated
  none. -/
  maxPayload : Option Nat := none
  /-- The protocol generation the server announced. -/
  proto : Nat := 0
  /-- Whether the server announced header support, and so whether `CONNECT`
  advertised it. -/
  headers : Bool := false
  /-- Whether the server echoes this connection's own publishes back to it,
  which is what a client that cannot ask for `echo:false` has to expect. -/
  echo : Bool := true
  deriving Repr, BEq, Inhabited

/-- The `CONNECT` options object as JSON text, ready for `Nats.Wire.encode`.

The mandatory options come first and in a fixed order, then the options that
depend on the server, then the credential's auth fields in the order
`Nats.Auth` bound them.  Serializing the same values twice gives the same bytes,
so a check can compare the whole command.

`tls_required` states what the connection's carrier provides, not what this
machine does: it is true for a carrier that verified its peer — a `wss://`
connection or a direct TLS one — and false for a plaintext `ws://` or TCP one.
The two topologies therefore differ only in the carrier: a direct TLS listener
announces `tls_required:true` and a TLS-terminating ingress fronts a listener
that announces `false`, while the client's `CONNECT` says `true` in either
verified carrier because the client-to-carrier hop is verified either way. -/
def connectOptions (carrierTlsEstablished : Bool) (clientName : String)
    (policy : OutboundPolicy) (fields : Auth.AuthFields) : String :=
  let base : List (String × String) :=
    [ ("verbose", "false")
    , ("pedantic", "false")
    , ("tls_required", if carrierTlsEstablished then "true" else "false")
    , ("name", jsonString clientName)
    , ("lang", jsonString "Lean")
    , ("version", jsonString clientVersion)
    , ("protocol", "1")
    ]
  let base := if policy.proto >= 1 then base ++ [("echo", "false")] else base
  let base := if policy.headers then base ++ [("headers", "true"), ("no_responders", "true")] else base
  let members := base ++ fields.map (fun field => (field.1, jsonString field.2))
  "{" ++ String.intercalate ","
    (members.map (fun member => jsonString member.1 ++ ":" ++ member.2)) ++ "}"

/-- The auth fields a credential binds, given the nonce the greeting carried and
the signer that answers it.

Each kind delegates to `Nats.Auth`, so a credential that is missing a piece it
needs — a password, or a signable nonce for an NKey or a seeded JWT — is
refused there rather than sent as an empty field.  A bearer JWT needs neither a
seed nor a nonce. -/
def Credential.fields (credential : Credential) (nonce : Option String)
    (sign : Auth.Signer) : Except String Auth.AuthFields :=
  match credential with
  | .token value => Auth.tokenAuth value
  | .userPassword user password => Auth.userPasswordAuth user password
  | .nkey publicKey seed => Auth.nkeyAuth publicKey seed nonce sign
  | .jwt text seed => Auth.jwtAuth text seed nonce sign

/-! ## State -/

/-- The signer a machine starts with when a caller supplies none.

A connection with no credential never signs, a bearer JWT needs no signature,
and one that has a credential that must sign but no signer refuses to handshake
rather than send an unsigned credential: an empty signature is
indistinguishable from a missing one at the server.
-/
def noSigner : Auth.Signer := fun _ _ => .error "the connection has no signer"

/-- Everything the machine knows, as data.

`buffer` holds the bytes of a frame that has not completed yet, so a transport
may hand over whatever a read returned.  `pendingPings` is the single ordered
queue of `PING`s still owed a `PONG`, each tagged with its purpose; `nextFlush`
numbers the next one `flush` issues, and `missedPings` is the Go-compatible
count of interval firings since the last `PONG`.  `subscriptions` and `policy`
are the retained state a later reconnect would replay from.  `carrierTlsEstablished` is the transport's
fact rather than the machine's: the machine speaks no TLS, so only a carrier
that completed a verified TLS handshake — the `wss://` transport or the direct
TLS one — sets it, and a plaintext `ws://` or TCP carrier leaves it false. -/
structure State where
  /-- Where the connection is in its life. -/
  phase : Phase := .awaitingInfo
  /-- The credential `CONNECT` carries, when the caller supplied one. -/
  credential : Option Credential := none
  /-- The signer that answers the greeting's nonce. -/
  signer : Auth.Signer := noSigner
  /-- The client name `CONNECT` reports as `name`, when the caller configured
  one; the empty string is the default and is still a `CONNECT` member. -/
  clientName : String := ""
  /-- What the machine retains about the server. -/
  policy : OutboundPolicy := {}
  /-- The live subscriptions, by sid. -/
  subscriptions : List Subscription := []
  /-- The `PING`s still owed a `PONG`, oldest first, tagged by purpose. -/
  pendingPings : List PingPurpose := []
  /-- The number of the next flush. -/
  nextFlush : Nat := 1
  /-- Interval firings since the last `PONG`, as Go's `pout` counts them. -/
  missedPings : Nat := 0
  /-- The bytes of a frame that is not complete yet, as a grown buffer. -/
  buffer : Buffer := Buffer.empty
  /-- Whether the transport carrying this connection established verified TLS.
  A carrier that completed a verified handshake — `wss://` or direct TLS — sets
  it; a plaintext `ws://` or TCP carrier leaves it false.  It decides whether
  the server's demand for TLS can be answered and whether `CONNECT` declares
  TLS. -/
  carrierTlsEstablished : Bool := false
  /-- The latest address list the server advertised in `INFO`'s
  `connect_urls`, carried as data.  The core never dials or follows an
  advertised address. -/
  connectUrls : List String := []

/-- The numbered flushes in a purpose list, in order.

A heartbeat entry is not a flush, so this projection is what a flush statement
means by "the outstanding flushes". -/
def flushIdsOf (purposes : List PingPurpose) : List Nat :=
  purposes.filterMap (fun purpose =>
    match purpose with
    | .flush id => some id
    | .heartbeat => none)

/-- The numbered flushes still owed an acknowledgement, oldest first.

This is a view of `pendingPings`: a heartbeat entry is not a flush and cannot
settle one, so only the tagged flush ids count as pending flushes. -/
def State.pendingFlushes (state : State) : List Nat :=
  flushIdsOf state.pendingPings

/-- What one operation produced: the state to keep and the effects to carry out,
in order. -/
structure Outcome where
  /-- The state to hand to the next operation. -/
  state : State
  /-- The effects to carry out, in order. -/
  effects : List Effect := []

/-- A machine waiting for the server's greeting, holding the credential to send
when it arrives and the signer that answers its nonce.

The carrier's TLS fact starts false: this machine speaks no TLS, and only the
transport that completed a verified TLS handshake sets `carrierTlsEstablished`
on the state it hands over.  `clientName` is the caller's configured name; the
empty default is still reported as `CONNECT`'s `name` member. -/
def start (credential : Option Credential) (signer : Auth.Signer)
    (clientName : String := "") : State :=
  { credential, signer, clientName }

/-! ## Transitions -/

/-- End the connection with a cause, leaving a terminal machine as it is.

The cause is the server's own text when the server named one, so the caller's
diagnostic is the wording the operator has to match against the server's log. -/
def failure (state : State) (cause : String) : Outcome :=
  match state.phase with
  | .closed => { state, effects := [] }
  | .failed _ => { state, effects := [] }
  | _ =>
    { state := { state with phase := .failed cause, buffer := Buffer.empty }
      effects := [.closed (some cause)] }

/-- Whether the server's demand for TLS is one this connection cannot meet.

The machine has no TLS of its own, so a greeting's `tls_required` is answerable
only through the carrier: a carrier that verified its peer — `wss://` or direct
TLS — sets `carrierTlsEstablished`, and a plaintext `ws://` or TCP carrier
cannot.  Both the handshake and the client session refuse under this same
condition, so the typed refusal and the wire's absence of `CONNECT` never
disagree. -/
def tlsDemandUnmet (state : State) (info : Nats.Info.Info) : Bool :=
  info.tlsRequired && !state.carrierTlsEstablished

/-- Answer the server's greeting: refuse what this client cannot do, build
`CONNECT` from the greeting and the credential, and enter the connected phase.

A refusal becomes the connection's cause, and no bytes reach `Send`: an `INFO`
that requires TLS can be answered only when the carrier has established verified
TLS, and one that requires authentication with no credential supplied can only
produce a doomed `CONNECT`.

`CONNECT`'s `tls_required` is the carrier's fact, so a verified `wss://` or
direct TLS connection declares it whether the server is a direct TLS listener
or a plaintext listener behind a TLS-terminating ingress. -/
def handshake (state : State) (info : Nats.Info.Info) : Except String Outcome := do
  if tlsDemandUnmet state info then
    throw "the server requires TLS, but this connection's carrier does not provide it"
  if info.authRequired && state.credential.isNone then
    throw "the server requires authentication and no credential was supplied"
  let fields ←
    match state.credential with
    | none => pure []
    | some credential => Credential.fields credential info.nonce state.signer
  let proto := info.proto.getD 0
  let policy : OutboundPolicy :=
    { maxPayload := info.maxPayload, proto, headers := info.headers, echo := proto < 1 }
  return { state := { state with phase := .connected, policy,
                                    connectUrls := info.connectUrls.getD [] }
           effects :=
             [.send (encode (.connect
               (connectOptions state.carrierTlsEstablished state.clientName policy fields)))] }

/-- Report a recoverable server complaint and keep the connection as it was,
report an authorization violation for one retry, or end the connection carrying
the server's text. -/
def complaint (state : State) (message : String) : Outcome :=
  if isRecoverable message then
    { state, effects := [.report message] }
  else if isAuthorizationViolation message then
    { state, effects := [.authFailure message] }
  else
    failure state message

/-- The live subscription a sid names, when there is one. -/
def findSub (subscriptions : List Subscription) (sid : String) : Option Subscription :=
  match subscriptions with
  | [] => none
  | subscription :: rest =>
    if subscription.sid == sid then some subscription else findSub rest sid

/-- The live subscription a viewed sid names, when there is one. -/
def findSubView (subscriptions : List Subscription) (sid : View) : Option Subscription :=
  match subscriptions with
  | [] => none
  | subscription :: rest =>
    if viewEqString sid subscription.sid then some subscription else findSubView rest sid

/-- Deliver a message to the subscription its sid names.

An unknown sid ends the connection: the server may only deliver for a
subscription it has accepted, so a sid the machine has never seen means the two
ends disagree about the connection.  A subscription that reaches its `UNSUB`
limit is dropped after the message that reaches it, so the message is delivered
to a live subscription and nothing later can be.  The message's fields are the
decoder's views, already ranges of the message's own frame, so the delivery
copies no message bytes.
-/
def deliver (state : State) (subject sid : View) (replyTo : Option View)
    (header : Option View) (payload : View) : Outcome :=
  match findSubView state.subscriptions sid with
  | none =>
    failure state
      s!"the server delivered on {repr subject} to subscription id {repr sid}, which is not live"
  | some subscription =>
    let delivered := subscription.delivered + 1
    let subscription := { subscription with delivered }
    let atLimit : Bool :=
      match subscription.maxMsgs with
      | some maxMsgs => delivered >= maxMsgs
      | none => false
    let subscriptions :=
      if atLimit then
        state.subscriptions.filter (fun (other : Subscription) => other.sid != subscription.sid)
      else
        state.subscriptions.map
          (fun (other : Subscription) =>
            if viewEqString sid other.sid then subscription else other)
    { state := { state with subscriptions }
      effects := [.deliver { subject, sid, replyTo, header, payload }] }

/-- Apply the server's answer to an outstanding `PING`.

Every `PONG` consumes exactly the head of the single ordered purpose queue and
resets the missed-PONG count to zero, matching Go's `processPong`.  Only a
`.flush id` head emits `flushAcked id`; a heartbeat head settles nothing, so a
heartbeat's `PONG` can never satisfy a later flush.  A `PONG` with none
outstanding settles nothing and changes nothing: the server answers a `PING` it
received rather than sending one on its own.  In `draining` the last flush
acknowledgement is also what closes the connection. -/
def acknowledged (state : State) : Outcome :=
  match state.pendingPings with
  | [] => { state, effects := [] }
  | purpose :: rest =>
    let state := { state with pendingPings := rest, missedPings := 0 }
    let closes : Bool :=
      match state.phase with
      | .draining => decide (flushIdsOf rest = [])
      | _ => false
    let acknowledgement : List Effect :=
      match purpose with
      | .flush id => [.flushAcked id]
      | .heartbeat => []
    if closes then
      { state := { state with phase := .closed }, effects := acknowledgement ++ [.closed none] }
    else
      { state, effects := acknowledgement }

/-! ## Heartbeat -/

/-- The exact public cause of a missed-heartbeat close, matching Go's
`ErrStaleConnection`. -/
def staleCause : String := "nats: stale connection"

/-- The effective missed-PONG allowance: zero selects Go's default of two. -/
def normalizeMaxPingsOut (maxPingsOut : Nat) : Nat :=
  if maxPingsOut == 0 then 2 else maxPingsOut

/-- Apply one heartbeat interval firing.

The count advances first, as Go's timer does, and only a count within the
allowance sends a `PING`; a count past it marks the connection stale before
another heartbeat byte is written.  The heartbeat `PING` enters the ordered
purpose queue ahead of the write, so its `PONG` consumes the heartbeat entry and
settles no flush.

A terminal or awaiting-greeting connection has no interval to serve, so its
firing changes nothing.  Draining still answers the server and may heartbeat
until the drain's own flush settles. -/
def heartbeat (state : State) (maxPingsOut : Nat) : Outcome :=
  match state.phase with
  | .connected | .draining =>
    let missed := state.missedPings + 1
    if missed > normalizeMaxPingsOut maxPingsOut then
      { state, effects := [.stale] }
    else
      { state :=
          { state with
              missedPings := missed
              pendingPings := state.pendingPings ++ [.heartbeat] }
        effects := [.send (encode .ping)] }
  | _ => { state, effects := [] }

/-! ## Recovery preparation and replay -/

/-- Prepare this connection for a replacement at the same configured endpoint.

The reset is connection-local.  The credential, signer, configured client name,
subscription table and flush counter are retained, because the recovery is the
same client's; the parser buffer, INFO-derived policy and advertised address
list are cleared, the carrier's TLS fact is reset until the replacement carrier
verifies its peer, and the ordered PING queue and missed-PONG count are cleared
so no old `PONG` can settle anything on the replacement connection.  Each flush
still outstanding is reported as `flushClosed`, which the transport turns into
the typed
`nats: connection closed` failure; it is not re-armed.

A terminal connection is not recovered, and one already awaiting its greeting is
not reset twice, so the transition is idempotent for those phases. -/
def disconnect (state : State) : Outcome :=
  match state.phase with
  | .closed | .failed _ | .awaitingInfo => { state, effects := [] }
  | .connected | .draining =>
    let flushes := state.pendingFlushes
    { state :=
        { state with
            phase := .awaitingInfo
            policy := {}
            buffer := Buffer.empty
            pendingPings := []
            missedPings := 0
            carrierTlsEstablished := false
            connectUrls := [] }
      effects := flushes.map (fun id => .flushClosed id) }

/-- Write the `PING` for every held outstanding purpose after a replacement
handshake.

A flush submitted while the client was reconnecting is recorded in the ordered
queue when the caller asks for it but cannot be written until a connection
exists again; this sends one `PING` per such entry, in queue order.  Entries
from the lost connection are never present here because `disconnect` cleared
them, so this cannot re-arm a failed flush. -/
def resendPings (state : State) : Outcome :=
  { state, effects := state.pendingPings.map (fun _ => .send (encode .ping)) }

/-- Apply an `INFO` that arrives after the handshake.

The protocol lets a server re-send `INFO` whenever something about it changes,
so this is a normal frame rather than a violation.  The machine applies the
payload limit it carries and keeps the connection.  When the frame carries
`connect_urls`, the advertised address list in `State.connectUrls` is replaced
by it; a frame omitting the member keeps the last list.  The machine never
dials or follows an advertised address.  It does not rebuild `CONNECT`: what
the handshake said about the protocol generation and header support is already
on the wire. -/
def update (state : State) (json : String) : Outcome :=
  match Nats.Info.parse json.toUTF8 with
  | .error message => failure state s!"malformed INFO: {message}"
  | .ok info =>
    let maxPayload :=
      match info.maxPayload with
      | some limit => some limit
      | none => state.policy.maxPayload
    let connectUrls :=
      match info.connectUrls with
      | some urls => urls
      | none => state.connectUrls
    { state := { state with policy := { state.policy with maxPayload }, connectUrls }
      effects := [] }

/-- Apply the server's greeting, turning a malformed or refused one into a failed
connection. -/
def greet (state : State) (json : String) : Outcome :=
  match Nats.Info.parse json.toUTF8 with
  | .error message => failure state s!"malformed INFO: {message}"
  | .ok info =>
    match handshake state info with
    | .error cause => failure state cause
    | .ok outcome => outcome

/-- Apply a server frame that arrives after the handshake.

A `+OK` is dropped: `CONNECT` asks for no acknowledgement, so one that arrives
anyway acknowledges nothing the machine tracks.  A server `PING` is answered
with `PONG` and is not a flush acknowledgement; only a `PONG` settles a flush. -/
def applyFrame (state : State) (frame : ServerMessage) : Outcome :=
  match frame with
  | .info json => update state json
  | .msg message =>
    deliver state message.subject message.sid message.replyTo none message.payload
  | .hmsg message =>
    deliver state message.subject message.sid message.replyTo (some message.header)
      message.payload
  | .ping => { state, effects := [.send (encode .pong)] }
  | .pong => acknowledged state
  | .ok => { state, effects := [] }
  | .err message => complaint state message

/-- Apply one server frame.

The phase decides which frames can mean anything: before the greeting only
`INFO` may arrive, because the server speaks first and `CONNECT` must be the
client's first command; after it, everything the protocol defines is applied.
A terminal machine ignores every frame, so nothing follows the error that ended
it. -/
def step (state : State) (frame : ServerMessage) : Outcome :=
  match state.phase with
  | .closed => { state, effects := [] }
  | .failed _ => { state, effects := [] }
  | .awaitingInfo =>
    match frame with
    | .info json => greet state json
    | .err message => complaint state message
    | .ok => { state, effects := [] }
    | .ping =>
      failure state "the server sent PING before the handshake, when only INFO may arrive"
    | .pong =>
      failure state "the server sent PONG before the handshake, when only INFO may arrive"
    | .msg _ => failure state "the server delivered a message before the handshake"
    | .hmsg _ => failure state "the server delivered a message before the handshake"
  | .connected => applyFrame state frame
  | .draining => applyFrame state frame

/-- Apply consecutive frames, accumulating their effects in order.

Once a frame ends the connection every later frame is ignored, so a fatal error
is followed by no effect of any kind. -/
def stepAll (frames : List ServerMessage) (outcome : Outcome) : Outcome :=
  frames.foldl
    (fun previous frame =>
      let next := step previous.state frame
      { state := next.state, effects := previous.effects ++ next.effects })
    outcome

/-- Split a buffer view into whole frames, in order, and what is left of it:
either a frame that is not complete yet, or the reason the front of the view
cannot become one.

Frames decoded before a malformed one are kept, because a transport that hands
over two frames at once has to act on the good one exactly as it would have if
they had arrived in two reads.

The recursion terminates on the view's size: a successful `decodeSlice`
returns its remainder as a view carrying the proof that it is strictly
smaller, so each step hands the recursive call a strictly smaller view. -/
private def takeFrames (buf : View) (frames : List ServerMessage) :
    List ServerMessage × Except String View :=
  match _hdecode : decodeSlice buf with
  | .ok none => (frames.reverse, .ok buf)
  | .error message => (frames.reverse, .error message)
  | .ok (some (frame, rest)) => takeFrames rest.1 (frame :: frames)
termination_by buf.size
decreasing_by exact rest.2

/-- Feed bytes from the server.

The read is appended to the grown receive buffer, and its view is split into
frames, so a frame split across two reads is applied once, when it completes.
Anything after the last whole frame stays in the state as the buffer's live
window.  A frame that can never become valid ends the connection, because
retrying it cannot help; a terminal machine refuses to be fed at all. -/
def feed (state : State) (bytes : Bytes) : Except String Outcome := do
  match state.phase with
  | .closed => throw "feed: the connection is closed"
  | .failed cause => throw s!"feed: the connection failed: {cause}"
  | _ => pure ()
  let (frames, rest) := takeFrames (state.buffer.append bytes).view []
  let outcome :=
    stepAll frames { state := { state with buffer := Buffer.empty }, effects := [] }
  match rest with
  | .error message =>
    let ended := failure outcome.state s!"malformed server frame: {message}"
    pure { state := ended.state, effects := outcome.effects ++ ended.effects }
  | .ok leftover =>
    pure { outcome with state := { outcome.state with buffer := Buffer.ofView leftover } }

/-! ## Caller commands -/

/-- Refuse a command the phase does not allow, naming what the phase is.

Every refusal is returned as an error, so no caller mistake turns into bytes on
the wire: before the handshake `CONNECT` has to be the first command, while
draining the caller has asked to stop, and a terminal machine has no connection
left to send on. -/
def requireConnected (state : State) (what : String) : Except String Unit :=
  match state.phase with
  | .connected => pure ()
  | .awaitingInfo =>
    throw s!"{what}: the server's INFO has not arrived, so no command is legal yet"
  | .draining => throw s!"{what}: the connection is closing"
  | .closed => throw s!"{what}: the connection is closed"
  | .failed cause => throw s!"{what}: the connection failed: {cause}"

/-- Publish a message, refusing one the server will not accept before any byte
is emitted.

Without a header block the command is `PUB`, and the limit is compared against
the payload's byte count, which is what `PUB` writes into its header.  With one
the command is `HPUB`, the block is encoded canonically, and the limit is
compared against the complete body the protocol declares: the encoded header
block plus the payload, where a body of exactly the limit is accepted.

A header-bearing publish also requires the greeting to have advertised header
support, because a server that did not announce `headers` did not promise to
understand `HPUB`.  The capability is checked before the size and before the
block is encoded, so a server without support reports that rather than a limit
about a command it could not accept, and a malformed block is refused before
anything is put on the wire.

Every refusal is the caller's mistake, not a connection failure: it returns no
`Outcome`, so the caller keeps its state and the connection stays usable. -/
def publish (state : State) (subject : String) (replyTo : Option String)
    (payload : Bytes) (headers : Option Headers.HeaderBlock := none) :
    Except String Outcome := do
  requireConnected state "publish"
  match headers with
  | none =>
    if let some limit := state.policy.maxPayload then
      if payload.size > limit then
        throw s!"publish: the payload is {payload.size} bytes and the server accepts at most {limit}"
    return { state, effects := [.send (encode (.pub subject replyTo payload))] }
  | some block =>
    if state.policy.headers then
      let total := block.encodedSize + payload.size
      if let some limit := state.policy.maxPayload then
        if total > limit then
          throw s!"publish: the header block and payload are {total} bytes and the server accepts at most {limit}"
      match Headers.HeaderBlock.encode block with
      | .error error => throw s!"publish: invalid header block: {reprStr error}"
      | .ok headerBytes =>
        return { state, effects := [.send (encode (.hpub subject replyTo headerBytes payload))] }
    else
      throw "publish: server INFO does not advertise header support"

/-- Subscribe to a subject, recording the subscription under the sid the
deliveries will name.

A sid is the key of the table, so an empty one could not be addressed by `UNSUB`
or by a delivery and a live duplicate would leave the sid ambiguous. -/
def subscribe (state : State) (subject : String) (queueGroup : Option String)
    (sid : String) : Except String Outcome := do
  requireConnected state "subscribe"
  if sid.isEmpty then
    throw "subscribe: the subscription id is empty, so no delivery could name it"
  match findSub state.subscriptions sid with
  | some _ => throw s!"subscribe: subscription id {repr sid} is already live"
  | none => pure ()
  let subscription : Subscription := { subject, queueGroup, sid }
  return { state := { state with subscriptions := state.subscriptions ++ [subscription] }
           effects := [.send (encode (.sub subject queueGroup sid))] }

/-- Unsubscribe, either immediately or after a number of messages.

The limit is state, not a wait: the subscription stays live until the message
that reaches the count, and a limit the server has already met drops it at once.
The command is written either way, because the server counts its own deliveries
and needs to know the subscription is over. -/
def unsubscribe (state : State) (sid : String) (maxMsgs : Option Nat) :
    Except String Outcome := do
  requireConnected state "unsubscribe"
  let some subscription := findSub state.subscriptions sid
    | throw s!"unsubscribe: subscription id {repr sid} is not live"
  let subscriptions :=
    match maxMsgs with
    | none => state.subscriptions.filter (fun (other : Subscription) => other.sid != sid)
    | some limit =>
      if subscription.delivered >= limit then
        state.subscriptions.filter (fun (other : Subscription) => other.sid != sid)
      else
        state.subscriptions.map
          (fun (other : Subscription) =>
            if other.sid == sid then { subscription with maxMsgs := some limit } else other)
  return { state := { state with subscriptions }
           effects := [.send (encode (.unsub sid maxMsgs))] }

/-- Ask the server to confirm everything sent so far.

The flush is numbered, so each `PONG` the server answers names the flush it
settles; two flushes in a row are therefore acknowledged in the order they were
issued, one `PONG` each. -/
def flush (state : State) : Except String Outcome := do
  requireConnected state "flush"
  let id := state.nextFlush
  return { state :=
             { state with
                 pendingPings := state.pendingPings ++ [.flush id]
                 nextFlush := id + 1 }
           effects := [.send (encode .ping)] }

/-- Re-establish the current subscription table on a replacement connection.

Each retained subscription is replayed in table order as its `SUB`, binding the
same subject, queue group and sid; an active finite limit is followed by its
`UNSUB sid (maxMsgs - delivered)`, so the server resumes the limit with the
remaining count rather than the original one.  A subscription already removed
when its limit was reached is absent from the table and therefore receives
neither command.  Request inboxes are ordinary table entries and are replayed
the same way; a replaced inbox that a timeout removed is absent for the same
reason. -/
def replay (state : State) : Except String Outcome := do
  requireConnected state "replay"
  let replayOne (subscription : Subscription) : List Effect :=
    let sub := .send (encode (.sub subscription.subject subscription.queueGroup subscription.sid))
    match subscription.maxMsgs with
    | some maxMsgs =>
      if subscription.delivered < maxMsgs then
        [sub, .send (encode (.unsub subscription.sid (some (maxMsgs - subscription.delivered))))]
      else
        [sub]
    | none => [sub]
  return { state, effects := state.subscriptions.map replayOne |>.flatten }

/-- Close the connection.

With flushes outstanding the machine drains first: it stays open until the
`PONG`s it is owed arrive, answering the server and delivering meanwhile, so a
caller that asked to flush and then to close is not left with an acknowledgement
that never comes.  With none outstanding it closes at once, and nothing is sent
either way: the protocol has no close command. -/
def close (state : State) : Except String Outcome := do
  match state.phase with
  | .awaitingInfo =>
    return { state := { state with phase := .closed }, effects := [.closed none] }
  | .connected =>
    if state.pendingFlushes.isEmpty then
      return { state := { state with phase := .closed }, effects := [.closed none] }
    else
      return { state := { state with phase := .draining }, effects := [] }
  | .draining => throw "close: the connection is already closing"
  | .closed => throw "close: the connection is already closed"
  | .failed cause => throw s!"close: the connection failed: {cause}"

/-- Connect from a greeting the caller has already read: the same handshake
`feed` performs when the greeting arrives as bytes.

The machine starts with a plaintext carrier's fact, so a greeting that demands
TLS is refused here.  A transport that completed a verified TLS handshake sets
`carrierTlsEstablished` on its own state and answers that greeting instead. -/
def connect (info : Nats.Info.Info) (credential : Option Credential)
    (signer : Auth.Signer) (clientName : String := "") : Except String Outcome :=
  handshake (start credential signer clientName) info

/-! ## Decoding traces

`feed` splits a read with `takeFrames` and applies the frames it finds.  The
relation `DecodeTrace` records what the decoder does to a buffer: it stops on an
incomplete frame, it stops on a malformed one, or it decodes a frame and carries
on with the bytes after it.  `feed_refines_decoded_frames` ties the two
together: the frames `feed` applies are exactly a decoding trace's frames. -/

/-- How `decodeSlice` reads a buffer view: the frames it takes from the front,
in order, and then either the incomplete bytes it stops on or the reason the
next frame cannot be one. -/
inductive DecodeTrace : View → List ServerMessage → Except String View → Prop where
  /-- The view is an incomplete frame: no frame is decoded, and the bytes are
  kept for a later read. -/
  | incomplete {buf : View} (h : decodeSlice buf = .ok none) :
      DecodeTrace buf [] (.ok buf)
  /-- The front of the view cannot become a frame: no frame is decoded, and the
  decoder's reason is reported. -/
  | malformed {buf : View} {message : String} (h : decodeSlice buf = .error message) :
      DecodeTrace buf [] (.error message)
  /-- A whole frame is decoded, and the trace continues with the bytes after
  it. -/
  | frame {buf : View} {frame : ServerMessage} {frames : List ServerMessage}
      {result : Except String View}
      {rest : {r : View // r.size < buf.size}}
      (h : decodeSlice buf = .ok (some (frame, rest)))
      (htrace : DecodeTrace rest.1 frames result) :
      DecodeTrace buf (frame :: frames) result

/-- The splitter's frames are a decoding trace of its buffer view.

`takeFrames` accumulates the frames it has decoded in reverse, so the reported
list is the accumulator's reverse followed by the frames the trace takes from
the view it was given.  The induction is the splitter's own recursion: a
complete frame prepends itself to the trace of the remainder, and the two
stopping cases are the trace's base constructors. -/
private theorem takeFrames_trace (buf : View) (frames : List ServerMessage) :
    ∃ decoded rest,
      takeFrames buf frames = (frames.reverse ++ decoded, rest) ∧
        DecodeTrace buf decoded rest := by
  induction buf, frames using takeFrames.induct with
  | case1 buf frames hnone =>
    refine ⟨[], .ok buf, ?_, DecodeTrace.incomplete hnone⟩
    rw [takeFrames.eq_1, hnone]
    simp
  | case2 buf frames message herror =>
    refine ⟨[], .error message, ?_, DecodeTrace.malformed herror⟩
    rw [takeFrames.eq_1, herror]
    simp
  | case3 buf frames frame rest hsome ih =>
    obtain ⟨decoded, result, htakeRest, htrace⟩ := ih
    refine ⟨frame :: decoded, result, ?_, DecodeTrace.frame hsome htrace⟩
    rw [takeFrames.eq_1, hsome]
    simp only []
    rw [htakeRest]
    simp [List.reverse_cons, List.append_assoc]

/-- `feed` with the splitter's incomplete result known: the frames are applied
and the unfinished bytes become the state's buffer. -/
private theorem feed_eq_ok_of_takeFrames {state : State} {bytes : Bytes}
    {frames : List ServerMessage} {leftover : View}
    (hnotClosed : state.phase ≠ .closed)
    (hnotFailed : ∀ cause, state.phase ≠ .failed cause)
    (htake : takeFrames (state.buffer.append bytes).view [] = (frames, .ok leftover)) :
    feed state bytes = .ok
      (let pre := stepAll frames
        { state := { state with buffer := Buffer.empty }, effects := [] }
       { pre with state := { pre.state with buffer := Buffer.ofView leftover } }) := by
  unfold feed
  simp only [htake]
  -- A terminal connection refuses the read before it consults the splitter, so
  -- its equation is contradictory; a live one returns the frames' outcome.
  cases hph : state.phase with
  | awaitingInfo => rfl
  | connected => rfl
  | draining => rfl
  | closed => exact absurd hph hnotClosed
  | failed cause => exact absurd hph (hnotFailed cause)

/-- `feed` with the splitter's malformed result known: the frames before the
malformed one are applied, and then the connection ends with the decoder's
reason. -/
private theorem feed_eq_error_of_takeFrames {state : State} {bytes : Bytes}
    {frames : List ServerMessage} {message : String}
    (hnotClosed : state.phase ≠ .closed)
    (hnotFailed : ∀ cause, state.phase ≠ .failed cause)
    (htake : takeFrames (state.buffer.append bytes).view [] = (frames, .error message)) :
    feed state bytes = .ok
      (let pre := stepAll frames
        { state := { state with buffer := Buffer.empty }, effects := [] }
       let ended := failure pre.state s!"malformed server frame: {message}"
       { state := ended.state, effects := pre.effects ++ ended.effects }) := by
  unfold feed
  simp only [htake]
  cases hph : state.phase with
  | awaitingInfo => rfl
  | connected => rfl
  | draining => rfl
  | closed => exact absurd hph hnotClosed
  | failed cause => exact absurd hph (hnotFailed cause)

/-- `failure` on a terminal phase changes nothing: it keeps the state and adds
no effect.  On a live one it fails the connection with the cause, and its only
effect is the close that carries that cause. -/
private theorem failure_effects (state : State) (cause : String) :
    (match state.phase with
     | .closed => (failure state cause).effects = []
     | .failed _ => (failure state cause).effects = []
     | _ => (failure state cause).state.phase = .failed cause ∧
            (failure state cause).effects = [.closed (some cause)]) := by
  unfold Nats.Connection.failure
  cases state.phase <;> simp

/-- `failure` emits no `Send`: its effects are empty or the single close. -/
private theorem failure_no_send (state : State) (cause : String) :
    ∀ effect ∈ (failure state cause).effects, ∀ outgoing : Bytes,
      effect ≠ .send outgoing := by
  unfold Nats.Connection.failure
  cases state.phase <;> simp

/-- `feed` refines the decoder's frame trace.

For any bytes handed to a nonterminal connection, the frames `feed` applies are
exactly the frames a decoding trace takes from the buffer, in order:

* If the decoder stopped on an incomplete frame, `feed` applies the frames it
  did decode and keeps the unfinished bytes in the state as its buffer.
* If the decoder stopped on a malformed frame, `feed` applies the frames before
  it and then ends the connection with the decoder's reason, after the effects
  those frames produced.

The malformed case's failure suffix is characterised as well: it adds no `Send`
of its own, and when the connection was still live it is a single close carrying
the malformed-frame cause.  This is the link between a decoder error and
`feed`'s failure branch that the machine's invariants cannot state without the
splitter's frames. -/
theorem feed_refines_decoded_frames
    (state : State) (bytes : Bytes)
    (hnotClosed : state.phase ≠ .closed)
    (hnotFailed : ∀ cause, state.phase ≠ .failed cause) :
    ∃ frames rest,
      DecodeTrace (state.buffer.append bytes).view frames rest ∧
      match rest with
      | .ok leftover =>
          feed state bytes = .ok
            (let pre := stepAll frames
              { state := { state with buffer := Buffer.empty }, effects := [] }
             { pre with state := { pre.state with buffer := Buffer.ofView leftover } })
      | .error message =>
          let pre := stepAll frames
            { state := { state with buffer := Buffer.empty }, effects := [] }
          let cause := s!"malformed server frame: {message}"
          let ended := failure pre.state cause
          feed state bytes = .ok
            { state := ended.state, effects := pre.effects ++ ended.effects } ∧
          (match pre.state.phase with
           | .closed => ended.effects = []
           | .failed _ => ended.effects = []
           | _ => ended.state.phase = .failed cause ∧
                  ended.effects = [.closed (some cause)]) ∧
          (∀ effect ∈ ended.effects, ∀ outgoing : Bytes,
            effect ≠ .send outgoing) := by
  obtain ⟨frames, rest, htake, htrace⟩ := takeFrames_trace (state.buffer.append bytes).view []
  simp only [List.reverse_nil, List.nil_append] at htake
  refine ⟨frames, rest, htrace, ?_⟩
  cases rest with
  | ok leftover =>
    -- The splitter stopped on an incomplete frame: the valid prefix runs and
    -- the unfinished bytes stay in the state.
    rw [feed_eq_ok_of_takeFrames hnotClosed hnotFailed htake]
  | error message =>
    -- The splitter stopped on a malformed frame: the valid prefix runs, then
    -- the connection ends with the decoder's reason.
    rw [feed_eq_error_of_takeFrames hnotClosed hnotFailed htake]
    refine ⟨rfl, ?_, ?_⟩
    · -- What the failure adds depends on the phase the prefix left behind.
      exact failure_effects _ _
    · -- The failure suffix is a close, never a send.
      exact failure_no_send _ _

/-! ## Concretely instantiated witnesses for the refinement (C34)

The two branches the refinement distinguishes are both reachable.  `BOGUS` is a
line the decoder does not know, so it reports a malformed frame; the ping before
it is still applied, and the connection then ends with the malformed-frame
cause.  `PI` is a frame that has not finished arriving, so nothing is applied
and the bytes stay buffered. -/

/-- The decoder's answer for `BOGUS\r\n`: the header line names no frame, so the
decoder reports its unknown-frame message instead of returning a frame. -/
private theorem decode_bogus :
    decodeSlice (viewOfString "BOGUS\r\n") =
      .error s!"unknown or malformed frame: {repr "BOGUS"}" := by
  have hline : lineEndView? (viewOfString "BOGUS\r\n") = some 5 := by decide
  have hvalid : validUTF8View (viewRange (viewOfString "BOGUS\r\n") 0 5) = true := by
    decide
  have htext : viewText? (viewRange (viewOfString "BOGUS\r\n") 0 5) = some "BOGUS" := by
    decide
  have hping : viewEqString (viewRange (viewOfString "BOGUS\r\n") 0 5) "PING" = false := by
    decide
  have hpong : viewEqString (viewRange (viewOfString "BOGUS\r\n") 0 5) "PONG" = false := by
    decide
  have hok : viewEqString (viewRange (viewOfString "BOGUS\r\n") 0 5) "+OK" = false := by
    decide
  have herr : viewPrefixString (viewRange (viewOfString "BOGUS\r\n") 0 5) "-ERR" = false := by
    decide
  have hinfo : viewPrefixString (viewRange (viewOfString "BOGUS\r\n") 0 5) "INFO " = false := by
    decide
  have hlen : (viewFields (viewRange (viewOfString "BOGUS\r\n") 0 5)).length = 1 := by
    decide
  unfold decodeSlice
  split
  · rename_i hnone
    rw [hline] at hnone
    cases hnone
  · rename_i e heol
    rw [hline] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    simp only [hping, hpong, hok, herr, hinfo, Bool.false_eq_true, ite_false]
    split
    · rename_i hf
      rw [hf] at hlen
      simp at hlen
    · rename_i hf
      rw [hf] at hlen
      simp at hlen
    · rename_i hf
      rw [hf] at hlen
      simp at hlen
    · simp [htext]
      rfl

/-- The decoder's answer for the `BOGUS\r\n` view left after the ping: the
remainder is a subview of the read, so its line is the same `BOGUS` line. -/
private theorem decode_bogus_after_ping :
    decodeSlice (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) =
      .error s!"unknown or malformed frame: {repr "BOGUS"}" := by
  have hline : lineEndView? (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) = some 5 := by decide
  have hvalid : validUTF8View (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) = true := by decide
  have htext : viewText? (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) = some "BOGUS" := by decide
  have hping : viewEqString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "PING" = false := by decide
  have hpong : viewEqString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "PONG" = false := by decide
  have hok : viewEqString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "+OK" = false := by decide
  have herr : viewPrefixString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "-ERR" = false := by decide
  have hinfo : viewPrefixString (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5) "INFO " = false := by decide
  have hlen : (viewFields (viewRange (viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
      (viewOfString "PING\r\nBOGUS\r\n").size) 0 5)).length = 1 := by decide
  unfold decodeSlice
  split
  · rename_i hnone
    rw [hline] at hnone
    cases hnone
  · rename_i e heol
    rw [hline] at heol
    injection heol with heq
    subst heq
    simp only [hvalid, Bool.not_true]
    simp only [hping, hpong, hok, herr, hinfo, Bool.false_eq_true, ite_false]
    split
    · rename_i hf
      rw [hf] at hlen
      simp at hlen
    · rename_i hf
      rw [hf] at hlen
      simp at hlen
    · rename_i hf
      rw [hf] at hlen
      simp at hlen
    · simp [htext]
      rfl

/-- The decoder's answer for `PING\r\nBOGUS\r\n`: it reads the ping and leaves
the `BOGUS\r\n` remainder as a subview of the read. -/
private theorem decode_ping_bogus :
    decodeSlice (viewOfString "PING\r\nBOGUS\r\n") =
      .ok (some (.ping, ⟨viewRange (viewOfString "PING\r\nBOGUS\r\n") 6
          (viewOfString "PING\r\nBOGUS\r\n").size, by
        have hb := lineEndView?_read_bound
          (by decide : lineEndView? (viewOfString "PING\r\nBOGUS\r\n") = some 4)
        rw [viewRange_size]
        simp only [Nat.min_self, Nat.min_eq_left (by omega : 6 ≤
          (viewOfString "PING\r\nBOGUS\r\n").size)]
        omega⟩)) := by
  have hline : lineEndView? (viewOfString "PING\r\nBOGUS\r\n") = some 4 := by decide
  have hvalid : validUTF8View (viewRange (viewOfString "PING\r\nBOGUS\r\n") 0 4) = true := by
    decide
  have heq : viewEqString (viewRange (viewOfString "PING\r\nBOGUS\r\n") 0 4) "PING" = true := by
    decide
  unfold decodeSlice
  split
  · rename_i hnone
    rw [hline] at hnone
    cases hnone
  · rename_i e heol
    rw [hline] at heol
    injection heol with heq'
    subst heq'
    simp only [hvalid, Bool.not_true]
    rw [heq]
    rfl

/-- The splitter's frames for `PING\r\nBOGUS\r\n`: the ping is decoded, and the
bytes after it cannot become a frame. -/
private theorem takeFrames_bogus :
    takeFrames (viewOfString "PING\r\nBOGUS\r\n") []
      = ([.ping], .error s!"unknown or malformed frame: {repr "BOGUS"}") := by
  rw [takeFrames.eq_1]
  rw [decode_ping_bogus]
  simp only []
  rw [takeFrames.eq_1, decode_bogus_after_ping]
  simp

/-- The decoder's answer for `PI`: the header line has not finished arriving,
so the bytes are kept for a later read. -/
private theorem decode_pi : decodeSlice (viewOfString "PI") = .ok none := by
  have hline : lineEndView? (viewOfString "PI") = none := by decide
  unfold decodeSlice
  split
  · rfl
  · rename_i e heol
    rw [hline] at heol
    cases heol

/-- The splitter keeps an unfinished frame as its leftover. -/
private theorem takeFrames_pi :
    takeFrames (viewOfString "PI") [] = ([], .ok (viewOfString "PI")) := by
  rw [takeFrames.eq_1, decode_pi]
  simp

/-- C34 witness: the decoding trace of `PING\r\nBOGUS\r\n` is the ping frame
followed by the decoder's malformed-frame reason. -/
example :
    DecodeTrace (viewOfString "PING\r\nBOGUS\r\n") [.ping]
      (.error s!"unknown or malformed frame: {repr "BOGUS"}") :=
  DecodeTrace.frame decode_ping_bogus (DecodeTrace.malformed decode_bogus_after_ping)

/-- C34 witness: feeding `PING\r\nBOGUS\r\n` to a connected machine applies the
ping — whose PONG send is kept — and then ends the connection with the
malformed-frame cause. -/
example :
    feed ({ phase := .connected } : State) "PING\r\nBOGUS\r\n".toUTF8
      = .ok
        { state := { ({ phase := .connected } : State) with
                       phase := .failed
                         s!"malformed server frame: {s!"unknown or malformed frame: {repr "BOGUS"}"}",
                       buffer := Buffer.empty },
          effects :=
            [.send (encode .pong),
             .closed (some s!"malformed server frame: {s!"unknown or malformed frame: {repr "BOGUS"}"}")] } := by
  rw [feed_eq_error_of_takeFrames
    (state := { phase := .connected }) (bytes := "PING\r\nBOGUS\r\n".toUTF8)
    (frames := [.ping]) (message := s!"unknown or malformed frame: {repr "BOGUS"}")
    (by intro h; cases h) (by intro cause h; cases h) takeFrames_bogus]
  simp [stepAll, step, applyFrame, Nats.Connection.failure]

/-- C34 witness: the effects `feed` appends after the ping for `BOGUS` are
exactly the malformed close, so no `Send` follows the PONG the ping produced. -/
example :
    (failure
        (stepAll [.ping]
          { state := { ({ phase := .connected } : State) with buffer := Buffer.empty },
            effects := [] }).state
        s!"malformed server frame: {s!"unknown or malformed frame: {repr "BOGUS"}"}").effects
      = [.closed (some s!"malformed server frame: {s!"unknown or malformed frame: {repr "BOGUS"}"}")] := by
  simp [stepAll, step, applyFrame, Nats.Connection.failure]

/-- C34 witness: an unfinished frame is kept as the state's buffer and produces
no effect. -/
example :
    feed ({ phase := .connected } : State) "PI".toUTF8
      = .ok { state := { ({ phase := .connected } : State) with
                         buffer := Buffer.ofView (viewOfString "PI") },
              effects := [] } := by
  rw [feed_eq_ok_of_takeFrames
    (state := { phase := .connected }) (bytes := "PI".toUTF8)
    (frames := []) (leftover := viewOfString "PI")
    (by intro h; cases h) (by intro cause h; cases h) takeFrames_pi]
  simp [stepAll, step]

end Connection
end Nats
