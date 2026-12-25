module

public import Std
public import LeanIn.Net.Error
public import LeanIn.Net.Transport
public import LeanIn.Net.Tcp
public import LeanIn.Runtime.Basic
public import LeanIn.Runtime.Clock
public import LeanIn.Runtime.Time
public import LeanIn.Task.Sync

-- The shared session package. A private import: the OpenSSL session drives the adapter below and its names are
-- not re-exported from this module.
import Tls

public section
/-!
# A verified TLS stream over the pinned byte carrier

`startOn` upgrades an already-connected carrier handle, through its `LeanIn.Net.Transport` dictionary, to TLS
and returns a `Stream`; `readPrefaceOn` is the matching direct-TLS preface reader over the same handle and
transport. The carrier's selectable read supplies ciphertext, its `sendAll` carries the session's output, and
its `close` releases the connection. `readPrefaceOn` reads the plaintext line on the handle and refuses bytes
that arrived after it on the same read, before any TLS byte is produced. That keeps the direct-TLS sequence on
one connection — the greeting is read from the handle the handshake then uses. `start`, `readPreface` and
`readPrefaceUntil` are the unchanged `LeanIn.Net.Tcp.PinnedClient` wrappers over `PinnedClient.transport`.

This module is the package's whole TLS boundary. It drives `sc_tls` v0.9.0 directly; nothing here imports or
re-exports the LeanIn TLS adapter. `Tls.Session` keeps its public API and session behavior; `Tls.Handshake` is
available from the package and not adopted by this module.

**The session is shared trusted native code.** The pinned `sc-tls-lean` package owns the OpenSSL session over a
pair of memory BIOs and exposes it as `Tls.Session`; this module keeps the pinned connection and drives that
session from the pump. The session never reads or writes the connection, and no callback enters Lean. The
observable contracts record what the stream reports — a chain refusal, a name refusal, a typed timeout, a
truncation — and they do not prove that OpenSSL verified a chain or matched a name; that is the trusted base's
job, and the module records it here rather than implying the tests establish it.

**Verification is mandatory and the switch to disable it is refused.** The session requires a peer certificate
and TLS 1.2 or later, verifies the configured name (an IP literal as an address, a host name as a host name and
also as SNI), and refuses the handshake when any of those fails. `Config.insecureSkipVerify` defaults to
`false`; setting it to `true` is refused by `Config.validate` with the typed `Error.insecureSkipVerify` before
any session is opened or any TLS byte is produced. Pinned `sc_tls` v0.9.0 is fail-closed and exposes no
verification-off hook (sc-tls-lean #26 tracks a client verification policy hook), so the adapter refuses the
request instead of silently ignoring it, and no configuration path disables verification.

**Client identity and the effective server name.** `clientCertFile` and `clientKeyFile` are supplied as a pair;
the session loads them when it is created and presents the certificate when the peer asks for one. When
`serverName` is set it is the identity the certificate is verified against and sent as SNI, while the
endpoint host remains what the caller dials. The certificate and key files, and `caFile`, are read when a new
session is created — a new connection or a reconnect observes rotated files, while an established session
keeps the identity it loaded until it is closed.

**The trust set, exactly.** The store is loaded in two steps, and this is OpenSSL's own default-path semantics
rather than a second policy layered on it: `SSL_CTX_set_default_verify_paths` loads the platform's default
locations, for which `SSL_CERT_FILE` and `SSL_CERT_DIR` are OpenSSL's *overrides* — when either is set it names
the location used in place of the compiled default — and `SSL_CTX_load_verify_locations` then adds the caller's
`caFile`, when one is given, to the same store. The resulting anchors are therefore the default-path store,
environment-honoring, plus the caller's file; a variable that is set is never ignored. If the default paths
cannot be loaded, a readable `caFile` is the sole anchor and setup fails when it is absent or unreadable.
Making the *compiled* default additive with a set environment variable would require clearing the process
environment around the loader, which the session package does not do and the oracle does not do.

**What is contracted and what is not.** The contracted trust sources are `caFile`, `SSL_CERT_FILE`,
`SSL_CERT_DIR`, and the TLS 1.2 minimum. The one source implemented but not contracted is the **compiled
default store** the same loader uses when neither variable is set: OpenSSL's `OPENSSLDIR` file and directory,
`$OPENSSLDIR/cert.pem` and `$OPENSSLDIR/certs` — on this dev shell the OpenSSL build's
`/nix/store/cxd8d2vg70c3pa31v2473hphaa1v0j44-openssl-3.5.8/etc/ssl`, as `openssl version -d` reports.
Exercising it needs a certificate placed in that store (the host or nix CA bundle); no offline fixture can
install one reproducibly, and the session does not mutate the host store. A certificate in the bundle would
cover it.

**Ownership.** The caller hands the connected handle to `startOn` (or the `PinnedClient` to `start`); the stream
owns the handle, the shared session, and the read side from then on, and the caller must not use the handle
again. One **pump** task reads
ciphertext through the transport's cancelable read, feeds it to the session under the state lock, and publishes
decrypted plaintext into one `LeanIn.Net.ReadSlot`; a caller's `recv?` races only the slot's non-consuming readiness wait,
so a stop or deadline can never swallow plaintext. The pump's read is bounded by a stall interval, so a close is
noticed even when the peer sends nothing. The package requires its calls to be serialized and one direction
driven at a time; the locks below enforce both.

**Ciphertext order.** Every session call that can queue output — a handshake step, a `feed`, a read, a write,
and the close's shutdown — takes the wire lock, then the state lock, drains `takeOutput` repeatedly to empty,
and sends every returned chunk before releasing the wire lock. All records therefore reach the connection in the
order the session generated them. The state lock is taken only inside the wire lock, never the other way
around; the calls that cannot queue output (`inputEof`, `free`) take only the state lock.

**End of stream is the peer's to prove.** The pump reports the connection's end to the session and accepts a
clean end only for the peer's `close_notify`; a transport that stops without one reads as a typed I/O error
naming the truncation.

**Hostname resolution is not here.** The caller resolves and connects the carrier before calling `startOn`;
this module upgrades the handle it is given.
-/

namespace Nats.Transport.LeanIn.Tls

/-- The transport failure channel, spelled out because `Error` in this namespace is the TLS taxonomy. -/
abbrev NetError := LeanIn.Net.Error

/-- **The trust decision.** `caFile` is an additional PEM trust anchor beside the platform store, or `none`
for the platform store alone. Verification is mandatory: `insecureSkipVerify := true` is refused by
`Config.validate` with `Error.insecureSkipVerify` before any connection or TLS byte, because pinned
`sc_tls` v0.9.0 exposes no verification-off hook (sc-tls-lean #26). The client certificate/key pair and the
server-name override are validated by `Config.validate`; the certificate files and `caFile` are read whenever
a new session is created. -/
structure Config where
  /-- The CA bundle to add to the platform trust store, or `none` for the platform store alone. -/
  caFile : Option System.FilePath := none
  /-- The PEM client certificate presented for mTLS, supplied together with `clientKeyFile`. -/
  clientCertFile : Option System.FilePath := none
  /-- The PEM private key matching `clientCertFile`, supplied together with it. -/
  clientKeyFile : Option System.FilePath := none
  /-- The identity the peer certificate is verified against and sent as SNI, or `none` to verify the
  endpoint host. -/
  serverName : Option String := none
  /-- Whether to skip server certificate verification. Defaults to `false`, which keeps mandatory
  verification. Setting it to `true` is refused by `Config.validate` with `Error.insecureSkipVerify`
  before any connection or TLS byte: pinned `sc_tls` v0.9.0 offers no verification-off hook
  (sc-tls-lean #26 tracks a client verification policy hook), so the switch is refused rather than
  silently ignored. -/
  insecureSkipVerify : Bool := false
  deriving Inhabited

/-- **Why a TLS connection failed.** `connect` is an establishment failure, `timeout` an expired handshake or
preface deadline, `io` the carrier below, and the three config-refusal constructors report a `Config` that
`Config.validate` refuses before any session or TLS byte is produced. -/
inductive Error where
  /-- Establishment failed; the message is the session's description. -/
  | connect (message : String)
  /-- The handshake or a deadline expired. -/
  | timeout
  /-- The carrier below failed; the message is that carrier's description. -/
  | io (message : String)
  /-- `insecureSkipVerify := true` was requested; pinned `sc_tls` v0.9.0 always verifies the server
  (sc-tls-lean #26 tracks a verification policy hook). -/
  | insecureSkipVerify
  /-- Exactly one of `clientCertFile` and `clientKeyFile` was supplied; the pair is required. -/
  | clientIdentityPair
  /-- `serverName` is empty or contains whitespace or a control character. -/
  | invalidServerName
  deriving Repr, BEq, DecidableEq

/-- A package `Tls.Error` in words. The three configuration refusals carry the exact contract wording;
the stage constructors keep the wording of the stage that produced them. -/
def Error.message : Error → String
  | .connect message => message
  | .timeout => "the TLS stage did not complete within its deadline"
  | .io message => message
  | .insecureSkipVerify =>
      "the insecure-skip-verify switch is not supported: the pinned TLS session always verifies the server certificate and name"
  | .clientIdentityPair =>
      "the TLS client certificate and private key must be supplied together"
  | .invalidServerName =>
      "the TLS server-name override must not be empty or contain whitespace or control characters"

/-- The effective identity the peer certificate is verified against: `serverName` when set, otherwise the
endpoint host. The endpoint host remains the TCP dial host; this name applies to TLS verification and SNI. -/
def Config.effectiveServerName (config : Config) (endpointHost : String) : String :=
  config.serverName.getD endpointHost

private def serverNameCharOk (c : Char) : Bool :=
  let n := c.toNat
  !c.isWhitespace && !(n < 0x20) && !(0x7f ≤ n && n ≤ 0x9f)

/-- Refuse a configuration shape the adapter cannot honour, in a fixed order before any session is opened
or TLS byte produced: `insecureSkipVerify = true` first, then a client certificate/key pair with only one
side supplied, then a `serverName` that is empty or contains whitespace or a control (including NUL)
character. Malformed, unreadable or mismatched client files are left to `sc_tls`'s own typed setup
refusals. -/
def Config.validate (config : Config) : Except Error Unit :=
  if config.insecureSkipVerify then
    .error .insecureSkipVerify
  else if config.clientCertFile.isSome != config.clientKeyFile.isSome then
    .error .clientIdentityPair
  else
    match config.serverName with
    | some name =>
        if name.isEmpty || !name.toList.all serverNameCharOk then
          .error .invalidServerName
        else
          .ok ()
    | none => .ok ()

/-- The negotiated TLS facts the client observed on an established carrier.

`serverName` is the effective identity the certificate was verified against — `Config.serverName` when set,
otherwise the endpoint host. `verified = true` means verification was enforced and the pinned `sc_tls`
handshake completed; `insecureSkipVerify` is refused, so no path disables verification. It is derived from
the pinned `sc_tls` v0.9.0 mandatory-verification handshake-completion contract, not an independently
observed flag: `sc_tls` v0.9.0 exposes no verified-flag query (sc-tls-lean #27 tracks client negotiated TLS
facts), and it does not claim the peer accepted our client identity or that a test proved OpenSSL's
verification. -/
structure Facts where
  /-- The effective server name the peer certificate was verified against. -/
  serverName : String
  /-- Whether verification was enforced and the `sc_tls` handshake completed. Derived from the pinned
  mandatory-verification handshake completion (sc_tls v0.9.0 exposes no verified-flag query;
  sc-tls-lean #27), not an independently observed flag. -/
  verified : Bool
  deriving Repr, BEq, DecidableEq

/-! ## Plumbing -/

/-- Ciphertext is taken from the socket in chunks of this size. -/
private def chunkBytes : UInt64 := 65536

/-- How long the pump's socket read may stay parked before it re-checks whether the stream is being closed.
Bounded so a silent peer cannot keep a close waiting on a read that will never complete. -/
private def stallMs : Std.Time.Millisecond.Offset := 1000

/-- The two lifecycle bits every session call reads under the state lock.

`closed` means the connection is being shut down: the pump stops reading and a write is refused. `freed` means
the session was released, and no call may touch it afterwards. -/
private structure SessionState where
  closed : Bool := false
  freed : Bool := false

/-- One close attempt's shared state: nothing has closed the stream, a close is in progress, or a close finished
with `none` (clean) or `some message` (failed). A second caller waits for the terminal state instead of reporting a
success the first has not reached. -/
private inductive CloseState where
  | open
  | closing
  | closed (failure : Option String)

/-- The carrier operations the stream drives, closed over the connected handle and
its transport dictionary so the public `Stream` stays non-generic and in `Type`. -/
private structure Carrier where
  /-- Write every buffer through the carrier. -/
  sendAll : Array ByteArray → LeanIn.Task.EAsync NetError Unit
  /-- The cancelable read through the carrier. -/
  recv? : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock → LeanIn.Task.Task Unit →
    Option Std.Time.Millisecond.Offset → LeanIn.Task.EAsync NetError (Option (Option ByteArray))
  /-- Release the carrier. -/
  close : LeanIn.Task.EAsync NetError Unit

/-- One TLS connection over a connected carrier handle. -/
private structure Impl where
  /-- The connected handle this stream owns from establishment on, with its transport. -/
  carrier : Carrier
  /-- A never-resolved stop for the pump's own reads; the pump polls `closing` instead. -/
  stop : LeanIn.Task.Task Unit
  /-- The shared session. `state` serializes every call on it. -/
  session : _root_.Tls.Session
  /-- The identity the certificate is verified against, for the refusal messages. -/
  host : String
  state : Std.Mutex SessionState
  /-- Held across a whole produce-and-send sequence of ciphertext. -/
  wire : LeanIn.Task.Sync.Mutex
  slot : LeanIn.Net.ReadSlot
  /-- Plaintext a caller asked for in smaller pieces than the pump produced. -/
  pending : Std.Mutex ByteArray
  /-- The one-writer admission for application `sendAll` calls. -/
  writer : Std.Mutex Bool
  /-- The close's attempt and outcome, so a repeated or concurrent `close` observes the result rather than
  reporting a success the first has not reached. -/
  closing : Std.Mutex CloseState
  /-- The outcome the read side published when it stopped, so a read after the slot is closed reports the
  stream's real end (or its failure) rather than only `.closed`. -/
  terminal : Std.Mutex (Option (Except NetError (Option ByteArray)))
  pumpDone : Std.Mutex Bool
  hooks : LeanIn.Runtime.Hooks
  clock : LeanIn.Runtime.Clock

private def carrierSendAll (i : Impl) (chunks : Array ByteArray) :
    LeanIn.Task.EAsync NetError Unit :=
  i.carrier.sendAll chunks

private def carrierRecv? (i : Impl) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync NetError (Option (Option ByteArray)) :=
  i.carrier.recv? hooks clock stop deadline

private def carrierClose (i : Impl) : LeanIn.Task.EAsync NetError Unit :=
  i.carrier.close

/-- **A verified TLS stream.** The shared session and the pump's locks stay private; a caller reads plaintext,
writes buffers, selects on input, reads the negotiated facts, and closes the stream. -/
structure Stream where
  private mk ::
  private impl : Impl
  /-- The negotiated facts recorded once the handshake completed. -/
  private facts : Facts

/-- The negotiated TLS facts observed on this established stream: the effective server name and
`verified = true`, derived from the mandatory-verification `sc_tls` handshake completion. -/
def Stream.tlsFacts (t : Stream) : Facts := t.facts

/-- One pump step, after any ciphertext it produced has been sent. -/
private inductive PumpStep where
  | data (bytes : ByteArray)
  | eof
  | wantRead
  | failed (message : String)

private def liftIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

private def netName : NetError → String
  | .connect m => s!"connect: {m}"
  | .dns m => s!"dns: {m}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io m => s!"io: {m}"

/-- A transport failure on the TLS establishment channel. Every establishment failure is a `connect` refusal
except the handshake deadline, which keeps its own constructor. -/
private def liftTls {α : Type} (a : LeanIn.Task.EAsync NetError α) : LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => a.step (fun r ctx' => k (match r with
    | .ok v => .ok v
    | .error e => .error (.connect (netName e))) ctx') ctx⟩

/-- The underlying `Except` of a computation, so a caller can bind a failure without the monad short-circuit
hiding it. -/
private def capture {ε α : Type} (a : LeanIn.Task.EAsync ε α) : LeanIn.Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun r ctx' => k (.ok r) ctx') ctx⟩

/-- The underlying `Except` of a transport computation, seen from the TLS establishment channel: the failure is
kept as a value so the handshake can name it, rather than being folded into the channel's own `connect`. -/
private def captureTls {α : Type} (a : LeanIn.Task.EAsync NetError α) :
    LeanIn.Task.EAsync Error (Except NetError α) :=
  ⟨fun k ctx => a.step (fun r ctx' => k (.ok r) ctx') ctx⟩

/-! ## Session operations, each under the state lock and non-blocking -/

/-- Why the shared session refused a call, in this module's diagnostic vocabulary. The package's error carries
no message of its own, so the established LeanIn wording is synthesized here; the strings S2, S3, S5, and S10
observe are part of the public surface. -/
private def failureText (host : String) : _root_.Tls.Error → String
  | .caFile => "the TLS session could not load the certificate-authority file"
  | .untrustedCa => "the server's certificate chain did not verify"
  | .hostnameMismatch => s!"the server's certificate does not match {host}"
  | .protocolVersion =>
      "the TLS handshake failed: the peer does not speak protocol version TLS 1.2 or later"
  | .truncated => "the TLS stream ended without a close_notify (truncated)"
  | .record => "the TLS record layer failed"
  | .allocation => "cannot allocate the TLS connection's state"
  | .setup => "the TLS session could not be configured"
  | .handshake => "the TLS handshake failed"
  | .clientCertificate => "the TLS session could not load the configured client certificate"
  | .clientKey => "the TLS session could not load the configured client private key"
  | .clientKeyCheck => "the TLS client private key does not match the client certificate"
  | .clientIdentityRequired =>
      "the TLS peer required a client certificate the session did not present"

/-- Every ciphertext array the session has queued, in order. The package contract is to call this until it
reports an empty array after every call that can produce output. -/
private def drainOutput (session : _root_.Tls.Session) : IO (Array ByteArray) := do
  let mut pieces : Array ByteArray := #[]
  let mut more := true
  while more do
    let bytes ← _root_.Tls.Session.takeOutput session
    if bytes.isEmpty then
      more := false
    else
      pieces := pieces.push bytes
  return pieces

/-- One session call and the ciphertext it queued, in one state-lock turn. `none` means the stream is closed or
the session freed, so no call was made. -/
private def sessionTurn {α : Type} (i : Impl)
    (call : _root_.Tls.Session → IO (Except _root_.Tls.Error α)) :
    IO (Option (Except _root_.Tls.Error α × Array ByteArray)) :=
  i.state.atomically do
    let s ← get
    if s.closed || s.freed then
      return none
    else
      let result ← call i.session
      let output ← drainOutput i.session
      return some (result, output)

/-- Report the transport's end. It queues no output, so it takes only the state lock. -/
private def inputEof (i : Impl) : IO Unit :=
  i.state.atomically do
    let s ← get
    if s.closed || s.freed then return ()
    else _root_.Tls.Session.inputEof i.session

/-- Run `action` under the ciphertext write lock. Any OpenSSL call inside it takes the state lock on top of this
one and never the reverse. -/
private def withWire {α : Type} (i : Impl) (action : LeanIn.Task.EAsync NetError α) :
    LeanIn.Task.EAsync NetError α := do
  LeanIn.Task.EAsync.ofAsync i.wire.lock
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  let r ← capture action
  liftIO (i.wire.unlock push)
  match r with
  | .ok v => return v
  | .error e => throw e

/-- Hand one ciphertext chunk to the session and send whatever it queued, with the wire lock already held.
The failure is a value so a handshake refusal, a pump refusal, and the close's own drive can word it for
their own channel. -/
private def feedLocked (i : Impl) (bytes : ByteArray) : LeanIn.Task.EAsync NetError (Except String Unit) := do
  match ← liftIO (sessionTurn i (fun session => _root_.Tls.Session.feed session bytes)) with
  | none => return .ok ()
  | some (result, output) =>
      if !output.isEmpty then
        match ← capture (carrierSendAll i output) with
        | .error e => return .error s!"the TLS pump could not send the session's ciphertext: {netName e}"
        | .ok () => pure ()
      match result with
      | .error e => return .error (failureText i.host e)
      | .ok () => return .ok ()

/-- Hand received ciphertext to the session and send whatever it queued, in one wire-protected turn. -/
private def feedTurn (i : Impl) (bytes : ByteArray) : LeanIn.Task.EAsync NetError (Except String Unit) :=
  withWire i do
    feedLocked i bytes

private def feed (i : Impl) (bytes : ByteArray) : LeanIn.Task.EAsync NetError Unit := do
  match ← feedTurn i bytes with
  | .ok () => pure ()
  | .error message => throw (.io message)

/-- One read attempt, retried under the caller's wire lock when the session wants its queued ciphertext sent.
`wantWrite` means the read can advance only after that send, so the same read is called again instead of the pump
waiting for another socket record. `fuel` makes a session that never yields a read outcome fail loudly rather
than spin. -/
private partial def pumpRead (i : Impl) (size : Nat) (fuel : Nat) : LeanIn.Task.EAsync NetError PumpStep := do
  match ← liftIO (sessionTurn i (fun session => _root_.Tls.Session.read session size)) with
  | none => return .eof
  | some (result, output) =>
      if !output.isEmpty then
        match ← capture (carrierSendAll i output) with
        | .error e => return .failed s!"the TLS pump could not send the session's ciphertext: {netName e}"
        | .ok () => pure ()
      match result with
      | .error e => return .failed (failureText i.host e)
      | .ok (.data bytes) =>
          if bytes.isEmpty then return .failed "the TLS session reported an empty read"
          else return .data bytes
      | .ok .eof => return .eof
      | .ok .wantRead => return .wantRead
      | .ok .wantWrite =>
          if output.isEmpty then return .failed "the TLS session asked to send but produced no bytes"
          else if fuel = 0 then
            return .failed "the TLS session kept asking to write without producing a read outcome"
          else pumpRead i size (fuel - 1)

/-- One step of the read side plus the ciphertext it produced, with the send of that ciphertext still inside the
write lock: a record a read queues must not leave on another task's write. The whole retry sequence stays under
that one lock, so a `wantWrite` cannot be overtaken between its send and the read it enables. -/
private def pumpStep (i : Impl) (size : Nat) : LeanIn.Task.EAsync NetError PumpStep :=
  withWire i do
    pumpRead i size 64

/-! ## The pump

One task owns the socket's read side after the handshake. It decrypts into the slot; the slot is capacity one,
so a caller that stops reading stops the pump rather than growing a queue. -/

private def markPumpDone (i : Impl) : IO Unit :=
  i.pumpDone.atomically do set true

private def pumpFinished (i : Impl) : IO Bool :=
  i.pumpDone.atomically do return (← get)

private def beginClose (i : Impl) : IO (Option CloseState) :=
  i.closing.atomically do
    let state ← get
    match state with
    | CloseState.open =>
        set CloseState.closing
        return none
    | other => return some other

private def finishClose (i : Impl) (failure : Option String) : IO Unit :=
  i.closing.atomically do set (CloseState.closed failure)

private def isClosing (i : Impl) : IO Bool :=
  i.closing.atomically do
    match (← get) with
    | CloseState.open => return false
    | _ => return true

private def writerFree (i : Impl) : IO Bool :=
  i.writer.atomically do return !(← get)

private def setTerminal (i : Impl) (outcome : Except NetError (Option ByteArray)) : IO Unit :=
  i.terminal.atomically do set (some outcome)

private def getTerminal (i : Impl) : IO (Option (Except NetError (Option ByteArray))) :=
  i.terminal.atomically do return (← get)

/-- Wait, bounded, for another close to reach its terminal state. `some failure` is the outcome; `none` is the
bound expiring. -/
private partial def awaitCloseState (i : Impl) : Nat → LeanIn.Task.EAsync NetError (Option (Option String))
  | 0 => return none
  | fuel + 1 => do
      match (← liftIO (i.closing.atomically do return (← get)) : CloseState) with
      | CloseState.closed failure => return some failure
      | _ =>
          LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.Time.sleep i.clock (Std.Time.Millisecond.Offset.ofNat 10))
          awaitCloseState i fuel

/-- Publish one slot outcome, ignoring a refusal: a closed slot is the normal way a stopping pump's publication
ends. -/
private def publishQuietly (i : Impl) (outcome : Except NetError (Option ByteArray)) :
    LeanIn.Task.EAsync NetError Unit := do
  let _ ← capture (LeanIn.Net.ReadSlot.publish i.slot outcome)
  pure ()

/-- Publish the pump's terminal outcome, remember it for reads after the slot closes, and close the slot so no
caller can park on a stream that has ended. -/
private def terminus (i : Impl) (outcome : Except NetError (Option ByteArray)) :
    LeanIn.Task.EAsync NetError Unit := do
  publishQuietly i outcome
  liftIO (setTerminal i outcome)
  liftIO (LeanIn.Net.ReadSlot.close i.slot)

private partial def pumpBody (i : Impl) : LeanIn.Task.EAsync NetError Unit := do
  let mut inputEnded := false
  let mut running := true
  while running do
    match ← pumpStep i chunkBytes.toNat with
    | .data bytes =>
        match ← capture (LeanIn.Net.ReadSlot.publish i.slot (.ok (some bytes))) with
        | .ok () => pure ()
        | .error _ => running := false
    | .eof =>
        terminus i (.ok (none : Option ByteArray))
        running := false
    | .wantRead =>
        if ← liftIO (isClosing i) then
          running := false
        else if inputEnded then
          terminus i (.error (.io "the TLS session asked for input after the transport ended"))
          running := false
        else
          match ← capture (carrierRecv? i i.hooks i.clock i.stop (some stallMs)) with
          | .ok none =>
              -- The stop is never resolved, so a stop winner cannot be the pump's own wait; fail loudly
              -- instead of treating it as data or as an end of stream.
              terminus i (.error (.io
                "the TLS pump's readiness wait reported a stop that was never signalled"))
              running := false
          | .ok (some none) =>
              inputEnded := true
              liftIO (inputEof i)
          | .ok (some (some bytes)) =>
              match ← capture (feed i bytes) with
              | .error e =>
                  terminus i (.error e)
                  running := false
              | .ok () => pure ()
          | .error .deadline =>
              -- The stall bound expired; the native read stays parked, and the next turn re-checks
              -- whether the stream is closing before waiting again.
              pure ()
          | .error e =>
              -- A failed read while the stream is being closed is the close reaching the read; the
              -- caller has already been woken by the closed slot. Anything else is the stream's failure.
              if !(← liftIO (isClosing i)) then
                terminus i (.error e)
              running := false
    | .failed message =>
        terminus i (.error (.io message))
        running := false

private def runPump (i : Impl) : LeanIn.Task.EAsync NetError Unit := do
  match (← capture (pumpBody i) : Except NetError Unit) with
  | Except.ok () => pure ()
  | Except.error e => terminus i (.error e)
  liftIO (markPumpDone i)

/-! ## The caller's read path -/

private def splitSize (size : UInt64) (total : Nat) : Nat :=
  if size == 0 then total else min size.toNat total

private def takePending (i : Impl) (size : UInt64) : IO (Option ByteArray) :=
  i.pending.atomically do
    let buffered ← get
    if buffered.isEmpty then return none
    else
      let count := splitSize size buffered.size
      set (buffered.extract count buffered.size)
      return some (buffered.extract 0 count)

private def takePendingAll (i : Impl) : IO (Option ByteArray) :=
  i.pending.atomically do
    let buffered ← get
    if buffered.isEmpty then return none
    else
      set ByteArray.empty
      return some buffered

private def splitPending (i : Impl) (bytes : ByteArray) (size : UInt64) : IO ByteArray :=
  i.pending.atomically do
    let buffered ← get
    let all := buffered ++ bytes
    let count := splitSize size all.size
    set (all.extract count all.size)
    return all.extract 0 count

/-- A stop handle that is never resolved: the ordinary read has no caller stop. -/
private def neverStop : IO (LeanIn.Task.Task Unit) := do
  return ⟨← LeanIn.Task.Join.new, ← LeanIn.Task.Cancel.new⟩

/-! ## The transport -/

/-- **Read up to `maxBytes`**, at most the next plaintext chunk the pump produced. `none` is the verified end of
stream; a truncated stream, a record-layer failure and a closed stream are typed errors. -/
def recv (t : Stream) (maxBytes : UInt64) : LeanIn.Task.EAsync NetError (Option ByteArray) := do
  let i := t.impl
  match ← liftIO (takePending i maxBytes) with
  | some bytes => return some bytes
  | none =>
      let stop ← liftIO neverStop
      match (← capture (LeanIn.Net.ReadSlot.recv? i.slot i.hooks i.clock stop none) :
          Except NetError (Option (Option ByteArray))) with
      | Except.error .closed =>
          match ← liftIO (getTerminal i) with
          | some (.ok none) => return none
          | some (.ok (some bytes)) => return some (← liftIO (splitPending i bytes maxBytes))
          | some (.error e) => throw e
          | none => throw .closed
      | Except.error e => throw e
      | Except.ok none =>
          throw (.io "Tls.Stream.recv: the readiness wait reported a stop that was never signalled")
      | Except.ok (some none) => return none
      | Except.ok (some (some bytes)) => return some (← liftIO (splitPending i bytes maxBytes))

/-- **The cancelable read**: plaintext already buffered first, then the slot's readiness wait raced against the
caller's stop and deadline. Nothing is consumed unless readiness wins, so a stop or deadline loses no plaintext. -/
def recv? (t : Stream) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync NetError (Option (Option ByteArray)) := do
  let i := t.impl
  match ← liftIO (takePendingAll i) with
  | some bytes => return some (some bytes)
  | none =>
      match (← capture (LeanIn.Net.ReadSlot.recv? i.slot hooks clock stop deadline) :
          Except NetError (Option (Option ByteArray))) with
      | Except.ok result => return result
      | Except.error .closed =>
          -- The slot is closed only after the pump published its terminal outcome; report that outcome rather
          -- than a bare close, so a second read after a clean end is an end and a truncation stays an error.
          match ← liftIO (getTerminal i) with
          | some (.ok none) => return some none
          | some (.ok (some bytes)) => return some (some bytes)
          | some (.error e) => throw e
          | none => throw .closed
      | Except.error e => throw e

/-- One buffer's write loop: advance by the accepted count, drain and send any queued ciphertext at every step,
and retry at the same offset after `wantWrite`. A `wantRead` is the established typed I/O refusal — serving it
by reading the socket here would take the reader's side, which the pump owns. -/
private partial def writeChunkGo (i : Impl) (bytes : ByteArray) (offset : USize) :
    LeanIn.Task.EAsync NetError Unit := do
  if offset.toNat >= bytes.size then
    let output ← liftIO (i.state.atomically do
      let s ← get
      if s.freed then return (#[] : Array ByteArray) else drainOutput i.session)
    if !output.isEmpty then carrierSendAll i output
  else
    match ← liftIO (sessionTurn i (fun session =>
        _root_.Tls.Session.write session bytes offset)) with
    | none => throw (.io "the TLS connection is already closed")
    | some (result, output) =>
        if !output.isEmpty then
          match ← capture (carrierSendAll i output) with
          | .error e =>
              throw (.io s!"the TLS stream could not send the session's ciphertext: {netName e}")
          | .ok () => pure ()
        match result with
        | .error e => throw (.io (failureText i.host e))
        | .ok (.written count) =>
            if count == 0 then
              throw (.io s!"the TLS session accepted no payload byte (offset={offset} size={bytes.size})")
            else writeChunkGo i bytes (offset + count)
        | .ok .wantWrite =>
            if output.isEmpty then
              throw (.io "the TLS session asked to send but produced no bytes")
            else writeChunkGo i bytes offset
        | .ok .wantRead =>
            throw (.io s!"the TLS session needs inbound data before it can send this buffer \
(offset={offset} size={bytes.size})")

private def writeChunk (i : Impl) (bytes : ByteArray) : LeanIn.Task.EAsync NetError Unit :=
  writeChunkGo i bytes 0
/-- **The size-aware cancelable read.** Pending plaintext that a previous sized read did not return is reported
first; otherwise the slot readiness wait is `recv?`'s. The returned chunk is bounded by `maxBytes` after
normalization (zero and values above 65,536 become 65,536), and any unreturned plaintext stays in `pending` for
the next read, so the bytes cross exactly once. -/
def recvSized? (t : Stream) (maxBytes : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync NetError (Option (Option ByteArray)) := do
  let i := t.impl
  let size := LeanIn.Net.normalizeReadSize maxBytes
  match ← liftIO (takePending i size) with
  | some bytes => return some (some bytes)
  | none =>
      match (← capture (LeanIn.Net.ReadSlot.recv? i.slot hooks clock stop deadline) :
          Except NetError (Option (Option ByteArray))) with
      | Except.ok none => return none
      | Except.ok (some none) => return some none
      | Except.ok (some (some bytes)) =>
          return some (some (← liftIO (splitPending i bytes size)))
      | Except.error .closed =>
          match ← liftIO (getTerminal i) with
          | some (.ok none) => return some none
          | some (.ok (some bytes)) => return some (some (← liftIO (splitPending i bytes size)))
          | some (.error e) => throw e
          | none => throw .closed
      | Except.error e => throw e

/-- **Write every buffer, in order.** One writer is admitted at a time; a concurrent second call is the typed
`.busy` rather than two records interleaving. The whole sequence holds the ciphertext write lock, so a record
the pump queued cannot be overtaken or interleaved.

The admission and the lock are held across awaits and are released by this computation's own steps, so a
`sendAll` that is raced and cancelled by its caller stops between steps and leaves the admission and the wire
lock held. The interface has no cancel token for a write for that reason: `sendAll` is called as one operation,
and a caller that needs a bounded write bounds the socket below it. -/
def sendAll (t : Stream) (chunks : Array ByteArray) : LeanIn.Task.EAsync NetError Unit := do
  let i := t.impl
  unless (← liftIO (i.writer.atomically do
    let busy := ← get
    if busy then return false
    else
      set true
      return true)) do
    throw .busy
  -- Checked *after* admission, so a writer that races `close` cannot slip in behind the teardown's quiescence
  -- check: `close` sets the closing state before it waits, and every later admission sees it here and refuses.
  if ← liftIO (isClosing i) then
    liftIO (i.writer.atomically do set false)
    throw .closed
  let body : LeanIn.Task.EAsync NetError Unit := withWire i do
    for chunk in chunks do
      writeChunk i chunk
  let r ← capture body
  liftIO (i.writer.atomically do set false)
  match r with
  | .ok () => pure ()
  | .error e => throw e

/-- Wait, bounded, until no pump and no application writer is using the session. `false` is the bound expiring:
the caller then cuts the socket rather than freeing a session another task may still touch. -/
private partial def awaitQuiet (i : Impl) : Nat → LeanIn.Task.EAsync NetError Bool
  | 0 => return false
  | fuel + 1 => do
      if (← liftIO (pumpFinished i)) && (← liftIO (writerFree i)) then return true
      LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.Time.sleep i.clock (Std.Time.Millisecond.Offset.ofNat 10))
      awaitQuiet i fuel

/-- Release the session and the TCP socket, once, without a `close_notify`. Used by a failed establishment. -/
private def takeDown (i : Impl) : IO Unit :=
  i.state.atomically do
    let s ← get
    unless s.freed do
      _root_.Tls.Session.free i.session
      set { s with closed := true, freed := true }

private def finishCloseResult (i : Impl) (failure : Option String) : LeanIn.Task.EAsync NetError Unit := do
  liftIO (finishClose i failure)
  match failure with
  | some message => throw (.io message)
  | none => pure ()

/-- One shutdown turn and everything it queued, in one state-lock turn. `none` means the session was already
released, so there is nothing to close. The pump and every admitted writer are quiet before this runs, so the
close is the session's only user; the state's `closed` bit stays clear until `takeDown` precisely so a drive
that must feed input or report the transport's end can still reach the session, while `closing` already refuses
new writers and no reader remains. -/
private def shutdownTurn (i : Impl) :
    IO (Option (_root_.Tls.ShutdownOutcome × Array ByteArray)) :=
  i.state.atomically do
    let s ← get
    if s.freed then
      return none
    else
      let outcome ← _root_.Tls.Session.shutdown i.session
      let output ← drainOutput i.session
      return some (outcome, output)

/-- Start this side's close and drive the session's wants to a definitive outcome. `queued` is the ordinary
case: the `close_notify` is in the session's output and is sent. `wantWrite` is driven by sending what the call
queued and retrying; `wantRead` is driven by feeding the inbound direction — which this close now owns, the
pump being quiet — and retrying. A want that finds nothing to move fails loudly after a bounded number of turns
rather than spinning, because it has queued no `close_notify` that could make the close clean. `refused`
produced no `close_notify` at all and is reported with the record-layer failure the session's refusal has
always raised.

The whole drive runs under the caller's wire lock, so every ciphertext it takes stays ordered with the rest of
the session's output. -/
private partial def shutdownDrive (i : Impl) (fuel : Nat) : LeanIn.Task.EAsync NetError Unit := do
  match (← liftIO (shutdownTurn i) : Option (_root_.Tls.ShutdownOutcome × Array ByteArray)) with
  | none => pure ()
  | some (.queued, output) =>
      if !output.isEmpty then carrierSendAll i output else pure ()
  | some (.refused, _) =>
      throw (.io (failureText i.host .record))
  | some (.wantWrite, output) =>
      if output.isEmpty then
        throw (.io "the TLS session asked to write while starting the close but queued no bytes")
      else
        carrierSendAll i output
        if fuel = 0 then
          throw (.io "the TLS session kept asking to write without queueing a close_notify")
        else shutdownDrive i (fuel - 1)
  | some (.wantRead, output) =>
      if !output.isEmpty then carrierSendAll i output else pure ()
      if fuel = 0 then
        throw (.io "the TLS session kept asking to read without queueing a close_notify")
      else
        match (← capture (carrierRecv? i i.hooks i.clock i.stop (some stallMs)) :
            Except NetError (Option (Option ByteArray))) with
        | Except.error .deadline =>
            throw (.io "the TLS session asked for input while starting the close but none arrived")
        | Except.error e => throw e
        | Except.ok none =>
            throw (.io "the TLS session asked for input while starting the close but none arrived")
        | Except.ok (some none) =>
            liftIO (inputEof i)
            shutdownDrive i (fuel - 1)
        | Except.ok (some (some bytes)) =>
            match ← feedLocked i bytes with
            | .error message => throw (.io message)
            | .ok () => shutdownDrive i (fuel - 1)

/-- **Close the stream.** Idempotent, and bounded.

The pump and any admitted application writer are stopped first, so this side is the only user of the session: the
`close_notify` is then produced and sent under the write lock, and the TCP client is closed. If either does not
become quiet within the teardown bound, the TCP socket is closed to unblock it, the bound is waited once more,
and the session is freed only if the connection is then quiet — otherwise it is left allocated (a leak, never a
use-after-free) and the failure is reported. A shutdown that reports a want is driven to a definitive outcome
under that same lock — queued output is sent and the call retried, and a want-read is served by the bounded read
the quiet pump no longer performs — while a want that cannot move fails loudly rather than being reported as a
clean close. A concurrent or repeated `close` observes the first attempt's terminal outcome rather than
reporting a success it has not reached.

The alert write itself is bounded at 1000 ms. It is a ~30-byte record, so parking it requires the socket's send
buffer to be full to within that record's size at the moment of the close; a public caller cannot stage that
deterministically, and the branch is a defensive bound rather than a path the socket contracts exercise. The test
that would exercise it is a controlled write injected at the stream's alert path — an interface change the settled
shapes do not carry, so it is deliberately absent. A timed alert is followed by the same socket close and quiet
check, so the connection is still torn down. -/
def close (t : Stream) : LeanIn.Task.EAsync NetError Unit := do
  let i := t.impl
  match (← liftIO (beginClose i) : Option CloseState) with
  | some (.closed (some message)) => throw (.io message)
  | some (.closed none) => return ()
  | some .closing | some .open =>
      match (← awaitCloseState i 500 : Option (Option String)) with
      | some (some message) => throw (.io message)
      | some none => return ()
      | none =>
          throw (.io "Tls.Stream.close: a concurrent close did not finish within the teardown bound")
  | none =>
      liftIO (LeanIn.Net.ReadSlot.close i.slot)
      if ← awaitQuiet i 500 then
        let notify : LeanIn.Task.EAsync NetError Unit := withWire i do
          shutdownDrive i 64
        -- The alert write is bounded like every other teardown step: a backpressured peer must not keep the
        -- first close parked. A timed-out write is cancelled; the socket close below cancels its native request,
        -- and nothing touches the session after that.
        let notified ← LeanIn.Task.EAsync.ofAsync
          (LeanIn.Runtime.Time.withTimeout i.clock (Std.Time.Millisecond.Offset.ofNat 1000) notify)
        match notified with
        | none =>
            let cut ← capture (carrierClose i)
            liftIO (takeDown i)
            let detail := match cut with
              | .error e => s!"; the socket close also failed: {netName e}"
              | .ok () => ""
            finishCloseResult i (some
              s!"Tls.Stream.close: the close_notify could not be sent within the teardown bound{detail}")
        | some result =>
            let closed ← capture (carrierClose i)
            liftIO (takeDown i)
            let failure : Option String :=
              match result, closed with
              | .error e, _ => some (netName e)
              | .ok (), .error e => some (netName e)
              | .ok (), .ok () => none
            finishCloseResult i failure
      else
        -- A stalled read or write is what kept the connection busy; closing the socket is the only way to
        -- unblock it. The close_notify cannot be sent after that, and the failure says so.
        let cut ← capture (carrierClose i)
        let settled ← awaitQuiet i 500
        if settled then liftIO (takeDown i) else pure ()
        let detail := match cut with
          | Except.error e =>
              s!"the socket close also failed: {netName e}"
          | Except.ok () => "the socket was closed to unblock it"
        finishCloseResult i (some
          s!"Tls.Stream.close: the connection did not become quiet within the teardown bound; \
no close_notify was sent ({detail})")

/-- The stream as a `Transport`, the record the NATS layer consumes. -/
def Stream.transport : Stream → LeanIn.Net.Transport Stream := fun _ => {
  recv := fun s size => recv s size
  sendAll := fun s chunks => sendAll s chunks
  recv? := fun hooks clock s stop deadline => recv? s hooks clock stop deadline
  close := fun s => close s
  recvSized? := some (fun hooks clock s size stop deadline => recvSized? s size hooks clock stop deadline) }

/-- The stream as a `ConnectedStream`, so LeanIn's `BufReader` and `BufWriter`
wrap it directly: `read` is the bounded plaintext read, `write` sends the whole
buffer and reports its length because the stream's own writes are unbuffered,
`flush` completes without native work, `close` is the stream's close, and
`recv?` is the non-consuming cancelable readiness wait. -/
def Stream.connectedStream : LeanIn.Net.ConnectedStream NetError Stream :=
  { read := fun s size => recv s size
    write := fun s bytes => do
      sendAll s #[bytes]
      return bytes.size
    flush := fun _ => pure ()
    close := fun s => close s
    recv? := some (fun hooks clock s stop deadline => recv? s hooks clock stop deadline) }

/-! ## Direct-TLS preface -/

/-- **Read a direct-TLS listener's plaintext greeting.** Up to and including the first `\n`.

A listener that sends bytes *after* the line on the same read has sent something that is neither the greeting
nor TLS, and those bytes must not be reinterpreted as ciphertext. This refuses such a suffix with a `connect`
diagnostic before any TLS byte is written; the caller closes the pinned client, because the stream is no longer
usable. Bytes the peer sends later are not visible here — only what has already been received can be refused —
so the check is a guard on the greeting read, not a promise about later traffic.

With an absolute deadline the read is the pinned client's cancelable receive, so an expired deadline is
`.timeout` and its native read stays parked until the caller closes the connection. -/
private partial def readPrefaceGo {α : Type} (transport : LeanIn.Net.Transport α) (handle : α)
    (limit : UInt64) (acc : ByteArray)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) (deadlineMs : Option Nat) :
    LeanIn.Task.EAsync Error ByteArray := do
  match acc.findIdx? (· == 10) with
  | some nl =>
      if nl + 1 < acc.size then
        throw (.connect
          ("the listener sent bytes after the plaintext line; refused before TLS: " ++
           toString (acc.size - nl - 1) ++ " byte(s)"))
      else
        return acc
  | none =>
      if acc.size.toUInt64 >= limit then
        throw (.connect s!"the plaintext line exceeded {limit} bytes before a newline")
      else
        let next ← match deadlineMs with
          | none =>
              match ← captureTls (transport.recv handle 4096) with
              | .ok none => pure (none : Option ByteArray)
              | .ok (some bytes) => pure (some bytes)
              | .error e => throw (.connect (netName e))
          | some deadline =>
              let now ← liftIO IO.monoMsNow
              if deadline ≤ now then throw .timeout
              else
                let stop ← liftIO neverStop
                let budget := Std.Time.Millisecond.Offset.ofNat (deadline - now)
                match ← captureTls (transport.recv? hooks clock handle stop (some budget)) with
                | .ok none =>
                    throw (.io "the preface read's readiness wait reported a stop that was never signalled")
                | .ok (some none) => pure (none : Option ByteArray)
                | .ok (some (some bytes)) => pure (some bytes)
                | .error .deadline => throw .timeout
                | .error e => throw (.connect (netName e))
        match next with
        | none => throw (.connect "the connection ended before the plaintext line was complete")
        | some bytes => readPrefaceGo transport handle limit (acc ++ bytes) hooks clock deadlineMs

/-- Read the plaintext greeting over any carrier handle and its transport, waiting for as long as the peer
takes. -/
def readPrefaceOn {α : Type} (transport : LeanIn.Net.Transport α) (handle : α)
    (limit : UInt64 := 65536) : LeanIn.Task.EAsync Error ByteArray := do
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  readPrefaceGo transport handle limit ByteArray.empty hooks clock none

/-- Read the plaintext greeting, waiting for as long as the peer takes. -/
def readPreface (pc : LeanIn.Net.Tcp.PinnedClient) (limit : UInt64 := 65536) :
    LeanIn.Task.EAsync Error ByteArray :=
  readPrefaceOn LeanIn.Net.Tcp.PinnedClient.transport pc limit

/-- Read the plaintext greeting under an absolute monotonic-millisecond deadline. An expired deadline is
`.timeout`; the caller closes the pinned client it was reading. -/
def readPrefaceUntil (pc : LeanIn.Net.Tcp.PinnedClient) (limit : UInt64) (deadlineMs : Nat) :
    LeanIn.Task.EAsync Error ByteArray := do
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  readPrefaceGo LeanIn.Net.Tcp.PinnedClient.transport pc limit ByteArray.empty hooks clock (some deadlineMs)

/-! ## Establishing a stream -/

private def newImpl {α : Type} (transport : LeanIn.Net.Transport α) (handle : α)
    (session : _root_.Tls.Session)
    (host : String) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) : IO Impl := do
  let state ← Std.Mutex.new ({} : SessionState)
  let wire ← LeanIn.Task.Sync.Mutex.new
  let slot ← LeanIn.Net.ReadSlot.new
  let pending ← Std.Mutex.new ByteArray.empty
  let writer ← Std.Mutex.new false
  let closing ← Std.Mutex.new CloseState.open
  let terminal ← Std.Mutex.new (none : Option (Except NetError (Option ByteArray)))
  let pumpDone ← Std.Mutex.new false
  let carrier : Carrier :=
    { sendAll := fun chunks => transport.sendAll handle chunks
      recv? := fun hooks clock stop deadline => transport.recv? hooks clock handle stop deadline
      close := transport.close handle }
  return { carrier, stop, session, host, state, wire, slot,
           pending, writer, closing, terminal, pumpDone, hooks, clock }

/-- One handshake turn, after any ciphertext it queued has been sent. -/
private inductive HandshakeTurn where
  | complete
  | wantInput
  | wantOutput
  | failed (message : String)

/-- One handshake step and its queued output, sent inside the wire lock. A refusal is reported before anything
it queued: `start` closes the socket without writing an alert, which is what the contract's refused-target wire
observation (S2, S3) records. `wantOutput` with nothing to send is a broken session rather than progress, so it
fails loudly instead of spinning. -/
private def handshakeStep (i : Impl) : LeanIn.Task.EAsync Error HandshakeTurn :=
  liftTls <| withWire i do
    match ← liftIO (sessionTurn i (fun session => _root_.Tls.Session.handshake session)) with
    | none => return .failed "the TLS session is already closed"
    | some (result, output) =>
        match result with
        | .error e => return .failed (failureText i.host e)
        | .ok step =>
            if !output.isEmpty then
              match ← capture (carrierSendAll i output) with
              | .error e =>
                  return .failed s!"the TLS handshake could not send the session's ciphertext: {netName e}"
              | .ok () => pure ()
            match step with
            | .complete => return .complete
            | .wantInput => return .wantInput
            | .wantOutput =>
                if output.isEmpty then
                  return .failed "the TLS session asked to send but produced no bytes"
                else return .wantOutput

private partial def handshakeLoop (i : Impl) (deadlineMs : Nat) : LeanIn.Task.EAsync Error Unit := do
  match ← handshakeStep i with
  | .failed message => throw (.connect message)
  | .complete => pure ()
  | .wantOutput => handshakeLoop i deadlineMs
  | .wantInput =>
      let now ← liftIO IO.monoMsNow
      if deadlineMs ≤ now then throw .timeout
      else
        let remaining := deadlineMs - now
        let d := Std.Time.Millisecond.Offset.ofNat remaining
        match (← captureTls (carrierRecv? i i.hooks i.clock i.stop (some d)) :
            Except NetError (Option (Option ByteArray))) with
        | Except.error .deadline => throw .timeout
        | Except.error e => throw (.io (netName e))
        | Except.ok none =>
            throw (.io "the TLS handshake's readiness wait reported a stop that was never signalled")
        | Except.ok (some none) => throw (.connect "the connection ended during the TLS handshake")
        | Except.ok (some (some bytes)) =>
            match ← liftTls (feedTurn i bytes) with
            | .error message => throw (.connect message)
            | .ok () => handshakeLoop i deadlineMs

/-- Report a failed establishment. The pinned client's own close is attempted; if that also fails, its message
is appended to the original failure rather than discarded, so `start` never reports one failure while leaving a
live connection behind silently. -/
private def failEstablishment {α : Type} {β : Type}
    (transport : LeanIn.Net.Transport α) (handle : α) (original : Error) :
    LeanIn.Task.EAsync Error β := do
  match (← captureTls (transport.close handle)) with
  | Except.ok () => throw original
  | Except.error cleanup =>
      let suffix := s!" (and the connection could not be closed: {netName cleanup})"
      match original with
      | .connect message => throw (.connect (message ++ suffix))
      | .io message => throw (.io (message ++ suffix))
      | .timeout => throw (.io ("the handshake deadline expired" ++ suffix))
      | .insecureSkipVerify | .clientIdentityPair | .invalidServerName =>
          throw (.connect (Error.message original ++ suffix))

/-- The establishment sequence, on a clock the caller selects. Production `start` passes `Clock.live`, so the
production entry keeps building its live clock exactly as before; the test-only entry in `Tls.Testing` passes a
clock whose timers are armed off the calling carrier loop instead. The session, the handshake bound and the pump
are one sequence, so no path reaches a different establishment. -/
private def establish {α : Type} (transport : LeanIn.Net.Transport α) (handle : α)
    (host : String) (config : Config)
    (clockOf : LeanIn.Runtime.Hooks → LeanIn.Runtime.Clock)
    (timeout : Std.Time.Millisecond.Offset) : LeanIn.Task.EAsync Error Stream := do
  match config.validate with
  | .error error => failEstablishment transport handle error
  | .ok () =>
    let serverName := config.effectiveServerName host
    let sessionConfig : _root_.Tls.Config :=
      { host := serverName
        caFile := config.caFile.map toString
        clientCertFile := config.clientCertFile.map toString
        clientKeyFile := config.clientKeyFile.map toString
        alpn := #[] }
    match ← liftIO (_root_.Tls.Session.new sessionConfig) with
    | Except.error e =>
        failEstablishment transport handle (.connect (failureText serverName e))
    | Except.ok session =>
        let hooks ← liftIO LeanIn.Runtime.Hooks.new
        let clock := clockOf hooks
        let stop ← liftIO neverStop
        let i ← liftIO (newImpl transport handle session serverName hooks clock stop)
        let budget := if timeout.toInt <= 0 then 0 else timeout.toInt.toNat
        let deadline ← liftIO do return (← IO.monoMsNow) + budget
        match (← capture (handshakeLoop i deadline) : Except Error Unit) with
        | Except.ok () =>
            let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.spawn (runPump i))
            return ⟨i, { serverName := serverName, verified := true }⟩
        | Except.error e =>
            liftIO (takeDown i)
            failEstablishment transport handle e

/-- **Upgrade an already-connected carrier handle to a verified TLS stream.**

`host` is the endpoint host; the effective identity the peer's certificate must carry is
`config.effectiveServerName host` — an IP literal is matched as an address, a host name as a host name and sent
as SNI. The configuration is validated before any session is opened: a refused configuration closes the handle
and returns the typed refusal with no TLS byte. `timeout` bounds the whole handshake, including the reads it
waits on. The adapter drives the session over the supplied `LeanIn.Net.Transport` dictionary for `handle` and
owns the handle from establishment on; the caller must not use it again. A failed establishment closes the
handle and leaves no session behind. -/
def startOn {α : Type} (transport : LeanIn.Net.Transport α) (handle : α) (host : String)
    (config : Config := {})
    (timeout : Std.Time.Millisecond.Offset := 10000) : LeanIn.Task.EAsync Error Stream :=
  establish transport handle host config LeanIn.Runtime.Clock.live timeout

/-- **Upgrade an already-connected `LeanIn.Net.Tcp.PinnedClient` to a verified TLS stream.**

`host` is the endpoint host; the effective identity the peer's certificate must carry is
`config.effectiveServerName host` — an IP literal is matched as an address, a host name as a host name and sent
as SNI. The configuration is validated before any session is opened: a refused configuration closes the handle
and returns the typed refusal with no TLS byte. `timeout` bounds the whole handshake, including the reads it
waits on. The handle is owner-bound and gives no raw socket, so this adapter drives the session over the handle's
`Transport` dictionary and owns the handle from establishment on; the caller must not use it again. A failed
establishment closes the handle and leaves no session behind. -/
def start (pc : LeanIn.Net.Tcp.PinnedClient) (host : String) (config : Config := {})
    (timeout : Std.Time.Millisecond.Offset := 10000) : LeanIn.Task.EAsync Error Stream :=
  startOn LeanIn.Net.Tcp.PinnedClient.transport pc host config timeout

/-! ## Test-only seams -/

namespace Testing

/-- **Arm one live timer from a task that owns no carrier loop.**

The runtime routes `Io.liveScheduleCancel` by the calling thread: a thread that owns a carrier loop arms the
deadline on that loop's wheel, which is what a virtual scenario forbids once its harness clock has taken the
wheel's time base. This helper registers on the default context instead. The arm runs in a dedicated
`IO.asTask` thread that no `withCarrierLoop` registered, so `Io.ownsCarrierLoop` is false there and the runtime
takes its default-context path, queuing the timer and starting or waking that context's pump; the caller waits
for the registration before it returns, so the arm still completes before a fire can race it. The fire and the
retirement themselves run exactly where the live clock puts them: the fire on the default context's pump
thread, the retirement on whichever thread retires the timer. -/
private def armOffLoop (deadline : Nat) (cancel : LeanIn.Task.Cancel) (fire onCancel : IO Unit) :
    IO (IO Unit) := do
  let attached ← IO.asTask (do
      if ← LeanIn.Runtime.Io.ownsCarrierLoop then
        throw (IO.userError
          "Tls.Testing: a detached timer was armed on a thread that owns a carrier loop, so the deadline \
would have joined that loop's wheel instead of the default context's")
      LeanIn.Runtime.Io.liveScheduleCancel deadline cancel fire onCancel)
    _root_.Task.Priority.dedicated
  match ← IO.wait attached with
  | .ok retire => return retire
  | .error error => throw error

/-- **Test-only: the live clock with every timer armed off the calling carrier loop.**

The reading is `Clock.live`'s (`IO.monoNanosNow`), and `sleep`, `schedule` and `scheduleCancel` keep its
cancel/fire and retirement semantics; only the arm's route differs, through `armOffLoop`. A TLS stream built
with this clock keeps real time — the pump's stall bound and its quiet wait, the close's quiet waits and its
1000 ms alert bound, and a handshake or read deadline — while the carrier loop it was established on stays free
for a harness clock to drive. Timers armed here belong to the default context, whose pump fires or retires them
on its own thread; that driver is started on demand, so it runs beside the scenario's active owner loop. -/
def detachedLiveClock : LeanIn.Runtime.Clock :=
  { now := IO.monoNanosNow
  , sleep := fun d => ⟨fun k ctx => do
      let retireRef ← Std.Mutex.new ((Pure.pure () : IO Unit))
      let retireNow : IO Unit := do
        let retire ← retireRef.atomically do get
        retire
      match ← LeanIn.Runtime.Leaf.watchCancel ctx.cancel retireNow with
      | none =>
          pure ()
      | some registration =>
          let unwatch : IO Unit := LeanIn.Runtime.Leaf.unwatchCancel ctx.cancel registration
          let fire : IO Unit := do
            unwatch
            unless ← LeanIn.Task.Cancel.isSet ctx.cancel do
              ctx.resumeShared (LeanIn.Task.Item.ofDeferred ctx (k ()))
          let now0 ← IO.monoNanosNow
          let retire ←
            try
              armOffLoop (now0 + d.toInt.toNat * 1000000) ctx.cancel fire unwatch
            catch error =>
              unwatch
              throw error
          retireRef.atomically do set retire
          if ← LeanIn.Task.Cancel.isSet ctx.cancel then retire⟩
  , schedule := fun d cancel fire => do
      let now0 ← IO.monoNanosNow
      let _ ← armOffLoop (now0 + d.toInt.toNat * 1000000) cancel fire (pure ())
      pure ()
  , scheduleCancel := fun d cancel fire onCancel => do
      let now0 ← IO.monoNanosNow
      armOffLoop (now0 + d.toInt.toNat * 1000000) cancel fire onCancel
  , swept := true }

/-- **Test-only:** upgrade an already-connected handle to a verified TLS stream whose timers run on `clock`.
`Tls.start` stays the production entry and keeps installing `Clock.live`; this entry exists so a virtual
scenario can give the TLS stream a clock of its own — `detachedLiveClock` — while the channel's public reads
keep the harness clock. -/
def startWithClock (pc : LeanIn.Net.Tcp.PinnedClient) (host : String) (config : Config)
    (clock : LeanIn.Runtime.Clock) (timeout : Std.Time.Millisecond.Offset := 10000) :
    LeanIn.Task.EAsync Error Stream :=
  establish LeanIn.Net.Tcp.PinnedClient.transport pc host config (fun _ => clock) timeout

end Testing

end Nats.Transport.LeanIn.Tls

end
