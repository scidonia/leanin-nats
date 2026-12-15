/-
  The JetStream dead-letter example's caller: publish one work item carrying an
  `Idempotency-Key` header and print what the service decides.

  ## The two things a caller can observe

  With `ok` the caller subscribes its own application inbox, publishes work that
  names that inbox, and waits for the service's answer.  With `fail` the caller
  submits work the example's handler fails for, subscribes the dead-letter
  subject instead, and prints the decoded `DeadLetter` — its attempt count and
  its failure text — once the policy has exhausted the retries.

  ## Why the key is a header of its own

  The key travels in `Idempotency-Key`, not `Nats-Msg-Id`, so the stream stores
  every publication: the server's duplicate window would collapse two
  publications carrying the same message id, and the duplicate the service is
  supposed to settle from its store would never be delivered.

  The wait for the answer or the dead letter is bounded: a lost answer becomes a
  diagnostic and exit code 1 rather than a hang.

  Run a JetStream broker and `jetstream-dlq-server` first, then
  `jetstream-dlq-caller [ok|fail] [payload] [port]` (defaults: `ok`,
  `hello, jetstream`, 4222).  The received body is printed on stdout;
  diagnostics go to stderr.
-/
import JetStreamDlqSupport
import Nats.JetStream.Service.Policy.Model

namespace JetStreamDlq

open Lean
open TransportBridge
open Nats.JetStream.Service.Policy
open Std
open Std.Async

/-- How long the caller waits for its answer or the dead letter, in
milliseconds. -/
def answerTimeoutMs : Nat := 5000

/-- The application inbox this run answers on.

`_INBOX.jetstream.dlq.<tick>` is a subject the caller may subscribe to, and the
tick keeps two runs from sharing one. -/
def inboxFor (tick : Nat) : String := s!"_INBOX.jetstream.dlq.{tick}"

/-- The dedupe key this run's work carries; the tick keeps two runs apart. -/
def dedupeKeyFor (tick : Nat) : String := s!"dlq-{tick}"

/-- The header block the caller publishes its work with: one
`Idempotency-Key` field. -/
def headersFor (key : String) : Nats.Headers.HeaderBlock :=
  { fields :=
      [(Nats.Wire.viewOfString idempotencyKeyField, Nats.Wire.viewOfString key)] }

/-- What one wait on a subscription produced. -/
inductive Wait where
  /-- The subscription delivered a message. -/
  | message (message : Nats.Msg)
  /-- The client ended, closing the subscription with nothing left in it. -/
  | closed
  /-- The caller's own deadline elapsed. -/
  | deadline

/-- Wait on `subscription` for at most `timeoutMs`.

The subscription is raced against a timer, so an answer that never arrives is
reported instead of waiting forever.  A message the transport already handed
over when the timer wins is still taken: the deadline never discards a
delivery. -/
private partial def waitForLoop (client : Client) (subscription : Subscription)
    (deadline : Nat) : IO Wait := do
  match ← subscription.tryNext with
  | some message => pure (.message message)
  | none =>
    match ← client.pollClosedDetailed with
    | some _ =>
      match ← subscription.tryNext with
      | some message => pure (.message message)
      | none => pure .closed
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        match ← subscription.tryNext with
        | some message => pure (.message message)
        | none => pure .deadline
      else
        IO.sleep 10
        waitForLoop client subscription deadline

def waitFor (client : Client) (subscription : Subscription) (timeoutMs : Nat) : IO Wait := do
  waitForLoop client subscription ((← IO.monoMsNow) + timeoutMs)

/-- Print the service's answer body. -/
def reportAnswer (inbox : String) (message : Nats.Msg) : IO UInt32 := do
  match Nats.Wire.viewText? message.payload with
  | some body =>
    IO.println body
    return 0
  | none =>
    IO.eprintln s!"the answer on {inbox} is not UTF-8 text ({message.payload.size} bytes)"
    return 1

/-- Print the decoded dead letter: its attempt count and its failure text. -/
def reportDeadLetter (message : Nats.Msg) : IO UInt32 := do
  match Nats.Wire.viewText? message.payload with
  | none =>
    IO.eprintln s!"the dead letter on {deadLetterSubject} is not UTF-8 text \
      ({message.payload.size} bytes)"
    return 1
  | some text =>
    match Json.parse text with
    | .error problem =>
      IO.eprintln s!"the dead letter on {deadLetterSubject} is not JSON: {problem}"
      return 1
    | .ok json =>
      match DeadLetter.ofJson? json with
      | .error problem =>
        IO.eprintln s!"the dead letter on {deadLetterSubject} does not decode: {problem}"
        return 1
      | .ok letter =>
        IO.println s!"dead letter: {letter.attempts} attempt(s); {letter.failure}"
        return 0

/-- Connect, submit the work, and print what the service decided.

The first argument selects `ok` or `fail`, the second is the payload and the
third the broker's port; an unknown mode is refused rather than treated as a
payload. -/
def run (args : List String) : IO UInt32 := do
  let mode := (args.head?).getD "ok"
  let rest := args.drop 1
  if mode != "ok" && mode != "fail" then
    IO.eprintln "usage: jetstream-dlq-caller [ok|fail] [payload] [port]"
    return 2
  let payload := (rest.head?).getD "hello, jetstream"
  let port := ((rest.drop 1).head?.bind String.toNat?).getD 4222 |>.toUInt16
  let tick ← IO.monoNanosNow
  let inbox := inboxFor tick
  let key := dedupeKeyFor tick
  let subject := if mode == "fail" then deadLetterSubject else inbox
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client =>
    match ← client.subscribe subject with
    | .error error =>
      IO.eprintln s!"could not subscribe to {subject}: {error.message}"
      let _ ← client.close
      return 1
    | .ok subscription =>
      let work : Work := { reply := inbox, body := payload, fail := mode == "fail" }
      match ← client.publish workSubject (Work.toJson work).compress.toUTF8
          (some (headersFor key)) with
      | .error error =>
        IO.eprintln s!"could not submit the work on {workSubject}: {error.message}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.eprintln s!"submitted on {workSubject} with Idempotency-Key {key}; \
          waiting on {subject}"
        match ← waitFor client subscription answerTimeoutMs with
        | .message message =>
          let _ ← client.close
          if mode == "fail" then
            reportDeadLetter message
          else
            reportAnswer inbox message
        | .closed =>
          let _ ← client.close
          IO.eprintln s!"the connection ended before an answer on {subject}"
          return 1
        | .deadline =>
          let _ ← client.close
          IO.eprintln s!"nothing on {subject} within {answerTimeoutMs} ms"
          return 1

end JetStreamDlq

/-- The entry point: `jetstream-dlq-caller [ok|fail] [payload] [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamDlq.run args)
