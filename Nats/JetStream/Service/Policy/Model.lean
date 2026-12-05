/-
  The service delivery policy's pure model: the bounded dedupe log and the
  dead-letter payload.

  ## The dedupe log

  A policy remembers the settlement it decided for a delivery's dedupe key, so
  a later delivery carrying the same key is settled without reaching the
  handler again.  `Log` is that memory: at most `capacity` entries, newest
  first.  `Log.record` drops an entry for the same key, conses the new one, and
  keeps at most `capacity` entries, so eviction forgets the oldest recorded
  decision first.  A duplicate settles without touching the log, so recording
  does not refresh recency: this is first-in-first-out by record time, not a
  least-recently-used order.  Eviction may forget a decision, never rewrite a
  surviving one; the invariant that says so is
  `Nats.JetStream.Service.Policy.Invariants`, which this module does not import.

  ## The dead-letter payload

  `DeadLetter` is the wire payload an exhausted delivery publishes on the
  policy's dead-letter subject: the delivered subject, the failure in the
  runtime's own words, and the failing delivery's attempt count.  It is a JSON
  object because a dead-letter consumer reads it off the wire; `ofJson?` refuses
  a member with the wrong type rather than defaulting it.

  This module is pure: no `IO`, no mutex, and no runtime state.  The policy
  runtime is `Nats.JetStream.Service.Policy`, which imports this module.
-/
import Lean.Data.Json
import Nats.JetStream.Service

namespace Nats
namespace JetStream
namespace Service
namespace Policy

open Lean

/-- One recorded decision: the caller's dedupe key and the settlement the
policy decided for the delivery that recorded it. -/
structure Entry where
  /-- The caller's dedupe key. -/
  key : String
  /-- The settlement recorded for that key. -/
  outcome : Outcome
  deriving Repr, DecidableEq, BEq

/-- The bounded dedupe log: the most recent recorded decisions, newest first. -/
structure Log where
  /-- The most decisions the log may hold. -/
  capacity : Nat
  /-- The recorded decisions, newest first. -/
  entries : List Entry := []
  deriving Repr, BEq

/-- The recorded settlement for a key, when the log still holds it.  The first
entry for the key wins, which is the newest one because recording replaces an
earlier entry for a key instead of adding a second. -/
def Log.lookup? (log : Log) (key : String) : Option Outcome :=
  (log.entries.find? fun entry => decide (entry.key = key)).map Entry.outcome

/-- Record a key's settlement: drop an entry for the same key, put the new
decision first, and keep at most `capacity` entries, so the oldest recorded
decision is forgotten first and a surviving entry is never rewritten. -/
def Log.record (log : Log) (key : String) (outcome : Outcome) : Log :=
  { log with
    entries :=
      List.take log.capacity
        ({ key := key, outcome := outcome } ::
          log.entries.filter fun entry => !decide (entry.key = key)) }

/-- The dead-letter payload: the delivered subject, the failure in the runtime's
words, and the failing delivery's attempt count. -/
structure DeadLetter where
  /-- The subject the failed delivery was published on. -/
  subject : String
  /-- The failure, as the runtime renders a raised handler. -/
  failure : String
  /-- The failing delivery's attempt count, from its acknowledgement address. -/
  attempts : Nat
  deriving Repr, DecidableEq, BEq

namespace DeadLetter

/-- Encode the dead-letter payload as a JSON object with two string members and
one nonnegative integer member. -/
def toJson (letter : DeadLetter) : Json :=
  Json.mkObj
    [("subject", Json.str letter.subject),
     ("failure", Json.str letter.failure),
     ("attempts", Json.num letter.attempts)]

/-- A required member of the dead-letter object. -/
private def member (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"the dead letter has no member {key}"

/-- A string member. -/
private def asString (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ =>
    throw s!"the dead letter member {key} must be a string, got {value.compress}"

/-- A nonnegative integer member: a value that is not one is refused rather than
wrapped to `Nat`. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"the dead letter member {key} must be a nonnegative integer, \
      got {value.compress}"

/-- Decode a dead-letter payload, naming the member that is wrong.

A member with the wrong type is refused rather than defaulted, so a payload
this module did not encode is not guessed at. -/
def ofJson? (json : Json) : Except String DeadLetter := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"the dead letter must be a JSON object; got {json.compress}"
  let subject ← asString "subject" (← member json "subject")
  let failure ← asString "failure" (← member json "failure")
  let attempts ← asNat "attempts" (← member json "attempts")
  pure { subject, failure, attempts }

instance : FromJson DeadLetter := ⟨ofJson?⟩

end DeadLetter

end Policy
end Service
end JetStream
end Nats
