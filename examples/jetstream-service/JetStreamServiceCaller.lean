/-
  The JetStream service example's caller: submit work on one of the stream's
  work subjects and print the result the service publishes on the application
  inbox the payload names.

  ## The two answers of a submit

  A delivery's `reply` subject is the consumer's acknowledgement address, not a
  route back to the caller, so the caller holds an inbox of its own and names it
  in the work payload (`{"reply": "<inbox>", "body": "<text>"}`).  The LeanIn
  transport's submit route subscribes that inbox before it publishes, carries a
  `Nats-Msg-Id` header on the publication, and waits for two independent
  answers under one bounded deadline: the stream's publish acknowledgement and
  the service's result on the inbox.

  This caller therefore publishes with the stream's storage acknowledgement and
  waits for the application result in one operation, rather than publishing
  separately with `publishWithAck` and then racing a wait of its own.  Both
  answers are required: a result that arrives does not excuse a missing storage
  acknowledgement, and the stream's acknowledgement alone is not a result.

  The first argument selects the delivery mode, `push` or `pull`, and with it
  the work subject one of the two consumers filters.  The second is the payload
  and the third the broker's port.  The result body is printed on stdout and
  diagnostics go to stderr.
-/
import JetStreamServiceSupport
import TransportBridge
import Nats.JetStream.Submit

namespace JetStreamService

open Nats
open TransportBridge
open Nats.JetStream

/-- How long the caller waits for both the storage acknowledgement and the
service's result, in milliseconds. -/
def resultTimeoutMs : Nat := 5000

/-- The application inbox this run answers on.

`_INBOX.jetstream.service.<tick>` is a subject the caller may subscribe to, and
the tick keeps two runs from sharing one. -/
def inboxFor (tick : Nat) : String := s!"_INBOX.jetstream.service.{tick}"

/-- A publish acknowledgement in words, for the diagnostic line. -/
def describeReceipt : Submit.Receipt → String
  | .stored stream seq => s!"stored in {stream} at {seq}"
  | .duplicate stream seq => s!"already stored in {stream} at {seq}"
  | .refused error => s!"refused: {describe error}"

/-- Report the storage acknowledgement, refusing one that did not store the
work.

Only an acknowledgement that names the stored message settles the submission;
a deadline, a no-responders status, a close, or a refusal is a failure even
when a result was observed, because the publication's storage is not known. -/
def checkAcknowledgement (outcome : Submit.PublishOutcome) : Except String String :=
  match outcome with
  | .acknowledged receipt => .ok (describeReceipt receipt)
  | .deadline => .error "the stream did not acknowledge the publication before the deadline"
  | .noResponders => .error "nothing was subscribed to store the publication"
  | .closed cause => .error s!"the connection ended before the acknowledgement: {cause}"

/-- Connect, submit the work, and print the result.

The first argument is the mode, the second the payload and the third the port;
an unknown mode is refused rather than treated as a payload. -/
def run (args : List String) : IO UInt32 := do
  match args with
  | [] =>
    IO.eprintln "usage: jetstream-service-caller <push|pull> [payload] [port]"
    return 2
  | mode :: rest =>
    match workSubject? mode with
    | none =>
      IO.eprintln s!"unknown delivery mode {repr mode}: expected push or pull"
      return 2
    | some subject => do
      let payload := (rest.head?).getD "hello, jetstream"
      let port := ((rest.drop 1).head?.bind String.toNat?).getD 4222 |>.toUInt16
      let inbox := inboxFor (← IO.monoNanosNow)
      let work : Work := { reply := inbox, body := payload }
      let submission : Submit.Submission :=
        { subject := subject
          payload := (Work.toJson work).compress.toUTF8
          messageId := s!"service-{inbox}" }
      match ← start { host := "127.0.0.1", port } with
      | .error error =>
        IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
        return 1
      | .ok client => do
        let outcome ←
          TransportBridge.JetStream.submit client submission inbox resultTimeoutMs
        let _ ← client.close
        match outcome with
        | .error problem =>
          IO.eprintln s!"the submit on {subject} failed: {problem}"
          return 1
        | .ok result =>
          match checkAcknowledgement result.acknowledgement with
          | .error problem =>
            IO.eprintln s!"the submit on {subject} was not stored: {problem}"
            return 1
          | .ok acknowledgement =>
            IO.eprintln s!"submitted on {subject}; the stream {acknowledgement}"
            match result.outcome with
            | .replied message =>
              match Nats.Wire.viewText? message.payload with
              | some body =>
                IO.println body
                return 0
              | none =>
                IO.eprintln s!"the result on {inbox} is not UTF-8 text \
                  ({message.payload.size} bytes)"
                return 1
            | .deadline =>
              IO.eprintln s!"no result on {inbox} within {resultTimeoutMs} ms"
              return 1
            | .noResponders =>
              IO.eprintln s!"nothing was subscribed to answer the submit on {subject}"
              return 1
            | .closed cause =>
              IO.eprintln s!"the connection ended before the result on {inbox}: {cause}"
              return 1

end JetStreamService

/-- The entry point: `jetstream-service-caller <push|pull> [payload] [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamService.run args)
