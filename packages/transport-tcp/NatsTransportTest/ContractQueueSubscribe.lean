/-
  A TCP client subscribes to a subject with a queue group, and the wire `SUB`
  carries the group while the client's delivery path still hands the
  publication to both subscription handles.

  Actor: two NATS applications using the public `Nats.Transport.TCP` client,
  one subscriber and one publisher.
  Boundary: the subscriber's `Client.subscribe` and
  `Client.subscribeWithQueue` calls, the publisher's `Client.publish`, the
  exact `SUB` command lines the loopback peer records, and each returned
  `Subscription.next`.
  Given: the subscriber and publisher are connected to `ContractServicePeer`,
  which records command lines and routes a publication by its subject to the
  live subscription sids; the subscriber creates a subject-only subscription
  and a queue-group subscription on the same literal subject and retains both
  returned sids.
  When: the subscriber flushes, the publisher publishes once on that subject
  with a fixed payload and flushes.
  Then: the peer records the exact legacy `SUB <subject> <legacy sid>` line and
  the exact queue `SUB <subject> <queue group> <queue sid>` line, having parsed
  the publication on the publisher's subject with the publisher's payload, and
  both returned handles receive messages whose subject and payload equal those
  inputs.  The subject, group, and sids are compared as bound fields of the
  exact command line, not as tokens found somewhere in concatenated output.

  The peer is a deterministic loopback stand-in for a server: it establishes
  the client's command formation and its delivery path, not broker
  queue-member election or fairness.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractServicePeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def scenarioName : String :=
  "queue subscribe: the wire SUB carries the group and both handles receive the publication"

/-- The subject both subscriptions are made on and the publication names. -/
private def subject : String := "transport.contracts.queue.subscribe"

/-- The queue group the second subscription names. -/
private def queueGroup : String := "transport-contract-workers"

/-- The publication's payload. -/
private def payload : String := "queue-subscribe-payload"

/-- Start one application at the peer's loopback endpoint. -/
private def startClientAt (peer : ServicePeer) : IO Client := do
  match ← Nats.Transport.TCP.start
      { host := peer.host, port := peer.port, inboxId := "contracts.queue.subscribe" } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"a client did not start: {error}")

/-- The subscriber's subject-only subscription. -/
private def subscribeLegacy (client : Client) : IO Subscription := do
  match ← client.subscribe subject with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the subject-only subscribe was refused: {error}")

/-- The subscriber's queue-group subscription. -/
private def subscribeQueued (client : Client) : IO Subscription := do
  match ← client.subscribeWithQueue subject queueGroup with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the queue-group subscribe was refused: {error}")

/-- Flush a client, reporting the cause a refusal names. -/
private def flushOrFail (client : Client) (what : String) : IO Unit := do
  match ← client.flush 3000 with
  | .ok () => pure ()
  | .error error => throw (IO.userError s!"the {what} flush failed: {error}")

/-- The publisher's one publication. -/
private def publishOrFail (client : Client) : IO Unit := do
  match ← client.publish subject payload.toUTF8 with
  | .ok () => pure ()
  | .error error => throw (IO.userError s!"the publish was refused: {error}")

/-- The `SUB` lines the peer recorded, for a failure's explanation. -/
private def subLines (lines : List String) : List String :=
  lines.filter (fun line => line.startsWith "SUB ")

/-- The peer recorded exactly `expected` as one complete command line. -/
private def requireLine (lines : List String) (expected what : String) : IO Unit := do
  if !lines.contains expected then
    throw (IO.userError
      s!"the peer recorded no exact {what} line {repr expected}; SUB lines recorded: {repr (subLines lines)}")

/-- The peer parsed the publisher's publication. -/
private def requirePublication (peer : ServicePeer) : IO Unit := do
  let publications ← peer.publications.get
  if !publications.any (fun row =>
      row.1 == subject && row.2.2 == payload.toUTF8) then
    throw (IO.userError
      s!"the peer parsed no PUB on {repr subject} carrying payload {repr payload}")

/-- One returned handle received the publisher's message unchanged. -/
private def requireDelivery (subscription : Subscription) (label : String) : IO Unit := do
  match ← nextWithin subscription 5000 with
  | none =>
    throw (IO.userError
      s!"the {label} subscription received no message within 5000 ms")
  | some msg => do
    if subjectText msg != subject then
      throw (IO.userError
        s!"the {label} subscription received subject {repr (subjectText msg)}, expected {repr subject}")
    if payloadText msg != payload then
      throw (IO.userError
        s!"the {label} subscription received payload {repr (payloadText msg)}, expected {repr payload}")

/-- The subscriber's two subscriptions, the publisher's one publication, and
the exact wire lines the peer observed. -/
private def exercise (peer : ServicePeer) (subscriber publisher : Client) : IO Unit := do
  -- Given: both subscriptions on the same literal subject, each sid retained.
  let legacy ← subscribeLegacy subscriber
  let queued ← subscribeQueued subscriber
  if legacy.sid == queued.sid then
    throw (IO.userError
      "setup: both subscriptions were allocated the same sid, so the two SUB lines could not be told apart")
  -- Settle the SUB commands on the peer before the publication can race them.
  flushOrFail subscriber "subscription"
  -- When: the publisher publishes once on that subject.
  publishOrFail publisher
  flushOrFail publisher "publication"
  let lines ← peer.lines.get
  -- The other observations, so the queue-group line is the last thing stated.
  requireLine lines s!"SUB {subject} {legacy.sid}" "subject-only SUB"
  requirePublication peer
  requireDelivery legacy "subject-only"
  requireDelivery queued "queue-group"
  requireLine lines s!"SUB {subject} {queueGroup} {queued.sid}" "queue-group SUB"

/-- Report the scenario's one outcome and return the process status. -/
private def report (detail : Option String) : IO UInt32 := do
  match detail with
  | none =>
    IO.println s!"PASS  {scenarioName}"
    (← IO.getStdout).flush
    return 0
  | some text =>
    IO.println s!"FAIL  {scenarioName}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return 1

/-- Run the scenario once and keep whichever failure it observed. -/
private def scenario : IO (Option String) := do
  let peer ← ServicePeer.start
  let outcome ← try
      Nats.Transport.TCP.Test.tryIO do
        let subscriber ← startClientAt peer
        try
          let publisher ← startClientAt peer
          try
            exercise peer subscriber publisher
          finally
            let _ ← publisher.close
        finally
          let _ ← subscriber.close
    finally
      peer.shutdown
  return match outcome with
    | .ok () => none
    | .error detail => some detail

/-- The scenario's entry point. -/
def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report none
  | .ok (some detail) => report (some detail)
  | .error failure => report (some s!"the scenario could not run: {failure}")
