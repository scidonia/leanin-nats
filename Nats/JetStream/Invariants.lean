/-
  The axiom audit for the JetStream invariants.

  Six results are registered: four consumer results (well-formedness,
  explicit settlement, cumulative settlement, redelivery refresh), the
  fetch receive transition's batch bound, and the delivery engine's
  pending-set invariant with exact-settlement floor advance.  Each is a claim
  about this repository's own model, held by the audit command from
  `Nats.Connection.Invariants` to `{propext, Classical.choice, Quot.sound}`.
-/
import Nats.Connection.Invariants
import Nats.JetStream.Consumer
import Nats.JetStream.Invariants.ConsumerWellFormed
import Nats.JetStream.Invariants.ConsumerAck
import Nats.JetStream.Invariants.ConsumerRedelivery
import Nats.JetStream.Invariants.FetchReceive
import Nats.JetStream.Invariants.Delivery

namespace Nats.JetStream.Invariants

#assert_core_axioms
  Nats.JetStream.Invariants.Consumer.step_preserves_wellFormed
  Nats.JetStream.Invariants.Consumer.explicit_ack_membership_iff
  Nats.JetStream.Invariants.Consumer.all_ack_membership_iff
  Nats.JetStream.Invariants.Consumer.redelivery_replaces_one_pending_record
  Nats.JetStream.Invariants.FetchReceive.step_preserves_batchBound
  Nats.JetStream.Invariants.Delivery.step_preserves_delivery_invariant_and_exact_settlements_advance_floor

end Nats.JetStream.Invariants
