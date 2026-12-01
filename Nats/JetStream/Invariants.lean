/-
  The axiom audit for the JetStream invariants.

  The consumer state machine's invariants and acknowledgement-settlement
  claims, and the receive transition's batch bound, are claims about this
  repository's own model, so each must rest on nothing but Lean's core axioms:
  `propext`, `Classical.choice` and `Quot.sound`.  The audit command comes from
  `Nats.Connection.Invariants`, and `Nats.lean` imports this module, so a core
  build runs it and reports every theorem's complete axiom set.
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
