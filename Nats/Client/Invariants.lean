/-
  The axiom audit for the client model's invariant bundles.

  Importing `Nats.Connection.Invariants` brings the audit command and its
  existing registrations: nothing here replaces them, so a build still reports
  every connection theorem.  This module adds the client model's own claims,
  one block per part of the model, each theorem required to rest on nothing but
  Lean's core axioms.
-/
import Nats.Connection.Invariants
import Nats.Client.Invariants.Headers
import Nats.Client.Invariants.Payload
import Nats.Client.Invariants.Subject
import Nats.Client.Invariants.Queue
import Nats.Client.Invariants.QueueOwnership
import Nats.Client.Invariants.Request
import Nats.Client.Invariants.RequestOwnership
import Nats.Client.Invariants.Session

namespace Nats.Client.Invariants

/-! ## Headers -/

#assert_core_axioms
  Headers.parseHeaders_sound_bounds
  Headers.isNoResponders_iff_status503

/-! ## Inbound payload limit -/

#assert_core_axioms
  Payload.delivered_payload_within_carried_max_payload
  Payload.oversized_payload_fails_before_effects

/-! ## Subjects and inboxes -/

#assert_core_axioms
  Subject.valid_subject_tokens_sound
  Subject.publish_subject_has_no_wildcards
  Subject.inbox_injective_counter

/-! ## Queue -/

#assert_core_axioms
  Queue.queue_length_bounded
  Nats.Client.Queue.queue_accounting_conserved
  Queue.delivered_is_fifo_subsequence
  Queue.slow_consumer_event_edge_triggered
  Queue.closed_state_no_delivery
  Queue.receive_blocked_arrival_is_counted_drop
  Queue.receive_dropOldest_atomic

/-! ## Queue ownership on the delivery path -/

#assert_core_axioms
  QueueOwnership.deliverTo_queue_retains_exact_msg

/-! ## Request settlement ownership on the delivery path -/

#assert_core_axioms
  RequestOwnership.deliverTo_request_settlement_preserves_msg

/-! ## Requests -/

#assert_core_axioms
  Request.request_settles_at_most_once
  Request.late_response_is_discarded
  Request.late_timeout_is_noop
  Request.status503_settles_noResponders
  Request.close_settles_every_pending_request
  Request.settlement_unsubscribes_inbox_once

/-! ## Session -/

#assert_core_axioms
  Session.failure_channel_exclusive
  Session.transition_failure_complete
  Session.invalid_command_has_no_effect
  Session.connect_refusal_is_typed
  Session.connect_accepts_verified_carrier
  Session.report_and_drop_preserve_phase
  Session.request_failure_is_local
  Session.drain_rejects_new_interest
  Session.drain_emits_queued_messages_and_closes_once
  Session.caller_close_is_clean
  Session.terminal_no_delivery_or_send_after_close

/-! ## Session dequeue -/

#assert_core_axioms
  Session.stepInput_dequeue_delivers_head
  Session.stepInput_dequeue_preserves_accounting
  Session.stepInput_dequeue_is_inert_when_unavailable
  Session.stepInput_dequeue_preserves_frame
  Session.run_dequeue_then_clean_close_preserves_fifo

end Nats.Client.Invariants
