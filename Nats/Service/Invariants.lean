/-
  The axiom audit for the service handler model.

  `Nats.Service.Handler.response_satisfies_contract` is a claim about this
  repository's own handler vocabulary, so it must rest on nothing but Lean's
  core axioms: `propext`, `Classical.choice` and `Quot.sound`.  The audit
  command comes from `Nats.Connection.Invariants`, and `Nats.lean` imports this
  module, so a core build runs it and reports the theorem's complete axiom set.
-/
import Nats.Connection.Invariants
import Nats.Service.Handler
import Nats.Service.Session

namespace Nats.Service.Invariants

#assert_core_axioms
  Nats.Service.Handler.response_satisfies_contract

/-! ## Session

`Nats.Service.Session.request_adds_one_pending` is a claim about the responder
session's transition, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.request_adds_one_pending

/-! `Nats.Service.Session.complete_emits_exactly_once` is the completion
claim: a pending request's first completion emits its stored response exactly
once, and the repeat emits none, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.complete_emits_exactly_once

/-! `Nats.Service.Session.pending_response_satisfies_contract` is the contract
claim on the responder side: the response a pending request will emit stands in
that request's own handler's relation to the payload the record stores, audited
under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.pending_response_satisfies_contract

/-! `Nats.Service.Session.request_without_reply_has_no_response` is the response
existence claim: a request that names no reply subject emits no publish effect,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.request_without_reply_has_no_response

/-! `Nats.Service.Session.interleaved_completions_do_not_cross_talk` is the
correlation claim: completing two distinct pending requests one after the other
publishes each entry's own stored reply subject and response, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.interleaved_completions_do_not_cross_talk

/-! `Nats.Service.Session.drain_waits_for_outstanding` is the drain claim: a
drain from the open phase with a request still pending moves the session to
`draining`, keeps that pending list, and emits no effect, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.drain_waits_for_outstanding

/-! `Nats.Service.Session.drain_closes_after_last_completion` is the drain
completion claim: completing the last pending request while draining publishes
that request's response before the terminal close and moves the session to
`closed`, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.drain_closes_after_last_completion

/-! `Nats.Service.Session.close_refuses_while_pending` is the close claim: an
explicit close while an accepted request is still pending is refused as
`outstanding`, emits nothing, and leaves the state untouched, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.close_refuses_while_pending

/-! `Nats.Service.Session.close_completes_when_empty` is the close completion
claim: an explicit close of an open session with nothing pending moves it to
`closed`, emits exactly the one terminal `closed` effect, and reports no
refusal, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.close_completes_when_empty

/-! `Nats.Service.Session.nonopen_refuses_new_request` is the lifecycle fence
claim: a request arriving while the session is not `open` publishes nothing and
is refused as `phase`, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.nonopen_refuses_new_request

end Nats.Service.Invariants
