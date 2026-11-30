/-
  The axiom audit for the service handler model.

  `Nats.Service.Handler.answer_satisfies_contract` is a claim about this
  repository's own handler vocabulary, so it must rest on nothing but Lean's
  core axioms: `propext`, `Classical.choice` and `Quot.sound`.  The audit
  command comes from `Nats.Connection.Invariants`, and `Nats.lean` imports this
  module, so a core build runs it and reports the theorem's complete axiom set.
-/
import Nats.Connection.Invariants
import Nats.Service.Handler
import Nats.Service.Session
import Nats.Subject.CoverNormalFormEqOfSameLanguage

namespace Nats.Service.Invariants

#assert_core_axioms
  Nats.Service.Handler.answer_satisfies_contract

#assert_core_axioms
  Nats.Service.Wildcard.Handler.responses_satisfy_contract

#assert_core_axioms
  Nats.Service.Wildcard.echoHandler_echoes

#assert_core_axioms
  Nats.Service.Wildcard.Service.handlersFor_sound

#assert_core_axioms
  Nats.Service.Wildcard.Service.handlersFor_complete

/-! ## Session

`Nats.Service.Session.request_adds_one_pending` is a claim about the responder
session's transition: an accepted request stores one pending entry and reports
that exact entry as the input's scheduled request, audited under the same core
axioms. -/

#assert_core_axioms
  Nats.Service.Session.request_adds_one_pending

/-! `Nats.Service.Wildcard.Session.request_adds_one_pending` is the wildcard
session's acceptance claim: a permitted fresh request accepted by a member
handler stores one pending entry, records the id, and emits nothing, audited
under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.request_adds_one_pending

/-! `Nats.Service.Session.completionPublishes` is the completion projection
claim: a completion publishes the supplied response — its optional header block
and bytes — once on the pending entry's own reply subject, or nothing when it
carries `none`, and removes that entry, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.completionPublishes

/-! `Nats.Service.Session.complete_emits_exactly_once` is the completion
claim: a pending request's first completion publishes the supplied answer
exactly once, and the repeat publishes nothing, audited under the same core
axioms. -/

#assert_core_axioms
  Nats.Service.Session.complete_emits_exactly_once

/-! `Nats.Service.Wildcard.Session.complete_emits_all_replies` is the wildcard
session's completion claim: completing a pending entry emits its stored
completion effects, with the closing effect appended exactly when the draining
phase's last entry completes, and a repeat emits nothing, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.complete_emits_all_replies

/-! `Nats.Service.Wildcard.Session.completionPublishes` is the wildcard
completion projection claim: completion projects the exact proof-bearing
response list — every header block and its bytes — to the stored reply, with a
replyless entry publishing nothing, and removes the selected pending entry,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.completionPublishes

/-! `Nats.Service.Session.completeWith_publishes` is the contract claim on the
responder side: completing a pending request with the handler's `Answer`
publishes exactly that answer's response — its optional header block and bytes —
on that same entry's reply subject, that response stands in that entry's own
contract relation to its stored payload, and the entry is consumed, audited
under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.completeWith_publishes

/-! `Nats.Service.Session.no_answer_completion_publishes_nothing` is the
no-answer claim: a completion carrying `none` publishes nothing and still
releases the pending entry, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.no_answer_completion_publishes_nothing

/-! `Nats.Service.Wildcard.Session.pending_response_satisfies_contract` is the
wildcard pending entry's contract claim: its full response list — each
response's header block and bytes — stands in its handler's relation for the
stored reply subject, request subject and request payload; the inbound request
header block is handler context used to produce the response, not an operand
of the relation, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.pending_response_satisfies_contract

/-! `Nats.Service.Session.request_without_reply_has_no_response` is the response
existence claim: a request that names no reply subject emits no publish effect,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.request_without_reply_has_no_response

/-! `Nats.Service.Wildcard.Session.replyless_request_is_accepted_and_handled` is
the wildcard session's reply-less acceptance claim: a permitted reply-less
request is accepted without refusal and completes as one handled notification,
with no publishes, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.replyless_request_is_accepted_and_handled

/-! `Nats.Service.Session.interleaved_completions_do_not_cross_talk` is the
correlation claim: completing two distinct pending requests one after the other
publishes each entry's own stored reply subject and response, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.interleaved_completions_do_not_cross_talk

/-! `Nats.Service.Wildcard.Session.interleaved_completions_do_not_cross_talk` is
the wildcard session's correlation claim: two distinct completions one after the
other each emit their own stored completion effects, the second closing the
session exactly when it empties a draining pending list, audited under the same
core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.interleaved_completions_do_not_cross_talk

/-! `Nats.Service.Session.drain_waits_for_outstanding` is the drain claim: a
drain from the open phase with a request still pending moves the session to
`draining`, keeps that pending list, and emits no effect, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.drain_waits_for_outstanding

/-! `Nats.Service.Wildcard.Session.drain_waits_for_outstanding` is the wildcard
session's drain claim: a drain from the open phase with a request still pending
moves the session to `draining`, keeps that pending list, and emits no effect,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.drain_waits_for_outstanding

/-! `Nats.Service.Session.drain_closes_after_last_completion` is the drain
completion claim: completing the last pending request while draining publishes
the supplied response's header block and bytes before the terminal close and
moves the session to `closed`, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.drain_closes_after_last_completion

/-! `Nats.Service.Wildcard.Session.drain_closes_after_last_completion` is the
wildcard session's drain-completion claim: completing the last pending request
while draining emits that request's completion effects before the terminal
close and moves the session to `closed`, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.drain_closes_after_last_completion

/-! `Nats.Service.Session.close_refuses_while_pending` is the close claim: an
explicit close while an accepted request is still pending is refused as
`outstanding`, emits nothing, and leaves the state untouched, audited under the
same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.close_refuses_while_pending

/-! `Nats.Service.Wildcard.Session.close_refuses_while_pending` is the wildcard
session's close claim: an explicit close while an accepted request is still
pending is refused as `outstanding`, emits nothing, and leaves the state
untouched, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.close_refuses_while_pending

/-! `Nats.Service.Session.close_completes_when_empty` is the close completion
claim: an explicit close of an open session with nothing pending moves it to
`closed`, emits exactly the one terminal `closed` effect, and reports no
refusal, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.close_completes_when_empty

/-! `Nats.Service.Wildcard.Session.close_completes_when_empty` is the wildcard
session's close completion claim: an explicit close of an open session with
nothing pending moves it to `closed`, emits exactly the one terminal `closed`
effect, and reports no refusal, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.close_completes_when_empty

/-! `Nats.Service.Session.nonopen_refuses_new_request` is the lifecycle fence
claim: a request arriving while the session is not `open` publishes nothing and
is refused as `phase`, audited under the same core axioms. -/

#assert_core_axioms
  Nats.Service.Session.nonopen_refuses_new_request

/-! `Nats.Service.Wildcard.Session.nonopen_refuses_new_request` is the wildcard
session's lifecycle fence claim: a request arriving while the session is not
`open` emits nothing and is refused as `phase`, audited under the same core
axioms. -/

#assert_core_axioms
  Nats.Service.Wildcard.Session.nonopen_refuses_new_request

/-! `Nats.subjectPatternsOverlap_iff` is the overlap claim: two
subscription-valid token patterns overlap exactly when some nonempty subject of
valid tokens is accepted by the token matcher for both, audited under the same
core axioms. -/

#assert_core_axioms
  Nats.subjectPatternsOverlap_iff

/-! `Nats.moreSpecific_irrefl` is the specificity irreflexivity claim: a
subscription pattern is never more specific than itself for the same subject,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.moreSpecific_irrefl

/-! `Nats.moreSpecific_trans` is the specificity transitivity claim: if one
pattern is more specific than a second and the second than a third for the same
subject, the first is more specific than the third, audited under the same core
axioms. -/

#assert_core_axioms
  Nats.moreSpecific_trans

/-! `Nats.moreSpecific_total` is the specificity totality claim: two patterns
matching one subject are the same, or one is more specific than the other,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.moreSpecific_total

/-! `Nats.exactPattern_moreSpecific_than_other` is the exact-pattern strictness
claim: the exact subject outranks any non-identical pattern that matches it,
audited under the same core axioms. -/

#assert_core_axioms
  Nats.exactPattern_moreSpecific_than_other

/-! The token/string round trip: joining valid subscription tokens with periods
and splitting the result recovers the exact token list, audited under the same
core axioms. -/

#assert_core_axioms
  Nats.splitTokens_joinTokens_of_valid

/-! The wildcard-cover theorems, audited under the same core axioms: fusion
preserves sortedness on a valid disjoint cover, a sorted cover's fusable pair is
detected by one-step fusion, each covered interest lies inside one member of an
equal fusion-normal cover, and two covers of one language share a normal form. -/

#assert_core_axioms
  Nats.coverFuseAll_sorted

#assert_core_axioms
  Nats.coverSorted_fuse_detected

#assert_core_axioms
  Nats.interest_contains_pattern_of_cover

#assert_core_axioms
  Nats.coverNormalForm_eq_of_same_language

end Nats.Service.Invariants
