/-
  The axiom audit for the invariant bundles.

  Every theorem in `Nats.Connection.Invariants.Wire`,
  `Nats.Connection.Invariants.Machine` and
  `Nats.Connection.Invariants.InfoWitness` is a claim about this repository's
  own code, so each one must rest on nothing but Lean's core axioms: `propext`,
  `Classical.choice` and `Quot.sound`.  `sorryAx` and any other axiom would make
  the theorem say less than it appears to, so the audit fails compilation when it
  finds one.

  The command below collects each named theorem's complete axiom set with
  `Lean.collectAxioms` — the kernel's own record, not the text of `#print
  axioms` — prints it, and reports the theorem as passing or failing.  It
  requires the name to be a theorem (a `def` would silently audit `[]`) and its
  type to be a proposition.  Because it is a command, it runs when this module is
  elaborated; `Nats.lean` imports this module, so `lake build` runs it.

  The audit is not a proof: it says which axioms a theorem used, and a theorem
  whose audit is clean is established only as far as its statement goes.  Two
  claims that need the splitter's own frames are audited here too:
  `Wire.decode_success_strictly_consumes` bounds the bytes a successful decode
  leaves behind, and `Nats.Connection.feed_refines_decoded_frames` proves that
  `feed` applies exactly a decoding trace's frames, so a decoder error reaches
  `feed`'s failure branch after the frames before it.  The splitter stays
  private, so a statement names its frames through
  `Nats.Connection.DecodeTrace` rather than through the splitter itself.
-/
import Lean
import Nats.Connection.Invariants.Wire
import Nats.Connection.Invariants.Machine
import Nats.Connection.Invariants.InfoWitness
import Nats.Connection.Invariants.OwnFrame
import Nats.Connection.Invariants.Rebase
import Nats.Connection.Invariants.DecodeSliceMsgOwnership
import Nats.Connection.Invariants.DecodeSliceHMsgOwnership
import Nats.Connection.Invariants.HeaderViewOwnership
import Nats.Connection.Invariants.DeliveryOwnership

namespace Nats.Connection.Invariants

open Lean Elab Command

/-- `#assert_core_axioms foo bar …` audits the named theorems: each must be a
theorem with a proposition as its type, and its complete axiom set must be
contained in `{propext, Classical.choice, Quot.sound}`.  One line per theorem is
printed, passing or failing, and compilation fails if any theorem fails. -/
elab "#assert_core_axioms " ids:ident* : command => do
  let allowed : Array Name := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut failures : Array Name := #[]
  for id in ids do
    let name ← liftCoreM <| realizeGlobalConstNoOverloadWithInfo id
    match (← getEnv).find? name with
    | none =>
      logError m!"axiom audit {name}: no such declaration — FAIL"
      failures := failures.push name
    | some info =>
      match info with
      | .thmInfo info =>
        let isPropType ← liftTermElabM <| Meta.isProp info.type
        if !isPropType then
          logError m!"axiom audit {name}: declaration type is not a proposition — FAIL"
          failures := failures.push name
        else
          let axioms ← liftCoreM <| collectAxioms name
          let outside := axioms.filter (fun ax => !allowed.contains ax)
          let rendered :=
            if axioms.isEmpty then "[]"
            else "[" ++ String.intercalate ", " (axioms.toList.map toString) ++ "]"
          if outside.isEmpty then
            logInfo m!"axiom audit {name}: axioms {rendered} — pass"
          else
            let bad := String.intercalate ", " (outside.toList.map toString)
            logError m!"axiom audit {name}: axioms {rendered} — FAIL (outside the allowlist: {bad})"
            failures := failures.push name
      | _ =>
        logError m!"axiom audit {name}: not a theorem — FAIL"
        failures := failures.push name
  unless failures.isEmpty do
    throwError "axiom audit failed for {failures.size} theorem(s): \
      {String.intercalate ", " (failures.toList.map toString)}"

/-! ## Wire invariants (C11–C14, C32) -/

#assert_core_axioms
  Wire.pub_encoding_accounts_for_payload
  Wire.pub_payload_block
  Wire.hpub_encoding_accounts_for_header_and_payload
  Wire.hpub_header_block
  Wire.hpub_payload_block
  Wire.lineEnd?_go_bound
  Wire.lineEnd?_read_bound
  Wire.crlfAt_read_bound
  Wire.takeBody_slice_bounds
  Wire.decode_header_slice_bound
  Wire.decode_body_slice_bounds
  Wire.hmsg_body_cuts_in_bounds
  Wire.msg_frame_no_reply_decodes
  Wire.msg_frame_with_reply_decodes
  Wire.hmsg_frame_no_reply_decodes
  Wire.hmsg_frame_with_reply_decodes
  Wire.ping_frame_decodes
  Wire.pong_frame_decodes
  Wire.ok_frame_decodes
  Wire.info_frame_decodes
  Wire.err_frame_decodes
  Wire.decode_success_strictly_consumes
  Wire.decodeSlice_refines_decode

/-! ## Machine invariants (C15–C19) -/

#assert_core_axioms
  Machine.publish_body_within_limit
  Machine.publish_step_within_limit
  Machine.publish_ok_phase
  Machine.subscribe_ok_phase
  Machine.unsubscribe_ok_phase
  Machine.flush_ok_phase
  Machine.close_ok_phase
  Machine.command_step_connected
  Machine.err_step_noSend
  Machine.complaint_fatal_terminal
  Machine.terminal_step
  Machine.terminal_no_send
  Machine.fatal_err_no_later_send
  Machine.feed_outcome_accounted
  Machine.deliver_names_live_sid
  Machine.frame_step_deliver_live
  Machine.flush_ok
  Machine.flush_queue_ok
  Machine.pong_settles_head
  Machine.acknowledged_ack_is_head
  Machine.step_ack_only_pong
  Machine.step_ack_is_head
  Machine.frame_step_ack
  Machine.step_frame_queue
  Machine.stepAll_queue
  Machine.feed_queue
  Machine.step_terminal
  Machine.feed_terminal

/-! ## Header-bearing publish (C4) -/

#assert_core_axioms
  Machine.publish_hpub_ok_phase
  Machine.publish_hpub_connected_unlimited
  Machine.publish_hpub_connected_within_limit
  Machine.publish_hpub_unadvertised_headers
  Machine.publish_hpub_oversize
  Machine.publish_hpub_invalid_header
  Machine.publish_hpub_step_within_limit
  Machine.publish_with_headers_state_eq

/-! ## Carrier TLS at the handshake

A server's demand for TLS is met through the transport's verified carrier, not
by the machine, so these rows cover the revised handshake proofs and the
statements that pin acceptance to the carrier's fact. -/

#assert_core_axioms
  Machine.handshake_noAck
  Machine.handshake_state
  Machine.handshake_noDeliver
  Machine.handshake_tls_demand_met
  Machine.handshake_tls_requires_verified_carrier
  Machine.handshake_accepts_verified_carrier

/-! ## Replacement results (C26–C30) -/

#assert_core_axioms
  Nats.Auth.jwtAuth_seeded_success_fields
  Nats.Auth.jwtAuth_bearer_success_fields
  Nats.Auth.decodeSeed_bad_crc_names_checksum
  Machine.recoverable_err_step_reports_exact_text
  Machine.msg_step_delivery_names_frame_sid
  Machine.hmsg_step_delivery_names_frame_sid
  Machine.later_info_replaces_carried_max_payload

/-! ## The fixed `INFO` object and the credentials payload (C35–C36) -/

#assert_core_axioms
  InfoWitness.info_parse_max_payload_eight
  InfoWitness.jwt_payload_members
  InfoWitness.jwt_payload_of_members

/-! ## The connection's refinement of its decoder (C34) -/

#assert_core_axioms
  Nats.Connection.feed_refines_decoded_frames

/-! ## Frame ownership -/

#assert_core_axioms
  Nats.Connection.Invariants.OwnFrame.ownFrame_copies_exact_prefix

/-! ## Rebasing fields onto a frame -/

#assert_core_axioms
  Nats.Connection.Invariants.Rebase.rebase_owner_and_frame_offsets

/-! ## Message decode ownership -/

#assert_core_axioms
  Nats.Connection.Invariants.DecodeSliceMsgOwnership.decodeSlice_msg_owner_and_suffix

/-! ## Header-bearing message decode ownership -/

#assert_core_axioms
  Nats.Connection.Invariants.DecodeSliceHMsgOwnership.decodeSlice_hmsg_owner_and_suffix

/-! ## Parsed header view ownership -/

#assert_core_axioms
  Nats.Connection.Invariants.HeaderViewOwnership.parseHeaders_views_within_raw

/-! ## Delivery preservation -/

#assert_core_axioms
  Nats.Connection.Invariants.DeliveryOwnership.deliver_emits_exact_views_after_sub_lookup

end Nats.Connection.Invariants
