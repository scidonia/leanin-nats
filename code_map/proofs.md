# Proof map

Each invariant identifier resolves here to the declaration that carries it, the module
it lives in, and whether a concrete witness instantiates it. The identifiers are the
ones `README.md` and `docs/architecture.md` cite; the declarations are the ones the
axiom gate audits.

Four outcomes appear below:

- **Gated** — the declaration is named in one of the gate's four registrations, so
  `lake build` collects its complete axiom set and fails on anything outside the
  allowlist (see [The axiom gate](#the-axiom-gate-c20)).
- **Witness** — an `example` in the same source file instantiates the theorem's
  hypotheses with literal values. A witness is what shows a universal statement is not
  vacuous.
- **Deferred witness** — the theorem is proved and gated, but no concrete `example`
  instantiates it. The statement stands for every input it quantifies over; only its
  non-vacuity rests on the checks that exercise the same path.
- **Absent theorem** — no declaration is in the tree, so there is no gate record either.
  The identifier is an open support criterion, not a proved result.

`C1`–`C9` are behavioural requirements, with `C8` structural, and `C21`–`C25` are
documentation and suite-structure requirements; their evidence is the code and checks
in the [module map](modules.md), not theorems. `C10` is this directory.

## Wire results (C11–C14, C32)

| id | declarations | witness |
| --- | --- | --- |
| C11 | `Wire.pub_encoding_accounts_for_payload` (`Nats/Connection/Invariants/Wire.lean:78`), `Wire.pub_payload_block` (`:85`) | 2 examples, `:96`, `:103` |
| C12 | `Wire.hpub_encoding_accounts_for_header_and_payload` (`:125`), `Wire.hpub_header_block` (`:140`), `Wire.hpub_payload_block` (`:153`) | 3 examples, `:132`, `:170`, `:183` |
| C13 | `Wire.lineEnd?_go_bound` (`:198`), `Wire.lineEnd?_read_bound` (`:214`), `Wire.crlfAt_read_bound` (`:221`), `Wire.takeBody_slice_bounds` (`:227`), `Wire.decode_header_slice_bound` (`:243`), `Wire.decode_body_slice_bounds` (`:251`), `Wire.hmsg_body_cuts_in_bounds` (`:262`) | 7 examples, `:548-588` |
| C14 | `Wire.msg_frame_no_reply_decodes` (`:786`), `Wire.msg_frame_with_reply_decodes` (`:819`), `Wire.hmsg_frame_no_reply_decodes` (`:859`), `Wire.hmsg_frame_with_reply_decodes` (`:910`), `Wire.ping_frame_decodes` (`:959`), `Wire.pong_frame_decodes` (`:973`), `Wire.ok_frame_decodes` (`:988`), `Wire.info_frame_decodes` (`:1006`), `Wire.err_frame_decodes` (`:1030`) | 9 examples, `:1056-1190` |
| C32 | `Wire.decode_success_strictly_consumes` (`:324`) | 1 example, `:1198` |

Every one of those 22 declarations is gated (`Nats/Connection/Invariants.lean:77-99`).
C11 and C12 compare `encode` against the bundle's own renderers, `renderPub` (`:73`)
and `renderHpub` (`:120`), so the comparison is not the encoder against itself. C14's
theorems take the header grammar as hypotheses — `HeaderShape` (`:637`) and `BodyLine`
(`:768`) — because the core library has no `String.splitOn` lemmas; the witnesses
discharge those hypotheses from literal frames, and the byte checks cover the same
shapes independently (`NatsTest/Wire.lean:97-211`).

## Machine results (C15–C19)

All declarations are in `Nats/Connection/Invariants/Machine.lean`. The 28 names in the
gate's machine block (`Nats/Connection/Invariants.lean:103-131`) cover these results
except the C19 refusal theorems listed in its row, which are not separately registered.

| id | declarations | witness |
| --- | --- | --- |
| C15 | `publish_body_within_limit` (`:372`), `publish_step_within_limit` (`:384`) | 2 examples, `:402`, `:412` |
| C16 | `complaint_fatal_terminal` (`:1540`), `err_step_noSend` (`:1548`), `terminal_no_send` (`:1663`), `fatal_err_no_later_send` (`:1679`), `feed_outcome_accounted` (`:1693`) | 3 of 3: `:1753`, `:1761`, `:1770` |
| C17 | `deliver_names_live_sid` (`:1287`), `frame_step_deliver_live` (`:1349`) | 2 examples, `:1360`, `:1370` |
| C18 | `flush_ok` (`:612`), `flush_queue_ok` (`:1209`), `pong_settles_head` (`:812`), `acknowledged_ack_is_head` (`:830`), `step_ack_only_pong` (`:1435`), `step_ack_is_head` (`:1443`), `frame_step_ack` (`:1460`), `step_frame_queue` (`:968`), `stepAll_queue` (`:1003`), `feed_queue` (`:1016`) | 9 examples, `:1470-1536` |
| C19 | `publish_ok_phase` (`:345`), `subscribe_ok_phase` (`:501`), `unsubscribe_ok_phase` (`:593`), `flush_ok_phase` (`:642`), `close_ok_phase` (`:695`), `command_step_connected` (`:1882`), `step_terminal` (`:712`), `feed_terminal` (`:720`), `terminal_step` (`:1604`), plus the refusal theorems `publish_*` (`:318-343`), `subscribe_*` (`:476-499`), `unsubscribe_*` (`:568-591`), `flush_*` (`:621-640`), `close_*` (`:679-692`) | 28 examples, `:1899-2040` |

C16's `feed_outcome_accounted` is proved and gated, and its statement is the machine's
answer to a splitter report: a feed outcome is either the frames' effects and phase, or
those effects followed by one `closed` with a cause, with a terminal state
(`:1693-1745`). The link from a decoder error to that branch is C34's, in
`Nats.Connection`; the module states that boundary at `:17-26`. The third example
(`:1770`) is the malformed-read witness: it takes `PING\r\nBOGUS\r\n`, obtains that
read's `DecodeTrace` and refined `feed` outcome from `feed_refines_decoded_frames`, and
applies `feed_outcome_accounted` (`:1863`) to show the outcome's effects are the ping's
effects followed by exactly one close. The two earlier examples cover a fatal `-ERR`
followed by a frame.

## The axiom gate (C20)

`Nats/Connection/Invariants.lean` defines one command and invokes it over four explicit
lists. The mechanism, in `#assert_core_axioms` (`:40-73`):

1. The allowlist is `#[propext, Classical.choice, Quot.sound]` (`:41`); in the source
   each name is a Lean name literal with the double-backtick quoting dropped here.
2. For each name, `realizeGlobalConstNoOverloadWithInfo` resolves it and
   `Environment.find?` looks the declaration up. A name that does not resolve is a
   failure (`:43-48`).
3. The declaration must be a theorem — `.thmInfo`, not a `def` that would silently
   audit `[]` — and its type must be a proposition, checked with `Meta.isProp`
   (`:49-58`).
4. `Lean.collectAxioms` returns the theorem's complete axiom set, which is the kernel's
   own record rather than the text `#print axioms` would print. The set is rendered,
   including `[]` when empty, and every name outside the allowlist is collected
   (`:59-70`).
5. One line per theorem is logged as a pass or a failure; any failure raises
   `throwError`, so the module — and therefore `lake build` — fails (`:61-73`).

Because it is an elaborator command, it runs when the module is elaborated, and
`Nats.lean:14` imports the module, so the default library build cannot skip it. A gate
that no default target imported would be inert; this one is in the default target. The
command takes names, not a module, so each audited theorem is listed explicitly in one
of the four blocks; there is no module-wide sweep.

The registrations:

| block | names | line range |
| --- | --- | --- |
| wire results, C11–C14 and C32 | 22 | `Nats/Connection/Invariants.lean:77-99` |
| machine results, C15–C19 | 28 | `:103-131` |
| replacement results, C26–C30 | 6 | `:135-141` |
| the refinement result, C34 | 1 | `:145-146` |

That is 57 audited theorem names. The gate is the evidence for C20: a theorem resting
on `sorryAx` or on any other axiom cannot pass, and the report makes each theorem's
actual set visible rather than leaving a silent pass. What the gate does not do is
establish a statement's meaning; a clean audit says which axioms the theorem used, not
that its statement is the property a reader wants.

C35 and C36 have no declaration and therefore no gate record. The two parser
evaluations they name — the JWT payload's ordered members and the fixed
`{"max_payload":8}` object — are the ones whose absence leaves C26 and C30 without
concrete witnesses.

## Replacement results and the suite (C26–C31)

| id | declaration | witness |
| --- | --- | --- |
| C26 | `Nats.Auth.jwtAuth_success_binds_payload_subject` (`Nats/Auth.lean:465`) | Deferred: theorem proved and gated; the concrete fixture evaluation is blocked on the JWT member reader |
| C27 | `Nats.Auth.decodeSeed_bad_crc_names_checksum` (`Nats/Auth.lean:532`), over `userSeedBytesWithBadCrc` (`:516`) | Present: `NatsTest/Auth.lean:333`, applying the theorem to the `seedBadChecksum` fixture |
| C28 | `Machine.recoverable_err_step_reports_exact_text` (`Nats/Connection/Invariants/Machine.lean:1577`) | 2 examples, `:1588`, `:1595` |
| C29 | `Machine.msg_step_delivery_names_frame_sid` (`:1388`), `Machine.hmsg_step_delivery_names_frame_sid` (`:1401`) | 2 examples, `:1415`, `:1423` |
| C30 | `Machine.later_info_replaces_carried_max_payload` (`:432`) | Deferred: theorem proved and gated; the concrete INFO parse is blocked on the same reader |
| C31 | no theorem: the suite's shape | `closeIsImmediateWhenIdleAndDrainsUntilTheLastFlushIsAcknowledged` (`NatsTest/Connection.lean:844`) is the retired journey check, now ordinary |

The six theorems are gated (`Nats/Connection/Invariants.lean:135-141`). C26 and C30 are
universally quantified and proved — `jwtAuth` success always binds the payload subject,
and a later `INFO` always replaces the carried limit — but the tree contains no example
instantiating either with the fixture bytes, because evaluating `jwtSubject` and
`Nats.Info.parse` on those literals needs the fixed member results C35/C36 name. The
concrete evidence for those two paths is the check suite:
`readsPayloadSubject` (`NatsTest/Auth.lean:356`) and
`jwtFieldsUsePayloadSubject` (`:493`) for the JWT subject,
`aLaterGreetingReplacesTheEnforcedPayloadLimit` (`NatsTest/Connection.lean:398`) for the
later `INFO`.

C31's other half is structural: the three separate sample-assertion modules are gone,
and `NatsTest.lean:9-13` imports the harness and four check modules — INFO, wire,
auth, connection — so no fifth check module remains to be registered.

## Splitter and refinement (C32–C34)

| id | declaration | status |
| --- | --- | --- |
| C32 | `Wire.decode_success_strictly_consumes` (`Nats/Connection/Invariants/Wire.lean:324`), gated | witness at `:1198`: a `PING` frame plus one stray byte leaves a strictly smaller remainder |
| C33 | `takeFrames` (`Nats/Connection.lean:502-509`) | structural: a private total definition whose recursion is measured by `buf.size`, discharged with C32 (`:508-509`); no proposition to witness, and its behaviour is covered by the connection checks |
| C34 | `Nats.Connection.feed_refines_decoded_frames` (`Nats/Connection.lean:778`), gated | 4 examples, `:910` (the trace), `:923` (the malformed feed), `:941` (the failure suffix), `:952` (an unfinished frame kept as the buffer) |

C34 is stated over `DecodeTrace` (`Nats/Connection.lean:654`), a three-constructor
relation: stop on an incomplete frame, stop on a malformed one, or take a frame and
continue. That is how a statement names the splitter's frames without naming the
private definition; `takeFrames_trace` (`:678`) connects the definition to the relation.
The theorem quantifies over arbitrary bytes and requires only that the connection is not
already terminal, and its malformed branch says the appended failure effects contain no
`Send` (`:778-830`).

C35 and C36 are open support criteria, not proved results: neither has a declaration or
a gate record. Both are fixed-input parser evaluations, not universal claims:
`Nats.Info.members` on the JWT fixture payload (`Nats/Info.lean:366`), and
`Nats.Info.parse` on `{"max_payload":8}` (`:407`). No theorem, example or gate record
names either.
