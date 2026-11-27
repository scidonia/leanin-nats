import Nats.Connection.Invariants.Wire
import Nats.Connection.Invariants.Rebase

namespace Nats.Connection.Invariants.DecodeSliceHMsgOwnership

open Nats.Wire
open Nats.Connection.Invariants.Wire
open Nats.Connection.Invariants.Rebase

/-! ## Frame arithmetic

The decoder copies a completed header-bearing message's whole frame once and
hands every field out as a range of that copy.  A range of a range composes, a
copied frame is as large as the frame, and moving a field onto the copy changes
only its backing array and its offsets. -/

/-- A range of a range is the range between the two composed offsets. -/
private theorem viewRange_viewRange (s : View) (a b c d : Nat)
    (hab : a ≤ b) (hb : b ≤ s.size) (hcd : c ≤ d) (hd : d ≤ b - a) :
    viewRange (viewRange s a b) c d = viewRange s (a + c) (a + d) := by
  have hstart : (viewRange s a b).start = s.start + a :=
    viewRange_start_of_le s a b hab hb
  have hsize : (viewRange s a b).size = b - a := by
    rw [viewRange_size, Nat.min_eq_left hb,
      Nat.min_eq_left (Nat.le_trans hab hb)]
  have harr : (viewRange s a b).byteArray = s.byteArray := viewRange_byteArray s a b
  show (viewRange s a b).byteArray.toByteSlice
      ((viewRange s a b).start + min c (viewRange s a b).size)
      ((viewRange s a b).start + min d (viewRange s a b).size)
    = s.byteArray.toByteSlice (s.start + min (a + c) s.size)
        (s.start + min (a + d) s.size)
  rw [harr, hstart, hsize]
  rw [Nat.min_eq_left (Nat.le_trans hcd hd), Nat.min_eq_left hd]
  rw [Nat.min_eq_left (by omega : a + c ≤ s.size),
    Nat.min_eq_left (by omega : a + d ≤ s.size)]
  rw [show (s.start + a) + c = s.start + (a + c) by omega,
    show (s.start + a) + d = s.start + (a + d) by omega]

/-- A frame copy out of a read holds exactly the frame's bytes. -/
private theorem ownFrame_size {s : View} {frameSize : Nat}
    (hframe : frameSize ≤ s.size) :
    (ownFrame s frameSize).size = frameSize := by
  unfold ownFrame
  rw [toByteArray_size, viewRange_size, Nat.min_eq_left hframe,
    Nat.min_eq_left (Nat.zero_le _), Nat.sub_zero]

/-- Moving a field that lies inside the frame onto the frame's copy leaves it a
view of the copy, ordered, and inside the copy's bounds. -/
private theorem rebase_field_facts {s v : View} {frameSize : Nat}
    (hframe : frameSize ≤ s.size)
    (hs : s.start ≤ v.start) (hstop : v.stop ≤ s.start + frameSize)
    (hownerSize : (ownFrame s frameSize).size = frameSize) :
    (rebase (ownFrame s frameSize) s v).byteArray = ownFrame s frameSize ∧
      (rebase (ownFrame s frameSize) s v).start ≤
        (rebase (ownFrame s frameSize) s v).stop ∧
      (rebase (ownFrame s frameSize) s v).stop ≤ frameSize := by
  obtain ⟨hback, hstart, hstop'⟩ :=
    rebase_owner_and_frame_offsets (ownFrame s frameSize) s v frameSize hframe
      hownerSize hs hstop
  refine ⟨hback, ?_, ?_⟩
  · rw [hstart, hstop']
    have := ByteSlice.start_le_stop v
    omega
  · rw [hstop']
    omega

/-- A body taken by `takeBodyView` is the view's leading `n` bytes. -/
private theorem takeBodyView_body {s : View} {n : Nat} {body : View}
    {rest : {r : View // r.size < s.size}}
    (h : takeBodyView s n = .ok (some (body, rest))) :
    body = viewRange s 0 n := by
  unfold takeBodyView at h
  split at h
  · simp at h
  · split at h
    · simp at h
    · simp only [Except.ok.injEq, Option.some.injEq, Prod.mk.injEq] at h
      exact h.1.symm

/-- The suffix view after an in-bounds header line starts where the line ends. -/
private theorem restView_start {s : View} {eol : Nat} (hbound : eol + 2 ≤ s.size) :
    (viewRange s (eol + 2) s.size).start = s.start + (eol + 2) :=
  viewRange_start_of_le s (eol + 2) s.size (by omega) (by omega)

/-- The header line of an in-bounds line scan starts with the read. -/
private theorem lineView_start {s : View} {eol : Nat} (hbound : eol + 2 ≤ s.size) :
    (viewRange s 0 eol).start = s.start := by
  rw [viewRange_start_of_le s 0 eol (by omega) (by omega)]
  omega

/-- The header line of an in-bounds line scan ends at the line's terminator. -/
private theorem lineView_stop {s : View} {eol : Nat} (hbound : eol + 2 ≤ s.size) :
    (viewRange s 0 eol).stop = s.start + eol :=
  viewRange_stop_of_le s 0 eol (by omega) (by omega)

/-- The frame a decoded `HMSG` consumed is the header line, its terminator, the
declared body and the body's terminator: the read minus the suffix. -/
private theorem frameSize_of_suffix {s : View} {eol n : Nat} {tail : View}
    (heol : eol + 2 ≤ s.size)
    (htail : tail = viewRange (viewRange s (eol + 2) s.size) (n + 2)
      (viewRange s (eol + 2) s.size).size)
    (hbound : n + 2 ≤ (viewRange s (eol + 2) s.size).size) :
    s.size - tail.size = eol + 2 + n + 2 := by
  have hsizeV : (viewRange s (eol + 2) s.size).size = s.size - (eol + 2) := by
    rw [viewRange_size, Nat.min_self, Nat.min_eq_left heol]
  have hb : n + 2 ≤ s.size - (eol + 2) := by
    rw [← hsizeV]
    exact hbound
  rw [htail, viewRange_size, Nat.min_self, Nat.min_eq_left hbound, hsizeV]
  omega

/-- A decoded `HMSG` whose fields all lie in the frame the decoder copied, and
whose suffix is the read after that frame, owns exactly that frame: every field
is a view of the copy, ordered, and inside it. -/
private theorem hmsg_fields_owned {s : View} {eol total headerSize : Nat}
    {rest body : View}
    (heol : eol + 2 ≤ s.size)
    (htotal : total + 2 ≤ (viewRange s (eol + 2) s.size).size)
    (hrest : rest = viewRange (viewRange s (eol + 2) s.size) (total + 2)
      (viewRange s (eol + 2) s.size).size)
    (hbody : body = viewRange (viewRange s (eol + 2) s.size) 0 total)
    (hheaderSize : headerSize ≤ total)
    {subj sid : View} {reply : Option View} {hdr pay : View}
    (hsubj : s.start ≤ subj.start) (hsubjStop : subj.stop ≤ s.start + eol)
    (hsid : s.start ≤ sid.start) (hsidStop : sid.stop ≤ s.start + eol)
    (hreplyStart : ∀ r, reply = some r → s.start ≤ r.start)
    (hreplyStop : ∀ r, reply = some r → r.stop ≤ s.start + eol)
    (hhdr : hdr = viewRange body 0 headerSize)
    (hpay : pay = viewRange body headerSize total) :
    rest = viewRange s (s.size - rest.size) s.size ∧
      ownFrame s (s.size - rest.size) =
        (viewRange s 0 (s.size - rest.size)).toByteArray ∧
      (∀ v ∈ rebase (ownFrame s (s.size - rest.size)) s subj ::
          rebase (ownFrame s (s.size - rest.size)) s sid ::
          (reply.map (rebase (ownFrame s (s.size - rest.size)) s)).toList ++
            [rebase (ownFrame s (s.size - rest.size)) s hdr,
             rebase (ownFrame s (s.size - rest.size)) s pay],
        v.byteArray = ownFrame s (s.size - rest.size) ∧ v.start ≤ v.stop ∧
          v.stop ≤ s.size - rest.size) := by
  have hframeSize : s.size - rest.size = eol + 2 + total + 2 :=
    frameSize_of_suffix heol hrest htotal
  have hownerSize : (ownFrame s (s.size - rest.size)).size = s.size - rest.size :=
    ownFrame_size (by omega)
  have hVsize : (viewRange s (eol + 2) s.size).size = s.size - (eol + 2) := by
    rw [viewRange_size, Nat.min_self, Nat.min_eq_left heol]
  have hcomp : viewRange (viewRange s (eol + 2) s.size) (total + 2)
      (viewRange s (eol + 2) s.size).size =
      viewRange s (eol + 2 + total + 2) s.size := by
    rw [viewRange_viewRange s (eol + 2) s.size (total + 2)
      (viewRange s (eol + 2) s.size).size heol (by omega) htotal (by omega)]
    rw [show (eol + 2) + (total + 2) = eol + 2 + total + 2 by omega,
      show (eol + 2) + (viewRange s (eol + 2) s.size).size = s.size by
        rw [hVsize]
        omega]
  have hVstart : (viewRange s (eol + 2) s.size).start = s.start + (eol + 2) :=
    restView_start heol
  have hbodySize : body.size = total := by
    rw [hbody, viewRange_size, Nat.min_eq_left (Nat.zero_le _),
      Nat.min_eq_left (by omega), Nat.sub_zero]
  have hbodyStart : body.start = s.start + (eol + 2) := by
    rw [hbody, viewRange_start_of_le (viewRange s (eol + 2) s.size) 0 total
      (by omega) (by omega)]
    omega
  have hhdrStart : hdr.start = s.start + (eol + 2) := by
    rw [hhdr, viewRange_start_of_le body 0 headerSize (by omega)
      (by rw [hbodySize]; exact hheaderSize)]
    omega
  have hhdrStop : hdr.stop = s.start + (eol + 2) + headerSize := by
    rw [hhdr, viewRange_stop_of_le body 0 headerSize (by omega)
      (by rw [hbodySize]; exact hheaderSize)]
    omega
  have hpayStart : pay.start = s.start + (eol + 2) + headerSize := by
    rw [hpay, viewRange_start_of_le body headerSize total hheaderSize
      (by rw [hbodySize]; omega)]
    omega
  have hpayStop : pay.stop = s.start + (eol + 2) + total := by
    rw [hpay, viewRange_stop_of_le body headerSize total hheaderSize
      (by rw [hbodySize]; omega)]
    omega
  refine ⟨?_, rfl, ?_⟩
  · calc rest = viewRange (viewRange s (eol + 2) s.size) (total + 2)
          (viewRange s (eol + 2) s.size).size := hrest
      _ = viewRange s (eol + 2 + total + 2) s.size := hcomp
      _ = viewRange s (s.size - rest.size) s.size := by rw [hframeSize]
  · intro v hv
    simp only [List.mem_cons, List.mem_append, List.not_mem_nil, or_false,
      Option.mem_toList] at hv
    rcases hv with (hsubjEq | hsidEq | hreply) | hhdrEq | hpayEq
    · rw [hsubjEq]
      exact rebase_field_facts (by omega) hsubj
        (by rw [hframeSize]; omega) hownerSize
    · rw [hsidEq]
      exact rebase_field_facts (by omega) hsid
        (by rw [hframeSize]; omega) hownerSize
    · cases reply with
      | none =>
        simp only [Option.map_none] at hreply
        cases hreply
      | some r =>
        rw [Option.map_some] at hreply
        cases hreply
        have hrepStop := hreplyStop r rfl
        exact rebase_field_facts (by omega) (hreplyStart r rfl)
          (by rw [hframeSize]; omega) hownerSize
    · rw [hhdrEq]
      exact rebase_field_facts (by omega) (by rw [hhdrStart]; omega)
        (by rw [hhdrStop, hframeSize]; omega) hownerSize
    · rw [hpayEq]
      exact rebase_field_facts (by omega) (by rw [hpayStart]; omega)
        (by rw [hpayStop, hframeSize]; omega) hownerSize

/-- A successful `HMSG` decode owns exactly the frame it consumed: the returned
suffix is the read after that frame, the owner is the frame's own copy, and the
subject, sid, optional reply, header and payload are all backed by it within
their frame-relative bounds. -/
theorem decodeSlice_hmsg_owner_and_suffix (s : View) (message : HMsg)
    (rest : {r : View // r.size < s.size})
    (hdecode : decodeSlice s = .ok (some (.hmsg message, rest))) :
    let frameSize := s.size - rest.1.size
    let owner := ownFrame s frameSize
    rest.1 = viewRange s frameSize s.size ∧
      owner = (viewRange s 0 frameSize).toByteArray ∧
      (∀ v ∈ message.subject :: message.sid :: message.replyTo.toList ++
          [message.header, message.payload],
        v.byteArray = owner ∧ v.start ≤ v.stop ∧ v.stop ≤ frameSize) := by
  dsimp only
  unfold decodeSlice at hdecode
  split at hdecode
  · cases hdecode
  · next eol heol =>
    dsimp only at hdecode
    have hbound : eol + 2 ≤ s.size := by
      have := lineEndView?_read_bound heol
      omega
    by_cases hv : (!validUTF8View (viewRange s 0 eol)) = true
    · rw [if_pos hv] at hdecode
      cases hdecode
    · rw [if_neg hv] at hdecode
      by_cases hp : viewEqString (viewRange s 0 eol) "PING" = true
      · rw [if_pos hp] at hdecode
        cases hdecode
      · rw [if_neg hp] at hdecode
        by_cases hpo : viewEqString (viewRange s 0 eol) "PONG" = true
        · rw [if_pos hpo] at hdecode
          cases hdecode
        · rw [if_neg hpo] at hdecode
          by_cases hok : viewEqString (viewRange s 0 eol) "+OK" = true
          · rw [if_pos hok] at hdecode
            cases hdecode
          · rw [if_neg hok] at hdecode
            by_cases herr : viewPrefixString (viewRange s 0 eol) "-ERR" = true
            · rw [if_pos herr] at hdecode
              cases htext : viewText? (viewRange s 0 eol) with
              | none =>
                rw [htext] at hdecode
                cases hdecode
              | some text =>
                rw [htext] at hdecode
                cases hdecode
            · rw [if_neg herr] at hdecode
              by_cases hinfo : viewPrefixString (viewRange s 0 eol) "INFO " = true
              · rw [if_pos hinfo] at hdecode
                cases htext : viewText? (viewRange s 0 eol) with
                | none =>
                  rw [htext] at hdecode
                  cases hdecode
                | some text =>
                  rw [htext] at hdecode
                  cases hdecode
              · rw [if_neg hinfo] at hdecode
                split at hdecode
                · -- four fields: `MSG` without a reply subject.
                  rename_i _x op subj sid sizeField heq
                  by_cases hop : (!viewEqString op "MSG") = true
                  · rw [if_pos hop] at hdecode
                    cases htext : viewText? (viewRange s 0 eol) with
                    | none =>
                      rw [htext] at hdecode
                      cases hdecode
                    | some text =>
                      rw [htext] at hdecode
                      cases hdecode
                  · rw [if_neg hop] at hdecode
                    cases hn : parseNatView sizeField with
                    | error msg =>
                      rw [hn] at hdecode
                      cases hdecode
                    | ok n =>
                      rw [hn] at hdecode
                      simp only [except_bind_ok] at hdecode
                      cases ht : takeBodyView (viewRange s (eol + 2) s.size) n with
                      | error msg =>
                        rw [ht] at hdecode
                        cases hdecode
                      | ok res =>
                        cases res with
                        | none =>
                          rw [ht] at hdecode
                          cases hdecode
                        | some pair =>
                          rw [ht] at hdecode
                          cases hdecode
                · -- five fields: `MSG` with a reply subject, or `HMSG` without.
                  rename_i _x op subj sid replyTo sizeField heq
                  by_cases hop : viewEqString op "MSG" = true
                  · rw [if_pos hop] at hdecode
                    cases hn : parseNatView sizeField with
                    | error msg =>
                      rw [hn] at hdecode
                      cases hdecode
                    | ok n =>
                      rw [hn] at hdecode
                      simp only [except_bind_ok] at hdecode
                      cases ht : takeBodyView (viewRange s (eol + 2) s.size) n with
                      | error msg =>
                        rw [ht] at hdecode
                        cases hdecode
                      | ok res =>
                        cases res with
                        | none =>
                          rw [ht] at hdecode
                          cases hdecode
                        | some pair =>
                          rw [ht] at hdecode
                          cases hdecode
                  · rw [if_neg hop] at hdecode
                    by_cases hh : viewEqString op "HMSG" = true
                    · rw [if_pos hh] at hdecode
                      cases hhs : parseNatView replyTo with
                      | error msg =>
                        rw [hhs] at hdecode
                        cases hdecode
                      | ok headerSize =>
                        rw [hhs] at hdecode
                        simp only [except_bind_ok] at hdecode
                        cases hts : parseNatView sizeField with
                        | error msg =>
                          rw [hts] at hdecode
                          cases hdecode
                        | ok totalSize =>
                          rw [hts] at hdecode
                          simp only [except_bind_ok] at hdecode
                          by_cases hlt : totalSize < headerSize
                          · rw [if_pos hlt] at hdecode
                            cases hdecode
                          · rw [if_neg hlt] at hdecode
                            cases ht : takeBodyView
                                (viewRange s (eol + 2) s.size) totalSize with
                            | error msg =>
                              rw [ht] at hdecode
                              cases hdecode
                            | ok res =>
                              cases res with
                              | none =>
                                rw [ht] at hdecode
                                cases hdecode
                              | some pair =>
                                obtain ⟨body, tail⟩ := pair
                                rw [ht] at hdecode
                                simp only [except_pure_ok, Except.ok.injEq,
                                  Option.some.injEq, Prod.mk.injEq] at hdecode
                                obtain ⟨hmsg, hrest⟩ := hdecode
                                subst rest
                                injection hmsg with hmsg'
                                subst message
                                dsimp only
                                obtain ⟨hsubjStart, hsubjStop, -⟩ :=
                                  viewFields_bounds (s := viewRange s 0 eol)
                                    (v := subj) (by rw [heq]; simp)
                                obtain ⟨hsidStart, hsidStop, -⟩ :=
                                  viewFields_bounds (s := viewRange s 0 eol)
                                    (v := sid) (by rw [heq]; simp)
                                rw [lineView_start hbound] at hsubjStart
                                rw [lineView_stop hbound] at hsubjStop
                                rw [lineView_start hbound] at hsidStart
                                rw [lineView_stop hbound] at hsidStop
                                have htakeBound : totalSize + 2 ≤
                                    (viewRange s (eol + 2) s.size).size :=
                                  takeBodyView_bound ht
                                have hframeSize :
                                    s.size - tail.val.size = eol + 2 + totalSize + 2 :=
                                  frameSize_of_suffix hbound (takeBodyView_rest ht)
                                    htakeBound
                                rw [← hframeSize]
                                exact hmsg_fields_owned (rest := tail.val)
                                  (reply := none)
                                  (hdr := viewRange body 0 headerSize)
                                  (pay := viewRange body headerSize totalSize)
                                  hbound htakeBound (takeBodyView_rest ht)
                                  (takeBodyView_body ht) (by omega)
                                  hsubjStart (by omega) hsidStart (by omega)
                                  (fun r hr => by cases hr)
                                  (fun r hr => by cases hr) rfl rfl
                    · rw [if_neg hh] at hdecode
                      cases htext : viewText? (viewRange s 0 eol) with
                      | none =>
                        rw [htext] at hdecode
                        cases hdecode
                      | some text =>
                        rw [htext] at hdecode
                        cases hdecode
                · -- six fields: `HMSG` with a reply subject.
                  rename_i _x op subj sid replyTo headerField totalField heq
                  by_cases hh : (!viewEqString op "HMSG") = true
                  · rw [if_pos hh] at hdecode
                    cases htext : viewText? (viewRange s 0 eol) with
                    | none =>
                      rw [htext] at hdecode
                      cases hdecode
                    | some text =>
                      rw [htext] at hdecode
                      cases hdecode
                  · rw [if_neg hh] at hdecode
                    cases hhs : parseNatView headerField with
                    | error msg =>
                      rw [hhs] at hdecode
                      cases hdecode
                    | ok headerSize =>
                      rw [hhs] at hdecode
                      simp only [except_bind_ok] at hdecode
                      cases hts : parseNatView totalField with
                      | error msg =>
                        rw [hts] at hdecode
                        cases hdecode
                      | ok totalSize =>
                        rw [hts] at hdecode
                        simp only [except_bind_ok] at hdecode
                        by_cases hlt : totalSize < headerSize
                        · rw [if_pos hlt] at hdecode
                          cases hdecode
                        · rw [if_neg hlt] at hdecode
                          cases ht : takeBodyView
                              (viewRange s (eol + 2) s.size) totalSize with
                          | error msg =>
                            rw [ht] at hdecode
                            cases hdecode
                          | ok res =>
                            cases res with
                            | none =>
                              rw [ht] at hdecode
                              cases hdecode
                            | some pair =>
                              obtain ⟨body, tail⟩ := pair
                              rw [ht] at hdecode
                              simp only [except_pure_ok, Except.ok.injEq,
                                Option.some.injEq, Prod.mk.injEq] at hdecode
                              obtain ⟨hmsg, hrest⟩ := hdecode
                              subst rest
                              injection hmsg with hmsg'
                              subst message
                              dsimp only
                              obtain ⟨hsubjStart, hsubjStop, -⟩ :=
                                viewFields_bounds (s := viewRange s 0 eol)
                                  (v := subj) (by rw [heq]; simp)
                              obtain ⟨hsidStart, hsidStop, -⟩ :=
                                viewFields_bounds (s := viewRange s 0 eol)
                                  (v := sid) (by rw [heq]; simp)
                              obtain ⟨hreplyStart, hreplyStop, -⟩ :=
                                viewFields_bounds (s := viewRange s 0 eol)
                                  (v := replyTo) (by rw [heq]; simp)
                              rw [lineView_start hbound] at hsubjStart
                              rw [lineView_stop hbound] at hsubjStop
                              rw [lineView_start hbound] at hsidStart
                              rw [lineView_stop hbound] at hsidStop
                              rw [lineView_start hbound] at hreplyStart
                              rw [lineView_stop hbound] at hreplyStop
                              have htakeBound : totalSize + 2 ≤
                                  (viewRange s (eol + 2) s.size).size :=
                                takeBodyView_bound ht
                              have hframeSize :
                                  s.size - tail.val.size = eol + 2 + totalSize + 2 :=
                                frameSize_of_suffix hbound (takeBodyView_rest ht)
                                  htakeBound
                              rw [← hframeSize]
                              exact hmsg_fields_owned (rest := tail.val)
                                (reply := some replyTo)
                                (hdr := viewRange body 0 headerSize)
                                (pay := viewRange body headerSize totalSize)
                                hbound htakeBound (takeBodyView_rest ht)
                                (takeBodyView_body ht) (by omega)
                                hsubjStart (by omega) hsidStart (by omega)
                                (fun r hr => by cases hr; exact hreplyStart)
                                (fun r hr => by cases hr; exact hreplyStop)
                                rfl rfl
                · -- any other field count is malformed.
                  rename_i _x heq
                  cases htext : viewText? (viewRange s 0 eol) with
                  | none =>
                    rw [htext] at hdecode
                    cases hdecode
                  | some text =>
                    rw [htext] at hdecode
                    cases hdecode

/-! ## Witness

The witness decodes one complete `HMSG` frame carrying a nonempty header, a
nonempty payload and a reply subject — `HMSG a.b 1 r.c 12 17`, whose body is
`NATS/1.0\r\n\r\n` followed by `hello` — out of a read that holds a second,
distinct `PING` frame after it.  The first frame is 41 bytes: a 20-byte header
line, its terminator, the 17-byte body and its terminator.  The decoder returns
the message with all five views on a 41-byte owner and leaves the six remaining
bytes as the suffix. -/

/-- The complete `HMSG` frame with a reply subject, a header and a payload. -/
private def witnessFrame : Bytes := "HMSG a.b 1 r.c 12 17\r\nNATS/1.0\r\n\r\nhello\r\n".toUTF8

/-- The next frame in the read, distinct from the message frame. -/
private def witnessSuffix : Bytes := "PING\r\n".toUTF8

/-- The read's backing array: the message frame and the frame after it. -/
private def witnessBytes : Bytes := witnessFrame ++ witnessSuffix

/-- The read the decoder scans. -/
private def witnessRead : View := witnessBytes.toByteSlice

/-- The message the decoder builds: every field a range of the 41-byte copy,
covering the header's subject, sid and reply spans and the body's header and
payload spans. -/
private def witnessMsg : HMsg :=
  { subject := rebase (ownFrame witnessRead 41) witnessRead
      (viewRange (viewRange witnessRead 0 20) 5 8),
    sid := rebase (ownFrame witnessRead 41) witnessRead
      (viewRange (viewRange witnessRead 0 20) 9 10),
    replyTo := some (rebase (ownFrame witnessRead 41) witnessRead
      (viewRange (viewRange witnessRead 0 20) 11 14)),
    header := rebase (ownFrame witnessRead 41) witnessRead
      (viewRange (viewRange witnessRead 22 47) 0 12),
    payload := rebase (ownFrame witnessRead 41) witnessRead
      (viewRange (viewRange witnessRead 22 47) 12 17) }

/-- The read the decoder leaves: the second frame. -/
private def witnessRest : {r : View // r.size < witnessRead.size} :=
  ⟨viewRange (viewRange witnessRead 22 47) 19 25, by decide⟩

/-- The decoder reads the literal read exactly as the witness says. -/
private theorem witness_decode :
    decodeSlice witnessRead = .ok (some (.hmsg witnessMsg, witnessRest)) := rfl

/-- Witness: the owner is the first frame's 41 bytes, every present field —
subject, sid, reply subject, header and payload — is a view of that owner within
its bounds, and the returned remainder is the second frame's view. -/
example :
    let frameSize := witnessRead.size - witnessRest.1.size
    let owner := ownFrame witnessRead frameSize
    frameSize = 41 ∧
      owner = witnessFrame ∧
      witnessRest.1 = viewRange witnessRead frameSize witnessRead.size ∧
      witnessRest.1.toByteArray = witnessSuffix ∧
      (∀ v ∈ witnessMsg.subject :: witnessMsg.sid ::
          witnessMsg.replyTo.toList ++ [witnessMsg.header, witnessMsg.payload],
        v.byteArray = owner ∧ v.start ≤ v.stop ∧ v.stop ≤ frameSize) := by
  dsimp only
  have h := decodeSlice_hmsg_owner_and_suffix witnessRead witnessMsg witnessRest
    witness_decode
  dsimp only at h
  obtain ⟨hrest, hown, hfields⟩ := h
  have hframeSize : witnessRead.size - witnessRest.1.size = 41 := by decide
  have howner :
      ownFrame witnessRead (witnessRead.size - witnessRest.1.size) = witnessFrame := by
    rw [hframeSize]
    unfold ownFrame
    rw [viewRange_toByteArray witnessRead 0 41 (by omega) (by decide)]
    decide
  refine ⟨hframeSize, howner, ?_, ?_, ?_⟩
  · rw [hrest, hframeSize]
    rfl
  · rw [hrest, hframeSize]
    decide
  · intro v hv
    exact hfields v hv

end Nats.Connection.Invariants.DecodeSliceHMsgOwnership
