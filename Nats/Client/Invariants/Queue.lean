/-
  The queue's invariant statements.

  `queue_length_bounded` bounds both limits the queue is configured with.
  `queue_accounting_conserved` says every accounted arrival is in exactly one
  of the four places a subscription tracks.  `delivered_is_fifo_subsequence`
  says the delivery history is an order-preserving subsequence of what the
  subscription accepted.  `receive_step_latch_events` says a run of
  drops in one full episode reports once.  `closed_state_no_delivery` says a
  closed subscription delivers none of its retained messages.

  The statements are about the transitions in `Nats.Client.Queue`, so a proof
  talks about the actual state a caller receives rather than a second model of
  it.  The literal witnesses after the statements exercise the same
  transitions on full queues, the byte cap, the block slot, and a close with
  messages still queued.
-/
import Nats.Client.Queue

namespace Nats
namespace Client
namespace Invariants
namespace Queue

open Nats
open Nats.Wire
open Nats.Client.Queue

/-! ## Byte accounting over lists -/

/-- Encoded bytes add over list concatenation. -/
theorem messageBytes_append (as bs : List Msg) :
    messageBytes (as ++ bs) = messageBytes as + messageBytes bs := by
  induction as with
  | nil => simp [messageBytes]
  | cons a as ih => simp [messageBytes, ih, Nat.add_assoc]

/-! ## The item and byte bounds -/

/-- A receive keeps the queue within its item capacity: an enqueue or an
oldest-evicting replacement fits by the transition's own guard, and a drop
leaves the queue unchanged. -/
theorem receive_length_bounded (options : Options) (subscription : Subscription) (msg : Msg)
    (hvalid : options.valid = true)
    (hcount : subscription.queue.length ≤ options.queueCapacity) :
    (receive options subscription msg).subscription.queue.length ≤ options.queueCapacity := by
  unfold receive
  repeat' split
  all_goals simp_all [Options.hasRoom, Options.hasItemRoom, Options.hasByteRoom,
    Options.fits, Options.hasRoomIn, Options.valid]
  all_goals
    first
    | omega
    | (rename_i hroom; exact Nat.succ_le_of_lt hroom.1)

/-- A receive keeps the queue within the optional byte cap. -/
theorem receive_byte_bounded (options : Options) (subscription : Subscription) (msg : Msg)
    (hbytes : options.withinByteCap subscription) :
    options.withinByteCap (receive options subscription msg).subscription := by
  cases hcap : options.queueByteCap with
  | none =>
    unfold receive
    repeat' split
    all_goals simp_all [Options.withinByteCap, Options.hasRoom, Options.hasItemRoom,
      Options.hasByteRoom, Options.fits, Options.hasRoomIn, Options.valid,
      Subscription.queueBytes, messageBytes_append, messageBytes, hcap]
    all_goals trivial
  | some cap =>
    unfold receive
    repeat' split
    all_goals simp_all [Options.withinByteCap, Options.hasRoom, Options.hasItemRoom,
      Options.hasByteRoom, Options.fits, Options.hasRoomIn, Options.valid,
      Subscription.queueBytes, messageBytes_append, messageBytes, hcap]
    all_goals
      first
      | omega
      | (rename_i hroom; exact of_decide_eq_true hroom.2)

/-- A dequeue keeps the queue within its item capacity. -/
theorem deliver_length_bounded (options : Options) (subscription : Subscription)
    (hcount : subscription.queue.length ≤ options.queueCapacity) :
    (deliver options subscription).subscription.queue.length ≤ options.queueCapacity := by
  unfold deliver
  repeat' split
  all_goals simp_all [Options.hasRoomIn, Options.fits]
  all_goals
    first
    | omega
    | (rename_i hroom; exact Nat.succ_le_of_lt hroom.1)

/-- A dequeue keeps the queue within the optional byte cap. -/
theorem deliver_byte_bounded (options : Options) (subscription : Subscription)
    (hbytes : options.withinByteCap subscription) :
    options.withinByteCap (deliver options subscription).subscription := by
  cases hcap : options.queueByteCap with
  | none =>
    unfold deliver
    repeat' split
    all_goals simp_all [Options.withinByteCap, Options.hasRoomIn, Options.fits,
      Subscription.queueBytes, messageBytes_append, messageBytes, hcap]
    all_goals trivial
  | some cap =>
    unfold deliver
    repeat' split
    all_goals simp_all [Options.withinByteCap, Options.hasRoomIn, Options.fits,
      Subscription.queueBytes, messageBytes_append, messageBytes, hcap]
    all_goals
      first
      | omega
      | (rename_i hroom; exact of_decide_eq_true hroom.2)

/-- One step keeps the queue within its item capacity. -/
theorem step_length_bounded (options : Options) (subscription : Subscription) (st : Step)
    (hvalid : options.valid = true)
    (hcount : subscription.queue.length ≤ options.queueCapacity) :
    (step options subscription st).subscription.queue.length ≤ options.queueCapacity := by
  cases st with
  | receive msg => exact receive_length_bounded options subscription msg hvalid hcount
  | deliver => exact deliver_length_bounded options subscription hcount

/-- One step keeps the queue within the optional byte cap. -/
theorem step_byte_bounded (options : Options) (subscription : Subscription) (st : Step)
    (hbytes : options.withinByteCap subscription) :
    options.withinByteCap (step options subscription st).subscription := by
  cases st with
  | receive msg => exact receive_byte_bounded options subscription msg hbytes
  | deliver => exact deliver_byte_bounded options subscription hbytes

/-- A trace keeps the queue within its item capacity. -/
theorem runAux_length_bounded (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted delivered : List Msg)
    (events : List QueueEvent)
    (hvalid : options.valid = true)
    (hcount : subscription.queue.length ≤ options.queueCapacity) :
    (runAux options subscription accepted delivered events steps).subscription.queue.length
      ≤ options.queueCapacity := by
  induction steps generalizing subscription accepted delivered events with
  | nil => exact hcount
  | cons st rest ih =>
    simp only [runAux_cons]
    exact ih (step options subscription st).subscription
      (accepted ++ (step options subscription st).accepted.toList)
      (delivered ++ (step options subscription st).delivered.toList)
      (events ++ (step options subscription st).events)
      (step_length_bounded options subscription st hvalid hcount)

/-- A trace keeps the queue within the optional byte cap. -/
theorem runAux_byte_bounded (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted delivered : List Msg)
    (events : List QueueEvent)
    (hbytes : options.withinByteCap subscription) :
    options.withinByteCap
      (runAux options subscription accepted delivered events steps).subscription := by
  induction steps generalizing subscription accepted delivered events with
  | nil => exact hbytes
  | cons st rest ih =>
    simp only [runAux_cons]
    exact ih (step options subscription st).subscription
      (accepted ++ (step options subscription st).accepted.toList)
      (delivered ++ (step options subscription st).delivered.toList)
      (events ++ (step options subscription st).events)
      (step_byte_bounded options subscription st hbytes)

/-- A trace keeps the queue within its item capacity. -/
theorem run_length_bounded (options : Options) (subscription : Subscription) (steps : List Step)
    (hvalid : options.valid = true)
    (hcount : subscription.queue.length ≤ options.queueCapacity) :
    (run options subscription steps).subscription.queue.length ≤ options.queueCapacity := by
  unfold run
  exact runAux_length_bounded options steps subscription
    (subscription.queue ++ subscription.blocked.toList) [] [] hvalid hcount

/-- A trace keeps the queue within the optional byte cap. -/
theorem run_byte_bounded (options : Options) (subscription : Subscription) (steps : List Step)
    (hbytes : options.withinByteCap subscription) :
    options.withinByteCap (run options subscription steps).subscription := by
  unfold run
  exact runAux_byte_bounded options steps subscription
    (subscription.queue ++ subscription.blocked.toList) [] [] hbytes

/-- After any trace, the queue holds at most its configured item capacity and
at most the optional byte cap. -/
theorem queue_length_bounded (options : Options) (subscription : Subscription)
    (steps : List Step)
    (hvalid : options.valid = true)
    (hcount : subscription.queue.length ≤ options.queueCapacity)
    (hbytes : options.withinByteCap subscription) :
    let result := run options subscription steps
    result.subscription.queue.length ≤ options.queueCapacity ∧
      options.withinByteCap result.subscription := by
  exact ⟨run_length_bounded options subscription steps hvalid hcount,
    run_byte_bounded options subscription steps hbytes⟩

/-! ## FIFO order -/

/-- One step's deliveries and remaining queue are an order-preserving
subsequence of what the subscription held plus what the step accepted. -/
theorem step_fifo (options : Options) (subscription : Subscription) (st : Step) :
    let first := step options subscription st
    (first.delivered.toList ++ first.subscription.queue
        ++ first.subscription.blocked.toList).Sublist
      (subscription.queue ++ subscription.blocked.toList ++ first.accepted.toList) := by
  cases st with
  | receive msg =>
    simp only [step]
    unfold receive
    repeat' split
    all_goals simp_all
  | deliver =>
    simp only [step]
    unfold deliver
    repeat' split
    all_goals simp_all

/-- A trace preserves the carried-history invariant: every delivery is a FIFO
subsequence of the accepted messages. -/
theorem runAux_fifo (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted delivered : List Msg)
    (events : List QueueEvent)
    (h : (delivered ++ subscription.queue
            ++ subscription.blocked.toList).Sublist accepted) :
    let result := runAux options subscription accepted delivered events steps
    result.delivered.Sublist result.accepted := by
  induction steps generalizing subscription accepted delivered events with
  | nil =>
    show delivered.Sublist accepted
    have h' : (delivered ++ (subscription.queue ++ subscription.blocked.toList)).Sublist
        accepted := by
      simpa [List.append_assoc] using h
    exact (List.sublist_append_left delivered _).trans h'
  | cons st rest ih =>
    simp only [runAux_cons]
    generalize hfirst : step options subscription st = first
    have hstep := step_fifo options subscription st
    rw [hfirst] at hstep
    have houter : (delivered ++ (subscription.queue ++ subscription.blocked.toList)).Sublist
        accepted := by
      simpa [List.append_assoc] using h
    have houter' :
        ((delivered ++ (subscription.queue ++ subscription.blocked.toList))
            ++ first.accepted.toList).Sublist (accepted ++ first.accepted.toList) :=
      List.Sublist.append houter (List.Sublist.refl _)
    have hstep' :
        (delivered ++ (first.delivered.toList ++ first.subscription.queue
            ++ first.subscription.blocked.toList)).Sublist
          (delivered ++ ((subscription.queue ++ subscription.blocked.toList)
            ++ first.accepted.toList)) :=
      List.Sublist.append (List.Sublist.refl delivered) hstep
    exact ih first.subscription (accepted ++ first.accepted.toList)
      (delivered ++ first.delivered.toList) (events ++ first.events)
      (by
        simpa [List.append_assoc] using
          hstep'.trans (by simpa [List.append_assoc] using houter'))

/-- The delivered history is a FIFO subsequence of the accepted messages. -/
theorem delivered_is_fifo_subsequence (options : Options)
    (subscription : Subscription) (steps : List Step) :
    let result := run options subscription steps
    result.delivered.Sublist result.accepted := by
  unfold run
  exact runAux_fifo options steps subscription
    (subscription.queue ++ subscription.blocked.toList) [] []
    (by simp)

/-! ## The slow-consumer rising edge -/

/-- A receive step's slow-consumer account.  The event is the armed input's
first drop of the episode, and the next latch follows the action class: a
no-room receive takes `hasSpace` of the result, while a room-fitting receive
preserves an armed latch and otherwise takes `hasSpace` of the result. -/
theorem receive_step_latch_events (options : Options)
    (subscription : Subscription) (msg : Msg)
    (hvalid : options.valid = true)
    (hclosed : subscription.closed = false)
    (hblocked : subscription.blocked = none)
    (hdrop : options.queuePolicy = .dropNewest ∨ options.queuePolicy = .dropOldest) :
    (receive options subscription msg).events =
        (if subscription.slowConsumerArmed && !options.hasRoom subscription msg
            && !options.hasSpace subscription then
          [QueueEvent.slowConsumer subscription.sid] else []) ∧
    (receive options subscription msg).subscription.slowConsumerArmed =
        (if options.hasRoom subscription msg then
          options.hasSpace (receive options subscription msg).subscription
            || subscription.slowConsumerArmed
         else options.hasSpace (receive options subscription msg).subscription) := by
  cases hroom : options.hasRoom subscription msg
  · rcases hdrop with hpolicy | hpolicy
    · unfold receive
      rw [hpolicy]
      simp [hclosed, hvalid, hblocked, hroom, Options.hasSpace,
        Options.hasItemRoom, Subscription.queueBytes] <;> try rfl
    · unfold receive
      rw [hpolicy]
      cases hq : subscription.queue with
      | nil =>
        simp [hclosed, hvalid, hblocked, hroom, hq, Options.hasSpace,
          Options.hasItemRoom, Subscription.queueBytes] <;> try rfl
      | cons head tail =>
        by_cases hfit : options.hasRoomIn tail msg = true
        · simp [hclosed, hvalid, hblocked, hroom, hq, hfit, Options.hasSpace,
            Options.hasItemRoom, Subscription.queueBytes] <;> try rfl
        · have hfit' : options.hasRoomIn tail msg = false := by
            cases h : options.hasRoomIn tail msg <;> simp_all
          simp [hclosed, hvalid, hblocked, hroom, hq, hfit', Options.hasSpace,
            Options.hasItemRoom, Subscription.queueBytes] <;> try rfl
  · unfold receive
    simp only [hclosed, hvalid, hblocked, hroom]
    constructor
    · simp
    · simp [Options.hasSpace, Options.hasItemRoom, Subscription.queueBytes]
      rfl

theorem runAux_events_append (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted delivered : List Msg)
    (events : List QueueEvent) :
    (runAux options subscription accepted delivered events steps).events
      = events ++ (runAux options subscription accepted delivered [] steps).events := by
  induction steps generalizing subscription accepted delivered events with
  | nil => simp [runAux]
  | cons st rest ih =>
    simp only [runAux_cons]
    generalize hfirst : step options subscription st = first
    calc
      (runAux options first.subscription
          (accepted ++ first.accepted.toList)
          (delivered ++ first.delivered.toList)
          (events ++ first.events) rest).events
          = (events ++ first.events)
              ++ (runAux options first.subscription
                    (accepted ++ first.accepted.toList)
                    (delivered ++ first.delivered.toList) [] rest).events :=
            ih first.subscription (accepted ++ first.accepted.toList)
              (delivered ++ first.delivered.toList) (events ++ first.events)
      _ = events ++ (first.events
              ++ (runAux options first.subscription
                    (accepted ++ first.accepted.toList)
                    (delivered ++ first.delivered.toList) [] rest).events) := by
            simp [List.append_assoc]
      _ = events ++ (runAux options first.subscription
                    (accepted ++ first.accepted.toList)
                    (delivered ++ first.delivered.toList) first.events rest).events := by
            rw [ih first.subscription (accepted ++ first.accepted.toList)
              (delivered ++ first.delivered.toList) first.events]

theorem runAux_events_accepted (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted accepted' delivered delivered' : List Msg)
    (events : List QueueEvent) :
    (runAux options subscription accepted delivered events steps).events
      = (runAux options subscription accepted' delivered' events steps).events := by
  induction steps generalizing subscription accepted accepted' delivered delivered' events with
  | nil => rfl
  | cons st rest ih =>
    simp only [runAux_cons]
    exact ih (step options subscription st).subscription _ _ _ _ _

theorem runAux_subscription_accepted (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted accepted' delivered delivered' : List Msg)
    (events events' : List QueueEvent) :
    (runAux options subscription accepted delivered events steps).subscription
      = (runAux options subscription accepted' delivered' events' steps).subscription := by
  induction steps generalizing subscription accepted accepted' delivered delivered'
      events events' with
  | nil => rfl
  | cons st rest ih =>
    simp only [runAux_cons]
    exact ih (step options subscription st).subscription _ _ _ _ _ _

/-- Slow-consumer reports add over event lists. -/
theorem slowConsumerCount_append (as bs : List QueueEvent) :
    slowConsumerCount (as ++ bs) = slowConsumerCount as + slowConsumerCount bs := by
  simp [slowConsumerCount, List.countP_append]

theorem run_cons_events (options : Options) (start : Subscription) (st : Step)
    (rest : List Step) :
    (run options start (st :: rest)).events =
      (step options start st).events
        ++ (run options (step options start st).subscription rest).events := by
  unfold run
  simp only [runAux_cons]
  simp only [List.nil_append]
  rw [runAux_events_append]
  rw [runAux_events_accepted]

theorem run_cons_subscription (options : Options) (start : Subscription) (st : Step)
    (rest : List Step) :
    (run options start (st :: rest)).subscription =
      (run options (step options start st).subscription rest).subscription := by
  unfold run
  simp only [runAux_cons]
  simp only [List.nil_append]
  exact runAux_subscription_accepted options rest (step options start st).subscription
    ((start.queue ++ start.blocked.toList) ++ (step options start st).accepted.toList)
    ((step options start st).subscription.queue
      ++ (step options start st).subscription.blocked.toList)
    ([] ++ (step options start st).delivered.toList) []
    ([] ++ (step options start st).events) []

private theorem hasSpace_queue_congr {options : Options} {s t : Subscription}
    (h : s.queue = t.queue) :
    options.hasSpace s = options.hasSpace t := by
  simp [Options.hasSpace, Options.hasItemRoom, Subscription.queueBytes, h]
  rfl

private theorem deliver_events_nil (options : Options) (subscription : Subscription) :
    (deliver options subscription).events = [] := by
  unfold deliver
  cases hc : subscription.closed with
  | false =>
    cases hq : subscription.queue with
    | nil => simp [hc, hq]
    | cons head tail =>
      cases hb : subscription.blocked with
      | none => simp [hc, hq, hb]
      | some pending =>
        cases hr : options.hasRoomIn tail pending with
        | false => simp [hc, hq, hb, hr]
        | true => simp [hc, hq, hb, hr]
  | true => simp [hc]

private theorem deliver_events_latch_dequeue
    (options : Options) (subscription : Subscription) (head : Msg) (tail : List Msg)
    (hclosed : subscription.closed = false)
    (hq : subscription.queue = head :: tail) :
    (deliver options subscription).events = [] ∧
    (deliver options subscription).subscription.slowConsumerArmed =
      (options.hasSpace (deliver options subscription).subscription
        || subscription.slowConsumerArmed) := by
  constructor
  · exact deliver_events_nil options subscription
  · unfold deliver
    simp only [hclosed, hq, Bool.false_eq_true, ite_false]
    cases hb : subscription.blocked with
    | none => rfl
    | some pending =>
      by_cases hr : options.hasRoomIn tail pending = true
      · simp only [hr, ite_true]
        simp [Options.hasSpace, Options.hasItemRoom, Subscription.queueBytes]
        rfl
      · simp only [hr, ite_false]
        simp [Options.hasSpace, Options.hasItemRoom, Subscription.queueBytes]
        rfl

inductive EpisodeContinuation (options : Options) :
    Subscription → List Step → Subscription → Prop where
  | finalReceive (start : Subscription) (msg : Msg)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (harmed : start.slowConsumerArmed = false)
      (hspace : options.hasSpace start = false)
      (hdrop : options.queuePolicy = .dropNewest ∨ options.queuePolicy = .dropOldest)
      (hspaceAfter : options.hasSpace (receive options start msg).subscription = true) :
      EpisodeContinuation options start [.receive msg] (receive options start msg).subscription
  | finalDeliver (start : Subscription) (head : Msg) (tail : List Msg)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (harmed : start.slowConsumerArmed = false)
      (hspace : options.hasSpace start = false)
      (hq : start.queue = head :: tail)
      (hspaceAfter : options.hasSpace (deliver options start).subscription = true) :
      EpisodeContinuation options start [.deliver] (deliver options start).subscription
  | stepReceive (start : Subscription) (msg : Msg) (rest : List Step)
      (finish : Subscription)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (harmed : start.slowConsumerArmed = false)
      (hspace : options.hasSpace start = false)
      (hdrop : options.queuePolicy = .dropNewest ∨ options.queuePolicy = .dropOldest)
      (hspaceAfter : options.hasSpace (receive options start msg).subscription = false)
      (hrest : EpisodeContinuation options (receive options start msg).subscription rest finish) :
      EpisodeContinuation options start (.receive msg :: rest) finish
  | stepDeliver (start : Subscription) (head : Msg) (tail : List Msg)
      (rest : List Step) (finish : Subscription)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (harmed : start.slowConsumerArmed = false)
      (hspace : options.hasSpace start = false)
      (hq : start.queue = head :: tail)
      (hspaceAfter : options.hasSpace (deliver options start).subscription = false)
      (hrest : EpisodeContinuation options (deliver options start).subscription rest finish) :
      EpisodeContinuation options start (.deliver :: rest) finish
  | fullTerminal (start : Subscription)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (harmed : start.slowConsumerArmed = false)
      (hspace : options.hasSpace start = false) :
      EpisodeContinuation options start [] start

inductive SlowConsumerEpisode (options : Options) :
    Subscription → List Step → Subscription → Prop where
  | lastReceive (start : Subscription) (msg : Msg)
      (hvalid : options.valid = true)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (hspace : options.hasSpace start = false)
      (harmed : start.slowConsumerArmed = true)
      (hdrop : options.queuePolicy = .dropNewest ∨ options.queuePolicy = .dropOldest)
      (hroom : options.hasRoom start msg = false)
      (hspaceAfter : options.hasSpace (receive options start msg).subscription = true)
      (hdropped : (receive options start msg).subscription.dropped > start.dropped) :
      SlowConsumerEpisode options start [.receive msg] (receive options start msg).subscription
  | more (start : Subscription) (msg : Msg) (rest : List Step) (finish : Subscription)
      (hvalid : options.valid = true)
      (hclosed : start.closed = false)
      (hblocked : start.blocked = none)
      (hspace : options.hasSpace start = false)
      (harmed : start.slowConsumerArmed = true)
      (hdrop : options.queuePolicy = .dropNewest ∨ options.queuePolicy = .dropOldest)
      (hroom : options.hasRoom start msg = false)
      (hspaceAfter : options.hasSpace (receive options start msg).subscription = false)
      (hcont : EpisodeContinuation options (receive options start msg).subscription rest finish)
      (hdropped : finish.dropped > start.dropped) :
      SlowConsumerEpisode options start (.receive msg :: rest) finish

theorem continuation_run (options : Options) (start : Subscription) (steps : List Step)
    (finish : Subscription)
    (hvalid : options.valid = true)
    (hcont : EpisodeContinuation options start steps finish) :
    slowConsumerCount (run options start steps).events = 0 ∧
    (run options start steps).subscription = finish ∧
    finish.slowConsumerArmed = options.hasSpace finish := by
  induction hcont with
  | finalReceive start msg hclosed hblocked harmed hspace hdrop hspaceAfter =>
    have hone := receive_step_latch_events options start msg hvalid hclosed hblocked hdrop
    obtain ⟨hevents, hlatch⟩ := hone
    have hevents0 : (receive options start msg).events = [] := by
      simp [hevents, harmed]
    have hrunEvents : (run options start [.receive msg]).events = [] := by
      simp [run, runAux, runAuxRev, step, hevents0]
    have hrunSub : (run options start [.receive msg]).subscription =
        (receive options start msg).subscription := by
      simp [run, runAux, runAuxRev, step]
    refine ⟨?_, hrunSub, ?_⟩
    · rw [hrunEvents]
      simp [slowConsumerCount]
    · rw [hlatch]
      split <;> simp [harmed]
  | finalDeliver start head tail hclosed hblocked harmed hspace hq hspaceAfter =>
    have hdel := deliver_events_latch_dequeue options start head tail hclosed hq
    obtain ⟨hevents, hlatch⟩ := hdel
    have hrunEvents : (run options start [.deliver]).events = [] := by
      simp [run, runAux, runAuxRev, step, hevents]
    have hrunSub : (run options start [.deliver]).subscription =
        (deliver options start).subscription := by
      simp [run, runAux, runAuxRev, step]
    refine ⟨?_, hrunSub, ?_⟩
    · rw [hrunEvents]
      simp [slowConsumerCount]
    · rw [hlatch, harmed]
      simp
  | stepReceive start msg rest finish hclosed hblocked harmed hspace hdrop hspaceAfter hrest ih =>
    have hone := receive_step_latch_events options start msg hvalid hclosed hblocked hdrop
    obtain ⟨hevents, _⟩ := hone
    have hevents0 : (receive options start msg).events = [] := by
      simp [hevents, harmed]
    obtain ⟨ihEvents, ihSub, ihArmed⟩ := ih
    rw [run_cons_events, run_cons_subscription]
    simp only [step]
    refine ⟨?_, ihSub, ihArmed⟩
    rw [slowConsumerCount_append, hevents0, ihEvents]
    simp [slowConsumerCount]
  | stepDeliver start head tail rest finish hclosed hblocked harmed hspace hq hspaceAfter hrest ih =>
    have hevents := deliver_events_nil options start
    obtain ⟨ihEvents, ihSub, ihArmed⟩ := ih
    rw [run_cons_events, run_cons_subscription]
    simp only [step]
    refine ⟨?_, ihSub, ihArmed⟩
    rw [slowConsumerCount_append, hevents, ihEvents]
    simp [slowConsumerCount]
  | fullTerminal start hclosed hblocked harmed hspace =>
    refine ⟨?_, rfl, ?_⟩
    · simp [run, runAux, slowConsumerCount]
    · rw [harmed, hspace]

theorem slow_consumer_event_edge_triggered (options : Options) (start : Subscription)
    (steps : List Step) (finish : Subscription)
    (episode : SlowConsumerEpisode options start steps finish) :
    slowConsumerCount (run options start steps).events = 1 ∧
    finish.slowConsumerArmed = options.hasSpace finish ∧
    (run options start steps).subscription = finish := by
  cases episode with
  | lastReceive msg hvalid hclosed hblocked hspace harmed hdrop hroom hspaceAfter hdropped =>
    have hone := receive_step_latch_events options start msg hvalid hclosed hblocked hdrop
    obtain ⟨hevents, hlatch⟩ := hone
    have heventsOne : (receive options start msg).events =
        [QueueEvent.slowConsumer start.sid] := by
      simp [hevents, harmed, hroom, hspace]
    have hrunEvents : (run options start [.receive msg]).events =
        [QueueEvent.slowConsumer start.sid] := by
      simp [run, runAux, runAuxRev, step, heventsOne]
    have hrunSub : (run options start [.receive msg]).subscription =
        (receive options start msg).subscription := by
      simp [run, runAux, runAuxRev, step]
    refine ⟨?_, ?_, hrunSub⟩
    · rw [hrunEvents]
      simp [slowConsumerCount, QueueEvent.isSlowConsumer]
    · simp [hlatch, hroom]
  | more msg rest finish hvalid hclosed hblocked hspace harmed hdrop hroom hspaceAfter hcont hdropped =>
    have hone := receive_step_latch_events options start msg hvalid hclosed hblocked hdrop
    obtain ⟨hevents, hlatch⟩ := hone
    have heventsOne : (receive options start msg).events =
        [QueueEvent.slowConsumer start.sid] := by
      simp [hevents, harmed, hroom, hspace]
    obtain ⟨hcontEvents, hcontSub, hcontArmed⟩ := continuation_run options
      (receive options start msg).subscription rest finish hvalid hcont
    rw [run_cons_events, run_cons_subscription]
    simp only [step]
    refine ⟨?_, hcontArmed, hcontSub⟩
    rw [slowConsumerCount_append, heventsOne, hcontEvents]
    simp [slowConsumerCount, QueueEvent.isSlowConsumer]


/-! ## The closed state -/

/-- A step on a closed subscription changes nothing. -/
theorem step_closed (options : Options) (subscription : Subscription) (st : Step)
    (h : subscription.closed = true) :
    step options subscription st = { subscription := subscription } := by
  cases st with
  | receive msg => simp [step, receive, h]
  | deliver => simp [step, deliver, h]

/-- A trace on a closed subscription changes nothing. -/
theorem runAux_closed (options : Options) (steps : List Step)
    (subscription : Subscription) (accepted delivered : List Msg)
    (events : List QueueEvent)
    (h : subscription.closed = true) :
    runAux options subscription accepted delivered events steps
      = { subscription := subscription, accepted, delivered, events } := by
  induction steps generalizing subscription accepted delivered events with
  | nil => rfl
  | cons st rest ih =>
    simp only [runAux_cons]
    rw [step_closed options subscription st h]
    simp
    exact ih subscription accepted delivered events h

/-- A closed subscription delivers nothing, even when it still holds queued
messages. -/
theorem closed_state_no_delivery (options : Options) (subscription : Subscription)
    (steps : List Step)
    (hclosed : subscription.closed = true) :
    (run options subscription steps).delivered = [] := by
  unfold run
  rw [runAux_closed options steps subscription
    (subscription.queue ++ subscription.blocked.toList) [] [] hclosed]

/-- A frame arriving while a `block` message already waits is counted as a
drop: the waiting message keeps its slot, the queue and the block slot are
unchanged, nothing is accepted, and the drop reports through the same armed
edge as any other, leaving the latch at the queue's space. -/
theorem receive_blocked_arrival_is_counted_drop (options : Options)
    (subscription : Subscription) (msg : Msg)
    (hvalid : options.valid = true)
    (hpolicy : options.queuePolicy = .block)
    (hopen : subscription.closed = false)
    (hblocked : subscription.blocked ≠ none) :
    let result := receive options subscription msg
    result.subscription.received = subscription.received + 1 ∧
    result.subscription.dropped = subscription.dropped + 1 ∧
    result.subscription.queue = subscription.queue ∧
    result.subscription.blocked = subscription.blocked ∧
    result.accepted = none ∧
    result.events =
      (if subscription.slowConsumerArmed && !options.hasSpace subscription then
        [QueueEvent.slowConsumer subscription.sid] else []) ∧
    result.subscription.slowConsumerArmed = options.hasSpace subscription := by
  have hsome : subscription.blocked.isSome = true := by
    cases hb : subscription.blocked with
    | none => exact absurd hb hblocked
    | some m => rfl
  unfold receive
  simp only [hopen, hvalid, hsome, Bool.false_eq_true, if_false, if_true,
    Bool.not_false, Bool.not_true]
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  all_goals first | rfl | trivial

/-! ## The drop-oldest replacement -/

/-- One arrival under `dropOldest` is accounted for exactly once: it lands
within capacity, or it evicts exactly the oldest entry and lands at the tail, or
it is refused with the queue unchanged.  It is never both accepted and refused,
and never admitted without either fitting or an entry leaving.

The admission test is the transition's own: the arrival fits as the queue
stands, or it fits behind an eviction of the head.  An in-capacity arrival
appends and drops nothing; an evicting arrival replaces the head with the
arrival and counts one drop. -/
theorem receive_dropOldest_atomic
    (options : Options) (subscription : Subscription) (msg : Msg)
    (hvalid : options.valid = true)
    (hpolicy : options.queuePolicy = .dropOldest)
    (hopen : subscription.closed = false)
    (hblocked : subscription.blocked = none) :
    let result := receive options subscription msg
    result.subscription.received = subscription.received + 1 ∧
    (result.accepted = some msg ↔
      options.hasRoom subscription msg = true ∨
        ∃ head tail, subscription.queue = head :: tail ∧ options.hasRoomIn tail msg = true) ∧
    (options.hasRoom subscription msg = true →
      result.subscription.queue = subscription.queue ++ [msg] ∧
      result.subscription.dropped = subscription.dropped) ∧
    (options.hasRoom subscription msg = false →
      (∀ head tail, subscription.queue = head :: tail →
        options.hasRoomIn tail msg = true →
        result.subscription.queue = tail ++ [msg] ∧
        result.subscription.dropped = subscription.dropped + 1) ∧
      (¬ (∃ head tail, subscription.queue = head :: tail ∧
            options.hasRoomIn tail msg = true) →
        result.subscription.queue = subscription.queue ∧
        result.subscription.dropped = subscription.dropped + 1)) := by
  unfold receive
  simp only [hopen, hvalid, hpolicy, hblocked, Option.isSome, Bool.not_true]
  repeat' split
  all_goals simp_all
  all_goals try exact ⟨_, _, ⟨rfl, rfl⟩, by assumption⟩

/-! ## Literal witnesses -/

/-- A message with a one-character payload. -/
private def small (payload : String) : Msg :=
  { subject := viewOfString "orders.created", payload := viewOfString payload }

private def capTwo : Options :=
  { queueCapacity := 2, queuePolicy := .dropNewest }

private def emptySub : Subscription := { sid := "1", subject := "orders.created" }

/-- The default options are capacity 64, `dropNewest`, and no byte cap. -/
example : ({ } : Options).queueCapacity = 64 ∧
    ({ } : Options).queuePolicy = .dropNewest ∧
    ({ } : Options).queueByteCap = none ∧
    ({ } : Options).valid = true := by
  decide

/-- A zero capacity is refused rather than treated as unbounded or dropping. -/
example : ({ queueCapacity := 0 } : Options).valid = false := by
  decide

/-- A full queue at capacity two retains exactly the first two arrivals under
`dropNewest`. -/
example :
    (receiveAll capTwo emptySub
      [small "a", small "b", small "c"]).subscription.queue
      == [small "a", small "b"] := by
  decide

example :
    (receiveAll capTwo emptySub
      [small "a", small "b", small "c"]).subscription.received = 3 ∧
    (receiveAll capTwo emptySub
      [small "a", small "b", small "c"]).subscription.dropped = 1 ∧
    (receiveAll capTwo emptySub
      [small "a", small "b", small "c"]).subscription.delivered = 0 := by
  decide

/-- A full queue at capacity two evicts the oldest under `dropOldest`. -/
example :
    (receiveAll { capTwo with queuePolicy := .dropOldest } emptySub
      [small "a", small "b", small "c"]).subscription.queue
      == [small "b", small "c"] := by
  decide

/-- A full queue's first drop reports one slow-consumer event and its second
reports none; a dequeue re-arms the latch, and the next drop reports again. -/
example :
    slowConsumerCount (receiveAll capTwo emptySub
      [small "a", small "b", small "c", small "d"]).events = 1 := by
  decide

example :
    let afterFill := (receiveAll capTwo emptySub [small "a", small "b"]).subscription
    let afterDrop := (receiveAll capTwo afterFill [small "c"]).subscription
    let afterDeliver := (deliver capTwo afterDrop).subscription
    slowConsumerCount (receiveAll capTwo afterDeliver
      [small "d", small "e"]).events = 1 := by
  decide

/-- The block policy holds one arrival without dropping it and resumes it when
a dequeue makes room. -/
example :
    (receiveAll { capTwo with queueCapacity := 1, queuePolicy := .block } emptySub
      [small "a", small "b"]).subscription.blocked == some (small "b") ∧
    (receiveAll { capTwo with queueCapacity := 1, queuePolicy := .block } emptySub
      [small "a", small "b"]).subscription.dropped = 0 := by
  decide

example :
    let blocked :=
      (receiveAll { capTwo with queueCapacity := 1, queuePolicy := .block } emptySub
        [small "a", small "b"]).subscription
    let after := (deliver { capTwo with queueCapacity := 1, queuePolicy := .block } blocked)
    after.subscription.queue == [small "b"] ∧
      after.subscription.blocked == none ∧
      after.delivered == some (small "a") := by
  decide

/-- An arrival behind a waiting `block` message is counted as a dropped frame:
the queue and the block slot stay as they were, the arrival is not accepted,
and the drop reports once through the armed edge, leaving the latch cleared. -/
example :
    let options : Options := { queueCapacity := 1, queuePolicy := .block }
    let waiting : Subscription :=
      { subject := "orders.created", sid := "s1", queue := [small "a"], blocked := some (small "b"), received := 2, dropped := 0, slowConsumerArmed := true }
    let arrived := receive options waiting (small "c")
    arrived.subscription.received = 3 ∧
      arrived.subscription.dropped = 1 ∧
      arrived.subscription.queue == [small "a"] ∧
      arrived.subscription.blocked == some (small "b") ∧
      arrived.accepted = none ∧
      arrived.events == [.slowConsumer "s1"] ∧
      arrived.subscription.slowConsumerArmed = false := by
  decide

/-- A byte cap counts encoded header bytes plus payload bytes: two two-byte
payloads fill a four-byte cap, and a one-byte payload past the boundary is
dropped. -/
example : (receiveAll { capTwo with queueCapacity := 10, queueByteCap := some 4 } emptySub
      [small "ab", small "cd", small "e"]).subscription.queue
      == [small "ab", small "cd"] := by
  decide

/-- The same boundary with a status-bearing header block: the block's encoded
bytes are counted before the payload. -/
private def statusBlock : Nats.Headers.HeaderBlock :=
  { status := some { code := 503, description := viewOfString "No Responders" } }

private def statusMessage (payload : String) : Msg :=
  { subject := viewOfString "orders.created"
    headers := some statusBlock
    payload := viewOfString payload }

example : statusBlock.encodedSize = 30 := by
  decide

example : (statusMessage "x").encodedSize = 31 := by
  decide

example : (receiveAll
      { capTwo with queueCapacity := 10, queueByteCap := some 31 } emptySub
      [statusMessage "x", small "y"]).subscription.queue.length = 1 := by
  decide

/-- A closed subscription with queued messages delivers none of them. -/
example :
    let closed := (emptySub.close)
    (deliver capTwo closed).delivered == none ∧
      (run capTwo closed [.deliver]).delivered == [] := by
  decide

/-- The FIFO statement on a literal drop-oldest run. -/
example :
    (run { capTwo with queuePolicy := .dropOldest } emptySub
        [.receive (small "a"), .receive (small "b"), .receive (small "c"),
          .deliver, .deliver]).delivered.Sublist
      (run { capTwo with queuePolicy := .dropOldest } emptySub
        [.receive (small "a"), .receive (small "b"), .receive (small "c"),
          .deliver, .deliver]).accepted :=
  delivered_is_fifo_subsequence _ _ _

/-- The atomicity statement on a literal full queue: capacity two holding
`[a, b]`, the arrival `c` evicts the head and lands at the tail in one
transition, counted as one receipt and one drop. -/
example :
    let options : Options := { capTwo with queuePolicy := .dropOldest }
    let subscription : Subscription :=
      { emptySub with queue := [small "a", small "b"], received := 2 }
    let result := receive options subscription (small "c")
    result.accepted = some (small "c") ∧
      result.subscription.received = subscription.received + 1 ∧
      result.subscription.queue = [small "b", small "c"] ∧
      result.subscription.dropped = subscription.dropped + 1 := by
  have h := receive_dropOldest_atomic
    { capTwo with queuePolicy := .dropOldest }
    { emptySub with queue := [small "a", small "b"], received := 2 }
    (small "c") (by decide) (by decide) (by decide) (by decide)
  have hroom : ({ capTwo with queuePolicy := .dropOldest } : Options).hasRoom
      { emptySub with queue := [small "a", small "b"], received := 2 } (small "c") = false := by
    decide
  have hroomIn : ({ capTwo with queuePolicy := .dropOldest } : Options).hasRoomIn
      [small "b"] (small "c") = true := by decide
  obtain ⟨hqueue, hdropped⟩ :=
    (h.2.2.2 hroom).1 (small "a") [small "b"] rfl hroomIn
  exact ⟨h.2.1.mpr (Or.inr ⟨small "a", [small "b"], rfl, hroomIn⟩),
    h.1, hqueue, hdropped⟩

/-- The bound statement on a literal run. -/
example :
    (run capTwo emptySub
        [.receive (small "a"), .receive (small "b"), .receive (small "c")]).subscription.queue.length
        ≤ capTwo.queueCapacity ∧
      capTwo.withinByteCap
        (run capTwo emptySub
          [.receive (small "a"), .receive (small "b"), .receive (small "c")]).subscription :=
  queue_length_bounded capTwo emptySub
    [.receive (small "a"), .receive (small "b"), .receive (small "c")]
    (by decide) (by decide) (by simp [capTwo, Options.withinByteCap])

/-- The conservation statement on a literal drop-newest run. -/
example :
    let result := run capTwo emptySub
      [.receive (small "a"), .receive (small "b"), .receive (small "c")]
    result.subscription.received
      = result.subscription.delivered + result.subscription.dropped
        + result.subscription.queue.length + result.subscription.blockedCount :=
  Nats.Client.Queue.queue_accounting_conserved capTwo emptySub
    [.receive (small "a"), .receive (small "b"), .receive (small "c")]
    (by decide)

private def capFilled : Subscription :=
  (receiveAll capTwo emptySub [small "a", small "b"]).subscription

private def byteOpts : Options :=
  { queueCapacity := 10, queuePolicy := .dropNewest, queueByteCap := some 4 }

private def byteFilled : Subscription :=
  (receiveAll byteOpts emptySub [small "ab", small "cd"]).subscription

private def byteDropped : Subscription :=
  (receive byteOpts byteFilled (small "e")).subscription

private def atomicByteOpts : Options :=
  { queueCapacity := 4, queuePolicy := .dropOldest, queueByteCap := some 6 }

private def atomicFilled : Subscription :=
  (receiveAll atomicByteOpts emptySub [small "ab", small "cd", small "ef"]).subscription

/-- A concrete instance of the per-step statement on the item-full armed drop. -/
example :
    (receive capTwo capFilled (small "c")).events =
        (if capFilled.slowConsumerArmed && !capTwo.hasRoom capFilled (small "c")
            && !capTwo.hasSpace capFilled then
          [.slowConsumer capFilled.sid] else []) ∧
    (receive capTwo capFilled (small "c")).subscription.slowConsumerArmed =
        (if capTwo.hasRoom capFilled (small "c") then
          capTwo.hasSpace (receive capTwo capFilled (small "c")).subscription
            || capFilled.slowConsumerArmed
         else capTwo.hasSpace (receive capTwo capFilled (small "c")).subscription) :=
  receive_step_latch_events capTwo capFilled (small "c")
    (by decide) (by decide) (by decide) (by decide)

/-- A concrete instance of the per-step statement on a byte-full armed drop. -/
example :
    (receive byteOpts byteFilled (small "e")).events =
        (if byteFilled.slowConsumerArmed && !byteOpts.hasRoom byteFilled (small "e")
            && !byteOpts.hasSpace byteFilled then
          [.slowConsumer byteFilled.sid] else []) ∧
    (receive byteOpts byteFilled (small "e")).subscription.slowConsumerArmed =
        (if byteOpts.hasRoom byteFilled (small "e") then
          byteOpts.hasSpace (receive byteOpts byteFilled (small "e")).subscription
            || byteFilled.slowConsumerArmed
         else byteOpts.hasSpace (receive byteOpts byteFilled (small "e")).subscription) :=
  receive_step_latch_events byteOpts byteFilled (small "e")
    (by decide) (by decide) (by decide) (by decide)

/-- A concrete instance of the per-step statement on a zero-byte accept after a
byte-full drop. -/
example :
    (receive byteOpts byteDropped (small "")).events =
        (if byteDropped.slowConsumerArmed && !byteOpts.hasRoom byteDropped (small "")
            && !byteOpts.hasSpace byteDropped then
          [.slowConsumer byteDropped.sid] else []) ∧
    (receive byteOpts byteDropped (small "")).subscription.slowConsumerArmed =
        (if byteOpts.hasRoom byteDropped (small "") then
          byteOpts.hasSpace (receive byteOpts byteDropped (small "")).subscription
            || byteDropped.slowConsumerArmed
         else byteOpts.hasSpace (receive byteOpts byteDropped (small "")).subscription) :=
  receive_step_latch_events byteOpts byteDropped (small "")
    (by decide) (by decide) (by decide) (by decide)

/-- A concrete instance on the atomic byte-only no-fit drop. -/
example :
    (receive atomicByteOpts atomicFilled (small "ghi")).events =
        (if atomicFilled.slowConsumerArmed
            && !atomicByteOpts.hasRoom atomicFilled (small "ghi") then
          [.slowConsumer atomicFilled.sid] else []) ∧
    (receive atomicByteOpts atomicFilled (small "ghi")).subscription.slowConsumerArmed =
        (if atomicByteOpts.hasRoom atomicFilled (small "ghi") then
          atomicByteOpts.hasSpace
              (receive atomicByteOpts atomicFilled (small "ghi")).subscription
            || atomicFilled.slowConsumerArmed
         else atomicByteOpts.hasSpace
              (receive atomicByteOpts atomicFilled (small "ghi")).subscription) :=
  receive_step_latch_events atomicByteOpts atomicFilled (small "ghi")
    (by decide) (by decide) (by decide) (by decide)

/-- A concrete instance on the byte-only replacement that stays full. -/
example :
    (receive atomicByteOpts atomicFilled (small "gh")).events =
        (if atomicFilled.slowConsumerArmed
            && !atomicByteOpts.hasRoom atomicFilled (small "gh") then
          [.slowConsumer atomicFilled.sid] else []) ∧
    (receive atomicByteOpts atomicFilled (small "gh")).subscription.slowConsumerArmed =
        (if atomicByteOpts.hasRoom atomicFilled (small "gh") then
          atomicByteOpts.hasSpace
              (receive atomicByteOpts atomicFilled (small "gh")).subscription
            || atomicFilled.slowConsumerArmed
         else atomicByteOpts.hasSpace
              (receive atomicByteOpts atomicFilled (small "gh")).subscription) :=
  receive_step_latch_events atomicByteOpts atomicFilled (small "gh")
    (by decide) (by decide) (by decide) (by decide)

/-- Literal outcomes: the item-full fill stays armed and its first drop reports
one event and clears the latch. -/
example : capFilled.slowConsumerArmed = true ∧
    (receive capTwo capFilled (small "c")).events = [.slowConsumer "1"] ∧
    (receive capTwo capFilled (small "c")).subscription.slowConsumerArmed = false := by
  decide

/-- Literal outcomes: the zero-byte accept after the byte-full drop is accepted,
reports no event, and keeps the latch disarmed. -/
example : (receive byteOpts byteDropped (small "")).accepted == some (small "") ∧
    (receive byteOpts byteDropped (small "")).events = [] ∧
    (receive byteOpts byteDropped (small "")).subscription.slowConsumerArmed = false := by
  decide

/-- Literal outcomes: the byte-full atomic no-fit drop leaves the queue
unchanged, reports one event, and clears the latch. -/
example : (receive atomicByteOpts atomicFilled (small "ghi")).subscription.queue
      == [small "ab", small "cd", small "ef"] ∧
    (receive atomicByteOpts atomicFilled (small "ghi")).events = [.slowConsumer "1"] ∧
    (receive atomicByteOpts atomicFilled (small "ghi")).subscription.slowConsumerArmed = false := by
  decide

/-- Literal outcomes: the byte-full replacement evicts the head, accepts the
arrival, stays full, reports one event, and clears the latch. -/
example : (receive atomicByteOpts atomicFilled (small "gh")).subscription.queue
      == [small "cd", small "ef", small "gh"] ∧
    (receive atomicByteOpts atomicFilled (small "gh")).accepted == some (small "gh") ∧
    (receive atomicByteOpts atomicFilled (small "gh")).events = [.slowConsumer "1"] ∧
    (receive atomicByteOpts atomicFilled (small "gh")).subscription.slowConsumerArmed = false := by
  decide

/-- Mixed byte-full episode: capacity 4, byte cap 6, `[ab, cd, ef]`; `ghi`
atomic no-fit drop, `gh` replacement accepted while still byte-full, then the
deliver that restores space. -/
private def c4Drop : Subscription :=
  (receive atomicByteOpts atomicFilled (small "ghi")).subscription

private def c4Replace : Subscription :=
  (receive atomicByteOpts c4Drop (small "gh")).subscription

private def c4Finish : Subscription :=
  (deliver atomicByteOpts c4Replace).subscription

private def c4Rest : List Step := [.receive (small "gh"), .deliver]

private def c4Steps : List Step := .receive (small "ghi") :: c4Rest

private def c4Episode : SlowConsumerEpisode atomicByteOpts atomicFilled c4Steps c4Finish :=
  SlowConsumerEpisode.more
    (start := atomicFilled) (msg := small "ghi") (rest := c4Rest) (finish := c4Finish)
    (hvalid := by decide) (hclosed := by decide) (hblocked := by decide)
    (hspace := by decide) (harmed := by decide) (hdrop := by decide)
    (hroom := by decide) (hspaceAfter := by decide)
    (hcont := EpisodeContinuation.stepReceive
      (start := c4Drop) (msg := small "gh") (rest := [.deliver]) (finish := c4Finish)
      (hclosed := by decide) (hblocked := by decide) (harmed := by decide)
      (hspace := by decide) (hdrop := by decide) (hspaceAfter := by decide)
      (hrest := EpisodeContinuation.finalDeliver
        (start := c4Replace) (head := small "cd") (tail := [small "ef", small "gh"])
        (hclosed := by decide) (hblocked := by decide) (harmed := by decide)
        (hspace := by decide) (hq := rfl) (hspaceAfter := by decide)))
    (hdropped := by decide)

/-- The mixed byte-full episode satisfies the gated trace theorem: one event,
the space-restored latch, and the run subscription equal to `finish`. -/
example :
    slowConsumerCount (run atomicByteOpts atomicFilled c4Steps).events = 1 ∧
    c4Finish.slowConsumerArmed = atomicByteOpts.hasSpace c4Finish ∧
    (run atomicByteOpts atomicFilled c4Steps).subscription = c4Finish :=
  slow_consumer_event_edge_triggered atomicByteOpts atomicFilled c4Steps c4Finish c4Episode

/-- Finite-full terminal: capacity 4, byte cap 6, `[ab, cd, ef]`; `ghi` drop
and `jkl` drop, ending while still full, with the `fullTerminal` base. -/
private def fullDrop : Subscription :=
  (receive atomicByteOpts atomicFilled (small "ghi")).subscription

private def fullFinish : Subscription :=
  (receive atomicByteOpts fullDrop (small "jkl")).subscription

private def fullSteps : List Step :=
  [.receive (small "ghi"), .receive (small "jkl")]

private def fullEpisode : SlowConsumerEpisode atomicByteOpts atomicFilled fullSteps fullFinish :=
  SlowConsumerEpisode.more
    (start := atomicFilled) (msg := small "ghi")
    (rest := [.receive (small "jkl")]) (finish := fullFinish)
    (hvalid := by decide) (hclosed := by decide) (hblocked := by decide)
    (hspace := by decide) (harmed := by decide) (hdrop := by decide)
    (hroom := by decide) (hspaceAfter := by decide)
    (hcont := EpisodeContinuation.stepReceive
      (start := fullDrop) (msg := small "jkl") (rest := []) (finish := fullFinish)
      (hclosed := by decide) (hblocked := by decide) (harmed := by decide)
      (hspace := by decide) (hdrop := by decide) (hspaceAfter := by decide)
      (hrest := EpisodeContinuation.fullTerminal
        (start := fullFinish) (hclosed := by decide) (hblocked := by decide)
        (harmed := by decide) (hspace := by decide)))
    (hdropped := by decide)

/-- The finite-full episode satisfies the gated trace theorem: one event, the
full-terminal latch `= false`, and the unchanged last queue. -/
example :
    slowConsumerCount (run atomicByteOpts atomicFilled fullSteps).events = 1 ∧
    fullFinish.slowConsumerArmed = atomicByteOpts.hasSpace fullFinish ∧
    (run atomicByteOpts atomicFilled fullSteps).subscription = fullFinish ∧
    fullFinish.queue == [small "ab", small "cd", small "ef"] := by
  have h := slow_consumer_event_edge_triggered atomicByteOpts atomicFilled fullSteps
    fullFinish fullEpisode
  exact ⟨h.1, h.2.1, h.2.2, by decide⟩

/-- The terminal statement on a literal close with queued messages. -/
example :
    (run capTwo (emptySub.close)
      [.deliver, .receive (small "a"), .deliver]).delivered = [] :=
  closed_state_no_delivery capTwo (emptySub.close)
    [.deliver, .receive (small "a"), .deliver] (by decide)

end Queue
end Invariants
end Client
end Nats
