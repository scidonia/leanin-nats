/-
  A client subscription's delivery queue and the options that bound it.

  A subscription is one sid, the subject it was made on, its queue group when
  it joined one, and the bounded state the client keeps for it: a FIFO of
  messages the server has delivered but the caller has not taken yet, at most
  one message held because the queue is full under the `block` policy, and the
  counters that account for every message the queue has seen.

  The queue is bounded by two independent limits in `Options`: a positive item
  capacity and an optional byte cap.  The byte cap counts a message's encoded
  header block plus its payload, which is the size the wire carries for an
  `HMSG`.  A capacity below one is not usable (`Options.valid`), so no
  configuration leaves the queue unbounded.

  `slowConsumerArmed` is the rising-edge latch: it is set while a full episode
  has not yet reported its first drop, cleared by that report, and set again
  only once the queue has room.  `closed` is the terminal flag; a closed
  subscription retains its queued messages but delivers none of them.

  This module is data only.  It reads no clock, performs no IO, and says
  nothing about a transport.
-/
import Nats.Msg

namespace Nats

/-- What to do with an arriving message when the queue has no room for it. -/
inductive QueuePolicy where
  /-- Count the arriving message as dropped and leave the queue as it is. -/
  | dropNewest
  /-- Remove the single oldest queued message and enqueue the arrival only when
  the arrival fits both limits after that removal; otherwise leave the queue
  unchanged and drop the arriving message. -/
  | dropOldest
  /-- Hold at most one arriving message outside the queue until it has room. -/
  | block
  deriving Repr, BEq, DecidableEq, Inhabited

/-- The client options that bound a subscription's delivery queue.

`queueCapacity` is the maximum number of messages the FIFO holds, and must be
at least one.  `queueByteCap` is the optional maximum number of encoded bytes
the FIFO holds; `none` means only the item capacity applies.  `dropNewest` is
the default policy. -/
structure Options where
  /-- The maximum number of queued messages; must be at least one. -/
  queueCapacity : Nat := 64
  /-- What to do when an arriving message does not fit. -/
  queuePolicy : QueuePolicy := .dropNewest
  /-- The optional cap on encoded header bytes plus payload bytes in the queue. -/
  queueByteCap : Option Nat := none
  deriving Repr, BEq, Inhabited

/-- Whether the options describe a usable bounded queue: the capacity is at
least one.  A queue with capacity zero is refused rather than treated as an
unbounded or a dropping queue. -/
def Options.valid (options : Options) : Bool := options.queueCapacity > 0

namespace Headers

/-- The byte length of the canonical encoding of a parsed header block: the
`NATS/1.0` line, whose optional status continues on that same line, every
`key: value` line in order, and the terminating blank line.  `parseHeaders`
accepts only this form, so for a parsed block this is exactly the size of the
segment it came from. -/
def HeaderBlock.encodedSize (block : HeaderBlock) : Nat :=
  (match block.status with
   | none =>
     -- the version line's own CRLF
     versionToken.size + 2
   | some status =>
     -- the same line continues: a space, the three-digit code, an optional
     -- space and description, then one CRLF
     versionToken.size + 1 + 3
       + (if status.description.size = 0 then 0 else 1 + status.description.size) + 2)
    + block.fields.foldl
        (fun total pair => total + pair.1.size + 2 + pair.2.size + 2) 0
    + 2

end Headers

/-- The bytes one message contributes to a subscription's byte cap: its
encoded header block when it carries one, plus its payload.  A plain `MSG`
contributes only its payload. -/
def Msg.encodedSize (msg : Msg) : Nat :=
  (match msg.headers with
   | none => 0
   | some block => block.encodedSize) + msg.payload.size

/-- The total encoded byte size of a list of messages, in order. -/
def messageBytes : List Msg → Nat
  | [] => 0
  | msg :: rest => msg.encodedSize + messageBytes rest

/-- One subscription's bounded delivery state.

`queue` is the FIFO the caller drains, oldest first.  `blocked` is the single
message the `block` policy holds when an arrival cannot enter `queue`; it is
not part of `queue` until a dequeue makes room.  `received` counts the arrivals
the queue took account of, whether the message entered the queue, waited in
`blocked`, or was dropped.  An arrival while the `block` slot is occupied
increments `received` and `dropped` without replacing the earlier pending
message.  `delivered` counts the messages a dequeue returned, and `dropped`
counts the messages removed or refused at the bound. -/
structure Subscription where
  /-- The subject the subscription was made on. -/
  subject : String
  /-- The queue group it joined, when it joined one. -/
  queueGroup : Option String := none
  /-- The id the server names this subscription by. -/
  sid : String
  /-- The messages waiting for the caller, oldest first. -/
  queue : List Msg := []
  /-- The one message the `block` policy holds until the queue has room. -/
  blocked : Option Msg := none
  /-- The arrivals the queue has accounted for. -/
  received : Nat := 0
  /-- The messages a dequeue has returned. -/
  delivered : Nat := 0
  /-- The messages the bound has dropped. -/
  dropped : Nat := 0
  /-- Whether a full episode's first drop has yet to be reported. -/
  slowConsumerArmed : Bool := true
  /-- Whether the subscription has been closed. -/
  closed : Bool := false
  deriving Repr, BEq, Inhabited

/-- The number of messages held outside the queue: at most one. -/
def Subscription.blockedCount (subscription : Subscription) : Nat :=
  if subscription.blocked.isSome then 1 else 0

/-- The encoded bytes the queue holds now. -/
def Subscription.queueBytes (subscription : Subscription) : Nat :=
  messageBytes subscription.queue

/-- Close a subscription.  Its queued messages stay in the state, but a closed
subscription delivers none of them and accepts no later arrival. -/
def Subscription.close (subscription : Subscription) : Subscription :=
  { subscription with closed := true }

end Nats
