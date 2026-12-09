/-
  The coalescing count carried by the transport's single latest-event slot.

  A lifecycle event published while another is still unread replaces it, and
  the replacement counts the events it suppressed.  The count saturates at the
  largest `UInt64` rather than wrapping, with a flag recording that saturation.
  Keeping the transition here lets its boundary states be exercised without a
  socket, a peer, or a clock.
-/
namespace Nats
namespace Transport
namespace TCP

/-- The coalescing count a lifecycle event carries, together with the flag that
records whether it has saturated. -/
structure CoalescedEventCounter where
  /-- How many unread events the slot's latest event replaced. -/
  count : UInt64 := 0
  /-- Whether the count has saturated at the largest `UInt64`. -/
  overflow : Bool := false
  deriving Repr, BEq

/-- Fold one more superseded event into the count.

The count is exact below its largest value.  The increment that reaches that
maximum leaves `overflow` clear; the next increment saturates with `overflow`
set, and every later increment stays there rather than wrapping to zero. -/
def CoalescedEventCounter.increment (counter : CoalescedEventCounter) : CoalescedEventCounter :=
  if counter.count == 0xFFFFFFFFFFFFFFFF then
    { counter with overflow := true }
  else
    { counter with count := counter.count + 1 }

end TCP
end Transport
end Nats
