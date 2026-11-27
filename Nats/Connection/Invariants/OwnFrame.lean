import Nats.Wire

namespace Nats.Connection.Invariants.OwnFrame

open Nats.Wire

/-- A completed frame is copied out of the read exactly as far as the frame
reaches: the copy is the read's leading `frameSize` bytes, taken from the read's
own backing array at the read's own start. -/
theorem ownFrame_copies_exact_prefix (s : View) (frameSize : Nat)
    (hframe : frameSize ≤ s.size) :
    ownFrame s frameSize = (viewRange s 0 frameSize).toByteArray ∧
      ownFrame s frameSize = s.byteArray.extract s.start (s.start + frameSize) := by
  refine ⟨rfl, ?_⟩
  unfold ownFrame
  rw [viewRange_toByteArray s 0 frameSize (Nat.zero_le _) hframe, Nat.add_zero]

/-! ## Witness

The witness holds one complete `MSG` frame — `MSG orders.created 1 5`, whose
five-byte body is `hello`, 31 bytes in all — inside a read whose backing array
starts four bytes before the frame and carries the first two bytes of the next
frame after it.  The read is 33 bytes, so the frame is a strict prefix, and the
backing-array start is nonzero. -/

/-- The complete `MSG` frame's bytes. -/
private def witnessFrame : Bytes := "MSG orders.created 1 5\r\nhello\r\n".toUTF8

/-- The read's backing array: an earlier frame's last four bytes, the complete
frame, and the next frame's first two bytes. -/
private def witnessBytes : Bytes :=
  "junk".toUTF8 ++ witnessFrame ++ "PI".toUTF8

/-- The read: a view of the whole frame and the next frame's partial bytes,
starting after the earlier frame's bytes. -/
private def witnessRead : View := witnessBytes.toByteSlice 4 37

private theorem witnessBytes_size : witnessBytes.size = 37 := by
  unfold witnessBytes witnessFrame
  decide

private theorem witnessRead_start : witnessRead.start = 4 := by
  unfold witnessRead
  rw [start_toByteSlice_range, witnessBytes_size]
  decide

private theorem witnessRead_stop : witnessRead.stop = 37 := by
  unfold witnessRead
  rw [stop_toByteSlice_range, witnessBytes_size]
  decide

private theorem witnessRead_size : witnessRead.size = 33 := by
  rw [show witnessRead.size = witnessRead.stop - witnessRead.start from rfl,
    witnessRead_start, witnessRead_stop]

/-- The absolute extraction from the read's backing array is the frame. -/
private theorem witnessRead_extract :
    witnessRead.byteArray.extract witnessRead.start (witnessRead.start + 31)
      = witnessFrame := by
  rw [witnessRead_start]
  show witnessRead.byteArray.extract 4 35 = witnessFrame
  unfold witnessRead
  rw [byteArray_toByteSlice]
  unfold witnessBytes witnessFrame
  decide

/-- The frame-relative range view copies the frame. -/
private theorem witnessRead_viewRange :
    (viewRange witnessRead 0 31).toByteArray = witnessFrame := by
  have hbound : 31 ≤ witnessRead.size := by
    rw [witnessRead_size]
    decide
  rw [viewRange_toByteArray witnessRead 0 31 (Nat.zero_le _) hbound]
  show witnessRead.byteArray.extract witnessRead.start (witnessRead.start + 31)
    = witnessFrame
  exact witnessRead_extract

/-- Witness: the 31-byte frame is copied out of a 33-byte read that starts at
backing-array offset 4, and both the frame-relative view and the absolute
backing-array slice are exactly the literal frame bytes. -/
example :
    ownFrame witnessRead 31 = witnessFrame ∧
      (viewRange witnessRead 0 31).toByteArray = witnessFrame ∧
      witnessRead.byteArray.extract witnessRead.start (witnessRead.start + 31)
        = witnessFrame := by
  have hbound : 31 ≤ witnessRead.size := by
    rw [witnessRead_size]
    decide
  have h := ownFrame_copies_exact_prefix witnessRead 31 hbound
  refine ⟨h.1.trans witnessRead_viewRange, witnessRead_viewRange, ?_⟩
  exact h.2.trans witnessRead_extract

end Nats.Connection.Invariants.OwnFrame
