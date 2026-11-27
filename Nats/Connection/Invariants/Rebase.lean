import Nats.Wire

namespace Nats.Connection.Invariants.Rebase

open Nats.Wire

/-- Moving a field view onto the completed frame's own bytes changes only the
backing array: the field keeps the exact start and stop it covered in the read,
shifted by the read's start, and the rebased view covers the owner. -/
theorem rebase_owner_and_frame_offsets (owner : Bytes) (read field : View)
    (frameSize : Nat) (hframe : frameSize ≤ read.size)
    (howner : owner.size = frameSize)
    (hfieldStart : read.start ≤ field.start)
    (hfieldStop : field.stop ≤ read.start + frameSize) :
    (rebase owner read field).byteArray = owner ∧
      (rebase owner read field).start = field.start - read.start ∧
      (rebase owner read field).stop = field.stop - read.start := by
  have hownerStart : (viewOfBytes owner).start = 0 := by
    simp only [viewOfBytes]
    rw [start_toByteSlice]
  have hownerSize : (viewOfBytes owner).size = owner.size := by
    simp only [viewOfBytes]
    rw [size_toByteSlice_whole]
  have hfieldOrder : field.start ≤ field.stop := ByteSlice.start_le_stop field
  have hfieldLe : field.start - read.start ≤ field.stop - read.start := by
    omega
  have hfieldStopLe : field.stop - read.start ≤ (viewOfBytes owner).size := by
    rw [hownerSize, howner]
    omega
  unfold rebase
  refine ⟨?_, ?_, ?_⟩
  · rw [viewRange_byteArray]
    simp only [viewOfBytes]
    rw [byteArray_toByteSlice]
  · rw [viewRange_start_of_le (viewOfBytes owner) (field.start - read.start)
      (field.stop - read.start) hfieldLe hfieldStopLe, hownerStart, Nat.zero_add]
  · rw [viewRange_stop_of_le (viewOfBytes owner) (field.start - read.start)
      (field.stop - read.start) hfieldLe hfieldStopLe, hownerStart, Nat.zero_add]

/-! ## Witness

The witness holds one complete `MSG` frame — `MSG a 1 2`, whose two-byte body is
`hi`, 15 bytes in all — inside a read whose backing array starts four bytes
before the frame and carries two bytes of the next frame after it.  The read view
is exactly the frame — fifteen bytes starting at backing-array offset 4 — while
the backing array carries the prefix and suffix bytes outside the view; the field
is the one-byte subject `a`, a proper subview at frame offset 4. -/

/-- The complete `MSG` frame's bytes. -/
private def witnessFrame : Bytes := "MSG a 1 2\r\nhi\r\n".toUTF8

/-- The read's backing array: an earlier frame's last four bytes, the complete
frame, and the next frame's first two bytes. -/
private def witnessBytes : Bytes :=
  "junk".toUTF8 ++ witnessFrame ++ "XY".toUTF8

/-- The read: the whole frame, starting after the earlier frame's bytes. -/
private def witnessRead : View := witnessBytes.toByteSlice 4 19

/-- The field: the subject `a`, a proper subview of the frame at offset 4. -/
private def witnessField : View := viewRange witnessRead 4 5

private theorem witnessFrame_size : witnessFrame.size = 15 := by
  unfold witnessFrame
  decide

private theorem witnessBytes_size : witnessBytes.size = 21 := by
  unfold witnessBytes witnessFrame
  decide

private theorem witnessRead_start : witnessRead.start = 4 := by
  unfold witnessRead
  rw [start_toByteSlice_range, witnessBytes_size]
  decide

private theorem witnessRead_stop : witnessRead.stop = 19 := by
  unfold witnessRead
  rw [stop_toByteSlice_range, witnessBytes_size]
  decide

private theorem witnessRead_size : witnessRead.size = 15 := by
  rw [show witnessRead.size = witnessRead.stop - witnessRead.start from rfl,
    witnessRead_stop, witnessRead_start]

private theorem witnessField_start : witnessField.start = 8 := by
  unfold witnessField
  rw [viewRange_start_of_le witnessRead 4 5 (by decide)
    (by rw [witnessRead_size]; decide), witnessRead_start]

private theorem witnessField_stop : witnessField.stop = 9 := by
  unfold witnessField
  rw [viewRange_stop_of_le witnessRead 4 5 (by decide)
    (by rw [witnessRead_size]; decide), witnessRead_start]

/-- Witness: the read view is exactly the 15-byte frame, which starts at
backing-array offset 4, with the subject as a proper subview at frame offset 4;
rebasing the field onto the frame verifies the owner backing and the exact
frame-relative start and stop. -/
example :
    (rebase witnessFrame witnessRead witnessField).byteArray = witnessFrame ∧
      (rebase witnessFrame witnessRead witnessField).start = 4 ∧
      (rebase witnessFrame witnessRead witnessField).stop = 5 := by
  have h := rebase_owner_and_frame_offsets witnessFrame witnessRead witnessField 15
    (by rw [witnessRead_size]; decide)
    witnessFrame_size
    (by rw [witnessField_start, witnessRead_start]; decide)
    (by rw [witnessField_stop, witnessRead_start]; decide)
  obtain ⟨hbacking, hstart, hstop⟩ := h
  refine ⟨hbacking, ?_, ?_⟩
  · rw [hstart, witnessField_start, witnessRead_start]
  · rw [hstop, witnessField_stop, witnessRead_start]

end Nats.Connection.Invariants.Rebase
