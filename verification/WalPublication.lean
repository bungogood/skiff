module

public import Mathlib.Data.List.Infix
import Mathlib.Util.AssertNoSorry

@[expose] public section

namespace Skiff.WalPublication

/-- One active append-only segment, abstracting validated headers to the record count
of the newest valid generation. The data may contain records beyond that count. -/
structure Image (Entry : Type) where
  records : List Entry
  headerCount : Nat

def recover (image : Image Entry) : List Entry :=
  image.records.take image.headerCount

private theorem recover_all (records : List Entry) :
    recover ⟨records, records.length⟩ = records := by
  change records.take records.length = records
  exact List.take_length

private theorem recover_at_header (committed tail : List Entry) :
    recover ⟨committed ++ tail, committed.length⟩ = committed := by
  change (committed ++ tail).take committed.length = committed
  simp

inductive Outcome where
  | interrupted
  | returned

/-- The old valid header survives a write to the other slot. A new valid header can
be visible before the second sync returns, but it is written only after the data
sync. This abstracts away torn record bytes, assuming torn headers are rejected
and prior synced bytes survive. The next attempt may overwrite the unpublished tail. -/
inductive Checkpoint {Entry : Type} (before : Image Entry) (batch : List Entry) :
    Outcome → Image Entry → Prop where
  | oldHeader (written : List Entry) (batch_prefix : written <+: batch) :
      Checkpoint before batch .interrupted
        ⟨recover before ++ written, (recover before).length⟩
  | newHeader :
      Checkpoint before batch .interrupted
        ⟨recover before ++ batch, (recover before ++ batch).length⟩
  | returned :
      Checkpoint before batch .returned
        ⟨recover before ++ batch, (recover before ++ batch).length⟩

theorem checkpoint_preserves_prefix {before after : Image Entry} {batch : List Entry}
    {outcome : Outcome} (step : Checkpoint before batch outcome after) :
    recover before <+: recover after ∧ recover after <+: recover before ++ batch := by
  cases step with
  | oldHeader written _ =>
    rw [recover_at_header]
    exact ⟨by simp, ⟨batch, rfl⟩⟩
  | newHeader | returned =>
    rw [recover_all]
    exact ⟨⟨batch, rfl⟩, by simp⟩

theorem returned_publishes_exact_batch {before after : Image Entry} {batch : List Entry}
    (step : Checkpoint before batch .returned after) :
    recover after = recover before ++ batch := by
  cases step
  exact recover_all _

inductive Later {Entry : Type} (start : Image Entry) : Image Entry → Prop where
  | same : Later start start
  | checkpoint {before after : Image Entry} {batch : List Entry} {outcome : Outcome}
      (history : Later start before) (step : Checkpoint before batch outcome after) :
      Later start after

theorem recovery_preserves_returned_prefix {before published final : Image Entry}
    {batch : List Entry} (step : Checkpoint before batch .returned published)
    (history : Later published final) :
    recover before ++ batch <+: recover final := by
  rw [← returned_publishes_exact_batch step]
  induction history with
  | same => simp
  | checkpoint _ checkpoint ih => exact ih.trans (checkpoint_preserves_prefix checkpoint).1

assert_no_sorry checkpoint_preserves_prefix
assert_no_sorry returned_publishes_exact_batch
assert_no_sorry recovery_preserves_returned_prefix

end Skiff.WalPublication
