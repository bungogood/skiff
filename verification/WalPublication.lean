module

public import StorageContract
import Mathlib.Util.AssertNoSorry

@[expose] public section

namespace Skiff.WalPublication

inductive Outcome where
  | interrupted
  | returned

/-- The candidate header and the new record bytes can reach storage independently.
The older checkpoint remains valid. Header and batch validation are abstracted
as a header naming its exact expected records and a comparison with the observed
ones. This assumes successful syncs survive and damaged or mismatched batches
do not pass checksum validation. -/
structure Image (Entry : Type) where
  stable : List Entry
  header : Option (List Entry)
  tail : List Entry

def recover [DecidableEq Entry] (image : Image Entry) : List Entry :=
  if image.header = some image.tail then image.stable ++ image.tail else image.stable

inductive Checkpoint (stable batch : List Entry) : Outcome → Image Entry → Prop where
  | interrupted (header : Bool) (observed : List Entry) :
      Checkpoint stable batch .interrupted
        ⟨stable, if header then some batch else none, observed⟩
  | returned : Checkpoint stable batch .returned ⟨stable, some batch, batch⟩

theorem recovery_preserves_stable_prefix [DecidableEq Entry]
    {stable batch : List Entry} {outcome : Outcome} {image : Image Entry}
    (step : Checkpoint stable batch outcome image) :
    stable <+: recover image ∧ recover image <+: stable ++ batch := by
  cases step with
  | interrupted header observed =>
    cases header <;> simp [recover]
    split
    · rename_i consistent
      subst observed
      simp
    · simp
  | returned => simp [recover]

theorem returned_publishes_batch [DecidableEq Entry]
    {stable batch : List Entry} {image : Image Entry}
    (step : Checkpoint stable batch .returned image) :
    recover image = stable ++ batch := by
  cases step
  simp [recover]

inductive Later {Entry : Type} [DecidableEq Entry] (start : Image Entry) : Image Entry → Prop where
  | same : Later start start
  | checkpoint {before after : Image Entry} {batch : List Entry} {outcome : Outcome}
      (history : Later start before) (step : Checkpoint (recover before) batch outcome after) :
      Later start after

theorem recovery_preserves_returned_prefix [DecidableEq Entry]
    {stable batch : List Entry} {published final : Image Entry}
    (step : Checkpoint stable batch .returned published) (history : Later published final) :
    stable ++ batch <+: recover final := by
  rw [← returned_publishes_batch step]
  induction history with
  | same => simp
  | checkpoint _ checkpoint ih => exact ih.trans (recovery_preserves_stable_prefix checkpoint).1

/-- An acknowledged checkpoint witnesses a stable prefix after any later
append-only checkpoint history. Suffix replacement has a separate contract. -/
theorem publishes_after_checkpoints {Entry : Type} [DecidableEq Entry]
    (final : Nat → Image Entry) :
    StorageContract.Publishes (fun voter entries =>
      ∃ stable batch published, entries = stable ++ batch ∧
        Checkpoint stable batch .returned published ∧ Later published (final voter))
      (fun voter => recover (final voter)) := by
  rintro voter entries ⟨stable, batch, published, rfl, synced, later⟩
  exact recovery_preserves_returned_prefix synced later

/-- After a durable cut, a replacement header cannot publish the obsolete tail
even if every old record passes its own record checksum. -/
theorem obsolete_suffix_is_not_published [DecidableEq Entry]
    {retained replacement obsolete : List Entry} (different : replacement ≠ obsolete) :
    recover ⟨retained, some replacement, obsolete⟩ = retained := by
  simp [recover, different]

/-- Image and WAL files can become durable and be reclaimed independently.
The root selects both components from the same generation. -/
structure SnapshotFiles (Snapshot Log : Type) where
  newRoot : Bool
  oldImage : Option Snapshot
  oldLog : Option Log
  newImage : Option Snapshot
  newLog : Option Log

def recoverSnapshot (disk : SnapshotFiles Snapshot Log) : Option (Snapshot × Log) :=
  let (image, log) := if disk.newRoot then (disk.newImage, disk.newLog)
    else (disk.oldImage, disk.oldLog)
  match image, log with
  | some image, some log => some (image, log)
  | _, _ => none

/-- Adapter obligations: sync new files before publishing their root; sync
the root before returning or unlinking old files. Before the root sync a
crash may expose either root. The model assumes successful syncs survive. -/
inductive SelectSnapshot (oldImage newImage : Snapshot) (oldLog newLog : Log) :
    Outcome → SnapshotFiles Snapshot Log → Prop where
  | staging (imageDurable logDurable : Bool) :
      SelectSnapshot oldImage newImage oldLog newLog .interrupted
        ⟨false, some oldImage, some oldLog,
          if imageDurable then some newImage else none,
          if logDurable then some newLog else none⟩
  | renamed (newRoot : Bool) :
      SelectSnapshot oldImage newImage oldLog newLog .interrupted
        ⟨newRoot, some oldImage, some oldLog, some newImage, some newLog⟩
  | synced (outcome : Outcome) (imageRemoved logRemoved : Bool) :
      SelectSnapshot oldImage newImage oldLog newLog outcome
        ⟨true, if imageRemoved then none else some oldImage,
          if logRemoved then none else some oldLog, some newImage, some newLog⟩

theorem snapshot_recovery_selects_one_generation
    (step : SelectSnapshot oldImage newImage oldLog newLog outcome disk) :
    recoverSnapshot disk = some (oldImage, oldLog) ∨
      recoverSnapshot disk = some (newImage, newLog) := by
  cases step with
  | staging => simp [recoverSnapshot]
  | renamed newRoot => cases newRoot <;> simp [recoverSnapshot]
  | synced => simp [recoverSnapshot]

theorem returned_snapshot_survives_reclamation
    (step : SelectSnapshot oldImage newImage oldLog newLog .returned disk) :
    recoverSnapshot disk = some (newImage, newLog) := by
  cases step
  simp [recoverSnapshot]

assert_no_sorry recovery_preserves_stable_prefix
assert_no_sorry returned_publishes_batch
assert_no_sorry recovery_preserves_returned_prefix
assert_no_sorry obsolete_suffix_is_not_published
assert_no_sorry snapshot_recovery_selects_one_generation
assert_no_sorry returned_snapshot_survives_reclamation

end Skiff.WalPublication
