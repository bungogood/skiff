module

public import Mathlib.Data.List.Infix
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

/-- After a durable cut, a replacement header cannot publish the obsolete tail
even if every old record passes its own record checksum. -/
theorem obsolete_suffix_is_not_published [DecidableEq Entry]
    {retained replacement obsolete : List Entry} (different : replacement ≠ obsolete) :
    recover ⟨retained, some replacement, obsolete⟩ = retained := by
  simp [recover, different]

assert_no_sorry recovery_preserves_stable_prefix
assert_no_sorry returned_publishes_batch
assert_no_sorry recovery_preserves_returned_prefix
assert_no_sorry obsolete_suffix_is_not_published

end Skiff.WalPublication
