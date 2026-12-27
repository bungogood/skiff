module

public import Mathlib.Data.List.Infix

@[expose] public section

namespace Skiff.StorageContract

/-- A completion witnesses exact entries in the corresponding stable log.
The stable log is taken at the evidence point, not after arbitrary suffix replacement. -/
def Publishes {Entry : Type} (confirmed : Nat → List Entry → Prop)
    (stable : Nat → List Entry) : Prop :=
  ∀ voter entries, confirmed voter entries → entries <+: stable voter

/-- Memory storage retains only the synced entries on a simulated restart. -/
def recoverMemory {Entry : Type} (buffered : List Entry) (synced : Nat) : List Entry :=
  buffered.take synced

theorem memory_restart_after_sync {Entry : Type} (synced extra : List Entry) :
    recoverMemory (synced ++ extra) synced.length = synced := by
  simp [recoverMemory]

theorem memory_publishes {Entry : Type} (buffered : Nat → List Entry) (synced : Nat → Nat) :
    Publishes
      (fun voter entries => ∃ through ≤ synced voter, entries = (buffered voter).take through)
      (fun voter => recoverMemory (buffered voter) (synced voter)) := by
  rintro voter entries ⟨through, durable, rfl⟩
  exact List.take_prefix_take_left durable

end Skiff.StorageContract
