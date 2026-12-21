module

public import Generated
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std

namespace Skiff.Progress

theorem follower_commit_index_spec (previous requested durable matched : U64) :
    ∃ next,
      Skiff.node.progress.follower_commit_index previous requested durable matched = .ok next ∧
      next.val = max previous.val (min (min requested.val durable.val) matched.val) := by
  let candidate := core.cmp.impls.OrdU64.min (core.cmp.impls.OrdU64.min requested durable) matched
  let next := core.cmp.impls.OrdU64.max previous candidate
  refine ⟨next, ?_, by simp [next, candidate]⟩
  simp [Skiff.node.progress.follower_commit_index, lift, next, candidate]

-- An older commit survives a change of leader even if the new match index is lower.
theorem follower_commit_index_safe (previous requested durable matched : U64)
    (already_durable : previous.val ≤ durable.val) :
    ∃ next,
      Skiff.node.progress.follower_commit_index previous requested durable matched = .ok next ∧
      previous.val ≤ next.val ∧ next.val ≤ durable.val ∧
      (previous.val < next.val → next.val ≤ requested.val ∧ next.val ≤ matched.val) := by
  obtain ⟨next, h_run, h_value⟩ := follower_commit_index_spec previous requested durable matched
  exact ⟨next, h_run, by omega⟩

assert_no_sorry follower_commit_index_spec
assert_no_sorry follower_commit_index_safe

end Skiff.Progress
