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

-- The input `quorum` is the order statistic computed by the Rust caller.
-- It may be ahead of the local writer, even for a majority of remote voters.
theorem leader_commit_candidate_safe (localDurable quorum : U64) :
    ∃ candidate,
      Skiff.node.progress.leader_commit_candidate localDurable quorum = .ok candidate ∧
      candidate.val ≤ localDurable.val ∧ candidate.val ≤ quorum.val := by
  let candidate := core.cmp.impls.OrdU64.min localDurable quorum
  refine ⟨candidate, ?_, ?_, ?_⟩
  · simp [Skiff.node.progress.leader_commit_candidate, candidate]
  · simp [candidate]
  · simp [candidate]

-- Sending is allowed ahead of the local sync. Even if remote ACKs cover
-- that entry, the commit calculation cannot include it until local sync.
theorem unsynced_entry_stays_above_commit_candidate (localDurable quorum entry candidate : U64)
    (pendingSync : localDurable.val < entry.val)
    (computed : Skiff.node.progress.leader_commit_candidate localDurable quorum = .ok candidate) :
    candidate.val < entry.val := by
  obtain ⟨bound, ran, atMostLocal, _⟩ := leader_commit_candidate_safe localDurable quorum
  rw [computed] at ran
  simp at ran
  rw [ran]
  exact lt_of_le_of_lt atMostLocal pendingSync

assert_no_sorry follower_commit_index_spec
assert_no_sorry follower_commit_index_safe
assert_no_sorry leader_commit_candidate_safe
assert_no_sorry unsynced_entry_stays_above_commit_candidate

end Skiff.Progress
