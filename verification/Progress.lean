module

public import Generated
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std

namespace Skiff.Progress

theorem follower_commit_index_spec (previous requested durable matched : U64) :
    ∃ next,
      Skiff.node.commit.follower_commit_index previous requested durable matched = .ok next ∧
      next.val = max previous.val (min (min requested.val durable.val) matched.val) := by
  let candidate := core.cmp.impls.OrdU64.min (core.cmp.impls.OrdU64.min requested durable) matched
  let next := core.cmp.impls.OrdU64.max previous candidate
  refine ⟨next, ?_, by simp [next, candidate]⟩
  simp [Skiff.node.commit.follower_commit_index, lift, next, candidate]

-- An older commit survives a change of leader even if the new match index is lower.
theorem follower_commit_index_safe (previous requested durable matched : U64)
    (already_durable : previous.val ≤ durable.val) :
    ∃ next,
      Skiff.node.commit.follower_commit_index previous requested durable matched = .ok next ∧
      previous.val ≤ next.val ∧ next.val ≤ durable.val ∧
      (previous.val < next.val → next.val ≤ requested.val ∧ next.val ≤ matched.val) := by
  obtain ⟨next, h_run, h_value⟩ := follower_commit_index_spec previous requested durable matched
  exact ⟨next, h_run, by omega⟩

-- The input `quorum` is the order statistic computed by the Rust caller.
-- It may be ahead of the local writer, even for a majority of remote voters.
theorem leader_commit_candidate_spec (localDurable quorum : U64) :
    ∃ candidate,
      Skiff.node.commit.leader_commit_candidate localDurable quorum = .ok candidate ∧
      candidate.val = min localDurable.val quorum.val := by
  let candidate := core.cmp.impls.OrdU64.min localDurable quorum
  exact ⟨candidate, by simp [Skiff.node.commit.leader_commit_candidate, candidate],
    by simp [candidate]⟩

theorem leader_commit_candidate_safe (localDurable quorum : U64) :
    ∃ candidate,
      Skiff.node.commit.leader_commit_candidate localDurable quorum = .ok candidate ∧
      candidate.val ≤ localDurable.val ∧ candidate.val ≤ quorum.val := by
  obtain ⟨candidate, ran, value⟩ := leader_commit_candidate_spec localDurable quorum
  exact ⟨candidate, ran, by omega, by omega⟩

-- Sending is allowed ahead of the local sync. Even if remote ACKs cover
-- that entry, the commit calculation cannot include it until local sync.
theorem unsynced_entry_stays_above_commit_candidate (localDurable quorum entry candidate : U64)
    (pendingSync : localDurable.val < entry.val)
    (computed : Skiff.node.commit.leader_commit_candidate localDurable quorum = .ok candidate) :
    candidate.val < entry.val := by
  obtain ⟨bound, ran, atMostLocal, _⟩ := leader_commit_candidate_safe localDurable quorum
  rw [computed] at ran
  simp at ran
  rw [ran]
  exact lt_of_le_of_lt atMostLocal pendingSync

theorem leader_commit_index_spec (previous candidate currentTerm : U64)
    (candidateTerm : Option U64) :
    ∃ next,
      Skiff.node.commit.leader_commit_index previous candidate candidateTerm currentTerm = .ok next ∧
      next.val = if candidateTerm = some currentTerm then max previous.val candidate.val
                 else previous.val := by
  cases candidateTerm with
  | none =>
    exact ⟨previous, rfl, by simp⟩
  | some term =>
    by_cases same : term = currentTerm
    · subst term
      let next := core.cmp.impls.OrdU64.max previous candidate
      exact ⟨next, by simp [Skiff.node.commit.leader_commit_index, next], by simp [next]⟩
    · exact ⟨previous, by simp [Skiff.node.commit.leader_commit_index, same], by simp [same]⟩

-- Compose the two Rust decisions used by the leader. A quorum index below
-- an existing commit does not retract it, and an older entry cannot advance it.
theorem leader_commit_index_safe (previous localDurable quorum currentTerm : U64)
    (candidateTerm : Option U64) (alreadyDurable : previous.val ≤ localDurable.val) :
    ∃ candidate next,
      Skiff.node.commit.leader_commit_candidate localDurable quorum = .ok candidate ∧
      Skiff.node.commit.leader_commit_index previous candidate candidateTerm currentTerm = .ok next ∧
      previous.val ≤ next.val ∧ next.val ≤ localDurable.val ∧
      (previous.val < next.val → next = candidate ∧ next.val ≤ quorum.val ∧
        candidateTerm = some currentTerm) := by
  obtain ⟨candidate, computed, atMostLocal, atMostQuorum⟩ :=
    leader_commit_candidate_safe localDurable quorum
  obtain ⟨next, updated, value⟩ :=
    leader_commit_index_spec previous candidate currentTerm candidateTerm
  refine ⟨candidate, next, computed, updated, ?_⟩
  split at value
  · rename_i same
    refine ⟨by omega, by omega, fun advanced => ⟨?_, by omega, same⟩⟩
    exact UScalar.eq_of_val_eq (by omega)
  · omega

-- Called before Rust schedules a suffix replacement. The actual cut keeps
-- everything before `incoming`, so the admitted range starts after commit.
theorem can_replace_suffix_spec (retainedTerm incomingTerm incoming committed durable tail : U64) :
    ∃ allowed,
      Skiff.node.log.can_replace_suffix retainedTerm incomingTerm incoming committed durable tail =
        .ok allowed ∧
      (allowed = true ↔ retainedTerm ≠ incomingTerm ∧ committed.val < incoming.val ∧
        durable = tail) := by
  use decide (retainedTerm ≠ incomingTerm ∧ committed.val < incoming.val ∧ durable = tail)
  by_cases sameTerm : retainedTerm = incomingTerm <;>
    by_cases aboveCommit : committed.val < incoming.val <;>
    by_cases synced : durable = tail <;>
    simp [Skiff.node.log.can_replace_suffix, sameTerm, aboveCommit, synced]

assert_no_sorry follower_commit_index_spec
assert_no_sorry follower_commit_index_safe
assert_no_sorry leader_commit_candidate_spec
assert_no_sorry leader_commit_candidate_safe
assert_no_sorry unsynced_entry_stays_above_commit_candidate
assert_no_sorry leader_commit_index_spec
assert_no_sorry leader_commit_index_safe
assert_no_sorry can_replace_suffix_spec

end Skiff.Progress
