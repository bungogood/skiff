module

public import CoreSafety
public import Progress

@[expose] public section

namespace Skiff.CommitCertificate

open Aeneas Aeneas.Std

theorem rust_advance_match (previous sent reported next : U64) (probing : Bool)
    (updated : Skiff.node.replication.advance_match previous sent reported probing =
      .ok (some next)) :
    reported.val ≤ sent.val ∧ next.val = max previous.val reported.val := by
  unfold Skiff.node.replication.advance_match at updated
  split at updated
  · simp at updated
  · rename_i within
    change ¬sent.val < reported.val at within
    refine ⟨Nat.le_of_not_gt within, ?_⟩
    have value (h : core.cmp.impls.OrdU64.max previous reported = next) :
        next.val = max previous.val reported.val := by
      rw [← h]
      simp
    split at updated
    · split at updated
      · exact value (by simpa [lift] using updated)
      · simp at updated
    · exact value (by simpa [lift] using updated)

/-- This is the rank used by `advance_leader_commit`: sort one watermark per
voter (including the leader), then start at `len - quorum`. Keep voter IDs in
the proof so equal watermarks still represent distinct voters. -/
theorem majority_at_rank {members : Finset Nat} {ordered : List Nat}
    (matched : Nat → Nat)
    (membership : ordered.toFinset = members) (distinct : ordered.Nodup)
    (sorted : ordered.Pairwise fun a b => matched a ≤ matched b)
    (rankBound : ordered.length - (members.card / 2 + 1) < ordered.length) :
    ∃ voters : Finset Nat, voters ⊆ members ∧ members.card < 2 * voters.card ∧
      ∀ voter ∈ voters, matched ordered[ordered.length - (members.card / 2 + 1)] ≤ matched voter := by
  let rank := ordered.length - (members.card / 2 + 1)
  let voters := (ordered.drop rank).toFinset
  have count : members.card = ordered.length :=
    membership ▸ List.toFinset_card_of_nodup distinct
  have quorumCount : voters.card = members.card / 2 + 1 := by
    change (ordered.drop rank).toFinset.card = _
    rw [List.toFinset_card_of_nodup ((List.drop_sublist rank ordered).nodup distinct),
      List.length_drop]
    dsimp [rank]
    omega
  refine ⟨voters, ?_, by omega, ?_⟩
  · intro voter member
    rw [← membership, List.mem_toFinset]
    exact List.mem_of_mem_drop (List.mem_toFinset.mp member)
  · intro voter member
    have inSuffix : voter ∈ ordered.drop rank := List.mem_toFinset.mp member
    have sortedSuffix : (ordered.drop rank).Pairwise (fun a b => matched a ≤ matched b) :=
      sorted.drop
    rw [List.drop_eq_getElem_cons rankBound] at inSuffix sortedSuffix
    rcases List.mem_cons.mp inSuffix with rfl | later
    · exact Nat.le_refl _
    · exact (List.pairwise_cons.mp sortedSuffix).1 voter later

/-- A recorded match points to a historical durable copy of the leader's
exact prefix at that index. Delayed ACKs do not assert that the voter still
has the same log at the instant the leader receives the ACK. -/
def ExactMatch {Entry : Type} (confirmed : Nat → List Entry → Prop)
    (log : List Entry) (voter through : Nat) : Prop :=
  confirmed voter (log.take through)

/-- A history within one leadership term. Changing term discards all peer
watermarks. A report carries the exact prefix witnessed at publication;
the Rust refinement must construct that witness from the ACK path. Local
storage publication supplies the same evidence for the leader's slot. -/
inductive MatchHistory {Entry : Type} (confirmed : Nat → List Entry → Prop) :
    List Entry → (Nat → Nat) → Prop where
  | start (log : List Entry) (empty : ∀ voter, confirmed voter []) :
      MatchHistory confirmed log (fun _ => 0)
  | grow {log matched} (history : MatchHistory confirmed log matched) (suffix : List Entry) :
      MatchHistory confirmed (log ++ suffix) matched
  | report {log matched} (history : MatchHistory confirmed log matched)
      (voter : Nat) (copy : List Entry) (agrees : copy <+: log) (durable : confirmed voter copy) :
      MatchHistory confirmed log
        (Function.update matched voter (max (matched voter) copy.length))

theorem reachable_matches_are_exact {Entry : Type} {confirmed : Nat → List Entry → Prop}
    {log : List Entry} {matched : Nat → Nat} (history : MatchHistory confirmed log matched) :
    ∀ voter, matched voter ≤ log.length ∧ ExactMatch confirmed log voter (matched voter) := by
  induction history with
  | start log empty =>
    intro voter
    simpa [ExactMatch] using empty voter
  | @grow log matched _ suffix ih =>
    intro voter
    obtain ⟨bound, exactMatch⟩ := ih voter
    exact ⟨by simp [bound.trans (Nat.le_add_right ..)],
      by simpa [ExactMatch, List.take_append_of_le_length bound] using exactMatch⟩
  | @report log matched _ source copy agrees durable ih =>
    intro voter
    by_cases same : voter = source
    · subst voter
      simp only [Function.update_self]
      by_cases covered : copy.length ≤ matched source
      · simpa only [max_eq_left covered] using ih source
      · rw [max_eq_right (Nat.le_of_not_ge covered)]
        exact ⟨agrees.length_le, by simpa only [ExactMatch,
          ← List.prefix_iff_eq_take.mp agrees] using durable⟩
    · simpa only [Function.update_of_ne same] using ih voter

/-- Recording a successful Rust match update preserves the modeled history
when the report is backed by a witnessed durable copy. -/
theorem record_rust_match {Entry : Type} {confirmed : Nat → List Entry → Prop}
    {log : List Entry} {matched : Nat → Nat} (history : MatchHistory confirmed log matched)
    (voter : Nat) (copy : List Entry) (agrees : copy <+: log) (durable : confirmed voter copy)
    (previous sent reported next : U64) (probing : Bool)
    (previousIndex : previous.val = matched voter) (reportedIndex : reported.val = copy.length)
    (updated : Skiff.node.replication.advance_match previous sent reported probing =
      .ok (some next)) :
    MatchHistory confirmed log (Function.update matched voter next.val) := by
  rw [(rust_advance_match previous sent reported next probing updated).2,
    previousIndex, reportedIndex]
  exact history.report voter copy agrees durable

/-- The extracted commit calculation, composed with the production quorum
rank, gives a distinct majority for the exact committed entries in a
`MatchHistory`. The voted-for entries and ACKs are not supplied by the
index calculation itself. -/
theorem advancing_commit_has_exact_majority {Entry : Type}
    {log : List Entry} {confirmed : Nat → List Entry → Prop}
    {members : Finset Nat} {ordered : List Nat} (matched : Nat → Nat) (termOf : Entry → U64)
    (membership : ordered.toFinset = members) (distinct : ordered.Nodup)
    (sorted : ordered.Pairwise fun a b => matched a ≤ matched b)
    (rankBound : ordered.length - (members.card / 2 + 1) < ordered.length)
    (history : MatchHistory confirmed log matched)
    (previous localDurable quorum currentTerm candidate next : U64)
    (candidateTerm : Option U64) (alreadyDurable : previous.val ≤ localDurable.val)
    (rankValue : quorum.val = matched ordered[ordered.length - (members.card / 2 + 1)])
    (computed : Skiff.node.commit.leader_commit_candidate localDurable quorum = .ok candidate)
    (lookup : candidateTerm = (log[candidate.val - 1]?).map termOf)
    (updated : Skiff.node.commit.leader_commit_index previous candidate candidateTerm currentTerm =
      .ok next)
    (advanced : previous.val < next.val) :
    next.val ≤ localDurable.val ∧ (log.take next.val).length = next.val ∧
      (log[next.val - 1]?).map termOf = some currentTerm ∧
      ∃ voters : Finset Nat, voters ⊆ members ∧ members.card < 2 * voters.card ∧
        ∀ voter ∈ voters, ∃ copy, confirmed voter copy ∧ log.take next.val <+: copy := by
  obtain ⟨c, n, ranCandidate, ranCommit, _, durable, forward⟩ :=
    Progress.leader_commit_index_safe previous localDurable quorum currentTerm candidateTerm
      alreadyDurable
  have hc : c = candidate := by rw [computed] at ranCandidate; simpa using ranCandidate.symm
  subst c
  have hn : n = next := by rw [updated] at ranCommit; simpa using ranCommit.symm
  subst n
  obtain ⟨same, withinQuorum, term⟩ := forward advanced
  have quorumBound : quorum.val ≤ log.length := by
    rw [rankValue]
    exact (reachable_matches_are_exact history _).1
  have prefixLength : (log.take next.val).length = next.val := by
    simp [min_eq_left (withinQuorum.trans quorumBound)]
  obtain ⟨voters, subset, majority, coverage⟩ :=
    majority_at_rank matched membership distinct sorted rankBound
  refine ⟨durable, prefixLength, ?_, voters, subset, majority, ?_⟩
  · rw [same, ← lookup]
    exact term
  intro voter member
  refine ⟨log.take (matched voter), (reachable_matches_are_exact history voter).2, ?_⟩
  apply List.take_prefix_take_left
  exact withinQuorum.trans (rankValue ▸ coverage voter member)

end Skiff.CommitCertificate
