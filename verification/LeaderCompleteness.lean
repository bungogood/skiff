module

public import CoreSafety

@[expose] public section

namespace Skiff.LeaderCompleteness

/-- The relevant vote evidence from a voter in both majorities. It saw the
committed prefix before voting, and the candidate was at least as up to date.
The scheduler/refinement proof must supply this evidence even when replies
arrive late. -/
def VoteEvidence {Entry : Type} (commitTerm : Nat) (committed : List Entry)
    (origin electionLog : Nat → List Entry) (elected : Nat → Prop) (election : Nat) : Prop :=
  ∃ lastTerm voterTerm voterLength,
    commitTerm ≤ voterTerm ∧ committed.length ≤ voterLength ∧
    (voterTerm < lastTerm ∨
      (voterTerm = lastTerm ∧ voterLength ≤ (electionLog election).length)) ∧
    lastTerm < election ∧ electionLog election <+: origin lastTerm ∧
    (commitTerm < lastTerm →
      elected lastTerm ∧ electionLog lastTerm <+: origin lastTerm ∧
      (electionLog lastTerm).length ≤ (electionLog election).length)

/-- If an intersecting voter supplies the vote evidence, all later elected
leaders contain the old committed prefix. If the candidate's last term is
the commit term, freshness compares lengths. If it is newer, the candidate's
last entry comes from an intervening leader whose election log already
contained the prefix. -/
theorem later_elections_keep_committed {Entry : Type}
    (commitTerm : Nat) (committed : List Entry) (origin electionLog : Nat → List Entry)
    (committedAtOrigin : committed <+: origin commitTerm)
    (members commitVoters : Finset Nat) (electionVoters : Nat → Finset Nat)
    (commitMembers : commitVoters ⊆ members) (commitMajority : members.card < 2 * commitVoters.card)
    (electionMembers : ∀ election, electionVoters election ⊆ members)
    (evidence : ∀ election, commitTerm < election →
      (∀ earlier, commitTerm < earlier → earlier < election →
        members.card < 2 * (electionVoters earlier).card → committed <+: electionLog earlier) →
      ∀ voter ∈ commitVoters, voter ∈ electionVoters election →
        VoteEvidence commitTerm committed origin electionLog
          (fun term => members.card < 2 * (electionVoters term).card) election) :
    ∀ election, commitTerm < election → members.card < 2 * (electionVoters election).card →
      committed <+: electionLog election := by
  intro election
  induction election using Nat.strongRecOn with
  | ind election ih =>
    intro later majority
    obtain ⟨voter, atCommit, atElection⟩ := CoreSafety.fixed_majorities_share_voter
      members commitVoters (electionVoters election) commitMembers (electionMembers election)
      commitMajority majority
    have vote := evidence election later (fun earlier afterCommit beforeElection =>
      ih earlier beforeElection afterCommit) voter atCommit atElection
    obtain ⟨lastTerm, voterTerm, voterLength, termBound, lengthBound, fresh, older,
      fromOrigin, inherited⟩ := vote
    have atLeast : commitTerm ≤ lastTerm := by omega
    rcases Nat.eq_or_lt_of_le atLeast with same | newer
    · subst lastTerm
      have covers : committed.length ≤ (electionLog election).length := by omega
      exact List.prefix_of_prefix_length_le committedAtOrigin fromOrigin covers
    · obtain ⟨elected, priorOrigin, covers⟩ := inherited newer
      exact (ih lastTerm older newer elected).trans
        (List.prefix_of_prefix_length_le priorOrigin fromOrigin covers)

end Skiff.LeaderCompleteness
