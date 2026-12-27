module

public import Generated
public import DurableVote
public import CoreSafety
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std

namespace Skiff.Election

-- The Rust voter uses this decision for both same-term and higher-term
-- requests. The inputs describe the last log entries, not the election term.
theorem candidate_log_is_up_to_date_spec (candidateTerm candidateIndex localTerm localIndex : U64) :
    ∃ upToDate,
      Skiff.node.election.candidate_log_is_up_to_date
        candidateTerm candidateIndex localTerm localIndex = .ok upToDate ∧
      (upToDate = true ↔ localTerm.val < candidateTerm.val ∨
        (candidateTerm = localTerm ∧ localIndex.val ≤ candidateIndex.val)) := by
  use decide (localTerm.val < candidateTerm.val ∨
    (candidateTerm = localTerm ∧ localIndex.val ≤ candidateIndex.val))
  by_cases newer : localTerm.val < candidateTerm.val <;>
    by_cases same : candidateTerm = localTerm <;>
    by_cases atLeastAsLong : localIndex.val ≤ candidateIndex.val <;>
    simp [Skiff.node.election.candidate_log_is_up_to_date, newer, same, atLeastAsLong]

assert_no_sorry candidate_log_is_up_to_date_spec

/-- The effect used to reply after a persisted vote, or to repeat an
already recorded vote, grants exactly the vote in the hard state. -/
theorem recorded_vote_reply_iff (state : Skiff.model.HardState) (candidate recipient : U32)
    (term : U64) :
    Skiff.node.election.recorded_vote_reply state candidate =
      .ok (.Send recipient (.VoteResponse term true)) ↔
      recipient = candidate ∧ term = state.current_term ∧ state.voted_for = some candidate := by
  unfold Skiff.node.election.recorded_vote_reply
  split
  · simp_all
  · split <;> simp_all [eq_comm]

def Recorded (states : List DurableVote.HardState) (term : U64) (candidate : U32) : Prop :=
  ∃ state ∈ states, state.current_term = term ∧ state.voted_for = some candidate

theorem reply_witnesses_durable_vote {states : List DurableVote.HardState}
    (state : Skiff.model.HardState) (candidate recipient : U32) (term : U64)
    (persisted : ⟨state.current_term, state.voted_for⟩ ∈ states)
    (sent : Skiff.node.election.recorded_vote_reply state candidate =
      .ok (.Send recipient (.VoteResponse term true))) :
    Recorded states term candidate := by
  obtain ⟨_, sameTerm, vote⟩ := (recorded_vote_reply_iff state candidate recipient term).mp sent
  exact ⟨⟨state.current_term, state.voted_for⟩, persisted, sameTerm.symm, vote⟩

theorem recorded_votes_agree {states : List DurableVote.HardState} {term : U64} {a b : U32}
    (history : DurableVote.History states) (first : Recorded states term a)
    (second : Recorded states term b) : a = b := by
  obtain ⟨before, inBefore, firstTerm, firstVote⟩ := first
  obtain ⟨after, inAfter, secondTerm, secondVote⟩ := second
  exact DurableVote.one_vote_per_term history inBefore inAfter
    (secondTerm.trans firstTerm.symm) firstVote secondVote

/-- Distinct election certificates in the same term cannot name different
candidates when each counted vote is backed by its voter's durable history. -/
theorem one_leader_from_durable_votes (members firstVoters secondVoters : Finset Nat)
    (first second : U32) (term : U64) (states : Nat → List DurableVote.HardState)
    (history : ∀ voter, DurableVote.History (states voter))
    (firstMembers : firstVoters ⊆ members) (secondMembers : secondVoters ⊆ members)
    (firstMajority : members.card < 2 * firstVoters.card)
    (secondMajority : members.card < 2 * secondVoters.card)
    (firstVotes : ∀ voter ∈ firstVoters, Recorded (states voter) term first)
    (secondVotes : ∀ voter ∈ secondVoters, Recorded (states voter) term second) :
    first = second := by
  apply CoreSafety.election_has_one_leader members firstVoters secondVoters first second
    (fun voter => Recorded (states voter) term) _ firstMembers secondMembers
    firstMajority secondMajority firstVotes secondVotes
  exact fun voter _ _ => recorded_votes_agree (history voter)

end Skiff.Election
