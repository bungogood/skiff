module

public import Generated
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

end Skiff.Election
