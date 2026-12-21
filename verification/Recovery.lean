module

public import Generated
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std

namespace Skiff.Recovery

def validEntry (expected actual entryTerm currentTerm : Nat) : Prop :=
  actual = expected ∧ entryTerm ≠ 0 ∧ entryTerm ≤ currentTerm

def validVote (term : Nat) (votedFor : Option Nat) (voteIsMember : Bool) : Prop :=
  match votedFor with
  | none => True
  | some _ => term ≠ 0 ∧ voteIsMember = true

-- The outer `ok` is Aeneas's result. The inner `Ok` is acceptance by Rust.
theorem recovered_entry_accepted_iff (expected actual entryTerm currentTerm : U64) :
    Skiff.node.recovery.validate_recovered_entry expected actual entryTerm currentTerm =
      .ok (.Ok ()) ↔ validEntry expected.val actual.val entryTerm.val currentTerm.val := by
  unfold Skiff.node.recovery.validate_recovered_entry validEntry
  repeat' split <;> simp_all [UScalar.eq_equiv, UScalar.lt_equiv]

theorem recovered_vote_accepted_iff (state : Skiff.model.HardState) (voteIsMember : Bool) :
    Skiff.node.recovery.validate_recovered_vote state voteIsMember =
      .ok (.Ok ()) ↔ validVote state.current_term.val (state.voted_for.map (·.val)) voteIsMember := by
  cases state with
  | mk term votedFor =>
    cases votedFor <;> cases voteIsMember <;>
      simp [Skiff.node.recovery.validate_recovered_vote, validVote]
    repeat' split <;> simp_all [UScalar.eq_equiv]

assert_no_sorry recovered_entry_accepted_iff
assert_no_sorry recovered_vote_accepted_iff

end Skiff.Recovery
