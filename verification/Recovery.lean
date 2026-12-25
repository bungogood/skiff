module

public import Generated
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std

namespace Skiff.Recovery

def validEntry (expected actual previousTerm entryTerm currentTerm : Nat) : Prop :=
  actual = expected ∧ entryTerm ≠ 0 ∧ previousTerm ≤ entryTerm ∧ entryTerm ≤ currentTerm

def validVote (term : Nat) (votedFor : Option Nat) (voteIsMember : Bool) : Prop :=
  match votedFor with
  | none => True
  | some _ => term ≠ 0 ∧ voteIsMember = true

-- The outer `ok` is Aeneas's result. The inner `Ok` is acceptance by Rust.
theorem recovered_entry_accepted_iff (expected actual previousTerm entryTerm currentTerm : U64) :
    Skiff.node.recovery.validate_recovered_entry expected actual previousTerm entryTerm currentTerm =
      .ok (.Ok ()) ↔ validEntry expected.val actual.val previousTerm.val entryTerm.val currentTerm.val := by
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

-- Each successful step advances exactly one index, does not decrease the term,
-- and agrees with the byte position in the sparse WAL index without wraparound.
theorem recovered_prefix_step_safe
    (previous previousTerm byteEnd index entryTerm currentTerm entryBytes indexedEnd : U64)
    (accepted :
      Skiff.node.recovery.advance_recovered_prefix
        (previous, previousTerm) byteEnd index entryTerm currentTerm entryBytes indexedEnd =
          .ok (.Ok indexedEnd)) :
    validEntry (previous.val + 1) index.val previousTerm.val entryTerm.val currentTerm.val ∧
      indexedEnd.val = byteEnd.val + entryBytes.val := by
  have nextSpec := U64.checked_add_bv_spec previous 1#u64
  have endSpec := U64.checked_add_bv_spec byteEnd entryBytes
  unfold Skiff.node.recovery.advance_recovered_prefix at accepted
  cases nextEq : U64.checked_add previous 1#u64 with
  | none => simp [nextEq, lift] at accepted
  | some next =>
    simp [nextEq] at nextSpec
    by_cases entryEq : Skiff.node.recovery.validate_recovered_entry
        next index previousTerm entryTerm currentTerm = .ok (.Ok ())
    · have valid :=
        (recovered_entry_accepted_iff next index previousTerm entryTerm currentTerm).mp entryEq
      cases endEq : U64.checked_add byteEnd entryBytes with
      | none =>
        simp [nextEq, entryEq, endEq, lift, core.result.Result.Insts.CoreOpsTry.branch] at accepted
      | some ending =>
        simp [endEq] at endSpec
        simp [nextEq, entryEq, endEq, lift, core.result.Result.Insts.CoreOpsTry.branch] at accepted
        exact ⟨by simpa [nextSpec.2.1] using valid,
          by simpa [accepted] using endSpec.2.1⟩
    · simp [nextEq, lift] at accepted
      unfold Skiff.node.recovery.validate_recovered_entry at entryEq accepted
      repeat' split at accepted <;> simp_all [core.result.Result.Insts.CoreOpsTry.branch,
        core.result.Result.Insts.CoreOpsTry_traitFromResidualResult.from_residual]

structure ScannedRecord where
  index : U64
  term : U64
  chargedBytes : U64
  indexedEnd : U64

def acceptedScan (currentTerm previous previousTerm byteEnd : U64) : List ScannedRecord → Prop
  | [] => True
  | r :: rest =>
    Skiff.node.recovery.advance_recovered_prefix
      (previous, previousTerm) byteEnd r.index r.term currentTerm r.chargedBytes r.indexedEnd =
        .ok (.Ok r.indexedEnd) ∧
    acceptedScan currentTerm r.index r.term r.indexedEnd rest

def validPrefix (currentTerm previous previousTerm byteEnd : Nat) : List ScannedRecord → Prop
  | [] => True
  | r :: rest =>
    validEntry (previous + 1) r.index.val previousTerm r.term.val currentTerm ∧
    r.indexedEnd.val = byteEnd + r.chargedBytes.val ∧
    validPrefix currentTerm r.index.val r.term.val r.indexedEnd.val rest

-- Storage supplies the records of the selected checkpoint, in scan order.
theorem accepted_scan_validates_prefix (currentTerm previous previousTerm byteEnd : U64)
    (records : List ScannedRecord)
    (accepted : acceptedScan currentTerm previous previousTerm byteEnd records) :
    validPrefix currentTerm.val previous.val previousTerm.val byteEnd.val records := by
  induction records generalizing previous previousTerm byteEnd with
  | nil => trivial
  | cons r rest ih =>
    obtain ⟨step, remaining⟩ := accepted
    obtain ⟨entry, position⟩ :=
      recovered_prefix_step_safe previous previousTerm byteEnd r.index r.term currentTerm r.chargedBytes
        r.indexedEnd step
    exact ⟨entry, position, ih r.index r.term r.indexedEnd remaining⟩

assert_no_sorry recovered_entry_accepted_iff
assert_no_sorry recovered_vote_accepted_iff
assert_no_sorry recovered_prefix_step_safe
assert_no_sorry accepted_scan_validates_prefix

end Skiff.Recovery
