module

public import GeneratedStorage

@[expose] public section

namespace Skiff.DurableVote

open Aeneas Aeneas.Std SkiffStorage.hard_state

abbrev HardState := SkiffStorage.skiff_core.model.HardState

/-- A durable transition cannot go back to an older term or change a
recorded vote in its own term. -/
def Follows (previous next : HardState) : Prop :=
  previous.current_term.val ≤ next.current_term.val ∧
    (next.current_term = previous.current_term →
      ∀ candidate, previous.voted_for = some candidate → next.voted_for = some candidate)

theorem Follows.refl (state : HardState) : Follows state state :=
  ⟨Nat.le_refl _, fun _ _ vote => vote⟩

theorem Follows.trans {first middle last : HardState}
    (left : Follows first middle) (right : Follows middle last) : Follows first last := by
  refine ⟨left.1.trans right.1, ?_⟩
  intro same candidate vote
  have middleTerm : middle.current_term = first.current_term := by
    apply UScalar.eq_of_val_eq
    have firstToMiddle := left.1
    have middleToLast := right.1
    rw [same] at middleToLast
    omega
  exact right.2 (same.trans middleTerm.symm) candidate (left.2 middleTerm candidate vote)

theorem rust_transition_follows (previous next : HardState)
    (accepted : transition_violation previous next = .ok none) :
    Follows previous next := by
  cases previous with
  | mk previousTerm previousVote =>
    cases next with
    | mk nextTerm nextVote =>
      cases previousVote <;> cases nextVote <;>
        simp [Follows, transition_violation, core.option.Option.is_some] at accepted ⊢
      all_goals
        repeat' split at accepted
        all_goals simp_all [UScalar.eq_equiv]

structure Generation where
  number : Nat
  state : HardState

-- Both decoded slots, when present, come from the same ordered write
-- history. The separate corruption path rejects invalid slots and conflicting
-- copies of a generation; the model assumes such bytes never decode as a
-- different valid generation.
def recover (first second : Option Generation) : Option Generation :=
  match first, second with
  | some a, some b => some (if a.number < b.number then b else a)
  | some a, none => some a
  | none, some b => some b
  | none, none => none

/-- An untouched slot can contain an older generation left over from
recovery. An equal generation must contain the same state. -/
def NoNewerThan (observed : Option Generation) (stable : Generation) : Prop :=
  ∀ generation, observed = some generation → generation.number < stable.number ∨ generation = stable

/-- The first write targets the other slot. The current slot stays valid
until the new generation has synced; then the second slot can be written. -/
inductive Interrupted (old new : Generation) : Option Generation → Option Generation → Prop where
  | firstTorn (observed : Option Generation) (stale : NoNewerThan observed old) :
      Interrupted old new observed (some old)
  | firstVisible : Interrupted old new (some new) (some old)
  | secondWrite (observed : Option Generation) (stale : NoNewerThan observed new) :
      Interrupted old new (some new) observed

theorem synced_slot_survives {observed : Option Generation} {stable : Generation}
    (stale : NoNewerThan observed stable) :
    recover observed (some stable) = some stable ∧ recover (some stable) observed = some stable := by
  cases observed with
  | none => simp [recover]
  | some generation =>
    rcases stale generation rfl with older | rfl
    · simp [recover, older, Nat.not_lt_of_gt older]
    · simp [recover]

theorem interrupted_recovers_old_or_new {old new : Generation}
    {first second : Option Generation} (newer : old.number < new.number)
    (write : Interrupted old new first second) :
    recover first second = some old ∨ recover first second = some new := by
  cases write with
  | firstTorn _ stale => exact Or.inl (synced_slot_survives stale).1
  | firstVisible => exact Or.inr (by simp [recover, Nat.not_lt_of_gt newer])
  | secondWrite _ stale => exact Or.inr (synced_slot_survives stale).2

theorem returned_recovers_new (new : Generation) :
    recover (some new) (some new) = some new := by simp [recover]

/-- A crash may recover a newer, unreported write; it cannot erase a
previously confirmed vote in the recovered term. -/
theorem recovered_follows {old new result : Generation} {first second : Option Generation}
    (newer : old.number < new.number)
    (accepted : transition_violation old.state new.state = .ok none)
    (interrupted : Interrupted old new first second)
    (opened : recover first second = some result) : Follows old.state result.state := by
  rcases interrupted_recovers_old_or_new newer interrupted with prior | candidate
  · rw [opened, Option.some.injEq] at prior
    subst result
    exact Follows.refl _
  · rw [opened, Option.some.injEq] at candidate
    subst result
    exact rust_transition_follows old.state new.state accepted

/-- Newest first. A successful write makes its state visible, and restart
may keep the prior state or advance to an accepted write. Each individual
history is linear; votes from separate histories must not be combined. -/
inductive History : List HardState → Prop where
  | start (initial : HardState) : History [initial]
  | step {before : HardState} {older : List HardState} (history : History (before :: older))
      (after : HardState) (durable : Follows before after) : History (after :: before :: older)

theorem History.persist {before after : HardState} {older : List HardState}
    (history : History (before :: older)) (accepted : transition_violation before after = .ok none) :
    History (after :: before :: older) :=
  history.step after (rust_transition_follows before after accepted)

theorem History.restart {old new result : Generation} {older : List HardState}
    {first second : Option Generation} (history : History (old.state :: older))
    (newer : old.number < new.number)
    (accepted : transition_violation old.state new.state = .ok none)
    (interrupted : Interrupted old new first second)
    (opened : recover first second = some result) :
    History (result.state :: old.state :: older) :=
  history.step result.state (recovered_follows newer accepted interrupted opened)

theorem history_keeps_votes {states : List HardState} (history : History states) :
    states.Pairwise (fun later earlier => Follows earlier later) := by
  induction history with
  | start => simp
  | @step before older _ after durable ih =>
    refine List.pairwise_cons.mpr ⟨?_, ih⟩
    intro prior member
    rcases List.mem_cons.mp member with rfl | earlier
    · exact durable
    · exact ((List.pairwise_cons.mp ih).1 prior earlier).trans durable

theorem one_vote_per_term {states : List HardState} (history : History states)
    {first second : HardState} (inFirst : first ∈ states) (inSecond : second ∈ states)
    (sameTerm : second.current_term = first.current_term)
    {a b : U32} (firstVote : first.voted_for = some a) (secondVote : second.voted_for = some b) :
    a = b := by
  have ordered := history_keeps_votes history
  clear history
  induction states with
  | nil => simp at inFirst
  | cons current older ih =>
    rcases List.mem_cons.mp inFirst with rfl | firstOlder <;>
      rcases List.mem_cons.mp inSecond with rfl | secondOlder
    · exact Option.some.inj (firstVote.symm.trans secondVote)
    · have preserved := (List.pairwise_cons.mp ordered).1 _ secondOlder
      exact Option.some.inj (firstVote.symm.trans (preserved.2 sameTerm.symm b secondVote))
    · have preserved := (List.pairwise_cons.mp ordered).1 _ firstOlder
      exact Option.some.inj ((preserved.2 sameTerm a firstVote).symm.trans secondVote)
    · exact ih firstOlder secondOlder (List.pairwise_cons.mp ordered).2

end Skiff.DurableVote
