module

public import Generated
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std
open Skiff.node.append_ack

namespace Skiff.AppendAck

theorem send_iff (matched : MatchedAppend) (context : AckContext)
    (recipient : U32) (term through retry : U64) :
    append_ack matched context =
      .ok (.Send (.Send recipient (.AppendResponse term true through retry))) ↔
    matched.through.val ≤ context.durable.val ∧
      context.role = .Follower ∧ context.leader = some matched.leader ∧
      context.term = matched.term ∧ recipient = matched.leader ∧
      term = context.term ∧ through = matched.through ∧
      retry = core.num.U64.saturating_add matched.through 1#u64 := by
  cases context with
  | mk role leader current durable =>
    cases role <;> cases leader <;> simp [append_ack, lift]
    all_goals (repeat' split) <;> simp_all [UScalar.eq_equiv]
    omega

-- Abstract log history. A recorded match carries a witness for the contents
-- of the whole prefix; the Rust queue only needs to store its endpoint.
structure PrefixWitness (Entry : Type) where
  request : MatchedAppend
  entries : List Entry

structure LogState (Entry : Type) where
  buffered : List Entry
  durable : List Entry
  recorded : List (PrefixWitness Entry)

-- `accept` assumes log matching has established a shared prefix. `publish`
-- assumes storage faithfully publishes a prefix of the current log.
inductive Reachable {Entry : Type} : LogState Entry → Prop where
  | recover (disk : List Entry) : Reachable ⟨disk, disk, []⟩
  | append {s} (history : Reachable s) (suffix : List Entry) :
      Reachable {s with buffered := s.buffered ++ suffix}
  | accept {s} (history : Reachable s) (matched : PrefixWitness Entry)
      (agrees : matched.entries <+: s.buffered)
      (length : matched.entries.length = matched.request.through.val) :
      Reachable {s with recorded := matched :: s.recorded}
  | publish {s} (history : Reachable s) (disk : List Entry)
      (extends_disk : s.durable <+: disk) (agrees : disk <+: s.buffered) :
      Reachable {s with durable := disk}
  | replaceSuffix {s} (history : Reachable s) (kept : List Entry) (replacement : Entry)
      (retained : kept <+: s.durable) :
      Reachable ⟨kept ++ [replacement], kept ++ [replacement], []⟩
  | restart {s} (history : Reachable s) : Reachable ⟨s.durable, s.durable, []⟩

theorem reachable_prefixes {Entry : Type} {s : LogState Entry} (history : Reachable s) :
    s.durable <+: s.buffered ∧
      ∀ matched ∈ s.recorded, matched.entries <+: s.buffered ∧
        matched.entries.length = matched.request.through.val := by
  induction history with
  | recover disk => simp
  | @append s _ suffix ih =>
    have grows : s.buffered <+: s.buffered ++ suffix := ⟨suffix, rfl⟩
    refine ⟨ih.1.trans grows, ?_⟩
    intro matched member
    obtain ⟨agrees, length⟩ := ih.2 matched member
    exact ⟨agrees.trans grows, length⟩
  | accept _ matched agrees length ih =>
    exact ⟨ih.1, by simpa using And.intro (And.intro agrees length) ih.2⟩
  | publish _ disk _ agrees ih => exact ⟨agrees, ih.2⟩
  | replaceSuffix => simp
  | restart _ _ => simp

theorem sent_prefix_is_durable {Entry : Type} {s : LogState Entry} (history : Reachable s)
    (matched : PrefixWitness Entry) (recorded : matched ∈ s.recorded)
    (context : AckContext) (watermark : context.durable.val = s.durable.length)
    (recipient : U32) (term through retry : U64)
    (sent : append_ack matched.request context =
      .ok (.Send (.Send recipient (.AppendResponse term true through retry)))) :
    matched.entries <+: s.durable ∧ matched.entries.length = through.val := by
  obtain ⟨covered, _, _, _, _, _, through_eq, _⟩ := (send_iff ..).mp sent
  obtain ⟨disk_prefix, witnesses⟩ := reachable_prefixes history
  obtain ⟨match_prefix, match_length⟩ := witnesses matched recorded
  have disk_eq : s.durable = s.buffered.take s.durable.length :=
    (List.prefix_take_iff.mpr ⟨disk_prefix, Nat.le_refl _⟩).eq_of_length_le (by simp)
  constructor
  · rw [disk_eq]
    exact List.prefix_take_iff.mpr ⟨match_prefix, by simpa [watermark, match_length] using covered⟩
  · simpa [through_eq] using match_length

assert_no_sorry send_iff
assert_no_sorry reachable_prefixes
assert_no_sorry sent_prefix_is_durable

end Skiff.AppendAck
