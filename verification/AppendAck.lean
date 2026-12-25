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
      context.term = matched.term ∧ context.revision = matched.revision ∧
      recipient = matched.leader ∧
      term = context.term ∧ through = matched.through ∧
      retry = core.num.U64.saturating_add matched.through 1#u64 := by
  cases context with
  | mk role leader current revision durable =>
    cases role <;> cases leader <;> simp [append_ack, lift,
      Skiff.model.LogRevision.Insts.CoreCmpPartialEqLogRevision.eq]
    all_goals (repeat' split) <;> simp_all [UScalar.eq_equiv] <;> omega

theorem accept_durable_iff (completed current : Skiff.model.LogRevision)
    (through durable tail : U64) :
    Skiff.node.progress.accept_durable completed current through durable tail = .ok true ↔
      completed = current ∧ durable.val < through.val ∧ through.val ≤ tail.val := by
  simp [Skiff.node.progress.accept_durable,
    Skiff.model.LogRevision.Insts.CoreCmpPartialEqLogRevision.eq]
  repeat' split <;> simp_all [UScalar.eq_equiv]

-- Abstract log history. A recorded match carries a witness for the contents
-- of the whole prefix. Rust stores its endpoint under the follower's match.
structure PrefixWitness (Entry : Type) where
  request : MatchedAppend
  entries : List Entry

structure LogState (Entry : Type) where
  revision : Skiff.model.LogRevision
  buffered : List Entry
  durable : List Entry
  recorded : List (PrefixWitness Entry)

-- `accept` assumes log matching has established a shared prefix. `publish`
-- assumes storage faithfully publishes a prefix of the current log.
inductive Reachable {Entry : Type} : LogState Entry → Prop where
  | recover (revision : Skiff.model.LogRevision) (disk : List Entry) :
      Reachable ⟨revision, disk, disk, []⟩
  | append {s} (history : Reachable s) (suffix : List Entry) :
      Reachable {s with buffered := s.buffered ++ suffix}
  | accept {s} (history : Reachable s) (matched : PrefixWitness Entry)
      (current : matched.request.revision = s.revision)
      (agrees : matched.entries <+: s.buffered)
      (length : matched.entries.length = matched.request.through.val) :
      Reachable {s with recorded := matched :: s.recorded}
  | publish {s} (history : Reachable s) (disk : List Entry)
      (completed : Skiff.model.LogRevision) (current : completed = s.revision)
      (extends_disk : s.durable <+: disk) (agrees : disk <+: s.buffered) :
      Reachable {s with durable := disk}
  | replaceSuffix {s} (history : Reachable s) (kept : List Entry) (replacement : Entry)
      (retained : kept <+: s.durable) (revision : Skiff.model.LogRevision)
      (newer : s.revision.val < revision.val) :
      Reachable ⟨revision, kept ++ [replacement], kept ++ [replacement], []⟩
  | restart {s} (history : Reachable s) (revision : Skiff.model.LogRevision) :
      Reachable ⟨revision, s.durable, s.durable, []⟩

theorem reachable_prefixes {Entry : Type} {s : LogState Entry} (history : Reachable s) :
    s.durable <+: s.buffered ∧
      ∀ matched ∈ s.recorded, matched.request.revision = s.revision ∧
        matched.entries <+: s.buffered ∧
        matched.entries.length = matched.request.through.val := by
  induction history with
  | recover => simp
  | @append s _ suffix ih =>
    have grows : s.buffered <+: s.buffered ++ suffix := ⟨suffix, rfl⟩
    refine ⟨ih.1.trans grows, ?_⟩
    intro matched member
    obtain ⟨current, agrees, length⟩ := ih.2 matched member
    exact ⟨current, agrees.trans grows, length⟩
  | accept _ matched current agrees length ih =>
    refine ⟨ih.1, ?_⟩
    intro witness member
    rcases List.mem_cons.mp member with rfl | old
    · exact ⟨current, agrees, length⟩
    · exact ih.2 _ old
  | publish _ disk _ _ _ agrees ih => exact ⟨agrees, ih.2⟩
  | replaceSuffix => simp
  | restart => simp

theorem sent_prefix_is_durable {Entry : Type} {s : LogState Entry} (history : Reachable s)
    (matched : PrefixWitness Entry) (recorded : matched ∈ s.recorded)
    (context : AckContext) (watermark : context.durable.val = s.durable.length)
    (recipient : U32) (term through retry : U64)
    (sent : append_ack matched.request context =
      .ok (.Send (.Send recipient (.AppendResponse term true through retry)))) :
    context.revision = s.revision ∧
      matched.entries <+: s.durable ∧ matched.entries.length = through.val := by
  obtain ⟨covered, _, _, _, same_revision, _, _, through_eq, _⟩ := (send_iff ..).mp sent
  obtain ⟨disk_prefix, witnesses⟩ := reachable_prefixes history
  obtain ⟨current, match_prefix, match_length⟩ := witnesses matched recorded
  have disk_eq : s.durable = s.buffered.take s.durable.length :=
    (List.prefix_take_iff.mpr ⟨disk_prefix, Nat.le_refl _⟩).eq_of_length_le (by simp)
  refine ⟨same_revision.trans current, ?_, ?_⟩
  · rw [disk_eq]
    exact List.prefix_take_iff.mpr ⟨match_prefix, by simpa [watermark, match_length] using covered⟩
  · simpa [through_eq] using match_length

assert_no_sorry send_iff
assert_no_sorry accept_durable_iff
assert_no_sorry reachable_prefixes
assert_no_sorry sent_prefix_is_durable

end Skiff.AppendAck
