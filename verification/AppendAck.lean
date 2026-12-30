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
    (repeat' split) <;> simp_all [UScalar.eq_equiv]
    omega

theorem accept_durable_iff (completed current : Skiff.model.LogRevision)
    (through durable tail : U64) :
    Skiff.node.progress.accept_durable completed current through durable tail = .ok true ↔
      completed = current ∧ durable.val < through.val ∧ through.val ≤ tail.val := by
  simp [Skiff.node.progress.accept_durable,
    Skiff.model.LogRevision.Insts.CoreCmpPartialEqLogRevision.eq]
  repeat' split <;> simp_all [UScalar.eq_equiv]

theorem newly_durable_match_spec (matched : MatchedAppend) (previous durable : U64)
    (part : MatchedAppend) :
    newly_durable_match matched previous durable = .ok (some part) ↔
    part.leader = matched.leader ∧ part.term = matched.term ∧
      part.revision = matched.revision ∧ previous.val < part.through.val ∧
      part.through.val = min matched.through.val durable.val := by
  constructor
  · intro projected
    by_cases advances : previous.val < matched.through.val ∧ previous.val < durable.val
    · simp [newly_durable_match, lift, advances] at projected
      subst part
      simpa using advances
    · simp [newly_durable_match, lift, advances] at projected
  · rintro ⟨leader, term, revision, advanced, through⟩
    have advances : previous.val < matched.through.val ∧ previous.val < durable.val := by omega
    have endIndex : part.through = core.cmp.impls.OrdU64.min matched.through durable :=
      UScalar.eq_of_val_eq (by simpa using through)
    cases part
    simp_all [newly_durable_match, lift]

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

/-- A completion that syncs only part of a recorded match witnesses exactly
that shorter prefix. Staging a batch does not make the whole batch durable. -/
theorem sent_newly_durable_prefix_is_durable {Entry : Type} {s : LogState Entry}
    (history : Reachable s) (matched : PrefixWitness Entry) (recorded : matched ∈ s.recorded)
    (context : AckContext) (watermark : context.durable.val = s.durable.length)
    (previous : U64) (part : MatchedAppend)
    (projected : newly_durable_match matched.request previous context.durable = .ok (some part))
    (recipient : U32) (term through retry : U64)
    (sent : append_ack part context =
      .ok (.Send (.Send recipient (.AppendResponse term true through retry)))) :
    context.revision = s.revision ∧ matched.entries.take through.val <+: s.durable ∧
      previous.val < through.val ∧ through.val = min matched.request.through.val context.durable.val := by
  obtain ⟨_, _, revision, advanced, bounded⟩ :=
    (newly_durable_match_spec matched.request previous context.durable part).mp projected
  obtain ⟨current, agrees, length⟩ := (reachable_prefixes history).2 matched recorded
  let trimmed : PrefixWitness Entry := ⟨part, matched.entries.take part.through.val⟩
  have fits : part.through.val ≤ matched.entries.length := by omega
  have recordedPart := history.accept trimmed (revision.trans current)
    ((List.take_prefix ..).trans agrees) (by simp [trimmed, min_eq_left fits])
  obtain ⟨_, _, _, _, _, _, _, rfl, _⟩ := (send_iff part context recipient term through retry).mp sent
  obtain ⟨currentRevision, durable, _⟩ :=
    sent_prefix_is_durable recordedPart trimmed (by simp) context watermark
      recipient term part.through retry sent
  exact ⟨currentRevision, durable, advanced, bounded⟩

assert_no_sorry send_iff
assert_no_sorry accept_durable_iff
assert_no_sorry newly_durable_match_spec
assert_no_sorry reachable_prefixes
assert_no_sorry sent_prefix_is_durable
assert_no_sorry sent_newly_durable_prefix_is_durable

end Skiff.AppendAck
