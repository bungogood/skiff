module

public import AppendAck
public import CoreSafety
public import Mathlib.Data.List.Infix

@[expose] public section

namespace Skiff.LogMatching

/-- Each entry was created by the leader for its term. A log containing
that entry has the same prefix through it as that term's leader.
`origin` denotes the leader's log history, including what it appended in
that term, even if the node subsequently lost leadership. -/
def FromTermLeader {Entry : Type} (termOf : Entry → Nat)
    (origin : Nat → List Entry) (log : List Entry) : Prop :=
  ∀ (offset : Nat) entry, log[offset]? = some entry →
    log.take (offset + 1) <+: origin (termOf entry)

theorem FromTermLeader.retain {Entry : Type} {termOf : Entry → Nat}
    {origin : Nat → List Entry} {log retained : List Entry}
    (known : FromTermLeader termOf origin log) (prefixOfLog : retained <+: log) :
    FromTermLeader termOf origin retained := by
  obtain ⟨suffix, rfl⟩ := prefixOfLog
  intro offset entry atOffset
  have inBounds := (List.getElem?_eq_some_iff.mp atOffset).choose
  have atOriginal : (retained ++ suffix)[offset]? = some entry := by
    rw [List.getElem?_append_left inBounds]
    exact atOffset
  simpa only [List.take_append_of_le_length (Nat.succ_le_of_lt inBounds)]
    using known offset entry atOriginal

theorem FromTermLeader.append {Entry : Type} {termOf : Entry → Nat}
    {origin : Nat → List Entry} {log : List Entry} {entry : Entry}
    (known : FromTermLeader termOf origin log)
    (created : log ++ [entry] <+: origin (termOf entry)) :
    FromTermLeader termOf origin (log ++ [entry]) := by
  intro offset atEntry atOffset
  by_cases inOld : offset < log.length
  · rw [List.getElem?_append_left inOld] at atOffset
    simpa only [List.take_append_of_le_length (Nat.succ_le_of_lt inOld)]
      using known offset atEntry atOffset
  · have inNew := (List.getElem?_eq_some_iff.mp atOffset).choose
    have last : offset = log.length := by simp at inNew; omega
    subst offset
    have same : entry = atEntry := by simpa using atOffset
    subst atEntry
    simpa [List.take_of_length_le] using created

theorem equal_term_matches_prefix {Entry : Type} {termOf : Entry → Nat}
    {origin : Nat → List Entry} {left right : List Entry}
    {offset : Nat} {first second : Entry}
    (leftOrigin : FromTermLeader termOf origin left)
    (rightOrigin : FromTermLeader termOf origin right)
    (leftAt : left[offset]? = some first) (rightAt : right[offset]? = some second)
    (sameTerm : termOf first = termOf second) :
    left.take (offset + 1) = right.take (offset + 1) := by
  have leftSize : offset + 1 ≤ left.length :=
    Nat.succ_le_of_lt (List.getElem?_eq_some_iff.mp leftAt).choose
  have rightSize : offset + 1 ≤ right.length :=
    Nat.succ_le_of_lt (List.getElem?_eq_some_iff.mp rightAt).choose
  have leftPrefix := List.prefix_iff_eq_take.mp (leftOrigin offset first leftAt)
  have rightPrefix := List.prefix_iff_eq_take.mp (rightOrigin offset second rightAt)
  rw [List.length_take, min_eq_left leftSize] at leftPrefix
  rw [List.length_take, min_eq_left rightSize, ← sameTerm] at rightPrefix
  exact leftPrefix.trans rightPrefix.symm

theorem entry_identity {Entry : Type} {termOf : Entry → Nat} {origin : Nat → List Entry}
    {left right : List Entry} (leftOrigin : FromTermLeader termOf origin left)
    (rightOrigin : FromTermLeader termOf origin right) :
    CoreSafety.EntryIdentity termOf left right := by
  intro offset first second leftAt rightAt sameTerm
  have prefixEq := equal_term_matches_prefix leftOrigin rightOrigin leftAt rightAt sameTerm
  have atOffset := congrArg (fun entries : List Entry => entries[offset]?) prefixEq
  simpa [List.getElem?_take, leftAt, rightAt] using atOffset

open Aeneas.Std Skiff.node.append_ack

/-- For a nonempty ACK, same term at the acknowledged position turns the
follower's durable prefix into a witness for the leader's exact bytes.
The empty prefix needs no entry witness. -/
theorem sent_ack_witnesses_leader_prefix {Entry : Type} {termOf : Entry → Nat}
    {origin : Nat → List Entry} {leaderLog : List Entry} {state : AppendAck.LogState Entry}
    (history : AppendAck.Reachable state)
    (matched : AppendAck.PrefixWitness Entry) (recorded : matched ∈ state.recorded)
    (context : AckContext) (watermark : context.durable.val = state.durable.length)
    (recipient : U32) (term through retry : U64)
    (sent : append_ack matched.request context =
      .ok (.Send (.Send recipient (.AppendResponse term true through retry))))
    (leaderOrigin : FromTermLeader termOf origin leaderLog)
    (followerOrigin : FromTermLeader termOf origin state.durable)
    (endpoint : ∀ offset, through.val = offset + 1 → ∃ leaderEntry followerEntry,
      leaderLog[offset]? = some leaderEntry ∧ state.durable[offset]? = some followerEntry ∧
      termOf leaderEntry = termOf followerEntry) :
    matched.entries = leaderLog.take through.val ∧ matched.entries <+: state.durable := by
  obtain ⟨_, durable, length⟩ :=
    AppendAck.sent_prefix_is_durable history matched recorded context watermark
      recipient term through retry sent
  refine ⟨?_, durable⟩
  have contents := List.prefix_iff_eq_take.mp durable
  rw [length] at contents
  generalize through.val = index at endpoint contents ⊢
  cases index with
  | zero => simpa using contents
  | succ offset =>
    obtain ⟨leaderEntry, followerEntry, leaderAt, followerAt, sameTerm⟩ := endpoint offset rfl
    exact contents.trans
      (equal_term_matches_prefix followerOrigin leaderOrigin followerAt leaderAt sameTerm.symm)

end Skiff.LogMatching
