module

public import StorageContract
public import TransportContract
public import Mathlib.Data.Finset.Card

@[expose] public section

namespace Skiff.CoreSafety

structure Ack (Entry : Type) where
  diskIdentity : Bool
  entries : List Entry

/-- The wire ACK carries an index. Here `entries` is the exact prefix that
the ACK is taken to witness; connecting that witness to Rust log matching
and the leader's interpretation of the index is a separate obligation. -/
def Certified {Entry : Type} (delivered : Nat → Ack Entry → Prop)
    (voters : Finset Nat) (entries : List Entry) : Prop :=
  ∀ voter ∈ voters, delivered voter ⟨true, entries⟩

/-- Given an exact-prefix certificate, network provenance and storage
publication suffice to turn every certified ACK into a stable copy. -/
theorem certified_prefix_is_stable {Entry : Type}
    {sent : List (Nat × Ack Entry)} {delivered : Nat → Ack Entry → Prop}
    {confirmed : Nat → List Entry → Prop} {stable : Nat → List Entry}
    {voters : Finset Nat} {entries : List Entry}
    (transport : TransportContract.Provenance sent delivered)
    (storage : StorageContract.Publishes confirmed stable)
    (sendAfterConfirmation : ∀ voter entries, (voter, ⟨true, entries⟩) ∈ sent →
      confirmed voter entries)
    (certificate : Certified delivered voters entries) :
    ∀ voter ∈ voters, entries <+: stable voter := by
  intro voter member
  exact storage voter entries
    (sendAfterConfirmation voter entries (transport voter _ (certificate voter member)))

/-- More distinct stable copies than lost disks implies a surviving copy. -/
theorem stable_prefix_survives_disk_loss {Entry : Type}
    {stable : Nat → List Entry} {voters lost : Finset Nat} {entries : List Entry}
    (copies : ∀ voter ∈ voters, entries <+: stable voter)
    (fewerLosses : lost.card < voters.card) :
    ∃ voter ∈ voters, voter ∉ lost ∧ entries <+: stable voter := by
  have survivor : ∃ voter ∈ voters, voter ∉ lost := by
    by_contra! gone
    have subset : voters ⊆ lost := fun _ member => gone _ member
    exact (Nat.not_lt_of_ge (Finset.card_le_card subset)) fewerLosses
  obtain ⟨voter, member, survives⟩ := survivor
  exact ⟨voter, member, survives, copies voter member⟩

theorem fixed_majorities_share_voter (members committed elected : Finset Nat)
    (commitMembers : committed ⊆ members) (electionMembers : elected ⊆ members)
    (commitMajority : members.card < 2 * committed.card)
    (electionMajority : members.card < 2 * elected.card) :
    ∃ voter ∈ committed, voter ∈ elected := by
  apply Finset.not_disjoint_iff.mp
  intro disjoint
  have unionMembers : committed ∪ elected ⊆ members :=
    Finset.union_subset commitMembers electionMembers
  have unionBound := Finset.card_le_card unionMembers
  rw [Finset.card_union_of_disjoint disjoint] at unionBound
  omega

/-- In one term, two election certificates can name only one leader if each
voter backs at most one candidate. Durable voting must supply that premise
across restarts. -/
theorem election_has_one_leader {Candidate : Type} (members firstVoters secondVoters : Finset Nat)
    (first second : Candidate) (votedFor : Nat → Candidate → Prop)
    (oneVote : ∀ voter a b, votedFor voter a → votedFor voter b → a = b)
    (firstMembers : firstVoters ⊆ members) (secondMembers : secondVoters ⊆ members)
    (firstMajority : members.card < 2 * firstVoters.card)
    (secondMajority : members.card < 2 * secondVoters.card)
    (firstVotes : ∀ voter ∈ firstVoters, votedFor voter first)
    (secondVotes : ∀ voter ∈ secondVoters, votedFor voter second) :
    first = second := by
  obtain ⟨voter, inFirst, inSecond⟩ := fixed_majorities_share_voter
    members firstVoters secondVoters firstMembers secondMembers firstMajority secondMajority
  exact oneVote voter first second (firstVotes voter inFirst) (secondVotes voter inSecond)

/-- The portion of log matching needed to identify a pending client request
by its term and index. List offsets are zero-based. -/
def EntryIdentity {Entry : Type} (term : Entry → Nat) (left right : List Entry) : Prop :=
  ∀ (offset : Nat) a b,
    left[offset]? = some a → right[offset]? = some b → term a = term b → a = b

end Skiff.CoreSafety
