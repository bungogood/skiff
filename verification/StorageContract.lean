module

import Mathlib.Data.Finset.Card
import Mathlib.Util.AssertNoSorry

namespace Skiff.StorageContract

inductive Mode where
  | disk | memory | none
  deriving DecidableEq

structure Ack (Entry : Type) where
  sender : Nat
  mode : Mode
  entries : List Entry

-- Abstract the checked wire domain and source endpoint. In this model the
-- transport can drop, delay, reorder, and duplicate sent frames.
def Accepted {Entry : Type} (sent : List (Ack Entry)) (source : Nat)
    (receiver : Mode) (ack : Ack Entry) : Prop :=
  ack ∈ sent ∧ ack.sender = source ∧ ack.mode = receiver

-- At the evidence point, a disk sender has published this exact prefix.
-- A volatile sender does not make that assertion.
def PublicationContract {Entry : Type} (stable : Nat → List Entry)
    (sent : List (Ack Entry)) : Prop :=
  ∀ ack ∈ sent, ack.mode = .disk → ack.entries <+: stable ack.sender

theorem accepted_disk_ack_has_stable_prefix {Entry : Type}
    {stable : Nat → List Entry} {sent : List (Ack Entry)}
    (contract : PublicationContract stable sent)
    {source : Nat} {ack : Ack Entry} (accepted : Accepted sent source .disk ack) :
    ack.entries <+: stable source := by
  obtain ⟨sent_ack, source, domain⟩ := accepted
  simpa only [source] using contract ack sent_ack domain

-- A commit certificate must name distinct voters and one exact prefix.
-- More copies than lost disks implies a surviving copy. To turn this into
-- Raft safety we still need to construct the certificate from reachable
-- leader transitions and prove future leaders retain its prefix.
theorem certified_prefix_survives_disk_loss {Entry : Type}
    {stable : Nat → List Entry} {sent : List (Ack Entry)}
    (contract : PublicationContract stable sent)
    (voters lost : Finset Nat) (committed : List Entry)
    (certified : ∀ source ∈ voters, ∃ ack, Accepted sent source .disk ack ∧ ack.entries = committed)
    (fewer_losses : lost.card < voters.card) :
    ∃ source ∈ voters, source ∉ lost ∧ committed <+: stable source := by
  classical
  have survivor : ∃ source ∈ voters, source ∉ lost := by
    by_contra! gone
    have subset : voters ⊆ lost := fun _ member => gone _ member
    exact (Nat.not_lt_of_ge (Finset.card_le_card subset)) fewer_losses
  obtain ⟨source, voter, survives⟩ := survivor
  obtain ⟨ack, accepted, same⟩ := certified source voter
  exact ⟨source, voter, survives, same ▸ accepted_disk_ack_has_stable_prefix contract accepted⟩

-- The election and the commit must use the same configured membership.
theorem fixed_majorities_share_voter (members committed elected : Finset Nat)
    (commit_members : committed ⊆ members) (election_members : elected ⊆ members)
    (commit_majority : members.card < 2 * committed.card)
    (election_majority : members.card < 2 * elected.card) :
    ∃ voter ∈ committed, voter ∈ elected := by
  apply Finset.not_disjoint_iff.mp
  intro disjoint
  have union_members : committed ∪ elected ⊆ members :=
    Finset.union_subset commit_members election_members
  have union_bound := Finset.card_le_card union_members
  rw [Finset.card_union_of_disjoint disjoint] at union_bound
  omega

assert_no_sorry accepted_disk_ack_has_stable_prefix
assert_no_sorry certified_prefix_survives_disk_loss
assert_no_sorry fixed_majorities_share_voter

end Skiff.StorageContract
