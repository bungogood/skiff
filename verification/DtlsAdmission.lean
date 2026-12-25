module

public import GeneratedDtls
import Mathlib.Util.AssertNoSorry

@[expose] public section

open Aeneas Aeneas.Std
open SkiffDtls.udp.dtls SkiffDtls.protocol

namespace SkiffDtls.Admission

-- The DTLS engine establishes the handshake proof of possession. Rust
-- independently compares the presented leaf with the configured voter pin.
theorem pairwise_iff (connected pinned : Bool) :
    admit_pairwise connected pinned = .ok true ↔ connected = true ∧ pinned = true := by
  cases connected <;> cases pinned <;> simp [admit_pairwise]

theorem group_install_iff (connected pinned distributor installed : Bool) :
    install_group_key (connected && pinned) distributor installed = .ok true ↔
      connected = true ∧ pinned = true ∧ distributor = true ∧ installed = false := by
  cases connected <;> cases pinned <;> cases distributor <;> cases installed <;>
    simp [install_group_key]

-- These are exactly the v8 wire kinds carrying append entries, including
-- batched entries. A shared-key holder cannot send votes or ACKs on this path.
theorem multicast_data_iff (kind : U8) :
    multicast_data_kind kind = .ok true ↔
      kind.val = 5 ∨ kind.val = 10 ∨ kind.val = 11 ∨ kind.val = 12 ∨ kind.val = 13 := by
  unfold multicast_data_kind
  (repeat' split) <;> simp_all [UScalar.eq_equiv, DATA_APPEND,
    DATA_BATCH_CURRENT_FIXED, DATA_BATCH_CURRENT_VARIABLE,
    DATA_BATCH_INHERITED_FIXED, DATA_BATCH_INHERITED_VARIABLE]

theorem multicast_cannot_carry_votes_or_acks (kind : U8)
    (control : kind.val = 1 ∨ kind.val = 2 ∨ kind.val = 3 ∨
      kind.val = 6 ∨ kind.val = 7 ∨ kind.val = 8) :
    multicast_data_kind kind ≠ .ok true := by
  intro admitted
  rcases (multicast_data_iff kind).mp admitted with h | h | h | h | h <;> omega

assert_no_sorry pairwise_iff
assert_no_sorry group_install_iff
assert_no_sorry multicast_cannot_carry_votes_or_acks

end SkiffDtls.Admission
