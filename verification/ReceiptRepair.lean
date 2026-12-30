module

public import Generated
import Mathlib.Util.AssertNoSorry

@[expose] public section

namespace Skiff.ReceiptRepair

open Aeneas Aeneas.Std

-- These specifications check the extracted Rust helpers. The peer model
-- below additionally explores explicit clock deadlines and incarnation changes.
theorem rust_received_spec (previous sent through : U64) :
    ∃ next,
      Skiff.node.receipt.advance_received previous sent through = .ok next ∧
      next.val = (if through.val ≤ sent.val then max previous.val through.val else previous.val) := by
  by_cases unsent : sent.val < through.val
  · exact ⟨previous, by simp [Skiff.node.receipt.advance_received, unsent],
      by simp [Nat.not_le.mpr unsent]⟩
  · let next := core.cmp.impls.OrdU64.max previous through
    exact ⟨next, by simp [Skiff.node.receipt.advance_received, unsent, next],
      by simp [Nat.le_of_not_gt unsent, next]⟩

theorem rust_retry_spec (durable received : U64) (fresh : Bool) :
    ∃ after,
      Skiff.node.receipt.retry_after durable received fresh = .ok after ∧
      after.val = if fresh then max durable.val received.val else durable.val := by
  cases fresh
  · exact ⟨durable, by simp [Skiff.node.receipt.retry_after], by simp⟩
  · let after := core.cmp.impls.OrdU64.max durable received
    exact ⟨after, by simp [Skiff.node.receipt.retry_after, after], by simp [after]⟩

theorem rust_cold_append_matches_iff (current planned : U64)
    (revision plannedRevision : Skiff.model.LogRevision) (floor after : U64) :
    Skiff.node.log.cold_append_matches (current, revision) (planned, plannedRevision)
      floor after = .ok true ↔
    current = planned ∧ revision = plannedRevision ∧ floor.val ≤ after.val := by
  simp [Skiff.node.log.cold_append_matches,
    Skiff.model.LogRevision.Insts.CoreCmpPartialEqLogRevision.eq]
  repeat' split <;> simp_all [UScalar.eq_equiv]

/-- A bounded handoff model. Full or empty queues return immediately in the
model. Whether Rust/OS operations implement that interface is a separate
refinement obligation. -/
structure Handoffs (Work Frame : Type) where
  disk : Option Work
  network : Option Frame
  handled : Nat

def tryOffer (pending : Option α) (item : α) : Option α × Bool :=
  match pending with
  | none => (some item, true)
  | some prior => (some prior, false)

def handleControl (state : Handoffs Work Frame) (reply : Frame) :
    Handoffs Work Frame × Bool :=
  let (network, accepted) := tryOffer state.network reply
  ({ state with network, handled := state.handled + 1 }, accepted)

theorem stalled_disk_does_not_gate_control (job : Work) (reply : Frame) (handled : Nat) :
    handleControl (⟨some job, none, handled⟩ : Handoffs Work Frame) reply =
      (⟨some job, some reply, handled + 1⟩, true) := rfl

theorem full_network_returns_backpressure (disk : Option Work) (queued reply : Frame)
    (handled : Nat) :
    handleControl (⟨disk, some queued, handled⟩ : Handoffs Work Frame) reply =
      (⟨disk, some queued, handled + 1⟩, false) := rfl

/-- Sender-side progress for one peer in one leader's log stream. `incarnation`
changes on receiver restart. A different leader or log stream starts a new `Peer`. -/
structure Peer where
  incarnation : Nat
  sent : Nat
  received : Nat
  durable : Nat
  receiptUntil : Nat
  deriving DecidableEq

def Peer.initial (incarnation : Nat) : Peer :=
  ⟨incarnation, 0, 0, 0, 0⟩

def Peer.Valid (peer : Peer) : Prop :=
  peer.durable ≤ peer.received ∧ peer.received ≤ peer.sent

inductive Input where
  /-- The local sender has sent a contiguous prefix. -/
  | sent (through : Nat)
  /-- The receiver has validated and retained a contiguous prefix in memory.
  `now` is the sender's local clock; `hold` is its retry suppression interval. -/
  | received (incarnation through now hold : Nat)
  /-- A Raft ACK for a matched prefix published by the follower's storage. -/
  | durableAck (incarnation through : Nat)
  /-- The same follower reopened its durable log, losing volatile receipts. -/
  | restarted

def step (peer : Peer) (input : Input) : Peer :=
  match input with
  | .sent through =>
      { peer with sent := max peer.sent through }
  | .received incarnation through now hold =>
      if incarnation = peer.incarnation ∧ peer.received < through ∧ through ≤ peer.sent then
        { peer with received := through, receiptUntil := now + hold }
      else peer
  | .durableAck incarnation through =>
      if incarnation = peer.incarnation ∧ through ≤ peer.sent then
        { peer with received := max peer.received through, durable := max peer.durable through }
      else peer
  | .restarted =>
      { peer with incarnation := peer.incarnation + 1, received := peer.durable, receiptUntil := 0 }

def retryAfter (peer : Peer) (now : Nat) : Nat :=
  if now < peer.receiptUntil then peer.received else peer.durable

def retryFrom (peer : Peer) (now : Nat) : Option Nat :=
  let after := retryAfter peer now
  if after < peer.sent then some (after + 1) else none

theorem initial_valid (incarnation : Nat) : (Peer.initial incarnation).Valid := by
  simp [Peer.initial, Peer.Valid]

theorem step_preserves_valid (peer : Peer) (input : Input) (valid : peer.Valid) :
    (step peer input).Valid := by
  rcases valid with ⟨durable_le_received, received_le_sent⟩
  cases input with
  | sent through =>
    change peer.durable ≤ peer.received ∧ peer.received ≤ max peer.sent through
    omega
  | received incarnation through now hold =>
    simp only [step]
    split
    · rename_i observed
      exact ⟨Nat.le_trans durable_le_received (Nat.le_of_lt observed.2.1), observed.2.2⟩
    · exact ⟨durable_le_received, received_le_sent⟩
  | durableAck incarnation through =>
    simp only [step]
    split
    · rename_i acknowledged
      change max peer.durable through ≤ max peer.received through ∧
        max peer.received through ≤ peer.sent
      have through_le_sent := acknowledged.2
      omega
    · exact ⟨durable_le_received, received_le_sent⟩
  | restarted =>
    exact ⟨Nat.le_refl _, Nat.le_trans durable_le_received received_le_sent⟩

theorem receipt_never_advances_durability (peer : Peer) (incarnation through now hold : Nat) :
    (step peer (.received incarnation through now hold)).durable = peer.durable := by
  simp only [step]
  split <;> rfl

theorem durability_never_regresses (peer : Peer) (input : Input) :
    peer.durable ≤ (step peer input).durable := by
  cases input with
  | sent through => exact Nat.le_refl _
  | received incarnation through now hold =>
    rw [receipt_never_advances_durability]
  | restarted => exact Nat.le_refl _
  | durableAck incarnation through =>
    simp only [step]
    split
    · exact Nat.le_max_left _ _
    · exact Nat.le_refl _

theorem durable_advance_requires_ack (peer : Peer) (input : Input)
    (advanced : peer.durable < (step peer input).durable) :
    ∃ through, input = .durableAck peer.incarnation through ∧
      through ≤ peer.sent ∧ (step peer input).durable = through := by
  cases input with
  | sent through => simp [step] at advanced
  | received incarnation through now hold =>
    rw [receipt_never_advances_durability] at advanced
    omega
  | restarted => simp [step] at advanced
  | durableAck incarnation through =>
    by_cases accepted : incarnation = peer.incarnation ∧ through ≤ peer.sent
    · have current := accepted.1
      simp [step, accepted] at advanced
      exact ⟨through, by rw [current], accepted.2,
        by simp [step, accepted, max_eq_right (by omega : peer.durable ≤ through)]⟩
    · simp [step, accepted] at advanced

theorem stale_feedback_is_ignored (peer : Peer) (incarnation through now hold : Nat)
    (stale : incarnation ≠ peer.incarnation) :
    step peer (.received incarnation through now hold) = peer ∧
      step peer (.durableAck incarnation through) = peer := by
  simp [step, stale]

theorem unsent_feedback_is_ignored (peer : Peer) (incarnation through now hold : Nat)
    (unsent : peer.sent < through) :
    step peer (.received incarnation through now hold) = peer ∧
      step peer (.durableAck incarnation through) = peer := by
  simp [step, Nat.not_le.mpr unsent]

theorem duplicate_receipt_does_not_refresh (peer : Peer) (incarnation through now hold : Nat)
    (alreadyReceived : through ≤ peer.received) :
    step peer (.received incarnation through now hold) = peer := by
  simp [step, Nat.not_lt.mpr alreadyReceived]

theorem expired_receipt_allows_repair (peer : Peer) (now : Nat)
    (expired : peer.receiptUntil ≤ now) (outstanding : peer.durable < peer.sent) :
    retryFrom peer now = some (peer.durable + 1) := by
  simp [retryFrom, retryAfter, Nat.not_lt.mpr expired, outstanding]

theorem fresh_receipt_skips_received_prefix (peer : Peer) (now : Nat)
    (fresh : now < peer.receiptUntil) (outstanding : peer.received < peer.sent) :
    retryFrom peer now = some (peer.received + 1) := by
  simp [retryFrom, retryAfter, fresh, outstanding]

theorem repair_stays_in_outstanding_range (peer : Peer) (now index : Nat)
    (valid : peer.Valid) (retry : retryFrom peer now = some index) :
    peer.durable < index ∧ index ≤ peer.sent := by
  have lower : peer.durable ≤ retryAfter peer now := by
    unfold retryAfter
    split
    · exact valid.1
    · exact Nat.le_refl _
  by_cases outstanding : retryAfter peer now < peer.sent
  · simp [retryFrom, outstanding] at retry
    omega
  · simp [retryFrom, outstanding] at retry

theorem restart_repairs_from_durable (peer : Peer) (now : Nat)
    (outstanding : peer.durable < peer.sent) :
    retryFrom (step peer .restarted) now = some (peer.durable + 1) := by
  simp [step, retryFrom, retryAfter, outstanding]

-- A received tail suppresses retries only while fresh. The durable ACK covers
-- a smaller prefix; after restart, replay begins immediately after that prefix.
example :
    let sent := step (Peer.initial 1) (.sent 8)
    let received := step sent (.received 1 8 10 5)
    let logged := step received (.durableAck 1 3)
    let restarted := step logged .restarted
    retryFrom logged 14 = none ∧ retryFrom logged 15 = some 4 ∧
      step restarted (.received 1 8 16 5) = restarted ∧
      retryFrom restarted 16 = some 4 := by
  decide

assert_no_sorry initial_valid
assert_no_sorry rust_received_spec
assert_no_sorry rust_retry_spec
assert_no_sorry rust_cold_append_matches_iff
assert_no_sorry stalled_disk_does_not_gate_control
assert_no_sorry full_network_returns_backpressure
assert_no_sorry step_preserves_valid
assert_no_sorry receipt_never_advances_durability
assert_no_sorry durability_never_regresses
assert_no_sorry durable_advance_requires_ack
assert_no_sorry stale_feedback_is_ignored
assert_no_sorry unsent_feedback_is_ignored
assert_no_sorry duplicate_receipt_does_not_refresh
assert_no_sorry expired_receipt_allows_repair
assert_no_sorry fresh_receipt_skips_received_prefix
assert_no_sorry repair_stays_in_outstanding_range
assert_no_sorry restart_repairs_from_durable

end Skiff.ReceiptRepair
