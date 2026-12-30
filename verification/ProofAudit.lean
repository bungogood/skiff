import AppendAck
import ClientContract
import CommitCertificate
import CoreSafety
import DtlsAdmission
import DurableVote
import Election
import LeaderCompleteness
import LogMatching
import Progress
import ReceiptRepair
import Recovery
import StorageContract
import TransportContract
import WalPublication
import Lean.Elab.Command
import Lean.Util.CollectAxioms

-- Import these contracts as a downstream user. Permit only standard Lean
-- axioms and, for the Rust ACK theorem, the translated opaque payload type.
run_cmd do
  let standard := [``propext, ``Classical.choice, ``Quot.sound]
  for (theoremName, allowed) in
    [ (``Skiff.AppendAck.sent_prefix_is_durable, ``Skiff.bytes.bytes.Bytes :: standard)
    , (``Skiff.AppendAck.newly_durable_match_spec, standard)
    , (``Skiff.AppendAck.sent_newly_durable_prefix_is_durable, ``Skiff.bytes.bytes.Bytes :: standard)
    , (``Skiff.AppendAck.accept_durable_iff, standard)
    , (``SkiffDtls.Admission.pairwise_iff, standard)
    , (``SkiffDtls.Admission.group_install_iff, standard)
    , (``SkiffDtls.Admission.multicast_cannot_carry_votes_or_acks, standard)
    , (``Skiff.Election.candidate_log_is_up_to_date_spec, standard)
    , (``Skiff.DurableVote.History.persist, standard)
    , (``Skiff.DurableVote.History.restart, standard)
    , (``Skiff.DurableVote.synced_slot_survives, standard)
    , (``Skiff.DurableVote.interrupted_recovers_old_or_new, standard)
    , (``Skiff.DurableVote.returned_recovers_new, standard)
    , (``Skiff.DurableVote.one_vote_per_term, standard)
    , (``Skiff.Election.reply_witnesses_durable_vote, ``Skiff.bytes.bytes.Bytes :: standard)
    , (``Skiff.Election.one_leader_from_durable_votes, standard)
    , (``Skiff.Progress.follower_commit_index_safe, standard)
    , (``Skiff.Progress.leader_commit_index_safe, standard)
    , (``Skiff.Progress.can_replace_suffix_spec, standard)
    , (``Skiff.ReceiptRepair.rust_received_spec, standard)
    , (``Skiff.ReceiptRepair.rust_retry_spec, standard)
    , (``Skiff.ReceiptRepair.rust_cold_append_matches_iff, standard)
    , (``Skiff.ReceiptRepair.stalled_disk_does_not_gate_control, standard)
    , (``Skiff.ReceiptRepair.full_network_returns_backpressure, standard)
    , (``Skiff.ReceiptRepair.durable_advance_requires_ack, standard)
    , (``Skiff.ReceiptRepair.stale_feedback_is_ignored, standard)
    , (``Skiff.ReceiptRepair.expired_receipt_allows_repair, standard)
    , (``Skiff.ReceiptRepair.repair_stays_in_outstanding_range, standard)
    , (``Skiff.ReceiptRepair.restart_repairs_from_durable, standard)
    , (``Skiff.Recovery.recovered_vote_accepted_iff, standard)
    , (``Skiff.Recovery.accepted_scan_validates_prefix, standard)
    , (``Skiff.TransportContract.Provenance.decode, standard)
    , (``Skiff.TransportContract.udp_provenance, standard)
    , (``Skiff.TransportContract.tcp_provenance, standard)
    , (``Skiff.StorageContract.memory_restart_after_sync, standard)
    , (``Skiff.StorageContract.memory_publishes, standard)
    , (``Skiff.CoreSafety.certified_prefix_is_stable, standard)
    , (``Skiff.CoreSafety.stable_prefix_survives_disk_loss, standard)
    , (``Skiff.CoreSafety.fixed_majorities_share_voter, standard)
    , (``Skiff.CoreSafety.election_has_one_leader, standard)
    , (``Skiff.ClientContract.success_matches_committed_command, standard)
    , (``Skiff.ClientContract.timeout_does_not_cancel, standard)
    , (``Skiff.ClientContract.timeout_leaves_commit_unknown, standard)
    , (``Skiff.CommitCertificate.record_rust_match, standard)
    , (``Skiff.CommitCertificate.advancing_commit_has_exact_majority, standard)
    , (``Skiff.LogMatching.FromTermLeader.retain, standard)
    , (``Skiff.LogMatching.FromTermLeader.append, standard)
    , (``Skiff.LogMatching.entry_identity, standard)
    , (``Skiff.LogMatching.sent_ack_witnesses_leader_prefix, ``Skiff.bytes.bytes.Bytes :: standard)
    , (``Skiff.LeaderCompleteness.later_elections_keep_committed, standard)
    , (``Skiff.WalPublication.recovery_preserves_returned_prefix, standard)
    , (``Skiff.WalPublication.publishes_after_checkpoints, standard)
    , (``Skiff.WalPublication.obsolete_suffix_is_not_published, standard)
    , (``Skiff.WalPublication.snapshot_recovery_selects_one_generation, standard)
    , (``Skiff.WalPublication.returned_snapshot_survives_reclamation, standard) ] do
    for axiomName in ← Lean.collectAxioms theoremName do
      unless allowed.contains axiomName do
        throwError "{theoremName} depends on unexpected axiom {axiomName}"
