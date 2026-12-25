import AppendAck
import DtlsAdmission
import Election
import Progress
import ReceiptRepair
import Recovery
import StorageContract
import WalPublication
import Lean.Elab.Command
import Lean.Util.CollectAxioms

-- Import these contracts as a downstream user. Permit only standard Lean
-- axioms and, for the Rust ACK theorem, the translated opaque payload type.
run_cmd do
  let standard := [``propext, ``Classical.choice, ``Quot.sound]
  for (theoremName, allowed) in
    [ (``Skiff.AppendAck.sent_prefix_is_durable, ``Skiff.bytes.bytes.Bytes :: standard)
    , (``Skiff.AppendAck.accept_durable_iff, standard)
    , (``SkiffDtls.Admission.group_install_iff, standard)
    , (``SkiffDtls.Admission.multicast_cannot_carry_votes_or_acks, standard)
    , (``Skiff.Election.candidate_log_is_up_to_date_spec, standard)
    , (``Skiff.Progress.leader_commit_index_safe, standard)
    , (``Skiff.ReceiptRepair.rust_retry_spec, standard)
    , (``Skiff.Recovery.accepted_scan_validates_prefix, standard)
    , (``Skiff.StorageContract.fixed_majorities_share_voter, standard)
    , (``Skiff.StorageContract.certified_prefix_survives_disk_loss, standard)
    , (``Skiff.WalPublication.recovery_preserves_returned_prefix, standard) ] do
    for axiomName in ← Lean.collectAxioms theoremName do
      unless allowed.contains axiomName do
        throwError "{theoremName} depends on unexpected axiom {axiomName}"
