module

public import Mathlib.Data.List.Infix

@[expose] public section

namespace Skiff.TransportContract

/-- A delivered message was sent by its reported source. The receiver may
observe only some sends and may observe them out of order or repeatedly. -/
def Provenance {Message : Type} (sent : List (Nat × Message))
    (delivered : Nat → Message → Prop) : Prop :=
  ∀ source message, delivered source message → (source, message) ∈ sent

/-- A shared decoder lifts frame provenance to message provenance, including
packets that decode to several messages or are rejected outright. -/
theorem Provenance.decode {Frame Message : Type} {sent : List (Nat × Frame)}
    {delivered : Nat → Frame → Prop} (transport : Provenance sent delivered)
    (decode : Frame → List Message) :
    Provenance (sent.flatMap fun (source, frame) => (decode frame).map (source, ·))
      (fun source message => ∃ frame, delivered source frame ∧ message ∈ decode frame) := by
  rintro source message ⟨frame, received, decoded⟩
  exact List.mem_flatMap.mpr ⟨(source, frame), transport source frame received,
    List.mem_map.mpr ⟨message, decoded, rfl⟩⟩

/-- UDP discards oversized datagrams before handing complete frames to the runtime.
Membership models the assumed origin of the datagram under crash faults. -/
def UdpDelivered (sent : List (Nat × List Nat)) (limit source : Nat)
    (payload : List Nat) : Prop :=
  ∃ original, (source, original) ∈ sent ∧ original.length ≤ limit ∧
    payload = original.take limit

theorem udp_provenance (sent : List (Nat × List Nat)) (limit : Nat) :
    Provenance sent (UdpDelivered sent limit) := by
  rintro source payload ⟨original, prior, complete, rfl⟩
  simpa [List.take_of_length_le complete] using prior

-- Model the decoded TCP length header as one token. Connection admission,
-- validation of the two-byte length, and the byte codec are separate obligations.
def tcpStream : List (List Nat) → List Nat
  | [] => []
  | frame :: rest => frame.length :: (frame ++ tcpStream rest)

def readTcpFrame : List Nat → Option (List Nat)
  | [] => none
  | length :: body =>
      if length ≤ body.length then some (body.take length) else none

/-- The reassembler starts at a frame boundary. A short read may return
nothing; if a frame is returned it must be the exact first frame. -/
theorem tcp_read_at_boundary {frames : List (List Nat)} {available payload : List Nat}
    (stream : available <+: tcpStream frames) (read : readTcpFrame available = some payload) :
    frames.head? = some payload := by
  rcases frames with _ | ⟨first, rest⟩
  · have empty : available = [] := List.prefix_nil.mp (by simpa [tcpStream] using stream)
    simp [empty, readTcpFrame] at read
  rcases available with _ | ⟨length, body⟩
  · simp [readTcpFrame] at read
  change length :: body <+: first.length :: (first ++ tcpStream rest) at stream
  obtain ⟨header, bodyPrefix⟩ := List.cons_prefix_cons.mp stream
  subst length
  have complete : first.length ≤ body.length := by
    by_contra! short
    simp [readTcpFrame, Nat.not_le_of_gt short] at read
  have same : body.take first.length = first := by
    obtain ⟨suffix, joined⟩ := bodyPrefix
    simpa [List.take_append_of_le_length complete]
      using congrArg (List.take first.length) joined
  simpa [readTcpFrame, complete, same] using read

/-- A connection may write only a subsequence of the frames offered to TCP.
The receiver starts at a boundary in that connection's stream. -/
def TcpDelivered (sent : Nat → List (List Nat)) (source : Nat) (payload : List Nat) : Prop :=
  ∃ written frames available, written.Sublist (sent source) ∧ frames <:+ written ∧
    available <+: tcpStream frames ∧
    readTcpFrame available = some payload

theorem tcp_delivered_was_sent {sent : Nat → List (List Nat)} {source : Nat}
    {payload : List Nat} (delivered : TcpDelivered sent source payload) :
    payload ∈ sent source := by
  obtain ⟨written, frames, available, sentOnConnection, remaining, stream, read⟩ := delivered
  apply sentOnConnection.subset
  apply remaining.subset
  exact List.mem_of_head? (tcp_read_at_boundary stream read)

theorem tcp_provenance (sent : List (Nat × List Nat)) :
    Provenance sent (TcpDelivered fun source =>
      (sent.filter fun packet => packet.1 == source).map Prod.snd) := by
  intro source payload delivered
  obtain ⟨⟨sender, frame⟩, member, rfl⟩ := List.mem_map.mp (tcp_delivered_was_sent delivered)
  have ⟨prior, same⟩ := List.mem_filter.mp member
  have sameSource : sender = source := beq_iff_eq.mp same
  simpa only [sameSource] using prior

end Skiff.TransportContract
