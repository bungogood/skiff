"""Deterministic multicast repair model; run with Python 3."""

from collections import defaultdict
from dataclasses import dataclass, field


RECEIVERS = 4
PACKETS = 256
LIVE_PER_TICK = 4
REPAIR_PER_TICK = 6
WINDOW = 32
RETRY_TICKS = 3


@dataclass
class Receiver:
    prefix: int = 0  # First sequence number not delivered.
    retained: set[int] = field(default_factory=set)

    def receive(self, index):
        if self.prefix <= index < self.prefix + WINDOW:
            self.retained.add(index)
        while self.prefix in self.retained:
            self.retained.remove(self.prefix)
            self.prefix += 1
        assert len(self.retained) <= WINDOW


@dataclass
class Peer:
    prefix: int = 0
    retained: set[int] = field(default_factory=set)
    attempts: dict[int, int] = field(default_factory=dict)
    last_report: int = 0
    next_probe: int = 0

    def report(self, receiver, tick):
        self.prefix = receiver.prefix
        self.retained = receiver.retained.copy()
        self.last_report = tick
        self.attempts = {
            index: deadline
            for index, deadline in self.attempts.items()
            if index >= self.prefix and index not in self.retained
        }


def run(*, live_loss=(), repair_loss=(), paused=range(0), lost_feedback=range(0)):
    """Inject loss after fanout, so healthy recipients still see the packet."""
    receivers = [Receiver() for _ in range(RECEIVERS)]
    peers = [Peer() for _ in receivers]
    drop_live = set(live_loss)
    drop_repair = set(repair_loss)
    repairs, probes = [], []
    tip = 0
    merge_tick = None
    for tick in range(PACKETS):
        # Healthy receivers can keep the multicast stream moving. A receiver
        # with no credit for this index discards it and requests it later.
        live_limit = min(PACKETS, tip + LIVE_PER_TICK, max(p.prefix + WINDOW for p in peers))
        for index in range(tip, live_limit):
            for peer_id, receiver in enumerate(receivers):
                if (peer_id != 0 or tick not in paused) and (peer_id, index) not in drop_live:
                    receiver.receive(index)
        tip = live_limit

        for peer_id, (peer, receiver) in enumerate(zip(peers, receivers)):
            if peer_id != 0 or (tick not in paused and tick not in lost_feedback):
                peer.report(receiver, tick)

        # Feedback reports the contiguous prefix and packets retained beyond
        # it. The prefix plus the window gives the absolute receive limit.
        # Silence alone doesn't declare data lost.
        demand = defaultdict(list)
        for peer_id, peer in enumerate(peers):
            if peer.last_report != tick:
                if peer.prefix < tip and tick >= peer.next_probe:
                    probes.append((tick, peer_id))
                    peer.next_probe = tick + RETRY_TICKS
                continue
            for index in range(peer.prefix, min(tip, peer.prefix + WINDOW)):
                if index not in peer.retained and tick >= peer.attempts.get(index, 0):
                    demand[index].append(peer_id)

        for index in sorted(demand)[:REPAIR_PER_TICK]:
            requesters = demand[index]
            repairs.append((tick, index, tuple(requesters)))
            for peer_id in requesters:
                peers[peer_id].attempts[index] = tick + RETRY_TICKS
            # A shared repair costs one sender transmission. Healthy members
            # may see it but ignore an index they've already delivered.
            destinations = requesters if len(requesters) == 1 else range(RECEIVERS)
            for peer_id in destinations:
                if peer_id == 0 and tick in paused:
                    continue
                fault = peer_id, index
                if fault in drop_repair:
                    drop_repair.remove(fault)
                else:
                    receivers[peer_id].receive(index)

        if paused and tick >= paused.stop and merge_tick is None and receivers[0].prefix == tip:
            merge_tick = tick
        assert all(len(peer.attempts) <= WINDOW for peer in peers)
        if tip == PACKETS and all(receiver.prefix == tip for receiver in receivers):
            return tick + 1, repairs, probes, merge_tick
    raise AssertionError("receivers did not drain")


def main():
    clean = run()
    assert clean[1] == []
    shared = run(live_loss=[(0, 8), (1, 8)], repair_loss=[(0, 8)])
    assert shared[1] == [(2, 8, (0, 1)), (2 + RETRY_TICKS, 8, (0,))]
    tail = run(live_loss=[(0, PACKETS - 1)])
    assert [repair[1:] for repair in tail[1]] == [(PACKETS - 1, (0,))]
    silent = run(lost_feedback=range(4, 9))
    assert silent[2] and silent[1] == []
    paused = run(paused=range(6, 14))
    assert paused[0] == PACKETS // LIVE_PER_TICK
    assert paused[3] is not None and paused[3] < PACKETS // LIVE_PER_TICK - 1
    for name, (ticks, repairs, probes, merge) in (
        ("clean", clean), ("shared loss + lost repair", shared),
        ("final packet loss", tail), ("lost feedback", silent), ("receiver pause", paused),
    ):
        print(f"{name}: {ticks} ticks, {PACKETS} live, {len(repairs)} repairs, "
              f"{len(probes)} probes" + (f", caught up at tick {merge}" if merge is not None else ""))


if __name__ == "__main__":
    main()
