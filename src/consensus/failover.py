from consensus.contracts import RaftRole
from consensus.election import RaftElection


class FailoverRaftElection(RaftElection):
    """Forgets a silent leader before campaigning.

    Otherwise a lost pre-vote renews the deadline while the dead leader is still
    remembered, and this node keeps denying other candidates.
    """

    async def campaign(self) -> bool:
        async with self._lock:
            if self._role is not RaftRole.LEADER and self._clock() >= self._deadline:
                self._leader_id = None
        return await super().campaign()