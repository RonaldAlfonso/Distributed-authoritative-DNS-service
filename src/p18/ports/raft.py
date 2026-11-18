"""Ports of the replication core: what it needs from the outside world.

The core never touches a disk, a socket or a clock. The runtime (the Ray adapter, or the
simulator in `p18.adapters.simcluster`) passes these in.
"""
from typing import Callable, Optional, Protocol, Sequence


class RaftStorage(Protocol):
    """Durable storage for the persistent state of one node (ADR 0001, section 4.3).

    Raft only writes through this port. Reading the state back after a restart is the
    recovery of DS-03 section 6.5: the node does it before Raft exists, because damage on
    the disk must stop the node instead of starting it, and passes what it read to the
    `RaftNode` constructor as a `Restored` value.

    Every call is synchronous and durable when it returns: the core calls it before it
    sends any message that depends on the data.
    """

    def save_hard_state(self, term: int, voted_for: Optional[str]) -> None:
        """Replace the current term and the vote."""

    def replace_log_suffix(self, from_index: int, entries: Sequence) -> None:
        """Drop every entry at `from_index` and after, then append `entries` there."""


# rand(low, high) -> integer in [low, high], used for the election timeout.
RandomMs = Callable[[int, int], int]

# apply(index, entry) is called once per committed entry after `Restored.applied`, in index order.
ApplyEntry = Callable[[int, object], None]
