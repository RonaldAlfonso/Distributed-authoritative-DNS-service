"""The deduplication table (docs/design/data-persistence-security.md section 4.3).

It maps an operation ID to what happened the first time that ID was applied, so a retry
gets the same answer even after a change of leader or a restart. It is part of the
replicated state: every node holds the same table at the same log index.

It keeps the last ``cap`` operations, by log index, and forgets the oldest when there are more.
Only the order of the log decides what is kept, so every node forgets the same records and
nothing depends on a clock. An earlier rule dropped records by the wall-clock time at which the
leader received the request; one entry stamped by a clock that was a day ahead made the table
forget everything stamped by a correct one, and a retry was then applied a second time.

The cap must be larger than the operations that can be applied while an ID is still in use: the
replay window of a signed request (300 s) and the longest a client keeps retrying, at the most
the group can write. That is bounded by the leader: it appends at most ``NodeConfig.max_write_rate`` operations a second
(100) with a burst of ``write_burst`` (1000), and a signature is valid for 600 s (twice the window), so at most 61 000 operations pass
while a copy of a request can arrive. Without that limit 587 writes per second (EXP-6) covered 170 s. It is a proposal of DS-03, and it is also
the size of the snapshot.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

CAP = 100_000


@dataclass(frozen=True, slots=True)
class DedupRecord:
    principal: str
    digest: str  # SHA-256 of the normalized operation, lowercase hexadecimal
    accepted: bool
    code: str  # "applied" or "no_change" when accepted, else the rejection code
    version: int | None  # the version of the zone the operation left, if it has one
    index: int  # log index of the entry that was applied


class DedupTable:
    def __init__(self, cap: int = CAP) -> None:
        self._cap = cap
        self._records: OrderedDict[str, DedupRecord] = OrderedDict()  # in the order applied, so by log index

    def __len__(self) -> int:
        return len(self._records)

    def __contains__(self, op_id: str) -> bool:
        return op_id in self._records

    def get(self, op_id: str) -> DedupRecord | None:
        return self._records.get(op_id)

    def items(self):
        """The records in the order they were applied."""
        return list(self._records.items())

    def add(self, op_id: str, record: DedupRecord) -> bool:
        """Remember an ID. An ID that is already there keeps its first record: returns False and changes nothing. Past the cap the oldest
        records are forgotten."""
        if op_id in self._records:
            return False
        self._records[op_id] = record
        while len(self._records) > self._cap:
            self._records.popitem(last=False)
        return True

    @classmethod
    def from_items(cls, items, cap: int = CAP) -> "DedupTable":
        """Rebuild a table from ``items()``, for restoring a snapshot."""
        table = cls(cap)
        for op_id, record in items:
            table.add(op_id, record)
        return table
