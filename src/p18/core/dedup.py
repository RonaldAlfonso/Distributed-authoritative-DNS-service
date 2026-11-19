"""The deduplication table (docs/design/data-persistence-security.md section 4.3).

It maps an operation ID to what happened the first time that ID was applied, so a retry
gets the same answer even after a change of leader or a restart. It is part of the
replicated state: every node holds the same table at the same log index.

Eviction uses only values taken from the log, so every node evicts the same records:

- a record is dropped when its ``at`` (the leader's time when it received the request)
  is older than ``clock_hi`` minus ``retain_ms``; ``clock_hi`` is the highest ``at`` the
  state has applied and never goes down, even when a new leader's clock is behind;
- then, if there are more than ``cap`` records, the oldest ones by log index are dropped.

D_retain (24 hours) and the cap (100 000) are proposals of DS-03.
"""
from __future__ import annotations

import heapq
from collections import OrderedDict
from dataclasses import dataclass

RETAIN_MS = 24 * 3600 * 1000
CAP = 100_000


@dataclass(frozen=True, slots=True)
class DedupRecord:
    principal: str
    digest: str  # SHA-256 of the normalized operation, lowercase hexadecimal
    accepted: bool
    code: str  # "applied" or "no_change" when accepted, else the rejection code
    version: int | None  # the version of the zone the operation left, if it has one
    index: int  # log index of the entry that was applied
    at: int  # the leader's time in milliseconds when it received the request


class DedupTable:
    def __init__(self, retain_ms: int = RETAIN_MS, cap: int = CAP) -> None:
        self._retain_ms = retain_ms
        self._cap = cap
        self._records: OrderedDict[str, DedupRecord] = OrderedDict()  # in the order applied, so by log index
        self._by_time: list = []  # heap of (at, index, id); entries of dropped records are skipped when they surface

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
        """Remember an ID. An ID that is already there keeps its first record: returns False and changes nothing."""
        if op_id in self._records:
            return False
        self._records[op_id] = record
        heapq.heappush(self._by_time, (record.at, record.index, op_id))
        return True

    def evict(self, clock_hi: int) -> int:
        """Drop what the rules above say. Returns how many records were dropped."""
        before = len(self._records)
        threshold = clock_hi - self._retain_ms
        while self._by_time and self._by_time[0][0] < threshold:
            _, index, op_id = heapq.heappop(self._by_time)
            record = self._records.get(op_id)
            if record is not None and record.index == index:
                del self._records[op_id]
        while len(self._records) > self._cap:
            self._records.popitem(last=False)
        return before - len(self._records)

    @classmethod
    def from_items(cls, items, retain_ms: int = RETAIN_MS, cap: int = CAP) -> "DedupTable":
        """Rebuild a table from ``items()``, for restoring a snapshot."""
        table = cls(retain_ms, cap)
        for op_id, record in items:
            table.add(op_id, record)
        return table
