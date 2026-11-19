import random
import unittest

from p18.core.dedup import DedupRecord, DedupTable


def rec(index, at, principal="admin", digest="d", accepted=True, code="applied", version=None):
    return DedupRecord(principal, digest, accepted, code, version if version is not None else index, index, at)


class Reference:
    """The rules of DS-03 4.3 written the slow and obvious way, to check the heap against."""

    def __init__(self, retain_ms, cap):
        self.retain_ms, self.cap, self.rows = retain_ms, cap, []

    def add(self, op_id, record):
        if all(i != op_id for i, _ in self.rows):
            self.rows.append((op_id, record))

    def evict(self, clock_hi):
        self.rows = [(i, r) for i, r in self.rows if not r.at < clock_hi - self.retain_ms]
        while len(self.rows) > self.cap:
            self.rows.pop(0)


class DedupTableTest(unittest.TestCase):
    def test_add_and_get(self):
        table = DedupTable(1000, 10)
        self.assertTrue(table.add("a", rec(1, 100)))
        self.assertIn("a", table)
        self.assertEqual(table.get("a"), rec(1, 100))
        self.assertIsNone(table.get("b"))
        self.assertEqual(len(table), 1)

    def test_an_id_keeps_its_first_record(self):
        table = DedupTable(1000, 10)
        table.add("a", rec(1, 100, digest="first"))
        self.assertFalse(table.add("a", rec(2, 200, digest="second")))
        self.assertEqual(table.get("a").digest, "first")
        self.assertEqual(len(table), 1)

    def test_old_records_go_by_the_time_of_the_log_not_the_clock_of_the_node(self):
        table = DedupTable(1000, 10)
        for i, at in enumerate([100, 200, 5000, 5100], start=1):
            table.add("id%d" % i, rec(i, at))
        self.assertEqual(table.evict(5100), 2)  # 100 and 200 are older than 5100 - 1000
        self.assertEqual([k for k, _ in table.items()], ["id3", "id4"])
        self.assertEqual(table.evict(5100), 0)

    def test_the_boundary_is_strict(self):
        table = DedupTable(1000, 10)
        table.add("edge", rec(1, 4100))
        table.add("old", rec(2, 4099))
        table.evict(5100)
        self.assertEqual([k for k, _ in table.items()], ["edge"])  # at == clock_hi - retain stays

    def test_a_record_behind_newer_ones_is_still_dropped(self):
        table = DedupTable(1000, 10)
        table.add("new", rec(1, 9000))  # a leader with a fast clock
        table.add("old", rec(2, 100))  # then a leader with a slow clock
        table.evict(9000)
        self.assertEqual([k for k, _ in table.items()], ["new"])

    def test_the_cap_drops_the_oldest_by_index(self):
        table = DedupTable(10**9, 3)
        for i in range(1, 7):
            table.add("id%d" % i, rec(i, 100 + i))
        self.assertEqual(table.evict(200), 3)
        self.assertEqual([k for k, _ in table.items()], ["id4", "id5", "id6"])

    def test_a_dropped_id_can_be_remembered_again(self):
        table = DedupTable(1000, 10)
        table.add("a", rec(1, 100))
        table.evict(5000)
        self.assertNotIn("a", table)
        self.assertTrue(table.add("a", rec(9, 5000)))
        table.evict(5000)
        self.assertEqual(table.get("a").index, 9)  # the stale heap entry of the first record must not drop the new one

    def test_from_items_rebuilds_the_same_table(self):
        table = DedupTable(1000, 10)
        for i in range(1, 6):
            table.add("id%d" % i, rec(i, 100 * i))
        again = DedupTable.from_items(table.items(), 1000, 10)
        table.evict(1100)
        again.evict(1100)
        self.assertEqual(again.items(), table.items())

    def test_same_log_gives_the_same_table_as_the_slow_reference(self):
        for seed in range(60):
            rng = random.Random(seed)
            retain, cap = rng.choice([50, 200, 1000]), rng.choice([3, 8, 50])
            table, ref = DedupTable(retain, cap), Reference(retain, cap)
            clock_hi, ids = 0, 0
            for index in range(1, 300):
                at = max(0, clock_hi + rng.randrange(-300, 120))  # leaders with clocks that are slow or fast
                clock_hi = max(clock_hi, at)
                op_id = "id%d" % (rng.randrange(ids + 1) if ids and rng.random() < 0.3 else ids)
                ids += op_id == "id%d" % ids
                table.add(op_id, rec(index, at))
                ref.add(op_id, rec(index, at))
                table.evict(clock_hi)
                ref.evict(clock_hi)
                self.assertEqual(table.items(), ref.rows, "seed %d index %d" % (seed, index))


if __name__ == "__main__":
    unittest.main()
