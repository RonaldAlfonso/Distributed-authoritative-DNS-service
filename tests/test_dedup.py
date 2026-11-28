import random
import unittest

from p18.core.dedup import DedupRecord, DedupTable


def rec(index, principal="admin", digest="d", accepted=True, code="applied", version=None):
    return DedupRecord(principal, digest, accepted, code, version if version is not None else index, index)


class DedupTableTest(unittest.TestCase):
    def test_add_and_get(self):
        table = DedupTable(10)
        self.assertTrue(table.add("a", rec(1)))
        self.assertEqual(table.get("a"), rec(1))
        self.assertIn("a", table)
        self.assertIsNone(table.get("b"))
        self.assertEqual(len(table), 1)

    def test_an_id_keeps_its_first_record(self):
        table = DedupTable(10)
        table.add("a", rec(1, principal="alice"))
        self.assertFalse(table.add("a", rec(2, principal="mallory")))
        self.assertEqual(table.get("a").principal, "alice")

    def test_items_are_in_the_order_applied(self):
        table = DedupTable(10)
        for i, name in enumerate("cab", start=1):
            table.add(name, rec(i))
        self.assertEqual([k for k, _ in table.items()], ["c", "a", "b"])

    def test_past_the_cap_the_oldest_by_log_index_go(self):
        table = DedupTable(3)
        for i in range(1, 6):
            table.add("id%d" % i, rec(i))
        self.assertEqual([k for k, _ in table.items()], ["id3", "id4", "id5"])

    def test_a_refused_duplicate_does_not_refresh_its_place(self):
        table = DedupTable(3)
        for i in range(1, 4):
            table.add("id%d" % i, rec(i))
        table.add("id1", rec(9))  # not added, and not moved to the end
        table.add("id4", rec(4))
        self.assertEqual([k for k, _ in table.items()], ["id2", "id3", "id4"])

    def test_the_table_is_rebuilt_from_its_items(self):
        table = DedupTable(5)
        for i in range(1, 8):
            table.add("id%d" % i, rec(i))
        again = DedupTable.from_items(table.items(), 5)
        self.assertEqual(again.items(), table.items())

    def test_it_does_not_look_at_any_time(self):
        """The records carry no time, so no clock, skewed or not, can change what two nodes remember."""
        self.assertNotIn("at", DedupRecord.__slots__)

    def test_two_tables_fed_the_same_log_hold_the_same_records(self):
        rng = random.Random(5)
        for _ in range(50):
            ids = ["op%d" % rng.randrange(40) for _ in range(rng.randrange(1, 120))]
            a, b = DedupTable(25), DedupTable(25)
            for i, op_id in enumerate(ids, start=1):
                a.add(op_id, rec(i))
                b.add(op_id, rec(i))
            self.assertEqual(a.items(), b.items())
            self.assertLessEqual(len(a), 25)


if __name__ == "__main__":
    unittest.main()
