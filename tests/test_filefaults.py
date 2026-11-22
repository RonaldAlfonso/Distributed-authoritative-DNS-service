"""The disk faults of a node (adapters/filefaults): a crash trap at a named point of what the node writes, and what the store finds after it."""
import unittest

from p18.adapters.filefaults import POINTS, FaultyFileStore, PowerCut
from p18.adapters.storage_mem import MemFileStore
from p18.core.raft import Entry
from p18.core.scenario import CRASH_POINTS, FILE_POINTS, SIM_POINTS
from p18.core.store import Meta, Snapshot, recover


def new_store(files):
    recovered, error = recover(files, Meta("n0", "g"))
    assert error is None, error
    return recovered.store


class TrapTest(unittest.TestCase):
    def test_unarmed_it_passes_every_call_on_and_counts(self):
        files = FaultyFileStore(MemFileStore())
        files.append("log/a.seg", b"abc")
        files.flush("log/a.seg")
        files.replace("hardstate", b"x")
        files.truncate("log/a.seg", 2)
        self.assertEqual((files.read("log/a.seg"), files.list("log/"), files.calls), (b"ab", ["log/a.seg"], {"append": 1, "flush": 1, "replace": 1, "truncate": 1, "remove": 0}))
        files.remove("hardstate")
        self.assertIsNone(files.read("hardstate"))

    def test_before_a_flush_the_appended_bytes_are_lost_and_after_it_they_stay(self):
        for point, kept in (("before_log_flush", b""), ("after_log_flush", b"abc")):
            with self.subTest(point):
                files = FaultyFileStore(MemFileStore())
                files.crash_at(point)
                files.append("log/a.seg", b"abc")
                with self.assertRaises(PowerCut) as cut:
                    files.flush("log/a.seg")
                self.assertEqual(cut.exception.point, point)
                files.crash()  # the power goes off: what was not flushed is gone
                self.assertEqual(files.read("log/a.seg") or b"", kept)
                self.assertEqual((files.trapped, files.armed), ([point], None))  # it went off once

    def test_the_nth_time_and_only_for_the_path_of_the_point(self):
        files = FaultyFileStore(MemFileStore())
        files.crash_at("before_hardstate", nth=2)
        files.replace("log/x", b"1")  # another path: not the point
        files.replace("hardstate", b"1")  # the first time
        with self.assertRaises(PowerCut):
            files.replace("hardstate", b"2")  # the second
        self.assertEqual(files.read("hardstate"), b"1")  # before the write: the new content never got there

    def test_after_a_replace_the_new_content_is_there(self):
        files = FaultyFileStore(MemFileStore())
        files.crash_at("after_snapshot")
        with self.assertRaises(PowerCut):
            files.replace("snapshots/00000000000000000003.snap", b"s")
        self.assertEqual(files.read("snapshots/00000000000000000003.snap"), b"s")

    def test_disarm_and_a_different_action(self):
        files = FaultyFileStore(MemFileStore(), on_trap=lambda point: seen.append(point))
        seen = []
        files.crash_at("after_log_flush")
        files.disarm()
        files.append("log/a", b"1")
        files.flush("log/a")
        self.assertEqual(seen, [])
        files.crash_at("after_log_flush")
        files.flush("log/a")  # the trap is ``on_trap``: here it only records, as an actor would end its process
        self.assertEqual(seen, ["after_log_flush"])

    def test_a_bad_point_or_count_is_refused(self):
        files = FaultyFileStore(MemFileStore())
        for point, nth in (("never", 1), ("before_log_flush", 0), ("before_log_flush", True), ("before_log_flush", "1")):
            with self.subTest(point=point, nth=nth):
                with self.assertRaises(ValueError):
                    files.crash_at(point, nth)
        self.assertIsNone(files.armed)

    def test_the_points_of_the_scenario_parser_are_these_ones(self):
        self.assertEqual(set(FILE_POINTS), set(POINTS))
        self.assertEqual(set(CRASH_POINTS), set(POINTS) | set(SIM_POINTS))


class StoreUnderTheTrapTest(unittest.TestCase):
    """What the real store does: an entry whose flush did not happen is not there after the power goes off; one whose flush did, is."""

    def test_an_entry_cut_before_its_flush_is_gone_and_one_cut_after_it_is_kept(self):
        for point, entries in (("before_log_flush", 0), ("after_log_flush", 1)):
            with self.subTest(point):
                files = FaultyFileStore(MemFileStore())
                store = new_store(files)
                store.save_hard_state(1, None)
                files.crash_at(point)
                with self.assertRaises(PowerCut):
                    store.replace_log_suffix(1, [Entry(1, None)])
                files.crash()
                recovered, error = recover(files, Meta("n0", "g"))
                self.assertIsNone(error)
                self.assertEqual((len(recovered.restored.log), recovered.restored.term), (entries, 1))

    def test_a_vote_cut_before_it_is_recorded_is_forgotten_and_after_it_is_kept(self):
        for point, term in (("before_hardstate", 1), ("after_hardstate", 2)):
            with self.subTest(point):
                files = FaultyFileStore(MemFileStore())
                store = new_store(files)
                store.save_hard_state(1, None)
                files.crash_at(point)
                with self.assertRaises(PowerCut):
                    store.save_hard_state(2, "n1")
                files.crash()
                self.assertEqual(recover(files, Meta("n0", "g"))[0].restored.term, term)

    def test_a_snapshot_cut_around_its_write(self):
        for point, snapshot in (("before_snapshot", None), ("after_snapshot", 1)):
            with self.subTest(point):
                files = FaultyFileStore(MemFileStore())
                store = new_store(files)
                store.save_hard_state(1, None)
                store.replace_log_suffix(1, [Entry(1, None)])
                files.crash_at(point)
                with self.assertRaises(PowerCut):
                    store.save_snapshot(Snapshot(1, 1, b"{}"))
                files.crash()
                got = recover(files, Meta("n0", "g"))[0].snapshot
                self.assertEqual(got.index if got else None, snapshot)


if __name__ == "__main__":
    unittest.main()
