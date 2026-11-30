"""A node restarted from its files starts from what it knew (DS-03 6.5, step 7).

The store reads back the log, the newest good snapshot and the commit hint (``p18.core.store.recover``).
``rebuild_state`` loads the snapshot and applies the log after it up to the hint, so a restarted node holds every
change it knew was committed before a leader announces it again. ``NodeRuntime.recover`` does both on a disk.
"""
import os
import sys
import unittest

from p18.adapters.localnet import LocalNet
from p18.adapters.nodesim import NodeSim
from p18.adapters.runtime import NodeRuntime, RecoveryError
from p18.adapters.storage_mem import MemFileStore
from p18.core import node as nodemod, raft
from p18.core.codec import TYPE_A
from p18.core.state import ReplicatedState
from p18.core.store import HINT, Hint, Meta, Snapshot, recover

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_node import a, converge, create, put, settle, submit  # noqa: E402

CLUSTER = "local"


class History:
    """The log a running group wrote for real operations, the snapshot a node took halfway through it, and the
    zones at the snapshot and at the end."""

    def __init__(self):
        sim = NodeSim(3, seed=5)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "zone")
        for i in range(3):
            submit(sim, leader, put("a%d.example.com." % i, TYPE_A, 60, a("10.0.1.%d" % i)), "a%d" % i)
        converge(sim)
        self.snapshot = sim.take_snapshot(leader)  # (index, body)
        for i in range(3):
            submit(sim, leader, put("b%d.example.com." % i, TYPE_A, 60, a("10.0.2.%d" % i)), "b%d" % i)
        converge(sim)
        node = sim.nodes[leader]
        self.term = node.raft.term
        self.log = tuple(node.raft.log[:node.raft.last_applied])
        self.zones = node.state.digests()
        self.halfway = ReplicatedState.from_snapshot(self.snapshot[1])[0].digests()
        assert 0 < self.snapshot[0] < len(self.log) and self.halfway and self.halfway != self.zones


class RebuildStateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.h = History()

    def rebuild(self, applied, snapshot=None, log=None):
        log = self.h.log if log is None else log
        rebuilt, error = nodemod.rebuild_state(raft.Restored(self.h.term, "n1", log, applied), snapshot)
        self.assertIsNone(error)
        return rebuilt

    def test_with_no_snapshot_and_no_hint_nothing_is_applied(self):
        restored, state = self.rebuild(0)
        self.assertEqual((restored.term, restored.voted_for, restored.log), (self.h.term, "n1", self.h.log))
        self.assertEqual((restored.applied, state.last_applied, state.digests()), (0, 0, []))

    def test_the_log_is_applied_up_to_the_hint(self):
        k = self.h.snapshot[0]
        restored, state = self.rebuild(k)
        self.assertEqual((restored.applied, state.last_applied, state.digests()), (k, k, self.h.halfway))
        restored, state = self.rebuild(len(self.h.log))
        self.assertEqual((restored.applied, state.digests()), (len(self.h.log), self.h.zones))

    def test_only_the_entries_after_the_snapshot_are_applied(self):
        # The entries the snapshot holds become no-ops here: applied again, they would lose the zone.
        k = self.h.snapshot[0]
        log = tuple(raft.Entry(entry.term, None) for entry in self.h.log[:k]) + self.h.log[k:]
        restored, state = self.rebuild(len(log), self.h.snapshot, log)
        self.assertEqual((restored.applied, state.digests()), (len(log), self.h.zones))

    def test_a_snapshot_newer_than_the_hint_is_what_is_applied(self):
        restored, state = self.rebuild(0, self.h.snapshot)
        self.assertEqual((restored.applied, state.digests()), (self.h.snapshot[0], self.h.halfway))

    def test_the_node_accepts_the_rebuilt_state(self):
        restored, state = self.rebuild(len(self.h.log), self.h.snapshot)
        recovered, _ = recover(MemFileStore(), Meta("n0", CLUSTER))
        config = nodemod.NodeConfig(CLUSTER, "n0", ("n1", "n2"), boot_ms=1, raft=raft.Config(), bootstrap=True)
        core = nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo, restored=restored, state=state)
        self.assertEqual((core.raft.commit_index, core.raft.last_applied), (len(self.h.log), len(self.h.log)))

    def test_a_snapshot_that_does_not_fit_the_log_is_an_error(self):
        k, body = self.h.snapshot
        cases = [
            ("cannot be restored", self.h.log, (k, b"{}")),
            ("holds the state at", self.h.log, (k + 1, body)),
            ("the log ends at", self.h.log[:k - 1], (k, body)),
        ]
        for words, log, snapshot in cases:
            with self.subTest(words):
                rebuilt, error = nodemod.rebuild_state(raft.Restored(self.h.term, None, log), snapshot)
                self.assertIsNone(rebuilt)
                self.assertIn(words, error)


class Recorder:
    def __init__(self):
        self.records = []

    def log(self, record):
        self.records.append(record)

    def metric(self, name, value, labels=None):
        pass


class RuntimeRecoverTest(unittest.TestCase):
    """``NodeRuntime.recover`` on a disk written by the store, as a node leaves it when it stops."""

    @classmethod
    def setUpClass(cls):
        cls.h = History()

    def disk(self, log=None):
        log = self.h.log if log is None else log
        files = MemFileStore()
        recovered, error = recover(files, Meta("n0", CLUSTER))
        self.assertIsNone(error)
        store = recovered.store
        store.save_hard_state(self.h.term, "n1")
        store.replace_log_suffix(1, log)
        k, body = self.h.snapshot
        store.save_snapshot(Snapshot(k, log[k - 1].term, body))
        store.save_hint(Hint(1000, len(log)))
        return files

    def runtime(self, files, node_id="n0", sink=None):
        config = nodemod.NodeConfig(CLUSTER, node_id, ("n1", "n2"), boot_ms=1, raft=raft.Config(), bootstrap=True)
        return NodeRuntime.recover(config, files, LocalNet().transport(node_id), sink=sink)

    def test_a_restarted_node_holds_what_it_knew_was_committed(self):
        core = self.runtime(self.disk())._core
        self.assertEqual((core.raft.term, core.raft.voted_for, tuple(core.raft.log)), (self.h.term, "n1", self.h.log))
        self.assertEqual((core.raft.last_applied, core.state.last_applied), (len(self.h.log), len(self.h.log)))
        self.assertEqual(core.state.digests(), self.h.zones)

    def test_the_state_starts_from_the_snapshot_on_disk(self):
        # The entries the snapshot holds are no-ops on this disk, so the zones can only come from the snapshot. A
        # node that replayed the log from entry 1 instead would get them right only until compaction (layer L4).
        k = self.h.snapshot[0]
        log = tuple(raft.Entry(entry.term, None) for entry in self.h.log[:k]) + self.h.log[k:]
        core = self.runtime(self.disk(log))._core
        self.assertEqual((core.state.last_applied, core.state.digests()), (len(log), self.h.zones))

    def test_what_recovery_repaired_goes_to_the_log(self):
        files = self.disk()
        files.replace(HINT, b"damaged")
        sink = Recorder()
        core = self.runtime(files, sink=sink)._core
        self.assertEqual(core.state.digests(), self.h.halfway)  # without the hint, only the snapshot
        notes = [record for record in sink.records if record["event"] == "recovery"]
        self.assertEqual(len(notes), 1)
        self.assertEqual(notes[0]["node"], "n0")
        self.assertIn("damaged hint", notes[0]["note"])

    def test_the_files_of_another_node_are_refused(self):
        # Its votes must not be inherited: the node could vote twice in one term.
        with self.assertRaises(RecoveryError) as caught:
            self.runtime(self.disk(), node_id="n1")
        self.assertIn("wrong_node", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
