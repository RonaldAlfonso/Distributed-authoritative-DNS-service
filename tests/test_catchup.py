"""Catch-up by snapshot on the node simulator (DS-03 6.3, 6.4; DS-02 5.1): nodes take snapshots and write the hint, the log is compacted, a node
that is behind the log of its leader installs a snapshot, and a node restarts from files whose log starts late."""
import unittest

from p18.adapters.nodesim import NodeSim, run_chaos
from p18.core import raft
from p18.core import ops
from p18.core.codec import TXT, TYPE_A, TYPE_TXT
from p18.core.store import Meta, decode_hint, recover
from p18.core.view import Regime, regime

from tests.test_node import ZONE, a, ask, converge, create, n, ok, put, settle, submit

SMALL = dict(snapshot_every=10, log_keep=4, segment_size=300)  # a snapshot every 10 entries, 4 kept behind it, segments of a few entries


def counter(sim, node_id, name):
    return sum(v for (key, _), v in sim.nodes[node_id].counters.items() if key == name)


def started(**options):
    sim = NodeSim(3, seed=5, **{**SMALL, **options})
    settle(sim)
    leader = sim.leader()
    submit(sim, leader, create(), "zone")
    return sim, leader


def write(sim, count, start=0, prefix="w"):
    for i in range(start, start + count):
        outcome = submit(sim, sim.leader(), put("%s%d.example.com." % (prefix, i), TYPE_A, 60, a("10.0.%d.%d" % (i // 250, i % 250))), "%s-%d" % (prefix, i))
        assert outcome.status == "accepted", outcome


class SnapshotAndCompactionTest(unittest.TestCase):
    def test_every_node_takes_snapshots_and_drops_the_log_behind_them(self):
        sim, leader = started()
        write(sim, 40)
        converge(sim)
        for node in sim.ids:
            files = sim.files[node].inner
            snapshots = files.list("snapshots/")
            core = sim.nodes[node]
            self.assertGreaterEqual(counter(sim, node, "snapshot_taken"), 3, node)
            self.assertEqual(len(snapshots), 2, "the latest two are kept")  # DS-03 6.4
            self.assertGreater(core.raft.base, 0)
            self.assertLessEqual(len(core.raft.log), 4 + 10 + 2, "the log in memory is the entries since the snapshot and the ones kept behind it")
            first_segment = int(files.list("log/")[0][-24:-4])
            self.assertGreater(first_segment, 1, "whole segments before the snapshot were removed from the disk")
            self.assertLessEqual(first_segment - 1, core.raft.last_applied - 4)
        self.assertEqual(sim.violations, [])

    def test_a_snapshot_is_taken_at_the_applied_index_and_holds_the_state(self):
        sim, leader = started()
        write(sim, 25)
        converge(sim)
        files = sim.files[leader].inner
        newest = sorted(files.list("snapshots/"))[-1]
        recovered = recover(files, Meta(leader, "sim"))[0]
        self.assertEqual(recovered.snapshot.index, int(newest[-25:-5]))
        from p18.core.state import ReplicatedState

        state, error = ReplicatedState.from_snapshot(recovered.snapshot.state)
        self.assertIsNone(error)
        self.assertEqual(state.last_applied, recovered.snapshot.index)
        self.assertEqual(len(state.zones()), 1)

    def test_with_snapshot_every_zero_nothing_is_taken(self):
        sim, _ = started(snapshot_every=0)
        write(sim, 30)
        self.assertEqual([counter(sim, i, "snapshot_taken") for i in sim.ids], [0, 0, 0])
        self.assertEqual(sim.nodes[sim.ids[0]].raft.base, 0)


class HintTest(unittest.TestCase):
    def test_the_hint_is_written_about_once_a_second_while_the_node_is_fresh(self):
        sim, leader = started()
        follower = next(i for i in sim.ids if i != leader)
        writes = []
        original = sim.nodes[follower].storage.save_hint
        sim.nodes[follower].storage.save_hint = lambda hint: (writes.append((sim.t, hint)), original(hint))[1]
        sim.run_for(5000)
        self.assertTrue(4 <= len(writes) <= 6, len(writes))
        gaps = [b[0] - a_[0] for a_, b in zip(writes, writes[1:])]
        self.assertTrue(all(990 <= g <= 1100 for g in gaps), gaps)
        last = decode_hint(sim.files[follower].inner.read("hint"))
        self.assertEqual(last.commit, sim.nodes[follower].raft.commit_index)
        self.assertLessEqual(abs(last.last_current_ms - sim.t), 1200)  # the wall time of the end of the last lease

    def test_one_more_hint_is_written_when_the_node_stops_being_fresh_and_then_no_more(self):
        sim, leader = started()
        follower = next(i for i in sim.ids if i != leader)
        sim.run_for(1500)
        writes = []
        original = sim.nodes[follower].storage.save_hint
        sim.nodes[follower].storage.save_hint = lambda hint: (writes.append((sim.t, hint)), original(hint))[1]
        cut = sim.t
        sim.partition([[follower], [i for i in sim.ids if i != follower]])
        sim.run_for(4000)
        self.assertEqual(len(writes), 1, "one, when it stopped being fresh, and none while it is not")
        self.assertLess(writes[0][0] - cut, 600)
        self.assertLess(writes[0][1].last_current_ms, writes[0][0])  # the lease ended before the write
        stored = decode_hint(sim.files[follower].inner.read("hint"))
        self.assertGreaterEqual(stored.last_current_ms, cut - 1500)

    def test_a_node_restarts_with_the_age_of_its_last_lease(self):
        """The hint is what makes the age after a restart known (DS-03 6.5 step 6): Stale within W, Expired beyond it."""
        for away, expected in ((1500, Regime.STALE), (9000, Regime.EXPIRED)):
            with self.subTest(away=away):
                sim = NodeSim(3, seed=5, config=raft.Config(stale_window_ms=5000), **SMALL)
                settle(sim)
                leader = sim.leader()
                submit(sim, leader, create(), "zone")
                write(sim, 3)
                sim.run_for(1500)
                victim = next(i for i in sim.ids if i != leader)
                sim.crash(victim)
                sim.partition([[victim], [i for i in sim.ids if i != victim]])
                sim.run_for(away)
                sim.restart(victim)
                self.assertEqual(regime(sim.views[victim], sim.local(victim)), expected)
                self.assertEqual(ask(sim, victim, "w1.example.com.").header.rcode, 0 if expected is Regime.STALE else 2)


class CatchUpTest(unittest.TestCase):
    def behind(self, loss=0.0, dup=0.0, delay=None, **options):
        """A group whose log was compacted past what a crashed node has. The network is made bad after the writes, which need a quiet one."""
        sim, leader = started(**options)
        victim = next(i for i in sim.ids if i != leader)
        write(sim, 6)
        converge(sim)
        sim.crash(victim)
        write(sim, 70, start=100, prefix="m")  # the group goes on and compacts past what the victim has
        sim.loss, sim.dup = loss, dup
        if delay is not None:
            sim.delay = delay
        return sim, victim

    def test_a_node_behind_the_log_of_the_leader_installs_a_snapshot_and_catches_up(self):
        sim, victim = self.behind()
        leader = sim.leader()
        self.assertGreater(sim.nodes[leader].raft.base, 6 + 1)  # what the victim had was compacted away on the leader
        sim.restart(victim)
        settle(sim)
        converge(sim)
        self.assertEqual(counter(sim, victim, "snapshot_installed"), 1)
        self.assertEqual(sim.nodes[victim].state.digests(), sim.nodes[leader].state.digests())
        self.assertEqual(ask(sim, victim, "m140.example.com.").answers[0].rdata, a("10.0.0.140"))
        self.assertEqual(regime(sim.views[victim], sim.local(victim)), Regime.FRESH)
        self.assertEqual(sim.violations, [])

    def test_a_node_behind_by_less_than_the_log_kept_catches_up_with_entries_and_no_snapshot(self):
        sim, leader = started(snapshot_every=10, log_keep=1000)  # a log long enough: nothing is dropped from memory
        victim = next(i for i in sim.ids if i != leader)
        write(sim, 5)
        converge(sim)
        sim.crash(victim)
        write(sim, 40, start=50, prefix="n")
        sim.restart(victim)
        settle(sim)
        converge(sim)
        self.assertEqual(counter(sim, victim, "snapshot_installed"), 0)
        self.assertEqual(sim.nodes[victim].state.digests(), sim.nodes[sim.leader()].state.digests())

    def test_the_snapshot_crosses_in_many_chunks_over_a_network_that_loses_repeats_and_delays(self):
        sim, victim = self.behind(config=raft.Config(snapshot_chunk=64), loss=0.15, dup=0.15, delay=(1, 40))
        sim.restart(victim)
        self.assertTrue(sim.run_until(lambda: counter(sim, victim, "snapshot_installed") >= 1 and sim.nodes[victim].raft.last_applied == sim.nodes[sim.leader()].raft.last_applied, 60000))
        self.assertEqual(sim.nodes[victim].state.digests(), sim.nodes[sim.leader()].state.digests())
        self.assertGreater(counter(sim, sim.leader(), "frame_sent"), 0)
        self.assertEqual(sim.violations, [])

    def test_the_leader_dies_while_it_sends_the_snapshot_and_the_next_one_finishes_it(self):
        sim, victim = self.behind(config=raft.Config(snapshot_chunk=64), delay=(5, 20))
        old = sim.leader()
        sim.restart(victim)
        sim.run_for(400)  # a few chunks went
        self.assertEqual(counter(sim, victim, "snapshot_installed"), 0)
        sim.crash(old)
        sim.run_for(1000)
        sim.restart(old)
        settle(sim, 30000)
        converge(sim, 30000)
        self.assertEqual(len({tuple(sim.nodes[i].state.digests()) for i in sim.ids}), 1)
        self.assertEqual(sim.violations, [])

    def test_a_node_whose_files_hold_a_log_that_starts_late_restarts_and_rejoins(self):
        sim, leader = started()
        write(sim, 50)
        converge(sim)
        victim = next(i for i in sim.ids if i != leader)
        self.assertGreater(sim.nodes[victim].raft.base, 0)
        sim.crash(victim)
        write(sim, 5, start=200, prefix="late")
        sim.restart(victim)
        core = sim.nodes[victim]
        self.assertGreater(core.raft.base, 0, "the log read back starts after entry 1")
        settle(sim)
        converge(sim)
        self.assertEqual(core.state.digests(), sim.nodes[sim.leader()].state.digests())
        self.assertEqual(counter(sim, victim, "snapshot_installed"), 0)
        self.assertEqual(sim.violations, [])

    def test_a_node_that_crashes_after_it_installed_the_snapshot_restarts_with_it(self):
        sim, victim = self.behind()
        sim.restart(victim)
        settle(sim)
        converge(sim)
        sim.crash(victim)
        sim.restart(victim)
        settle(sim)
        converge(sim)
        self.assertEqual(sim.nodes[victim].state.digests(), sim.nodes[sim.leader()].state.digests())
        self.assertEqual(counter(sim, victim, "snapshot_installed"), 0)  # this time it came from its own files
        self.assertEqual(sim.violations, [])

    def test_the_whole_group_restarts_from_compacted_logs(self):
        sim, leader = started()
        write(sim, 45)
        converge(sim)
        expected = sim.nodes[leader].state.digests()
        for node in sim.ids:
            sim.crash(node)
        sim.run_for(300)
        for node in sim.ids:
            sim.restart(node)
        settle(sim, 30000)
        converge(sim)
        self.assertEqual(sim.nodes[sim.leader()].state.digests(), expected)
        self.assertEqual(sim.violations, [])


class WithFaultsTest(unittest.TestCase):
    def test_random_faults_with_snapshots_every_few_entries_break_nothing(self):
        for seed in range(6):
            with self.subTest(seed=seed):
                result = run_chaos(seed, n=3, chaos_ms=20000, heal_ms=20000, snapshot_every=12, log_keep=3, segment_size=400)
                self.assertEqual(result.violations, [])
                self.assertTrue(result.live, result)


class SnapshotChunksTest(unittest.TestCase):
    def test_a_snapshot_is_not_sent_again_on_every_heartbeat(self):
        """Each heartbeat sent the current chunk again as well as every reply sending the next, so the copies started parallel chains of replies
        and a snapshot of 64 chunks took about 430 frames."""
        sim, leader = started(config=raft.Config(snapshot_chunk=1024), delay=(1, 30), snapshot_every=5, log_keep=2)
        victim = next(i for i in sim.ids if i != leader)
        write(sim, 4)
        converge(sim)
        sim.crash(victim)
        for i in range(40):
            submit = ok(ops.make_batch(ZONE, [ok(ops.make_put(n("h%d-%d.example.com." % (i, j)), TYPE_TXT, 60, [TXT((b"x" * 120,))])) for j in range(5)]))
            sim.admin(leader, submit, "big%d" % i)
            sim.run_for(150)
        core = sim.nodes[leader]
        latest = core.raft.snapshots.latest()
        needed = -(-len(latest[2]) // 1024)
        self.assertGreater(needed, 20, "the snapshot is too small to show it")
        sim.restart(victim)
        self.assertTrue(sim.run_until(lambda: sim.nodes[victim].raft.last_applied >= core.raft.commit_index - 1, 20000, step_ms=20))
        frames = sum(v for k, v in core.counters.items() if k[0] == "frame_sent" and ("type", "InstallSnapshot") in k[1])
        self.assertLess(frames, 2 * needed, "%d InstallSnapshot frames for a snapshot of %d chunks" % (frames, needed))
        self.assertEqual(sim.violations, [])


if __name__ == "__main__":
    unittest.main()
