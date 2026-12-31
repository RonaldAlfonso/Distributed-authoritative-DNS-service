import socket
import threading
import time
import unittest

from p18.adapters.localnet import LocalNet
from p18.adapters.runtime import NodeRuntime, RecoveryError, _Outbound
from p18.adapters.storage_mem import MemFileStore
from p18.core import msg, node as nodemod, ops, raft
from p18.core.codec import A, CLASS_IN, SOA, Header, Message, Question, TYPE_A, decode_message, encode_message
from p18.core.names import parse_name
from p18.core.view import Regime, regime

FAST = raft.Config(heartbeat_ms=10, election_min_ms=250, election_max_ms=500, lease_ms=60, stepdown_ms=60, stale_window_ms=2000)
ZONE = parse_name("example.com.")[0]


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


def create():
    return ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("admin.example.com."), 1, 3600, 600, 86400, 120), 300, [n("ns1.example.com.")], 300))


def put(name, octet):
    return ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n(name), TYPE_A, 60, [A(bytes([10, 0, 0, octet]))]))))


def wait_for(condition, timeout=10.0, step=0.02):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(step)
    return condition()


class Cluster:
    def __init__(self, size=3, raft_config=FAST, **options):
        self.raft_config = raft_config  # FAST is tight on purpose; a test that is about something else than elections may give a looser one
        self.net = LocalNet(seed=1)
        self.ids = ["n%d" % i for i in range(size)]
        self.runtimes = {}
        self.files = {i: MemFileStore() for i in self.ids}  # the disk of each node
        for node_id in self.ids:
            self.runtimes[node_id] = self.build(node_id, **options)

    def build(self, node_id, **options):
        config = nodemod.NodeConfig("local", node_id, tuple(i for i in self.ids if i != node_id), boot_ms=int(time.time() * 1000), raft=self.raft_config, bootstrap=True)
        runtime = NodeRuntime.recover(config, self.files[node_id], self.net.transport(node_id), dns_host="127.0.0.1", **options)
        self.net.add(node_id, runtime)
        return runtime

    def start(self):
        for runtime in self.runtimes.values():
            runtime.start()
        return self

    def stop(self):
        for runtime in self.runtimes.values():
            runtime.stop()

    def leader(self):
        found = [i for i, r in self.runtimes.items() if r._core.raft.role == raft.LEADER]
        return max(found, key=lambda i: self.runtimes[i]._core.raft.term) if found else None

    def fresh(self, ids=None):
        return all(r.view is not None and regime(r.view, r._clock()) is Regime.FRESH for i, r in self.runtimes.items() if ids is None or i in ids)

    def dig(self, node_id, name, qtype=TYPE_A):
        wire, _ = encode_message(Message(Header(id=7), (Question(n(name), qtype, CLASS_IN),)))
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(2.0)
            sock.sendto(wire, self.runtimes[node_id].dns_address)
            return decode_message(sock.recvfrom(4096)[0])[0]


class ClusterCase(unittest.TestCase):
    size = 3

    def setUp(self):
        self.cluster = Cluster(self.size).start()
        self.addCleanup(self.cluster.stop)
        self.assertTrue(wait_for(lambda: self.cluster.leader() and self.cluster.fresh()), "no stable leader")


class ReplicationTest(ClusterCase):
    def test_a_change_on_the_leader_is_answered_by_every_node_over_dns(self):
        c = self.cluster
        leader = c.leader()
        self.assertEqual(c.runtimes[leader].admin(create(), "zone-1").code, "applied")
        outcome = c.runtimes[leader].admin(put("www.example.com.", 1), "rec-1")
        self.assertEqual((outcome.status, outcome.code), ("accepted", "applied"))
        for node_id in c.ids:
            self.assertTrue(wait_for(lambda: c.dig(node_id, "www.example.com.").header.rcode == 0), node_id)
            reply = c.dig(node_id, "www.example.com.")
            self.assertEqual((reply.header.aa, reply.answers[0].rdata), (True, A(bytes([10, 0, 0, 1]))))
        digests = {tuple(r.read("zones")) for r in c.runtimes.values()}
        self.assertEqual(len(digests), 1)

    def test_a_follower_says_who_the_leader_is(self):
        c = self.cluster
        leader = c.leader()
        follower = next(i for i in c.ids if i != leader)
        outcome = c.runtimes[follower].admin(create(), "z")
        self.assertEqual((outcome.status, outcome.code, outcome.leader), ("refused", "not_leader", leader))

    def test_a_retry_after_a_change_of_leader_takes_effect_once(self):
        c = self.cluster
        old = c.leader()
        self.assertEqual(c.runtimes[old].admin(create(), "z").code, "applied")
        op = put("www.example.com.", 4)
        first = c.runtimes[old].admin(op, "req-1")
        self.assertEqual(first.code, "applied")
        c.net.isolate(old)  # the leader is cut off; the others elect another
        rest = [i for i in c.ids if i != old]
        self.assertTrue(wait_for(lambda: c.leader() in rest and c.fresh(rest), 15.0), "no new leader")
        new = c.leader()
        again = c.runtimes[new].admin(op, "req-1")
        self.assertEqual((again.status, again.code, again.duplicate), ("accepted", "applied", True))  # the recorded outcome, not a second change
        c.net.heal()
        self.assertTrue(wait_for(lambda: c.fresh() and len({r._core.raft.last_applied for r in c.runtimes.values()}) == 1, 15.0))
        self.assertEqual(len({tuple(r.read("zones")) for r in c.runtimes.values()}), 1)

    def test_a_node_that_is_stopped_does_not_stop_the_others(self):
        c = self.cluster
        leader = c.leader()
        victim = next(i for i in c.ids if i != leader)
        c.runtimes[victim].stop()
        c.net.runtimes.pop(victim)
        self.assertEqual(c.runtimes[leader].admin(create(), "z").code, "applied")
        self.assertTrue(wait_for(lambda: c.fresh([i for i in c.ids if i != victim])))


class StatsTest(ClusterCase):
    def test_the_stats_give_the_queues_and_the_time_of_the_fsyncs(self):
        from p18.adapters.filefaults import MeteredFileStore
        from p18.adapters.runtime import NodeRuntime as Runtime

        c = self.cluster
        leader = c.leader()
        c.runtimes[leader].admin(create(), "zone-stats")
        stats = c.runtimes[leader].stats()
        queues = stats["queues"]
        self.assertEqual((queues["inbox_bound"], queues["admin_bound"]), (1024, 256))
        self.assertLessEqual(queues["inbox_now"], queues["inbox_bound"])
        self.assertEqual(sorted(queues["outbound_now"]), sorted(i for i in c.ids if i != leader))
        self.assertGreaterEqual(stats["inbox_high_water"], 1)
        self.assertIn("queue_now", stats["dns"])
        self.assertNotIn("disk", stats)  # these nodes have plain files: nothing times them
        metered = MeteredFileStore(MemFileStore())
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = Runtime.recover(config, metered, LocalNet().transport("n0"))
        runtime.start()
        self.addCleanup(runtime.stop)
        self.assertTrue(wait_for(lambda: runtime.read("status")["role"] == "leader"))
        runtime.admin(create(), "z")
        disk = runtime.stats()["disk"]
        self.assertGreaterEqual(disk["flushes"], 1)  # an entry was flushed before it counted
        self.assertGreaterEqual(disk["replaces"], 1)  # the term and the vote


class DiskTest(ClusterCase):
    def test_a_node_restarted_after_a_power_cut_reads_its_log_back_and_catches_up(self):
        c = self.cluster
        leader = c.leader()
        self.assertEqual(c.runtimes[leader].admin(create(), "zone-1").code, "applied")
        self.assertEqual(c.runtimes[leader].admin(put("www.example.com.", 6), "rec-1").code, "applied")
        victim = next(i for i in c.ids if i != leader)
        self.assertTrue(wait_for(lambda: c.runtimes[victim]._core.raft.last_applied >= 3))
        c.runtimes[victim].stop()
        c.net.runtimes.pop(victim)
        c.files[victim].crash()  # a power cut: whatever was not flushed is lost
        from p18.core.store import decode_hint

        hint = decode_hint(c.files[victim].read("hint"))  # written about once a second while the node was fresh; None if it was not yet
        reborn = c.build(victim)
        c.runtimes[victim] = reborn
        self.assertGreaterEqual(reborn.stats()["recovered_entries"], 3)  # the no-op and the two operations were on disk
        self.assertEqual(reborn._core.raft.last_applied, hint.commit if hint else 0)  # up to what the hint says was committed; the rest as the leader announces its commit
        reborn.start()
        self.assertTrue(wait_for(lambda: c.fresh() and len({r._core.raft.last_applied for r in c.runtimes.values()}) == 1, 15.0))
        self.assertEqual(c.dig(victim, "www.example.com.").answers[0].rdata, A(bytes([10, 0, 0, 6])))
        self.assertEqual(len({tuple(r.read("zones")) for r in c.runtimes.values()}), 1)

    def test_a_disk_that_fails_stops_the_node_and_its_status_still_says_why(self):
        from p18.adapters.filefaults import FaultyFileStore

        files = FaultyFileStore(MemFileStore())
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, files, LocalNet().transport("n0"))
        runtime.start()
        self.addCleanup(runtime.stop)
        self.assertTrue(wait_for(lambda: runtime.view is not None and runtime.read("status")["role"] == "leader"))  # a group of one
        files.fail_after(0)
        self.assertEqual(runtime.admin(create(), "z").status, "unknown")  # the write failed: the node stopped and gave no answer
        self.assertTrue(wait_for(lambda: runtime.stopped_reason is not None))
        status = runtime.read("status", timeout=0.5)
        self.assertIn("disk failure", status["stopped"])  # the loop has ended and the status view answers all the same
        self.assertIsNone(status["role"])

    def test_the_runtime_gives_the_node_the_hint_the_files_and_the_size_of_a_segment(self):
        """A node that restarts must know when it was last fresh (the hint) and must keep its log in the segments it was told to."""
        from p18.core.raft import Entry
        from p18.core.store import Hint, Meta, Snapshot, recover

        files = MemFileStore()
        store = recover(files, Meta("n0", "local"))[0].store
        store.save_hard_state(1, None)
        store.replace_log_suffix(1, [Entry(1, None)] * 5)
        store.save_hint(Hint(123456, 4))
        config = nodemod.NodeConfig("local", "n0", ("n1", "n2"), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, files, LocalNet().transport("n0"), segment_size=200)
        self.assertEqual(runtime._core._restored_last_current_ms, 123456)
        self.assertEqual((runtime._core.raft.last_applied, runtime._core.storage._segment_size), (4, 200))  # the entries the hint says were committed are applied

    def test_a_damaged_disk_stops_the_start_instead_of_guessing(self):
        files = MemFileStore()
        files.replace("hardstate", b"this is not a record")
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        with self.assertRaises(RecoveryError):
            NodeRuntime.recover(config, files, LocalNet().transport("n0"))


class FiveNodeTest(ClusterCase):
    size = 5

    def test_five_nodes_replicate(self):
        c = self.cluster
        leader = c.leader()
        self.assertEqual(c.runtimes[leader].admin(create(), "z").code, "applied")
        for i in range(5):
            self.assertEqual(c.runtimes[leader].admin(put("h%d.example.com." % i, i + 1), "r%d" % i).code, "applied")
        self.assertTrue(wait_for(lambda: len({tuple(r.read("zones")) for r in c.runtimes.values()}) == 1 and all(r._core.raft.last_applied == 7 for r in c.runtimes.values())))


class QueueTest(unittest.TestCase):
    def runtime(self, **options):
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        return NodeRuntime.recover(config, MemFileStore(), LocalNet().transport("n0"), **options)

    def test_deliver_never_blocks_and_a_full_inbox_drops_the_newest(self):
        runtime = self.runtime(inbox_size=2)  # not started: nothing drains the inbox
        started = time.monotonic()
        for _ in range(5):
            runtime.deliver(b"frame")
        self.assertLess(time.monotonic() - started, 0.1)
        self.assertEqual(runtime.stats()["inbox_dropped"], 3)

    def test_a_frame_is_handled_with_the_time_it_arrived_not_the_time_it_was_taken(self):
        """A heartbeat that waited seconds in the inbox (the process was paused) must not renew the lease as if it had just come."""
        now = [100.0]
        runtime = self.runtime(clock=lambda: now[0])
        seen = []
        runtime._core.handle = lambda event: seen.append(event) or []
        runtime.deliver(b"old heartbeat")
        now[0] = 9000.0  # the loop gets to it much later
        runtime._handle_frame(runtime._inbox.get_nowait())
        self.assertEqual([(type(e).__name__, e.now_ms) for e in seen], [("Frame", 100.0)])

    def test_a_backlog_longer_than_one_turn_is_taken_before_the_tick_and_with_the_times_it_arrived(self):
        """A node that wakes from a long pause finds more frames than one turn takes. Every frame that arrived before the turn is handled before
        the tick, so with the time it arrived; a frame left for after the tick would get its time and renew the lease with an old commit
        (SC-11c, INV-6). The first frame that arrived after the turn began waits for the next turn."""
        now = [100.0]
        runtime = self.runtime(clock=lambda: now[0])
        seen = []
        runtime._core.handle = lambda event: seen.append(event) or []
        for _ in range(200):
            runtime.deliver(b"old heartbeat")
        now[0] = 9500.0
        runtime.deliver(b"newer")
        runtime._handle_frame(runtime._inbox.get_nowait())
        runtime._take_frames(9000.0)
        self.assertEqual([e.now_ms for e in seen], [100.0] * 200)
        self.assertEqual(runtime._held[1], b"newer")

    def test_the_clock_of_the_core_never_goes_back(self):
        now = [100.0]
        runtime = self.runtime(clock=lambda: now[0])
        seen = []
        runtime._core.handle = lambda event: seen.append(event) or []
        runtime._last_now = 500.0  # the core has already been given an event at 500
        runtime.deliver(b"x")  # it arrived at 100
        runtime._handle_frame(runtime._inbox.get_nowait())
        self.assertEqual(seen[0].now_ms, 500.0)

    def test_a_full_admin_queue_answers_rate_limited_at_once(self):
        runtime = self.runtime()
        for i in range(256):
            runtime._admin_inbox.put_nowait(nodemod.AdminRead(0, i, "admin", "status"))
        started = time.monotonic()
        outcome = runtime.admin(create(), "z")
        self.assertEqual(runtime.stats()["admin_rate_limited"], 1)
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertEqual((outcome.status, outcome.code), ("refused", "rate_limited"))

    def test_a_read_that_the_node_cannot_answer_raises_and_is_not_a_missing_thing(self):
        from p18.adapters.noanswer import NoAnswer
        from p18.core.names import parse_name

        runtime = self.runtime()  # the loop is not running: nobody takes the request
        with self.assertRaises(NoAnswer):
            runtime.read("op", op_id="x", timeout=0.2)
        with self.assertRaises(NoAnswer):
            runtime.read("zone", parse_name("example.com.")[0], timeout=0.2)
        while not runtime._admin_inbox.full():  # the two reads above left their requests in it
            runtime._admin_inbox.put_nowait(nodemod.AdminRead(0, -1, "admin", "status"))
        started = time.monotonic()
        with self.assertRaises(NoAnswer):  # a full queue does not wait
            runtime.read("op", op_id="x", timeout=5.0)
        self.assertLess(time.monotonic() - started, 0.5)

    def test_an_admin_call_that_gets_no_answer_returns_unknown(self):
        runtime = self.runtime()  # the loop is not running
        outcome = runtime.admin(create(), "z", timeout=0.2)
        self.assertEqual((outcome.status, outcome.code), ("unknown", "unknown"))


class OutboundTest(unittest.TestCase):
    def frames(self):
        def frame(kind, tag):
            data, error = msg.encode_frame(kind, "c", "n0", 1, tag)
            assert error is None
            return data

        return frame

    def test_a_newer_append_entries_replaces_the_one_that_was_waiting_and_other_frames_stay(self):
        gate, sent = threading.Event(), []

        class Slow:
            def send(self, dst, frame):
                sent.append(frame)
                gate.wait(5)

        out = _Outbound("n1", Slow(), 64, lambda: None, lambda: None)
        out.start()
        frame = self.frames()
        ae = lambda tag: frame(msg.AppendEntries(1, "n0", 0, 0, (), 0, True, tag, ()), tag)
        vote = frame(msg.VoteReply(1, True), 99)
        out.put(vote)  # the thread takes this one and blocks inside send
        self.assertTrue(wait_for(lambda: len(sent) == 1))
        for tag in (1, 2, 3):
            out.put(ae(tag))
        out.put(vote)
        gate.set()
        self.assertTrue(wait_for(lambda: len(sent) == 3))
        out.stop()
        kinds = [f[5] for f in sent]
        self.assertEqual(kinds, [4, 5, 4])  # the vote, then only the latest heartbeat, then the second vote
        self.assertEqual(msg.decode_frame(sent[1], "c")[0].seq, 3)

    def test_a_full_queue_drops_and_counts(self):
        gate, drops = threading.Event(), []

        class Blocked:
            def send(self, dst, frame):
                gate.wait(5)

        out = _Outbound("n1", Blocked(), 3, lambda: None, lambda: drops.append(1))
        out.start()
        frame = self.frames()
        vote = frame(msg.VoteReply(1, True), 1)
        out.put(vote)
        time.sleep(0.1)  # the thread now holds one frame inside send
        for _ in range(8):
            out.put(vote)
        self.assertEqual(len(drops), 5)  # 3 fit, 5 were refused
        gate.set()
        out.stop()

    def test_a_transport_that_raises_does_not_kill_the_sender(self):
        errors, calls = [], []

        class Broken:
            def send(self, dst, frame):
                calls.append(1)
                raise RuntimeError("boom")

        out = _Outbound("n1", Broken(), 8, lambda: errors.append(1), lambda: None)
        out.start()
        frame = self.frames()
        for i in range(3):
            out.put(frame(msg.VoteReply(1, True), i + 1))
            time.sleep(0.05)
        out.stop()
        self.assertEqual((len(calls), len(errors)), (3, 3))


class ShutdownTest(unittest.TestCase):
    def test_stopping_ends_the_threads_and_answers_the_waiting_callers(self):
        cluster = Cluster(3).start()
        before = threading.active_count()
        self.assertTrue(wait_for(lambda: cluster.leader() and cluster.fresh()))
        follower = next(i for i in cluster.ids if i != cluster.leader())
        results = []
        caller = threading.Thread(target=lambda: results.append(cluster.runtimes[follower].admin(create(), "z", timeout=5)))
        cluster.net.isolate(follower)
        cluster.stop()
        caller.start()
        caller.join(8)
        self.assertFalse(caller.is_alive())
        self.assertTrue(wait_for(lambda: threading.active_count() <= before - 6, 5.0), "threads are still running after stop")




class BootNumberTest(unittest.TestCase):
    def test_a_restart_on_a_host_whose_clock_is_behind_still_gets_a_newer_boot_number(self):
        """Peers drop the frames of an incarnation older than the newest they know. The number is a wall-clock time, and a clock that is behind the one the
        node wrote into its hint before it stopped gave a new incarnation a number that looked old."""
        from p18.core.store import Hint

        files = MemFileStore()
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=5_000, raft=FAST, bootstrap=True)
        first = NodeRuntime.recover(config, files, LocalNet().transport("n0"))
        first._core.storage.save_hint(Hint(9_000_000, 0))  # what the first incarnation wrote while it ran: a wall time of 9 000 s
        again = NodeRuntime.recover(nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=7_000, raft=FAST, bootstrap=True), files, LocalNet().transport("n0"))  # a clock 8 993 s behind
        self.assertEqual(again._core.boot_ms, 9_000_001)
        later = NodeRuntime.recover(nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=20_000_000, raft=FAST, bootstrap=True), files, LocalNet().transport("n0"))
        self.assertEqual(later._core.boot_ms, 20_000_000, "a clock that is right is left alone")

    def test_the_boot_number_never_goes_back_even_with_no_hint(self):
        """A node that was never fresh wrote no hint, and a clock that went back would still give it an old number: the files remember the last one."""
        files = MemFileStore()
        first = NodeRuntime.recover(nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=5_000, raft=FAST, bootstrap=True), files, LocalNet().transport("n0"))
        self.assertEqual(first._core.boot_ms, 5_000)
        again = NodeRuntime.recover(nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1_000, raft=FAST, bootstrap=True), files, LocalNet().transport("n0"))
        self.assertEqual(again._core.boot_ms, 5_001)
        self.assertEqual(again.stats()["boot_ms"], 5_001)
        third = NodeRuntime.recover(nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=5_001, raft=FAST, bootstrap=True), files, LocalNet().transport("n0"))
        self.assertEqual(third._core.boot_ms, 5_002, "the same number twice would be a frame of the old process taken for the new one")


if __name__ == "__main__":
    unittest.main()
