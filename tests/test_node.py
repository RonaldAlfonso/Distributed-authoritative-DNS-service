import unittest

from p18.adapters.nodesim import NodeSim
from p18.adapters.storage_mem import MemFileStore
from p18.core import msg, node as nodemod, ops, raft
from p18.core.codec import A, CLASS_IN, SOA, TXT, Header, Message, NameData, Question, TYPE_A, TYPE_CNAME, TYPE_TXT, decode_message, encode_message
from p18.core.names import parse_name
from p18.core.resolver import resolve
from p18.core.state import command_from_bytes
from p18.core.store import Meta, recover
from p18.core.view import Regime, regime

ZONE = None


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


def ok(result):
    value, error = result
    assert error is None, error
    return value


ZONE = n("example.com.")


def create(zone=ZONE):
    return ok(ops.make_create_zone(zone, SOA(n("ns1." + zone.to_text()), n("admin." + zone.to_text()), 1, 3600, 600, 86400, 120), 300, [n("ns1." + zone.to_text())], 300))


def put(name, rtype, ttl, *rdata, if_version=None):
    return ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n(name), rtype, ttl, rdata)), if_version))


def a(text):
    return A(bytes(int(p) for p in text.split(".")))


def ask(sim, node_id, name, qtype=TYPE_A):
    """A DNS query answered from the view the node has published, at the node's own time."""
    wire, error = encode_message(Message(Header(id=1), (Question(n(name), qtype, CLASS_IN),)))
    reply = resolve(sim.views[node_id], sim.local(node_id), wire)
    message, error = decode_message(reply)
    assert error is None, error
    return message


def settle(sim, limit=15000):
    """Run until a leader exists and every up node is fresh."""
    assert sim.run_until(lambda: sim.leader() is not None and all(sim.nodes[i].raft.is_fresh(sim.local(i)) for i in sim.ids if sim.is_up(i)), limit), "no stable leader"


def submit(sim, node_id, op, op_id, principal="admin", wait=3000):
    """Send a request and run until it is answered. Returns the outcome."""
    req = sim.admin(node_id, op, op_id, principal)
    assert req is not None
    assert sim.run_until(lambda: bool(sim.outcomes(req)), wait), "no reply to %s" % op_id
    return sim.outcomes(req)[0]


def converge(sim, limit=5000):
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids if sim.is_up(i)}) == 1, limit)


class ReplicationTest(unittest.TestCase):
    def test_a_change_made_on_the_leader_is_served_by_every_node_with_the_same_version(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        outcome = submit(sim, leader, create(), "zone-1")
        self.assertEqual((outcome.status, outcome.code), ("accepted", "applied"))
        outcome = submit(sim, leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), "rec-1")
        self.assertEqual((outcome.status, outcome.code, outcome.version), ("accepted", "applied", outcome.index))
        converge(sim)
        for node_id in sim.ids:
            reply = ask(sim, node_id, "www.example.com.")
            self.assertEqual((reply.header.rcode, reply.header.aa, [r.rdata for r in reply.answers]), (0, True, [a("10.0.0.1")]), node_id)
        self.assertEqual(len({tuple(sim.nodes[i].state.digests()) for i in sim.ids}), 1)
        self.assertEqual({sim.nodes[i].state.zones()[ZONE].version for i in sim.ids}, {outcome.version})
        self.assertEqual(sim.violations, [])

    def test_a_rejected_operation_is_committed_and_rejected_everywhere(self):
        sim = NodeSim(3, seed=4)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        submit(sim, leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), "a")
        outcome = submit(sim, leader, put("www.example.com.", TYPE_CNAME, 300, NameData(n("x.example.com."))), "bad")
        self.assertEqual((outcome.status, outcome.code), ("rejected", "cname_conflict"))
        converge(sim)
        for node_id in sim.ids:
            self.assertEqual(ask(sim, node_id, "www.example.com.", TYPE_A).answers[0].rdata, a("10.0.0.1"))
        self.assertEqual(sim.violations, [])

    def test_a_five_node_group_replicates_too(self):
        sim = NodeSim(5, seed=9)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        for i in range(10):
            self.assertEqual(submit(sim, leader, put("h%d.example.com." % i, TYPE_A, 60, a("10.0.1.%d" % i)), "r%d" % i).code, "applied")
        converge(sim)
        self.assertEqual({tuple(sim.nodes[i].state.digests()) for i in sim.ids}.__len__(), 1)
        self.assertEqual(sim.violations, [])


class AdminRulesTest(unittest.TestCase):
    def test_only_the_leader_takes_writes_and_a_follower_says_who_does(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        follower = next(i for i in sim.ids if i != leader)
        outcome = submit(sim, follower, create(), "z")
        self.assertEqual((outcome.status, outcome.code, outcome.leader), ("refused", "not_leader", leader))

    def test_a_leader_that_loses_the_role_while_it_takes_a_request_names_the_one_it_knows(self):
        """The refusal after the append fails is the same as at the top: who to ask if it knows, and no_leader if it does not, never a bare 421."""
        for known, expected in ((True, ("refused", "not_leader")), (False, ("refused", "no_leader"))):
            sim = NodeSim(3, seed=3)
            settle(sim)
            leader = sim.leader()
            other = next(i for i in sim.ids if i != leader)
            node = sim.nodes[leader]
            node.raft.propose_many = lambda now, commands: (None, [])  # the role was lost between the check and the append
            node.raft.leader_id = other if known else None
            outcome = submit(sim, leader, create(), "z")
            self.assertEqual((outcome.status, outcome.code), expected)
            self.assertEqual(outcome.leader, other if known else None)

    def test_before_there_is_a_leader_the_answer_is_no_leader(self):
        sim = NodeSim(3, seed=3)
        outcome = submit(sim, "n0", create(), "z")
        self.assertEqual((outcome.status, outcome.code), ("refused", "no_leader"))

    def test_a_new_leader_is_not_ready_until_it_commits_an_entry_of_its_own_term(self):
        sim = NodeSim(3, seed=5, delay=(1, 2))
        sim.run_until(lambda: sim.leader() is not None, 10000, step_ms=1)
        leader = sim.leader()
        sim.partition([[leader], [i for i in sim.ids if i != leader]])  # its no-op cannot commit
        core = sim.nodes[leader].raft
        self.assertLess(core.commit_index, core.term_start_index)  # the set-up really is a leader that has not committed yet
        outcome = submit(sim, leader, create(), "z")
        self.assertEqual((outcome.status, outcome.code), ("refused", "not_ready"))

    def test_a_retry_gets_the_recorded_outcome_and_changes_nothing(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        op = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"))
        first = submit(sim, leader, op, "req-1")
        before = sim.nodes[leader].raft.last_applied
        again = submit(sim, leader, op, "req-1")
        self.assertEqual((again.status, again.code, again.version, again.index, again.duplicate), ("accepted", "applied", first.version, first.index, True))
        self.assertEqual(sim.nodes[leader].raft.last_applied, before)  # nothing was appended
        self.assertEqual(sim.violations, [])

    def test_the_same_id_with_other_content_or_another_principal_is_refused(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        submit(sim, leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), "req-1")
        other = submit(sim, leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.2")), "req-1")
        self.assertEqual((other.status, other.code), ("refused", "id_reused"))
        thief = submit(sim, leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), "req-1", principal="mallory")
        self.assertEqual((thief.status, thief.code), ("refused", "id_reused"))
        converge(sim)
        self.assertEqual(ask(sim, leader, "www.example.com.").answers[0].rdata, a("10.0.0.1"))

    def test_a_request_that_is_still_in_the_log_is_answered_unknown_not_applied_twice(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        sim.partition([[leader], [i for i in sim.ids if i != leader]])
        op = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"))
        first = sim.admin(leader, op, "req-1")
        second = sim.admin(leader, op, "req-1")  # a retry while the first copy is appended but cannot commit
        self.assertEqual(sim.outcomes(second)[0].status, "unknown")
        self.assertEqual(sim.outcomes(first), [])
        self.assertEqual(sum(1 for e in sim.nodes[leader].raft.log if command_from_bytes(e.command).op_id == "req-1"), 1)

    def test_no_answer_in_time_is_unknown_and_the_entry_may_still_commit(self):
        sim = NodeSim(3, seed=3, admin_timeout_ms=1000)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        sim.loss = 1.0  # the leader keeps its role for a while but nothing reaches the others
        req = sim.admin(leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), "req-1")
        sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
        self.assertEqual(sim.outcomes(req)[0].status, "unknown")

    def test_a_deposed_leader_answers_unknown_at_once_and_the_retry_on_the_new_leader_takes_effect_once(self):
        sim = NodeSim(3, seed=6, admin_timeout_ms=10**6)  # only losing the leadership can produce the answer, not the timer
        settle(sim)
        old = sim.leader()
        submit(sim, old, create(), "z")
        sim.partition([[old], [i for i in sim.ids if i != old]])
        op = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"))
        req = sim.admin(old, op, "req-1")
        sim.run_until(lambda: sim.leader() not in (None, old) and bool(sim.outcomes(req)), 12000)
        self.assertEqual(sim.outcomes(req)[0].status, "unknown")
        new = sim.leader()
        self.assertNotEqual(new, old)
        sim.partition(None)
        retry = submit(sim, new, op, "req-1")
        self.assertEqual((retry.status, retry.code), ("accepted", "applied"))
        converge(sim)
        self.assertEqual(sim.violations, [])
        self.assertEqual(sum(1 for index, (op_id, _) in sim.outcome_at.items() if op_id == "req-1" and sim.applied_state[index][0].accepted and not sim.applied_state[index][0].duplicate), 1)

    def test_an_entry_larger_than_the_limit_is_refused(self):
        sim = NodeSim(3, seed=3, max_entry_bytes=600)
        settle(sim)
        leader = sim.leader()
        outcome = submit(sim, leader, put("t.example.com.", TYPE_TXT, 60, TXT((b"x" * 250,)), TXT((b"y" * 250,)), TXT((b"z" * 250,))), "big")
        self.assertEqual((outcome.status, outcome.code), ("refused", "too_large"))

    def test_reads_of_status_and_zones(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        converge(sim)
        status = sim.read(leader)
        self.assertEqual((status["role"], status["regime"], status["starting"], status["divergent"]), ("leader", "fresh", False, []))
        self.assertEqual(status["zones"][0][0], "example.com.")
        self.assertEqual(sim.read(leader, "zones"), sim.nodes[leader].state.digests())
        self.assertEqual(sim.read(leader, "zone", ZONE).apex, ZONE)
        self.assertIsNone(sim.read(leader, "zone", n("nope.test.")))


class ViewTest(unittest.TestCase):
    def test_a_node_is_starting_until_it_has_been_fresh_once(self):
        sim = NodeSim(3, seed=3)
        for node_id in sim.ids:
            self.assertTrue(sim.views[node_id].starting)
            self.assertEqual(ask(sim, node_id, "www.example.com.").header.rcode, 2)  # SERVFAIL
        settle(sim)
        for node_id in sim.ids:
            self.assertFalse(sim.views[node_id].starting)

    def test_a_follower_cut_off_goes_from_fresh_to_stale_to_expired(self):
        sim = NodeSim(3, seed=3, config=raft.Config(stale_window_ms=2000))
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        submit(sim, leader, put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), "a")
        converge(sim)
        cut = next(i for i in sim.ids if i != leader)
        sim.partition([[cut], [i for i in sim.ids if i != cut]])
        sim.run_for(150)
        self.assertEqual(regime(sim.views[cut], sim.local(cut)), Regime.FRESH)  # the lease lasts a little
        sim.run_for(600)
        self.assertEqual(regime(sim.views[cut], sim.local(cut)), Regime.STALE)
        self.assertEqual(ask(sim, cut, "www.example.com.").answers[0].rdata, a("10.0.0.1"))  # still the authority, with what it knew
        sim.run_for(3000)
        self.assertEqual(regime(sim.views[cut], sim.local(cut)), Regime.EXPIRED)
        self.assertEqual(ask(sim, cut, "www.example.com.").header.rcode, 2)
        sim.partition(None)
        settle(sim)
        self.assertEqual(regime(sim.views[cut], sim.local(cut)), Regime.FRESH)

    def test_a_stale_follower_answers_old_data_and_catches_up_when_it_returns(self):
        sim = NodeSim(3, seed=3, config=raft.Config(stale_window_ms=20000))
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        converge(sim)
        cut = next(i for i in sim.ids if i != leader)
        sim.partition([[cut], [i for i in sim.ids if i != cut]])
        submit(sim, leader, put("new.example.com.", TYPE_A, 60, a("10.9.9.9")), "n")
        sim.run_for(1000)
        self.assertEqual(ask(sim, cut, "new.example.com.").header.rcode, 3)  # NXDOMAIN: the bounded staleness of DS-02
        sim.partition(None)
        settle(sim)
        converge(sim)
        self.assertEqual(ask(sim, cut, "new.example.com.").answers[0].rdata, a("10.9.9.9"))

    def test_a_follower_behind_the_leaders_commit_is_not_fresh_while_it_catches_up(self):
        sim = NodeSim(3, seed=11, delay=(5, 5))
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        converge(sim)
        cut = next(i for i in sim.ids if i != leader)
        sim.partition([[cut], [i for i in sim.ids if i != cut]])
        for i in range(150):  # more than one message can carry (64 entries), so the catch-up takes several rounds
            submit(sim, leader, put("h%d.example.com." % i, TYPE_A, 60, a("10.1.%d.%d" % (i // 200, i % 200))), "r%d" % i, wait=5000)
        sim.partition(None)
        behind, wrong = [], []

        def watch():
            core = sim.nodes[cut]
            if core.raft.last_applied < core.raft.announced_commit:
                behind.append(sim.t)
                if regime(sim.views[cut], sim.local(cut)) is Regime.FRESH:
                    wrong.append(sim.t)

        sim.run_for(800, hook=watch)
        self.assertTrue(behind, "the follower never was behind, so nothing was tested")
        self.assertEqual(wrong, [])
        self.assertEqual(sim.nodes[cut].raft.last_applied, sim.nodes[leader].raft.last_applied)

    def test_the_leader_alone_in_a_group_of_one_is_always_fresh(self):
        sim = NodeSim(1, seed=3)
        self.assertTrue(sim.run_until(lambda: sim.leader() is not None, 5000))
        outcome = submit(sim, "n0", create(), "z")
        self.assertEqual(outcome.code, "applied")
        sim.run_for(30000)
        self.assertEqual(regime(sim.views["n0"], sim.local("n0")), Regime.FRESH)
        self.assertEqual(sim.violations, [])

    def test_last_current_follows_the_clock_while_fresh(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        sim.run_for(2000)
        for node_id in sim.ids:
            view = sim.views[node_id]
            self.assertLess(sim.local(node_id) - view.last_current, 200)


class RestartTest(unittest.TestCase):
    def test_a_node_that_restarts_rebuilds_its_state_from_its_log_and_the_leaders_commit(self):
        sim = NodeSim(3, seed=7)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        for i in range(5):
            submit(sim, leader, put("h%d.example.com." % i, TYPE_A, 60, a("10.0.2.%d" % i)), "r%d" % i)
        converge(sim)
        victim = next(i for i in sim.ids if i != leader)
        expected = sim.nodes[victim].state.digests()
        sim.run_for(1500)  # the node writes its hint every second while it is fresh
        sim.crash(victim)
        sim.run_for(500)
        sim.restart(victim)
        # DS-02 5.1: it loaded state up to the commit of the hint and was fresh a moment ago, so it is Stale and serves what it has
        view = sim.views[victim]
        self.assertFalse(view.starting)
        self.assertEqual(regime(view, sim.local(victim)), Regime.STALE)
        stale = ask(sim, victim, "h1.example.com.")
        self.assertEqual((stale.header.rcode, stale.header.aa, stale.answers[0].rdata), (0, True, a("10.0.2.1")))
        settle(sim)
        converge(sim)
        self.assertEqual(sim.nodes[victim].state.digests(), expected)
        self.assertEqual(regime(sim.views[victim], sim.local(victim)), Regime.FRESH)
        self.assertEqual(sim.violations, [])

    def test_a_node_that_was_away_longer_than_the_stale_window_restarts_expired(self):
        """DS-02 5.1: Starting ends in Expired when the age since the last time it was fresh is more than W. It answers SERVFAIL (EDE 24) until it has heard a leader."""
        sim = NodeSim(3, seed=7, config=raft.Config(stale_window_ms=3000))
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        submit(sim, leader, put("h1.example.com.", TYPE_A, 60, a("10.0.2.1")), "r1")
        converge(sim)
        sim.run_for(1500)
        victim = next(i for i in sim.ids if i != leader)
        sim.crash(victim)
        sim.partition([[victim], [i for i in sim.ids if i != victim]])  # it will come back cut off
        sim.run_for(6000)
        sim.restart(victim)
        self.assertEqual(regime(sim.views[victim], sim.local(victim)), Regime.EXPIRED)
        expired = ask(sim, victim, "h1.example.com.")
        self.assertEqual(expired.header.rcode, 2)
        sim.partition(None)
        settle(sim)
        converge(sim)
        self.assertEqual(regime(sim.views[victim], sim.local(victim)), Regime.FRESH)
        self.assertEqual(sim.violations, [])

    def test_a_node_with_nothing_loaded_starts_and_answers_servfail_until_it_has_been_fresh(self):
        sim = NodeSim(3, seed=7)
        victim = sim.ids[0]
        sim.crash(victim)  # it never wrote anything
        sim.restart(victim)
        self.assertTrue(sim.views[victim].starting)

    def test_a_node_restarted_from_a_snapshot_applies_only_what_came_after_it(self):
        sim = NodeSim(3, seed=7)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        for i in range(5):
            submit(sim, leader, put("a%d.example.com." % i, TYPE_A, 60, a("10.0.3.%d" % i)), "a%d" % i)
        converge(sim)
        victim = next(i for i in sim.ids if i != leader)
        snapshot = sim.take_snapshot(victim)  # what the store would have on disk
        for i in range(5):
            submit(sim, leader, put("b%d.example.com." % i, TYPE_A, 60, a("10.0.4.%d" % i)), "b%d" % i)
        converge(sim)
        expected, last = sim.nodes[victim].state.digests(), sim.nodes[victim].raft.last_applied
        sim.crash(victim)
        sim.run_for(500)
        sim.files[victim].inner.remove("hint")  # this test is about the snapshot: with no hint nothing after it was known to be committed
        sim.restart(victim, snapshot)
        core = sim.nodes[victim]
        self.assertEqual((core.raft.last_applied, core.state.last_applied), (snapshot[0], snapshot[0]))
        self.assertEqual(regime(sim.views[victim], sim.local(victim)), Regime.EXPIRED)  # last time fresh unknown: DS-03 6.5 step 6
        self.assertEqual(ask(sim, victim, "a1.example.com.").header.rcode, 2)  # SERVFAIL until it has caught up
        settle(sim)
        converge(sim)
        self.assertEqual(core.state.digests(), expected)
        applied = sum(v for (name, _), v in core.counters.items() if name == "entry_applied")
        self.assertEqual(applied, last - snapshot[0])  # only the entries after the snapshot ran again
        self.assertEqual(ask(sim, victim, "b3.example.com.").answers[0].rdata, a("10.0.4.3"))
        self.assertEqual(sim.violations, [])

    def test_a_restored_state_that_does_not_match_the_log_is_refused(self):
        config = nodemod.NodeConfig("sim", "n0", ("n1", "n2"), boot_ms=1, raft=raft.Config(), bootstrap=True)
        recovered, error = recover(MemFileStore(), Meta("n0", "sim"))
        self.assertIsNone(error)
        with self.assertRaises(ValueError):
            nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo, restored=raft.Restored(applied=3))  # no state for 3 applied entries

    def test_a_disk_that_fails_stops_the_node_and_it_stays_stopped(self):
        """A write that raises OSError (disk full, device gone) is a failure the node cannot handle: it stops and says why, it does not carry on."""
        sim = NodeSim(3, seed=9)
        settle(sim)
        victim = next(i for i in sim.ids if i != sim.leader())
        store = sim.nodes[victim].raft.storage

        def fail(*args, **kwargs):
            raise OSError("no space left on device")

        store.replace_log_suffix = fail
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        sim.run_for(500)
        self.assertTrue(any(victim in v and "no space" in v for v in sim.violations), sim.violations)  # the simulator reports a Stop as a violation
        sim.violations.clear()

    def test_the_whole_group_can_restart_and_keeps_what_was_committed(self):
        sim = NodeSim(3, seed=8)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        submit(sim, leader, put("www.example.com.", TYPE_A, 60, a("10.0.0.1")), "a")
        converge(sim)
        for node_id in sim.ids:
            sim.crash(node_id)
        sim.run_for(200)
        for node_id in sim.ids:
            sim.restart(node_id)
        settle(sim, 20000)
        converge(sim)
        for node_id in sim.ids:
            self.assertEqual(ask(sim, node_id, "www.example.com.").answers[0].rdata, a("10.0.0.1"))
        self.assertEqual(sim.violations, [])


class FrameHandlingTest(unittest.TestCase):
    def count(self, sim, node_id, name, **labels):
        return sim.nodes[node_id].counters[(name, tuple(sorted(labels.items())))]

    def test_bad_frames_are_dropped_and_counted_by_reason(self):
        sim = NodeSim(3, seed=3, key=b"k" * 32)
        settle(sim)
        core = sim.nodes["n0"]
        now = sim.local("n0")
        good = msg.encode_frame(msg.VoteReply(1, True), "sim", "n1", 1, 1, b"k" * 32)[0]
        cases = {
            "bad_mac": msg.encode_frame(msg.VoteReply(1, True), "sim", "n1", 1, 2, b"x" * 32)[0],
            "wrong_cluster": msg.encode_frame(msg.VoteReply(1, True), "other", "n1", 1, 3, b"k" * 32)[0],
            "bad_magic": b"XXXX" + good[4:],
            "unknown_sender": msg.encode_frame(msg.VoteReply(1, True), "sim", "stranger", 1, 1, b"k" * 32)[0],
        }
        for reason, frame in cases.items():
            core.handle(nodemod.Frame(now, frame))
            self.assertEqual(self.count(sim, "n0", "frame_dropped", reason=reason), 1, reason)
        self.assertEqual(sim.violations, [])

    def test_a_frame_from_an_older_boot_of_a_peer_is_dropped(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        peer = next(i for i in sim.ids if i != leader)
        core, now = sim.nodes[leader], sim.local(leader)
        newest = core.tracker._latest[peer][0]  # the leader has heard from every follower
        old = msg.encode_frame(msg.VoteReply(1, True), "sim", peer, newest - 1, 99)[0]
        core.handle(nodemod.Frame(now, old))
        self.assertEqual(self.count(sim, leader, "frame_dropped", reason="old_boot"), 1)

    def test_a_late_copy_of_an_old_heartbeat_does_not_keep_a_lease_alive(self):
        sim = NodeSim(3, seed=3, delay=(1, 3))
        settle(sim)
        leader = sim.leader()
        follower = next(i for i in sim.ids if i != leader)
        captured = []
        original = sim.nodes[follower].handle

        def spy(event):
            if isinstance(event, nodemod.Frame) and not captured:
                envelope, _ = msg.decode_frame(event.data, "sim")
                if isinstance(envelope.message, msg.AppendEntries):
                    captured.append(event.data)
            return original(event)

        sim.nodes[follower].handle = spy
        sim.run_for(300)
        self.assertTrue(captured)
        sim.partition([[follower], [i for i in sim.ids if i != follower]])
        sim.run_for(800)  # the lease runs out
        core = sim.nodes[follower]
        self.assertFalse(core.raft.is_fresh(sim.local(follower)))
        lease = core.raft.lease_until
        core.handle(nodemod.Frame(sim.local(follower), captured[0]))  # the old heartbeat arrives again
        self.assertEqual(core.raft.lease_until, lease)
        self.assertEqual(self.count(sim, follower, "heartbeat_not_newer"), 1)
        self.assertFalse(core.raft.is_fresh(sim.local(follower)))

    def test_snapshot_messages_are_understood_and_one_nobody_asked_for_does_nothing(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        peer = next(i for i in sim.ids if i != leader)
        frame = msg.encode_frame(msg.SnapshotReply(1, 1, 0, True), "sim", peer, sim.nodes[leader].tracker._latest[peer][0], 10**6)[0]
        sim.nodes[leader].handle(nodemod.Frame(sim.local(leader), frame))
        self.assertEqual(self.count(sim, leader, "frame_dropped", reason="unsupported_type"), 0)
        self.assertEqual(sim.violations, [])

    def test_big_entries_are_sent_a_few_at_a_time(self):
        from p18.core.codec import TXT

        sim = NodeSim(3, seed=3, delay=(1, 3))
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        converge(sim)
        cut = next(i for i in sim.ids if i != leader)
        sim.partition([[cut], [i for i in sim.ids if i != cut]])
        for k in range(3):  # three entries of about 800 KB: more than one frame may carry
            items = [ok(ops.make_put(n("t%d-%d.example.com." % (k, j)), TYPE_TXT, 60, [TXT((bytes([65 + (v + j) % 26]) * 255,)) for v in range(64)])) for j in range(24)]
            outcome = submit(sim, leader, ok(ops.make_batch(ZONE, items)), "big-%d" % k, wait=6000)
            self.assertEqual(outcome.code, "applied")
        sim.partition(None)
        self.assertTrue(sim.run_until(lambda: sim.nodes[cut].raft.last_applied == sim.nodes[leader].raft.last_applied, 15000))
        self.assertEqual(sim.nodes[cut].state.digests(), sim.nodes[leader].state.digests())
        self.assertEqual(self.count(sim, leader, "frame_not_built", reason="too_large"), 0)
        self.assertEqual(sim.violations, [])


class DivergenceTest(unittest.TestCase):
    def test_a_zone_that_differs_at_the_same_version_is_marked_and_cleared_when_it_matches_again(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        submit(sim, leader, put("www.example.com.", TYPE_A, 60, a("10.0.0.1")), "a")
        converge(sim)
        victim = next(i for i in sim.ids if i != leader)
        state = sim.nodes[victim].state
        good = state._zones[ZONE]
        tampered, error = good.with_rrset(ok(__import__("p18.core.zone", fromlist=["make_rrset"]).make_rrset(n("www.example.com."), TYPE_A, 60, (a("10.6.6.6"),))))
        self.assertIsNone(error)
        state._zones = {**state._zones, ZONE: tampered.with_version(good.version)}  # silent corruption at the same version
        state.generation += 1
        sim.run_for(400)  # a heartbeat carries the leader's hash
        self.assertIn(ZONE, sim.nodes[victim].divergent)
        self.assertEqual(sim.read(victim)["divergent"], ["example.com."])
        self.assertIn(ZONE, sim.views[victim].divergent)
        self.assertEqual(ask(sim, victim, "www.example.com.").header.rcode, 2)  # SERVFAIL for that zone only
        self.assertEqual(ask(sim, leader, "www.example.com.").answers[0].rdata, a("10.0.0.1"))
        state._zones = {**state._zones, ZONE: good}  # repaired
        state.generation += 1
        sim.run_for(400)
        self.assertNotIn(ZONE, sim.nodes[victim].divergent)
        self.assertEqual(ask(sim, victim, "www.example.com.").answers[0].rdata, a("10.0.0.1"))

    def test_different_versions_are_not_compared(self):
        sim = NodeSim(3, seed=3)
        settle(sim)
        leader = sim.leader()
        submit(sim, leader, create(), "z")
        converge(sim)
        for node_id in sim.ids:
            self.assertEqual(sim.nodes[node_id].divergent, set())
        self.assertEqual(sum(sim.nodes[i].counters[("divergence_detected", ())] for i in sim.ids), 0)


class StopTest(unittest.TestCase):
    def test_a_broken_invariant_stops_the_node_and_it_stays_stopped(self):
        sim = NodeSim(1, seed=3)
        sim.run_until(lambda: sim.leader() is not None, 5000)
        core = sim.nodes["n0"]
        core.state.apply = lambda *a, **k: (_ for _ in ()).throw(ValueError("out of order"))
        sim.admin("n0", create(), "z")
        self.assertTrue(any("stopped" in v for v in sim.violations))
        self.assertEqual(core.handle(nodemod.Tick(1.0)), [])


class UnappliedAfterCompactionTest(unittest.TestCase):
    """The check for an ID that is in the log but not applied yet read the log with an index that did not count the compacted entries."""

    def leader_without_a_majority(self, **options):
        sim = NodeSim(3, seed=1, **options)
        settle(sim)
        leader = sim.leader()
        self.assertEqual(submit(sim, leader, create(), "mk").status, "accepted")
        for i in range(12):
            submit(sim, leader, put("w%d.example.com." % i, TYPE_A, 60, a("10.0.0.%d" % (i + 1))), "w%d" % i)
        sim.partition([[leader], [i for i in sim.ids if i != leader]])
        return sim, leader

    def copies(self, sim, leader, op_id):
        return sum(1 for e in sim.nodes[leader].raft.log if e.command and ('"%s"' % op_id).encode() in e.command)

    def test_a_retry_of_an_entry_in_the_log_is_not_appended_again_with_a_compacted_log(self):
        for label, options in (("no compaction", {}), ("compacted", {"snapshot_every": 5, "log_keep": 3})):
            with self.subTest(label):
                sim, leader = self.leader_without_a_majority(**options)
                if options:
                    self.assertGreater(sim.nodes[leader].raft.base, 0, "the log was not compacted: the test proves nothing")
                op = put("x.example.com.", TYPE_A, 60, a("10.9.9.9"))
                first = sim.admin(leader, op, "dup1")
                sim.run_for(50)
                again = sim.admin(leader, op, "dup1")
                sim.run_for(50)
                self.assertEqual(self.copies(sim, leader, "dup1"), 1, "the retry was appended again")
                self.assertEqual(sim.outcomes(again)[-1].status, "unknown")
                other = sim.admin(leader, put("x.example.com.", TYPE_A, 60, a("10.1.1.1")), "dup1")
                sim.run_for(50)
                self.assertEqual(self.copies(sim, leader, "dup1"), 1, "the same ID with other content was appended")
                self.assertEqual((sim.outcomes(other)[-1].status, sim.outcomes(other)[-1].code), ("refused", "id_reused"))




class ConfigurationTest(unittest.TestCase):
    """A configuration that breaks the protocol is refused at the start, and one that only misses the advice of DS-02 is reported."""

    def core(self, **changes):
        import dataclasses

        from p18.adapters.storage_mem import MemFileStore
        from p18.core.store import recover, Meta

        config = nodemod.NodeConfig("sim", "n0", ("n1", "n2"), boot_ms=1, raft=dataclasses.replace(raft.Config(), **changes), bootstrap=True)
        recovered, _ = recover(MemFileStore(), Meta("n0", "sim"))
        return nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo)

    def test_the_defaults_are_accepted_with_no_advice(self):
        self.assertEqual(raft.Config().problems(), [])
        self.assertEqual(raft.Config().advice(), [])
        self.core()

    def test_what_breaks_the_protocol_is_refused(self):
        for label, changes in (("a lease that outlives the wait for an election", {"lease_ms": 900}),
                               ("a leader that steps down too late", {"stepdown_ms": 800}),
                               ("a frame that cannot carry the batch", {"max_batch": 65}),
                               ("a timer of zero", {"heartbeat_ms": 0}),
                               ("election timeouts the wrong way round", {"election_min_ms": 2000, "election_max_ms": 1000})):
            with self.subTest(label), self.assertRaises(ValueError) as caught:
                self.core(**changes)
            self.assertIn("invalid configuration", str(caught.exception))

    def test_a_follower_cannot_be_stuck_behind_a_batch_the_frame_cannot_carry(self):
        """With max_batch 100 the leader built frames the encoder refused, and a follower stayed at entry 1 while the leader went on."""
        self.assertTrue(raft.Config(max_batch=64).problems() == [] and raft.Config(max_batch=100).problems() == [])
        with self.assertRaises(ValueError):
            self.core(max_batch=100)

    def test_what_only_misses_the_advice_runs_and_is_reported(self):
        config = raft.Config(heartbeat_ms=100, election_min_ms=500, election_max_ms=1000, lease_ms=150, stepdown_ms=150, stale_window_ms=1000)
        self.assertEqual(config.problems(), [])
        self.assertEqual(len(config.advice()), 3)


class ReorderedHeartbeatTest(unittest.TestCase):
    def test_an_older_heartbeat_that_says_not_ready_does_not_turn_a_fresh_follower_stale(self):
        """A heartbeat from the start of the term, delayed past newer ones, says the leader is not ready. It must change nothing."""
        from p18.core import msg

        sim = NodeSim(3, seed=4, dup=0.0)
        settle(sim)
        leader = sim.leader()
        follower = [i for i in sim.ids if i != leader][0]
        core = sim.nodes[follower]
        self.assertEqual(regime(sim.views[follower], sim.local(follower)).value, "fresh")
        boot, seq = core.tracker._latest[leader]
        r = core.raft
        old = msg.AppendEntries(r.term, leader, r.last_index(), r._term_at(r.last_index()), (), r.commit_index, False, 1, ())
        frame, error = msg.encode_frame(old, sim.cluster, leader, boot, seq - 5, None)
        self.assertIsNone(error)
        sim._do(follower, core.handle(nodemod.Frame(sim.local(follower), frame)))
        self.assertTrue(core.raft.leader_ready)
        self.assertEqual(regime(sim.views[follower], sim.local(follower)).value, "fresh")
        self.assertEqual(core.counters[("heartbeat_not_newer", ())], 1)


class SnapshotOffTheLoopTest(unittest.TestCase):
    """Encoding a snapshot grows with the state and stopped the loop for as long; the core asks the runtime to do it and writes the files when the
    answer comes."""

    def single(self, **options):
        from p18.adapters.storage_mem import MemFileStore
        from p18.core.store import Meta, recover

        config = nodemod.NodeConfig("sim", "n0", (), boot_ms=1, raft=raft.Config(heartbeat_ms=10, election_min_ms=100, election_max_ms=200, lease_ms=30, stepdown_ms=30), **options)
        recovered, _ = recover(MemFileStore(), Meta("n0", "sim"))
        core = nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo)
        self.now = 0.0
        actions = core.start(self.now, 1_700_000_000_000)
        for _ in range(100):  # a group of one elects itself
            self.now += 20.0
            actions += core.handle(nodemod.Tick(self.now, 1_700_000_000_000 + self.now))
            if core.raft.role == raft.LEADER and core.raft.commit_index >= core.raft.term_start_index:
                break
        return core, recovered.store

    def submit(self, core, op, op_id):
        self.now += 1.0
        return core.handle(nodemod.AdminRequest(self.now, op_id, "admin", op_id, op, 1_700_000_000_000))

    def test_the_core_asks_for_the_snapshot_and_writes_it_when_the_answer_comes(self):
        from p18.core.store import Snapshot, encode_snapshot

        core, store = self.single(snapshot_every=3, log_keep=1)
        requests = []
        for i, op in enumerate([create()] + [put("w%d.example.com." % i, TYPE_A, 60, a("10.0.0.%d" % (i + 1))) for i in range(5)]):
            requests += [x for x in self.submit(core, op, "op%d" % i) if isinstance(x, nodemod.PrepareSnapshot)]
        self.assertEqual(len(requests), 1, "one snapshot at a time: a second is not asked for while the first is being made")
        request = requests[0]
        self.assertEqual(store.snapshot_indexes(), [], "nothing was written when the snapshot was asked for")
        self.assertEqual(core.counters.get(("snapshot_taken", ()), 0), 0)
        data, error = encode_snapshot(Snapshot(request.index, request.term, request.capture.body()))
        self.assertIsNone(error)
        self.now += 1.0
        core.handle(nodemod.SnapshotPrepared(self.now, request.index, request.term, data))
        self.assertEqual(store.snapshot_indexes(), [request.index])
        self.assertEqual(core.counters[("snapshot_taken", ())], 1)
        self.assertGreater(core.raft.base, 0, "the log behind the snapshot was dropped")

    def test_the_leader_serves_the_snapshot_it_just_wrote_without_reading_and_decoding_the_file(self):
        from p18.core.store import Snapshot, encode_snapshot

        core, store = self.single(snapshot_every=3, log_keep=1)
        requests = []
        for i, op in enumerate([create()] + [put("w%d.example.com." % i, TYPE_A, 60, a("10.0.0.%d" % (i + 1))) for i in range(3)]):
            requests += [x for x in self.submit(core, op, "op%d" % i) if isinstance(x, nodemod.PrepareSnapshot)]
        request = requests[0]
        data, _ = encode_snapshot(Snapshot(request.index, request.term, request.capture.body()))
        core.handle(nodemod.SnapshotPrepared(self.now + 1, request.index, request.term, data))

        def fail(index):
            raise AssertionError("the file was read")

        store.snapshot_file = fail
        self.assertEqual(core.raft.snapshots.latest(), (request.index, request.term, data))

    def test_the_capture_is_not_changed_by_what_the_node_applies_next(self):
        core, _ = self.single(snapshot_every=2, log_keep=1)
        requests = []
        for i, op in enumerate([create(), put("a.example.com.", TYPE_A, 60, a("10.0.0.1"))]):
            requests += [x for x in self.submit(core, op, "pre%d" % i) if isinstance(x, nodemod.PrepareSnapshot)]
        self.assertTrue(requests)
        before = requests[0].capture.body()
        self.submit(core, put("b.example.com.", TYPE_A, 60, a("10.0.0.2")), "later")  # the loop goes on while the snapshot is made
        self.assertEqual(requests[0].capture.body(), before)

    def test_an_answer_that_a_newer_snapshot_overtook_is_dropped(self):
        from p18.core.store import Snapshot, encode_snapshot

        core, store = self.single(snapshot_every=3, log_keep=1)
        requests = []
        for i, op in enumerate([create()] + [put("w%d.example.com." % i, TYPE_A, 60, a("10.0.0.%d" % (i + 1))) for i in range(3)]):
            requests += [x for x in self.submit(core, op, "op%d" % i) if isinstance(x, nodemod.PrepareSnapshot)]
        request = requests[0]
        core._last_snapshot = request.index + 10  # a snapshot from the leader was installed meanwhile
        data, _ = encode_snapshot(Snapshot(request.index, request.term, request.capture.body()))
        core.handle(nodemod.SnapshotPrepared(self.now + 1, request.index, request.term, data))
        self.assertEqual(store.snapshot_indexes(), [])
        self.assertEqual(core.counters[("snapshot_outdated", ())], 1)

    def test_a_snapshot_that_could_not_be_made_stops_the_node_with_the_reason(self):
        core, _ = self.single(snapshot_every=3, log_keep=1)
        actions = []
        for i, op in enumerate([create()] + [put("w%d.example.com." % i, TYPE_A, 60, a("10.0.0.%d" % (i + 1))) for i in range(3)]):
            actions += self.submit(core, op, "op%d" % i)
        request = next(x for x in actions if isinstance(x, nodemod.PrepareSnapshot))
        stops = [x for x in core.handle(nodemod.SnapshotPrepared(self.now + 1, request.index, request.term, None, "MemoryError: boom")) if isinstance(x, nodemod.Stop)]
        self.assertEqual(len(stops), 1)
        self.assertIn("boom", stops[0].reason)


if __name__ == "__main__":
    unittest.main()
