"""Replicas that apply the same log reach the same state (the property the whole replication rests on)."""
import os
import random
import unittest

from p18.core import canonical, ops
from p18.core.codec import A, MX, SOA, TXT, NameData, TYPE_A, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.names import parse_name
from p18.core.state import NOOP_COMMAND, ReplicatedState, decode_entry, encode_entry, make_operation_command
from p18.core.zone import make_zone

SEEDS = int(os.environ.get("P18_SEEDS", "40"))
ENTRIES = int(os.environ.get("P18_ENTRIES", "250"))


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


ZONES = [n("example.com."), n("b.test.")]
LABELS = ["www", "a", "b", "mail", "x", "alias", "*", "deep.sub"]


class Generator:
    """Random administrative requests: mostly sensible, some invalid on purpose, with retries of earlier IDs."""

    def __init__(self, rng):
        self.rng = rng
        self.history = []  # (id, principal, op) of earlier requests, for retries
        self.counter = 0

    def name(self, zone):
        label = self.rng.choice(LABELS)
        if self.rng.random() < 0.08:
            return n("host.elsewhere.org.")
        return n(label + "." + zone.to_text())

    def rdata(self, rtype):
        r = self.rng
        if rtype == TYPE_A:
            return A(bytes([10, 0, r.randrange(3), r.randrange(3)]))
        if rtype == TYPE_TXT:
            return TXT((bytes([97 + r.randrange(3)]),))
        if rtype == TYPE_MX:
            return MX(r.choice([5, 10]), n("mail.example.com."))
        return NameData(n(r.choice(["www", "a", "b"]) + ".example.com."))

    def item(self, zone):
        r = self.rng
        rtype = r.choice([TYPE_A, TYPE_A, TYPE_TXT, TYPE_MX, TYPE_CNAME, TYPE_NS, TYPE_SOA])
        name = zone if rtype in (TYPE_NS, TYPE_SOA) or r.random() < 0.05 else self.name(zone)
        if r.random() < 0.3:
            return ok(ops.make_delete(name, rtype))
        if rtype == TYPE_SOA:
            values = [SOA(n("ns1." + zone.to_text()), n("admin." + zone.to_text()), r.randrange(10**6), 3600, 600, 86400, r.choice([60, 120]))]
        else:
            values = [self.rdata(rtype) for _ in range(1 if rtype == TYPE_CNAME else r.randrange(1, 3))]
        return ok(ops.make_put(name, rtype, r.choice([30, 60, 300]), values))

    def operation(self, versions):
        r = self.rng
        zone = r.choice(ZONES)
        if_version = None
        if r.random() < 0.2:
            if_version = versions.get(zone, 0) + r.choice([0, 0, 0, 1])
        roll = r.random()
        if roll < 0.12:
            return ok(ops.make_create_zone(zone, SOA(n("ns1." + zone.to_text()), n("admin." + zone.to_text()), r.randrange(10**6), 3600, 600, 86400, 120), 300, [n("ns1." + zone.to_text())], 300))
        if roll < 0.17:
            return ok(ops.make_delete_zone(zone, if_version))
        if roll < 0.35:
            return ok(ops.make_batch(zone, [self.item(zone) for _ in range(r.randrange(1, 5))], if_version))
        item = self.item(zone)
        make = ops.make_put_rrset if isinstance(item, ops.Put) else ops.make_delete_rrset
        return ok(make(zone, item, if_version))

    def command(self, versions, at):
        r = self.rng
        if r.random() < 0.06:
            return NOOP_COMMAND
        if self.history and r.random() < 0.15:  # a retry: usually identical, sometimes the same ID with other content
            op_id, principal, op = r.choice(self.history)
            if r.random() < 0.25:
                op = self.operation(versions)
            if r.random() < 0.1:
                principal = "mallory"
            return ok(make_operation_command(op_id, principal, at, op))
        self.counter += 1
        op_id, principal, op = "req-%d" % self.counter, r.choice(["admin", "ops"]), self.operation(versions)
        self.history.append((op_id, principal, op))
        return ok(make_operation_command(op_id, principal, at, op))


def ok(result):
    value, error = result
    assert error is None, error
    return value


def log_for(seed, count=ENTRIES):
    rng = random.Random(seed)
    gen = Generator(rng)
    probe = ReplicatedState(retain_ms=4000, cap=40)  # only to know the versions a client would see
    clock, log = 10_000, []
    for index in range(1, count + 1):
        clock = max(0, clock + rng.randrange(-300, 600))  # leaders with clocks that jump around
        versions = {apex: zone.version for apex, zone in probe.zones().items()}
        command = gen.command(versions, clock)
        log.append((index, 1 + index // 90, command))
        probe.apply(index, 1 + index // 90, command)
    return log


def fresh():
    return ReplicatedState(retain_ms=4000, cap=40)  # small limits so that eviction happens during the run


def snapshot_of(state):
    return (state.last_applied, state.clock_hi, state.digests(), state.dedup_items())


def check_invariants(testcase, state):
    for apex, zone in state.zones().items():
        rebuilt, error = make_zone(apex, zone.rrsets(), zone.version)
        testcase.assertIsNone(error, "a zone in the state breaks a rule: %s" % error)
        testcase.assertEqual(zone.soa.rdata[0].serial, zone.version & 0xFFFFFFFF)
        testcase.assertLessEqual(zone.version, state.last_applied)


class ReplayTest(unittest.TestCase):
    def test_replicas_that_apply_the_same_log_are_identical_at_every_step(self):
        for seed in range(SEEDS):
            log = log_for(seed)
            direct, from_bytes = fresh(), fresh()
            for index, term, command in log:
                one = direct.apply(index, term, command)
                decoded, error = decode_entry(encode_entry(index, term, command))
                self.assertIsNone(error, seed)
                two = from_bytes.apply(*decoded)
                self.assertEqual(one, two, "seed %d index %d" % (seed, index))
                if index % 10 == 0 or index == len(log):
                    self.assertEqual(snapshot_of(direct), snapshot_of(from_bytes), "seed %d index %d" % (seed, index))
                    check_invariants(self, direct)

    def test_a_node_that_replays_the_log_from_the_start_catches_up_exactly(self):
        for seed in range(0, SEEDS, 2):
            log = log_for(seed)
            live = fresh()
            for entry in log[: len(log) // 2]:
                live.apply(*entry)
            reborn = fresh()  # a node that restarted: it rebuilds everything from the log
            for entry in log[: len(log) // 2]:
                reborn.apply(*decode_entry(encode_entry(*entry))[0])
            self.assertEqual(snapshot_of(live), snapshot_of(reborn))
            for entry in log[len(log) // 2:]:
                self.assertEqual(live.apply(*entry), reborn.apply(*entry))
            self.assertEqual(snapshot_of(live), snapshot_of(reborn))

    def test_each_id_changes_the_zones_at_most_once(self):
        for seed in range(SEEDS):
            first_seen = {}
            state = ReplicatedState()  # with the default 24 hours: an ID that was forgotten is a new request by design
            for index, term, command in log_for(seed):
                outcome = state.apply(index, term, command)
                if outcome is None or outcome.duplicate or not outcome.accepted or outcome.code != "applied":
                    continue
                self.assertNotIn(command.op_id, first_seen, "seed %d: ID %s applied twice" % (seed, command.op_id))
                first_seen[command.op_id] = index

    def test_the_run_exercises_what_it_claims_to(self):
        codes, duplicates = {}, 0
        for seed in range(SEEDS):
            state = fresh()
            for index, term, command in log_for(seed):
                outcome = state.apply(index, term, command)
                if outcome is not None:
                    codes[outcome.code] = codes.get(outcome.code, 0) + 1
                    duplicates += outcome.duplicate
        for needed in ("applied", "no_change", "cname_conflict", "no_such_zone", "zone_exists", "version_mismatch", "id_reused", "name_outside_zone", "wildcard_name"):
            self.assertIn(needed, codes, "the generator never produced %s: %s" % (needed, sorted(codes)))
        self.assertGreater(duplicates, 20)

    def test_damaged_entries_never_break_a_replica_and_all_replicas_agree(self):
        rng = random.Random(99)
        for seed in range(10):
            log = log_for(seed, 120)
            a, b = fresh(), fresh()
            for index, term, command in log:
                data = bytearray(encode_entry(index, term, command))
                if rng.random() < 0.2:  # damage one entry the same way for both replicas
                    data[rng.randrange(len(data))] = rng.randrange(32, 127)
                decoded, error = decode_entry(bytes(data))
                if decoded is None:
                    decoded = (index, term, NOOP_COMMAND)  # a damaged frame is the storage layer's problem; here it becomes a no-op
                decoded = (index, decoded[1], decoded[2])
                self.assertEqual(a.apply(*decoded), b.apply(*decoded))
            self.assertEqual(snapshot_of(a), snapshot_of(b))
            check_invariants(self, a)


class ScaleTest(unittest.TestCase):
    def test_applying_thousands_of_entries_is_fast_enough(self):
        import time

        state = ReplicatedState()
        zone = ZONES[0]
        state.apply(1, 1, ok(make_operation_command("c", "admin", 1, ok(ops.make_create_zone(zone, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300)))))
        started = time.monotonic()
        for i in range(2, 3002):
            op = ok(ops.make_put_rrset(zone, ok(ops.make_put(n("h%d.example.com." % i), TYPE_A, 300, [A(bytes([10, 1, i // 256, i % 256]))]))))
            self.assertTrue(state.apply(i, 1, ok(make_operation_command("id%d" % i, "admin", i, op))).accepted)
        elapsed = time.monotonic() - started
        self.assertEqual(state.zones()[zone].record_count, 2 + 3000)
        self.assertLess(elapsed, 5, "3000 changes to a zone of 3000 records took %.1f s" % elapsed)
        print("\n[replay] 3000 changes on a growing zone: %.2f s" % elapsed)


if __name__ == "__main__":
    unittest.main()
