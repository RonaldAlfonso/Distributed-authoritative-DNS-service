import os
import random
import sys
import time
import unittest

from p18.core import canonical, ops
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name
from p18.core.state import ReplicatedState, make_operation_command
from p18.core.zone import make_zone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_replay import ENTRIES, SEEDS, check_invariants, fresh, log_for, snapshot_of  # noqa: E402


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


def restore(data):
    state, error = ReplicatedState.from_snapshot(data, cap=40)
    assert error is None, error
    return state


class SnapshotRoundTripTest(unittest.TestCase):
    def test_an_empty_state_round_trips(self):
        state = ReplicatedState()
        again = restore(state.snapshot_body())
        self.assertEqual(snapshot_of(again), snapshot_of(state))
        self.assertEqual(again.snapshot_body(), state.snapshot_body())

    def test_two_replicas_at_the_same_index_write_the_same_bytes(self):
        for seed in range(0, SEEDS, 2):
            a, b = fresh(), fresh()
            for index, term, command in log_for(seed):
                a.apply(index, term, command)
                b.apply(index, term, command)
                if index % 25 == 0:
                    self.assertEqual(a.snapshot_body(), b.snapshot_body(), "seed %d index %d" % (seed, index))

    def test_a_restored_state_writes_the_bytes_it_was_given(self):
        for seed in range(0, SEEDS, 2):
            state = fresh()
            for index, term, command in log_for(seed):
                state.apply(index, term, command)
            body = state.snapshot_body()
            self.assertEqual(restore(body).snapshot_body(), body)

    def test_a_node_restored_at_any_point_follows_the_log_exactly_like_one_that_never_stopped(self):
        rng = random.Random(4)
        for seed in range(SEEDS):
            log = log_for(seed)
            cut = rng.randrange(1, len(log))
            live, reborn = fresh(), fresh()
            for entry in log[:cut]:
                live.apply(*entry)
            reborn = restore(live.snapshot_body())
            self.assertEqual(snapshot_of(reborn), snapshot_of(live))
            for entry in log[cut:]:
                self.assertEqual(live.apply(*entry), reborn.apply(*entry), "seed %d index %d" % (seed, entry[0]))
            self.assertEqual(snapshot_of(reborn), snapshot_of(live), "seed %d" % seed)
            self.assertEqual(reborn.snapshot_body(), live.snapshot_body())
            check_invariants(self, reborn)

    def test_the_body_is_in_canonical_order_whatever_the_history_that_built_it(self):
        """Nodes of this version apply the same operations in the same order, so they would agree anyway. Another implementation
        (the Go one has no ordered maps) would not, so the order of the bytes is fixed by the form and not by the history."""
        from p18.core.dnscanon import name_order_key

        state = fresh()
        for index, term, command in log_for(3, 200):
            state.apply(index, term, command)
        body = canonical.decode_json(state.snapshot_body())[0]
        self.assertGreaterEqual(len(body["zones"]), 1)
        apexes = [parse_name(z["zone"])[0] for z in body["zones"]]
        self.assertEqual(apexes, sorted(apexes, key=name_order_key))
        for zone in body["zones"]:
            keys = [(name_order_key(parse_name(r["name"])[0]), r["type"]) for r in zone["rrsets"]]
            self.assertEqual(keys, sorted(keys))
        applied = [r["index"] for r in body["dedup"]]
        self.assertEqual(applied, sorted(applied))  # the table is in the order its entries were applied

    def test_the_deduplication_table_survives_a_restore(self):
        state = ReplicatedState()
        zone = n("example.com.")
        create = ok(ops.make_create_zone(zone, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300))
        put = ok(ops.make_put_rrset(zone, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01")]))))
        state.apply(1, 1, ok(make_operation_command("c", "admin", 100, create)))
        first = state.apply(2, 1, ok(make_operation_command("req-1", "admin", 200, put)))
        reborn = restore(state.snapshot_body())
        again = reborn.apply(3, 1, ok(make_operation_command("req-1", "admin", 300, put)))
        self.assertEqual((again.duplicate, again.code, again.index), (True, first.code, first.index))
        other = ok(ops.make_put_rrset(zone, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x02")]))))
        self.assertEqual(reborn.apply(4, 1, ok(make_operation_command("req-1", "admin", 400, other))).code, "id_reused")

    def test_the_cap_of_the_table_continues_after_a_restore(self):
        state = ReplicatedState(cap=2)
        zone = n("example.com.")
        create = ok(ops.make_create_zone(zone, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300))
        state.apply(1, 1, ok(make_operation_command("old", "admin", 100, create)))
        state.apply(2, 1, ok(make_operation_command("mid", "admin", 100, ok(ops.make_put_rrset(zone, ok(ops.make_put(n("a.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01")])))))))
        reborn, error = ReplicatedState.from_snapshot(state.snapshot_body(), cap=2)
        self.assertIsNone(error)
        reborn.apply(3, 1, ok(make_operation_command("new", "admin", 100, ok(ops.make_delete_zone(zone)))))
        self.assertIsNone(reborn.lookup("old"))  # forgotten by log order, as it would have been on the node that never restarted
        self.assertIsNotNone(reborn.lookup("mid"))


class DamagedSnapshotTest(unittest.TestCase):
    def body(self):
        state = fresh()
        for index, term, command in log_for(3, 150):
            state.apply(index, term, command)
        self.assertGreaterEqual(len(state.zones()), 1)
        return canonical.decode_json(state.snapshot_body())[0]

    def refuse(self, mutate, label):
        body = self.body()
        mutate(body)
        data, error = canonical.encode_json(body)
        self.assertIsNone(error)
        state, error = ReplicatedState.from_snapshot(data)
        self.assertIsNone(state, label)
        self.assertTrue(error, label)

    def test_each_kind_of_damage_is_refused_with_a_reason(self):
        first = lambda b: b["zones"][0]
        cases = {
            "a field is missing": lambda b: b.pop("last_applied"),
            "an unknown field": lambda b: b.update(extra=1),
            "another version": lambda b: b.update(version=3),
            "negative last_applied": lambda b: b.update(last_applied=-1),
            "last_applied text": lambda b: b.update(last_applied="9"),
            "zones not a list": lambda b: b.update(zones={}),
            "a wrong zone hash": lambda b: first(b).update(hash="0" * 64),
            "a zone version above last_applied": lambda b: first(b).update(version=b["last_applied"] + 1),
            "a zone version of zero": lambda b: first(b).update(version=0),
            "a serial that does not follow the version": lambda b: first(b)["rrsets"][0]["rdata"].__setitem__(0, first(b)["rrsets"][0]["rdata"][0][:-8] + "00000000") if first(b)["rrsets"][0]["type"] == 6 else first(b).update(version=first(b)["version"] - 1),
            "an rrset field is missing": lambda b: first(b)["rrsets"][0].pop("ttl"),
            "uppercase hex": lambda b: first(b)["rrsets"][0]["rdata"].__setitem__(0, first(b)["rrsets"][0]["rdata"][0].upper() + "AA"),
            "a name that is not a name": lambda b: first(b)["rrsets"][0].update(name="a..b"),
            "a zone twice": lambda b: b["zones"].append(first(b)),
            "a dedup record without an index": lambda b: b["dedup"][0].pop("index"),
            "a dedup index beyond last_applied": lambda b: b["dedup"][0].update(index=b["last_applied"] + 1),
            "a dedup id that is not valid": lambda b: b["dedup"][0].update(id="a b"),
            "a dedup digest that is short": lambda b: b["dedup"][0].update(digest="abc"),
            "an operation ID twice": lambda b: b["dedup"].append(dict(b["dedup"][0])),
        }
        for label, mutate in cases.items():
            with self.subTest(label):
                self.refuse(mutate, label)

    def test_a_snapshot_that_is_not_in_canonical_form_is_refused(self):
        data = ReplicatedState().snapshot_body()
        for label, bad in (("spaces", data.replace(b",", b", ", 1)), ("truncated", data[:-3]), ("empty", b""), ("text", b"snapshot")):
            with self.subTest(label):
                state, error = ReplicatedState.from_snapshot(bad)
                self.assertIsNone(state)
                self.assertTrue(error)

    def test_a_serial_that_is_not_derived_from_the_version_is_refused_even_if_the_hash_matches(self):
        from p18.core.codec import SOA as SoaValue, TYPE_NS, NameData
        from p18.core.zone import make_rrset
        from p18.core.zonehash import zone_hash_hex

        apex = n("example.com.")
        soa = ok(make_rrset(apex, 6, 300, (SoaValue(n("ns1.example.com."), n("a.example.com."), 12345, 1, 1, 1, 1),)))  # version 5 would need serial 5
        ns = ok(make_rrset(apex, TYPE_NS, 300, (NameData(n("ns1.example.com.")),)))
        zone = ok(make_zone(apex, [soa, ns], 5))
        entry = lambda rs: {"name": rs.name.to_text(), "type": rs.rtype, "ttl": rs.ttl, "rdata": [ops.rdata_to_hex(rs.rtype, v) for v in rs.rdata]}
        body = {"version": 2, "last_applied": 5, "dedup": [],
                "zones": [{"zone": "example.com.", "version": 5, "hash": zone_hash_hex(zone), "rrsets": [entry(ns), entry(soa)]}]}
        state, error = ReplicatedState.from_snapshot(canonical.encode_json(body)[0])
        self.assertIsNone(state)
        self.assertIn("serial", error)

    def test_too_many_zones_are_refused(self):
        body = {"version": 2, "last_applied": 5, "zones": [], "dedup": []}
        zone = self.body()["zones"][0]
        body["zones"] = [dict(zone, zone="z%d.test." % i) for i in range(3)]
        data = canonical.encode_json(body)[0]
        self.assertIsNone(ReplicatedState.from_snapshot(data, max_zones=2)[0])

    def test_random_damage_never_raises_and_what_is_accepted_is_a_valid_state(self):
        rng = random.Random(9)
        good = fresh()
        for index, term, command in log_for(5, 200):
            good.apply(index, term, command)
        data = good.snapshot_body()
        accepted = 0
        for _ in range(1500):
            damaged = bytearray(data)
            for _ in range(rng.randrange(1, 4)):
                damaged[rng.randrange(len(damaged))] = rng.randrange(32, 127)
            state, error = ReplicatedState.from_snapshot(bytes(damaged), cap=40)
            self.assertTrue((state is None) != (error is None))
            if state is not None:
                accepted += 1
                check_invariants(self, state)
        self.assertLess(accepted, 150)  # almost everything a flipped byte can do is caught: the form, the hashes, the rules


class SizeTest(unittest.TestCase):
    def test_a_zone_of_a_few_thousand_records_snapshots_and_restores_quickly(self):
        state = ReplicatedState()
        zone = n("big.example.")
        state.apply(1, 1, ok(make_operation_command("c", "admin", 1, ok(ops.make_create_zone(zone, SOA(n("ns1.big.example."), n("a.big.example."), 1, 1, 1, 1, 1), 300, [n("ns1.big.example.")], 300)))))
        items = [ok(ops.make_put(n("h%d.big.example." % i), TYPE_A, 60, [A(bytes([10, 1, i // 256, i % 256]))])) for i in range(3000)]
        for chunk in range(0, 3000, 100):
            state.apply(2 + chunk // 100, 1, ok(make_operation_command("b%d" % chunk, "admin", 2, ok(ops.make_batch(zone, items[chunk:chunk + 100])))))
        started = time.monotonic()
        body = state.snapshot_body()
        written = time.monotonic() - started
        started = time.monotonic()
        again = restore(body)
        loaded = time.monotonic() - started
        self.assertEqual(again.snapshot_body(), body)
        self.assertLess(written + loaded, 5.0)
        print("\n[snapshot] 3000 records: %d KiB, written in %.2f s, restored in %.2f s" % (len(body) // 1024, written, loaded))


if __name__ == "__main__":
    unittest.main()
