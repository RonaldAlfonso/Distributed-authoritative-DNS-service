import unittest

from p18.core import canonical, ops
from p18.core.codec import A, MX, SOA, TXT, NameData, TYPE_A, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.names import parse_name
from p18.core.state import NOOP_COMMAND, Command, ReplicatedState, decode_entry, encode_entry, make_operation_command
from p18.core.zonehash import zone_hash_hex


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


def ok(result):
    value, error = result
    assert error is None, error
    return value


ZONE = n("example.com.")


def a(text):
    return A(bytes(int(p) for p in text.split(".")))


def create(zone=ZONE, serial=999):
    return ok(ops.make_create_zone(zone, SOA(n("ns1." + zone.to_text()), n("admin." + zone.to_text()), serial, 3600, 600, 86400, 120), 300, [n("ns1." + zone.to_text())], 300))


def put(name, rtype, ttl, *rdata, zone=ZONE, if_version=None):
    return ok(ops.make_put_rrset(zone, ok(ops.make_put(n(name), rtype, ttl, rdata)), if_version))


def delete(name, rtype, zone=ZONE, if_version=None):
    return ok(ops.make_delete_rrset(zone, ok(ops.make_delete(n(name), rtype)), if_version))


def delete_item(name, rtype):
    return ok(ops.make_delete(n(name), rtype))


def put_item(name, rtype, ttl, *rdata):
    return ok(ops.make_put(n(name), rtype, ttl, rdata))


class Machine:
    """A state plus a counter of indexes, so tests read like a sequence of requests."""

    def __init__(self, **kw):
        self.state = ReplicatedState(**kw)
        self.index = 0

    def noop(self):
        self.index += 1
        return self.state.apply(self.index, 1, NOOP_COMMAND)

    def run(self, op, op_id=None, principal="admin", at=1000):
        self.index += 1
        op_id = op_id or "op-%d" % self.index
        return self.state.apply(self.index, 1, ok(make_operation_command(op_id, principal, at, op)))

    def zone(self, apex=ZONE):
        return self.state.zones().get(apex)


class CreateTest(unittest.TestCase):
    def test_version_is_the_index_and_the_serial_is_derived_from_it(self):
        m = Machine()
        m.noop()
        outcome = m.run(create(serial=123456))
        self.assertEqual((outcome.accepted, outcome.code, outcome.version, outcome.index), (True, "applied", 2, 2))
        zone = m.zone()
        self.assertEqual(zone.version, 2)
        self.assertEqual(zone.soa.rdata[0].serial, 2)  # the serial the administrator sent is ignored
        self.assertEqual(len(zone.rrset(ZONE, TYPE_NS).rdata), 1)

    def test_the_serial_is_the_index_modulo_2_to_the_32(self):
        m = Machine()
        m.index = m.state.last_applied = 2**32 + 5 - 1  # a long-lived log
        outcome = m.run(create())
        self.assertEqual((outcome.version, m.zone().soa.rdata[0].serial), (2**32 + 5, 5))

    def test_a_zone_that_exists_is_refused_and_the_limit_holds(self):
        m = Machine(max_zones=2)
        self.assertTrue(m.run(create()).accepted)
        self.assertEqual(m.run(create()).code, "zone_exists")
        self.assertTrue(m.run(create(n("two.test."))).accepted)
        outcome = m.run(create(n("three.test.")))
        self.assertEqual((outcome.accepted, outcome.code), (False, "limit_exceeded"))
        self.assertEqual(len(m.state.zones()), 2)


class PutTest(unittest.TestCase):
    def setUp(self):
        self.m = Machine()
        self.m.run(create())  # index 1

    def test_a_change_moves_the_version_and_the_serial_to_the_index(self):
        outcome = self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))
        self.assertEqual((outcome.code, outcome.version), ("applied", 2))
        zone = self.m.zone()
        self.assertEqual((zone.version, zone.soa.rdata[0].serial), (2, 2))
        self.assertEqual(zone.rrset(n("www.example.com."), TYPE_A).rdata, (a("10.0.0.1"),))

    def test_the_same_record_set_again_changes_nothing(self):
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1"), a("10.0.0.2")))
        before = self.m.zone()
        outcome = self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.2"), a("10.0.0.1")))
        self.assertEqual((outcome.accepted, outcome.code, outcome.version), (True, "no_change", 2))
        self.assertIs(self.m.zone(), before)
        self.assertEqual(self.m.state.last_applied, 3)  # it still used an index

    def test_a_different_ttl_or_value_is_a_change(self):
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))
        self.assertEqual(self.m.run(put("www.example.com.", TYPE_A, 60, a("10.0.0.1"))).code, "applied")
        self.assertEqual(self.m.run(put("www.example.com.", TYPE_A, 60, a("10.0.0.9"))).code, "applied")
        self.assertEqual(self.m.zone().version, 4)

    def test_replacing_the_soa_keeps_the_derived_serial(self):
        new = ok(ops.make_put(ZONE, TYPE_SOA, 300, [SOA(n("ns9.example.com."), n("admin.example.com."), 777, 1, 2, 3, 4)]))
        outcome = self.m.run(ok(ops.make_put_rrset(ZONE, new)))
        self.assertEqual(outcome.code, "applied")
        soa = self.m.zone().soa.rdata[0]
        self.assertEqual((soa.mname.to_text(), soa.serial, soa.minimum), ("ns9.example.com.", 2, 4))
        same = self.m.run(ok(ops.make_put_rrset(ZONE, ok(ops.make_put(ZONE, TYPE_SOA, 300, [SOA(n("ns9.example.com."), n("admin.example.com."), 1, 1, 2, 3, 4)])))))
        self.assertEqual(same.code, "no_change")  # only the serial differed

    def test_if_version(self):
        self.m.run(put("a.example.com.", TYPE_A, 300, a("10.0.0.1")))  # version 2
        bad = self.m.run(put("b.example.com.", TYPE_A, 300, a("10.0.0.2"), if_version=1))
        self.assertEqual((bad.accepted, bad.code), (False, "version_mismatch"))
        self.assertIsNone(self.m.zone().rrset(n("b.example.com."), TYPE_A))
        good = self.m.run(put("b.example.com.", TYPE_A, 300, a("10.0.0.2"), if_version=2))
        self.assertEqual((good.code, good.version), ("applied", 4))

    def test_rules_of_the_zone_reject_the_entry(self):
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))
        cases = {
            "cname_conflict": put("www.example.com.", TYPE_CNAME, 300, NameData(n("x.example.com."))),
            "name_outside_zone": put("www.other.org.", TYPE_A, 300, a("10.0.0.1")),
            "wildcard_name": put("*.example.com.", TYPE_A, 300, a("10.0.0.1")),
            "ns_below_apex": put("sub.example.com.", TYPE_NS, 300, NameData(n("ns.example.com."))),
            "apex_cname": put("example.com.", TYPE_CNAME, 300, NameData(n("x.example.com."))),
        }
        for code, op in cases.items():
            with self.subTest(code):
                before = self.m.zone()
                outcome = self.m.run(op)
                self.assertEqual((outcome.accepted, outcome.code), (False, code))
                self.assertIs(self.m.zone(), before)

    def test_an_unknown_zone(self):
        outcome = self.m.run(put("a.other.org.", TYPE_A, 300, a("10.0.0.1"), zone=n("other.org.")))
        self.assertEqual((outcome.accepted, outcome.code), (False, "no_such_zone"))


class DeleteTest(unittest.TestCase):
    def setUp(self):
        self.m = Machine()
        self.m.run(create())
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))

    def test_delete_rrset(self):
        outcome = self.m.run(delete("www.example.com.", TYPE_A))
        self.assertEqual((outcome.code, outcome.version), ("applied", 3))
        self.assertIsNone(self.m.zone().rrset(n("www.example.com."), TYPE_A))
        self.assertEqual(self.m.run(delete("www.example.com.", TYPE_A)).code, "no_such_rrset")

    def test_the_apex_keeps_its_soa_and_an_ns(self):
        self.assertEqual(self.m.run(delete("example.com.", TYPE_SOA)).code, "soa_invalid")
        self.assertEqual(self.m.run(delete("example.com.", TYPE_NS)).code, "last_apex_ns")

    def test_delete_zone_and_a_later_create_never_reuses_a_version(self):
        old_version = self.m.zone().version
        outcome = self.m.run(ok(ops.make_delete_zone(ZONE)))
        self.assertEqual((outcome.accepted, outcome.code, outcome.version), (True, "applied", None))
        self.assertIsNone(self.m.zone())
        self.assertEqual(self.m.run(ok(ops.make_delete_zone(ZONE))).code, "no_such_zone")
        self.m.run(create())
        self.assertGreater(self.m.zone().version, old_version)
        self.assertGreater(self.m.zone().soa.rdata[0].serial, old_version)

    def test_delete_zone_if_version(self):
        self.assertEqual(self.m.run(ok(ops.make_delete_zone(ZONE, if_version=1))).code, "version_mismatch")
        self.assertIsNotNone(self.m.zone())
        self.assertTrue(self.m.run(ok(ops.make_delete_zone(ZONE, if_version=2))).accepted)


class BatchTest(unittest.TestCase):
    def setUp(self):
        self.m = Machine()
        self.m.run(create())

    def batch(self, *items, if_version=None):
        return ok(ops.make_batch(ZONE, items, if_version))

    def test_the_apex_rules_hold_for_the_zone_a_batch_ends_with_not_for_the_steps(self):
        """A batch is one change and nobody sees the zone in between, so replacing the NS records by deleting them and putting new ones is the same
        as a replace. What a batch must not do is end with a zone that has no NS or no SOA."""
        ns2 = NameData(n("ns2.example.com."))
        replaced = self.m.run(self.batch(delete_item("example.com.", TYPE_NS), put_item("example.com.", TYPE_NS, 300, ns2)))
        self.assertEqual((replaced.accepted, replaced.code), (True, "applied"))
        self.assertEqual(self.m.zone().rrset(n("example.com."), TYPE_NS).rdata, (ns2,))
        before = self.m.zone()
        for label, items, code in (("no NS left", [delete_item("example.com.", TYPE_NS)], "last_apex_ns"),
                                   ("no SOA left", [delete_item("example.com.", TYPE_SOA)], "soa_invalid")):
            with self.subTest(label):
                outcome = self.m.run(self.batch(*items))
                self.assertEqual((outcome.accepted, outcome.code), (False, code))
                self.assertIs(self.m.zone(), before)
        single = self.m.run(delete("example.com.", TYPE_NS))  # one delete is its own final state
        self.assertEqual(single.code, "last_apex_ns")

    def test_a_batch_changes_the_zone_once(self):
        outcome = self.m.run(self.batch(put_item("a.example.com.", TYPE_A, 300, a("10.0.0.1")), put_item("b.example.com.", TYPE_A, 300, a("10.0.0.2")), put_item("t.example.com.", TYPE_TXT, 60, TXT((b"x",)))))
        self.assertEqual((outcome.code, outcome.version), ("applied", 2))
        zone = self.m.zone()
        self.assertEqual((zone.version, zone.soa.rdata[0].serial), (2, 2))
        self.assertEqual(zone.record_count, 2 + 3)

    def test_later_items_see_earlier_ones(self):
        outcome = self.m.run(self.batch(put_item("a.example.com.", TYPE_A, 300, a("10.0.0.1")), ok(ops.make_delete(n("a.example.com."), TYPE_A)), put_item("b.example.com.", TYPE_A, 300, a("10.0.0.2"))))
        self.assertEqual(outcome.code, "applied")
        self.assertIsNone(self.m.zone().rrset(n("a.example.com."), TYPE_A))

    def test_one_bad_item_rejects_everything_and_names_the_item(self):
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))
        before = self.m.zone()
        outcome = self.m.run(self.batch(put_item("a.example.com.", TYPE_A, 300, a("10.0.0.1")), put_item("www.example.com.", TYPE_CNAME, 300, NameData(n("x.example.com."))), put_item("c.example.com.", TYPE_A, 300, a("10.0.0.3"))))
        self.assertEqual((outcome.accepted, outcome.code), (False, "cname_conflict"))
        self.assertIn("item 1", outcome.detail)
        self.assertIs(self.m.zone(), before)

    def test_a_batch_that_ends_where_it_began_is_no_change(self):
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))
        before = self.m.zone()
        outcome = self.m.run(self.batch(put_item("x.example.com.", TYPE_A, 300, a("10.0.0.9")), ok(ops.make_delete(n("x.example.com."), TYPE_A)), put_item("www.example.com.", TYPE_A, 300, a("10.0.0.1"))))
        self.assertEqual((outcome.code, outcome.version), ("no_change", 2))
        self.assertIs(self.m.zone(), before)

    def test_a_batch_can_swap_a_cname_for_an_a_record(self):
        self.m.run(put("w.example.com.", TYPE_CNAME, 300, NameData(n("x.example.com."))))
        outcome = self.m.run(self.batch(ok(ops.make_delete(n("w.example.com."), TYPE_CNAME)), put_item("w.example.com.", TYPE_A, 300, a("10.0.0.5"))))
        self.assertEqual(outcome.code, "applied")  # two steps that no single request could take, in one change

    def test_batch_if_version(self):
        self.assertEqual(self.m.run(self.batch(put_item("a.example.com.", TYPE_A, 300, a("10.0.0.1")), if_version=99)).code, "version_mismatch")


class ApplyIsTotalTest(unittest.TestCase):
    """A committed entry must never stop a node: it would stop them all, and the restart would replay it."""

    def test_a_defect_in_apply_becomes_a_rejection_the_same_on_every_node(self):
        from unittest import mock

        from p18.core import state as statemod

        states = []
        for _ in range(2):
            m = Machine()
            m.run(create())
            before = (m.zone(), zone_hash_hex(m.zone()))
            with mock.patch.object(statemod, "_put", side_effect=OverflowError("int too big to convert")):
                outcome = m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")), op_id="poison")
            self.assertEqual((outcome.accepted, outcome.code), (False, "internal_error"))
            self.assertIn("OverflowError", outcome.detail)
            self.assertIs(m.zone(), before[0])  # nothing changed
            self.assertEqual(m.run(put("ok.example.com.", TYPE_A, 300, a("10.0.0.2"))).code, "applied")  # and the next entry applies
            states.append(m.state.snapshot_body())
        self.assertEqual(states[0], states[1])  # the same on both, so the snapshots are byte for byte equal

    def test_what_depends_on_the_machine_is_not_hidden(self):
        from unittest import mock

        from p18.core import state as statemod

        m = Machine()
        m.run(create())
        for failure in (MemoryError, RecursionError):
            with self.subTest(failure.__name__), mock.patch.object(statemod, "_put", side_effect=failure()):
                with self.assertRaises(failure):
                    m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))


class DeduplicationTest(unittest.TestCase):
    def setUp(self):
        self.m = Machine()
        self.m.run(create())
        self.op = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"))

    def test_a_retry_gets_the_first_outcome_and_changes_nothing(self):
        first = self.m.run(self.op, op_id="req-1")
        zone = self.m.zone()
        again = self.m.run(self.op, op_id="req-1")
        self.assertEqual((again.accepted, again.code, again.version, again.index, again.duplicate), (True, "applied", first.version, first.index, True))
        self.assertIs(self.m.zone(), zone)

    def test_the_same_id_with_other_content_or_another_principal_is_id_reused(self):
        self.m.run(self.op, op_id="req-1")
        zone = self.m.zone()
        other = put("www.example.com.", TYPE_A, 300, a("10.0.0.2"))
        for label, op, principal in (("content", other, "admin"), ("principal", self.op, "mallory")):
            with self.subTest(label):
                outcome = self.m.run(op, op_id="req-1", principal=principal)
                self.assertEqual((outcome.accepted, outcome.code), (False, "id_reused"))
                self.assertIs(self.m.zone(), zone)
        self.assertEqual(self.m.state.lookup("req-1").principal, "admin")  # the first record is kept

    def test_a_rejection_is_remembered_too(self):
        bad = put("www.example.com.", TYPE_CNAME, 300, NameData(n("x.example.com.")))
        self.m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.1")))
        first = self.m.run(bad, op_id="req-bad")
        self.assertEqual(first.code, "cname_conflict")
        self.m.run(delete("www.example.com.", TYPE_A))  # now the same request would succeed...
        again = self.m.run(bad, op_id="req-bad")
        self.assertEqual((again.accepted, again.code, again.duplicate), (False, "cname_conflict", True))  # ...but the ID has its answer
        self.assertIsNone(self.m.zone().rrset(n("www.example.com."), TYPE_CNAME))

    def test_spelling_does_not_matter_for_the_retry(self):
        one = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"), a("10.0.0.2"))
        two = put("www.example.com.", TYPE_A, 300, a("10.0.0.2"), a("10.0.0.1"), a("10.0.0.2"))
        self.m.run(one, op_id="req-1")
        self.assertTrue(self.m.run(two, op_id="req-1").duplicate)

    def test_the_oldest_ids_are_forgotten_by_log_order_past_the_cap(self):
        m = Machine(cap=3)
        m.run(create(), op_id="c")
        for i in range(3):
            m.run(put("h%d.example.com." % i, TYPE_A, 300, a("10.0.0.%d" % (i + 1))), op_id="h%d" % i)
        self.assertEqual(m.state.dedup_size(), 3)
        self.assertIsNone(m.state.lookup("c"))  # the oldest went
        self.assertIsNotNone(m.state.lookup("h0"))

    def test_a_forgotten_id_is_a_new_operation(self):
        m = Machine(cap=2)
        m.run(create(), op_id="c")
        op = put("a.example.com.", TYPE_A, 300, a("10.0.0.1"))
        m.run(op, op_id="a")
        m.run(put("z.example.com.", TYPE_A, 300, a("10.0.0.9")), op_id="z")
        m.run(put("y.example.com.", TYPE_A, 300, a("10.0.0.8")), op_id="y")
        again = m.run(op, op_id="a")
        self.assertEqual((again.duplicate, again.code), (False, "no_change"))  # applied afresh: the record set is the same

    def test_no_clock_decides_what_is_remembered(self):
        """One entry stamped by a leader whose clock is two days ahead, or at epoch zero, must not make the table forget what a correct clock
        stamped: the retry of an operation that was applied has to get its first outcome and not run again."""
        day = 24 * 3600 * 1000
        for label, wrong in (("two days ahead", 1000 + 2 * day), ("epoch zero", 0), ("a year ahead", 1000 + 365 * day)):
            with self.subTest(label):
                m = Machine()
                m.run(create(), op_id="create-1", at=1000)
                x = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"))
                first = m.run(x, op_id="x", at=1000)
                m.run(put("www.example.com.", TYPE_A, 300, a("10.0.0.2")), op_id="y", at=1000)
                m.run(put("other.example.com.", TYPE_A, 300, a("10.0.0.3")), op_id="skewed", at=wrong)  # the entry from the wrong clock
                m.run(put("more.example.com.", TYPE_A, 300, a("10.0.0.4")), op_id="after", at=1000)
                again = m.run(x, op_id="x", at=1000)  # the client's retry of the first operation
                self.assertTrue(again.duplicate, "the retry was applied a second time")
                self.assertEqual((again.code, again.index), (first.code, first.index))
                self.assertEqual(m.zone().rrset(n("www.example.com."), TYPE_A).rdata, (a("10.0.0.2"),))  # and did not revert the later change


class EntryAndOrderTest(unittest.TestCase):
    def test_noop_uses_an_index_and_changes_nothing(self):
        m = Machine()
        m.run(create())
        before, digests = m.zone(), m.state.digests()
        self.assertIsNone(m.noop())
        self.assertIs(m.zone(), before)
        self.assertEqual(m.state.digests(), digests)
        self.assertEqual(m.state.last_applied, 2)

    def test_out_of_order_application_is_a_bug_and_raises(self):
        state = ReplicatedState()
        for index in (0, 2):
            with self.assertRaises(ValueError):
                state.apply(index, 1, NOOP_COMMAND)
        state.apply(1, 1, NOOP_COMMAND)
        with self.assertRaises(ValueError):
            state.apply(1, 1, NOOP_COMMAND)

    def test_entries_round_trip_through_canonical_bytes(self):
        op = put("www.example.com.", TYPE_A, 300, a("10.0.0.1"), if_version=4)
        command = ok(make_operation_command("req-9", "admin", 1700000000000, op))
        for index, term, cmd in ((12, 3, command), (13, 3, NOOP_COMMAND)):
            data = encode_entry(index, term, cmd)
            self.assertEqual(canonical.decode_json(data)[1], None)
            self.assertEqual(decode_entry(data), ((index, term, cmd), None))
        self.assertEqual(encode_entry(13, 3, NOOP_COMMAND), b'{"i":13,"k":"noop","t":3}')

    def test_an_entry_with_an_unreadable_operation_is_rejected_by_everyone_alike(self):
        obj = {"i": 1, "t": 1, "k": "op", "id": "req-1", "p": "admin", "at": 5, "op": {"kind": "put_rrset", "zone": "example.com."}}
        decoded, error = decode_entry(canonical.encode_json(obj)[0])
        self.assertIsNone(error)
        index, term, command = decoded
        self.assertTrue(command.malformed)
        outcome = ReplicatedState().apply(1, 1, command)
        self.assertEqual((outcome.accepted, outcome.code), (False, "malformed"))

    def test_a_damaged_frame_does_not_decode(self):
        good = {"i": 1, "t": 1, "k": "op", "id": "req-1", "p": "admin", "at": 5, "op": ops.to_json(put("a.example.com.", TYPE_A, 300, a("10.0.0.1")))}
        bad = [
            b"not json", canonical.encode_json([])[0], canonical.encode_json({"i": 1, "t": 1})[0], canonical.encode_json({**good, "k": "other"})[0],
            canonical.encode_json({**good, "i": -1})[0], canonical.encode_json({**good, "t": True})[0], canonical.encode_json({**good, "extra": 1})[0],
            canonical.encode_json({"i": 1, "t": 1, "k": "noop", "id": "x"})[0],
        ]
        for data in bad:
            with self.subTest(data):
                self.assertIsNotNone(decode_entry(data)[1])

    def test_bad_ids_and_principals_are_refused_when_building_a_command(self):
        op = put("a.example.com.", TYPE_A, 300, a("10.0.0.1"))
        for op_id in ("", "x" * 65, "a b", "é", 5):
            self.assertIsNotNone(make_operation_command(op_id, "admin", 1, op)[1], op_id)
        self.assertIsNotNone(make_operation_command("ok", "", 1, op)[1])
        self.assertIsNotNone(make_operation_command("ok", "admin", -1, op)[1])
        self.assertIsNone(make_operation_command("x" * 64, "admin", 0, op)[1])


class SnapshotAndHashTest(unittest.TestCase):
    def test_a_mapping_handed_out_never_changes_afterwards(self):
        m = Machine()
        m.run(create())
        seen = m.state.zones()
        version = seen[ZONE].version
        m.run(put("a.example.com.", TYPE_A, 300, a("10.0.0.1")))
        m.run(create(n("two.test.")))
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[ZONE].version, version)
        with self.assertRaises(TypeError):
            seen[n("x.")] = None

    def test_digests_list_every_zone_with_its_version_and_hash(self):
        m = Machine()
        m.run(create(n("b.test.")))
        m.run(create())
        listed = m.state.digests()
        self.assertEqual([name for name, _, _ in listed], ["example.com.", "b.test."])  # canonical name order: com before test
        for name, version, digest in listed:
            zone = m.zone(n(name))
            self.assertEqual((version, digest), (zone.version, zone_hash_hex(zone)))

    def test_the_hash_follows_the_data(self):
        m = Machine()
        m.run(create())
        h1 = m.state.digests()[0][2]
        m.run(put("a.example.com.", TYPE_A, 300, a("10.0.0.1")))
        h2 = m.state.digests()[0][2]
        m.run(delete("a.example.com.", TYPE_A))
        h3 = m.state.digests()[0][2]
        self.assertEqual(len({h1, h2, h3}), 3)  # the serial moved with every change, so the hash is never one seen before


class GenerationAndDigestsTest(unittest.TestCase):
    def test_no_two_states_and_no_two_changes_share_a_generation(self):
        """A state built from a snapshot replaces the one a node had: a view made from the old zones must not look current to the new one."""
        m = Machine()
        seen = {m.state.generation}
        m.run(create(), "z")
        seen.add(m.state.generation)
        m.run(put("www.example.com.", TYPE_A, 60, a("10.0.0.1")), "w")
        seen.add(m.state.generation)
        again, error = ReplicatedState.from_snapshot(m.state.snapshot_body())
        self.assertIsNone(error)
        other = Machine()
        seen.update({again.generation, other.state.generation})
        self.assertEqual(len(seen), 5)
        self.assertNotEqual(again.generation, other.state.generation, "both hold what a fresh state holds at the start of a count")

    def test_a_change_that_applies_nothing_keeps_the_generation_and_the_digests(self):
        m = Machine()
        m.run(create(), "z")
        before, generation = m.state.digests(), m.state.generation
        m.run(put("www.example.com.", TYPE_A, 60, a("10.0.0.1")), "w1")
        self.assertNotEqual(m.state.digests(), before)
        again, generation = m.state.digests(), m.state.generation
        m.noop()
        self.assertEqual((m.state.digests(), m.state.generation), (again, generation))

    def test_the_digests_are_those_of_the_zones_as_they_are_after_every_change(self):
        m = Machine()
        m.run(create(), "z")
        for k in range(5):
            m.run(put("h%d.example.com." % k, TYPE_A, 60, a("10.0.0.%d" % (k + 1))), "w%d" % k)
            ((text, version, digest),) = m.state.digests()
            zone = m.state.zones()[ZONE]
            self.assertEqual((text, version, digest), ("example.com.", zone.version, zone_hash_hex(zone)))

    def test_what_a_caller_does_to_the_list_does_not_reach_the_next_caller(self):
        m = Machine()
        m.run(create(), "z")
        first = m.state.digests()
        first.clear()
        self.assertEqual(len(m.state.digests()), 1)


if __name__ == "__main__":
    unittest.main()
