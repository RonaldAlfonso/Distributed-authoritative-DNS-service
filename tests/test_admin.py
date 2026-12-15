import json
import random
import unittest

from p18.core import admin, ops
from p18.core.codec import A, AAAA, MX, SOA, TXT, NameData, TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.names import parse_name
from p18.core.node import AdminOutcome
from p18.core.state import ReplicatedState, make_operation_command
from p18.core.zone import make_rrset, make_zone


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


ZONE = n("example.com.")


def parse(obj):
    return admin.parse_operation(obj)


def good(obj):
    op, error = parse(obj)
    assert error is None, error
    return op


class ParseTest(unittest.TestCase):
    def test_a_put_in_text_form_is_the_same_operation_as_the_typed_one(self):
        typed = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 300, [A(bytes([192, 0, 2, 1])), A(bytes([192, 0, 2, 2]))])), if_version=4))
        text = good({"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.2", "192.0.2.1"], "if_version": 4})
        self.assertEqual(text, typed)
        self.assertEqual(ops.digest(text), ops.digest(typed))  # a retry in another order is the same request

    def test_every_record_type_in_text_form(self):
        cases = {
            "A": ("192.0.2.9", A(bytes([192, 0, 2, 9]))),
            "AAAA": ("2001:db8::1", AAAA(bytes.fromhex("20010db8000000000000000000000001"))),
            "NS": ("ns1", NameData(n("ns1.example.com."))),
            "CNAME": ("www.other.org.", NameData(n("www.other.org."))),
            "MX": ("10 mail", MX(10, n("mail.example.com."))),
            "TXT": ('"v=spf1 -all" "second"', TXT((b"v=spf1 -all", b"second"))),
        }
        for mnemonic, (text, value) in cases.items():
            with self.subTest(mnemonic):
                op = good({"kind": "put_rrset", "zone": "example.com", "name": "x" if mnemonic != "NS" else "@", "type": mnemonic.lower(), "ttl": "1h", "rdata": [text]})
                self.assertEqual(op.items[0].rdata, (value,))
                self.assertEqual(op.items[0].ttl, 3600)

    def test_names_follow_the_rules_of_a_master_file(self):
        for name, expected in (("www", "www.example.com."), ("@", "example.com."), ("a.b", "a.b.example.com."), ("www.example.com.", "www.example.com."), ("WWW", "WWW.example.com.")):
            with self.subTest(name):
                op = good({"kind": "delete_rrset", "zone": "example.com.", "name": name, "type": "A"})
                self.assertEqual(op.items[0].name.to_text(), expected)

    def test_create_zone_and_delete_zone(self):
        op = good({"kind": "create_zone", "zone": "example.com", "ttl": 300, "ns": ["ns1", "ns2.example.com."],
                   "soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}})
        typed = ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("hostmaster.example.com."), 0, 3600, 600, 86400, 120), 300, [n("ns1.example.com."), n("ns2.example.com.")], 300))
        self.assertEqual(op, typed)
        separate = good({"kind": "create_zone", "zone": "example.com.", "soa_ttl": 60, "ns_ttl": 600, "ns": ["ns1"],
                         "soa": {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 1}})
        self.assertEqual((separate.soa_ttl, separate.ns_ttl), (60, 600))
        self.assertEqual(good({"kind": "delete_zone", "zone": "example.com.", "if_version": 7}), ok(ops.make_delete_zone(ZONE, 7)))

    def test_a_batch(self):
        op = good({"kind": "batch", "zone": "example.com.", "if_version": 9, "items": [
            {"kind": "put_rrset", "name": "a", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]},
            {"kind": "delete_rrset", "name": "b", "type": "TXT"}]})
        self.assertEqual((op.kind, op.if_version, len(op.items)), ("batch", 9, 2))
        self.assertEqual(op.items[1].rtype, TYPE_TXT)

    def test_what_the_interface_accepts_the_node_applies(self):
        state = ReplicatedState()
        requests = [
            {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 60}},
            {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]},
            {"kind": "put_rrset", "zone": "example.com.", "name": "alias", "type": "CNAME", "ttl": 60, "rdata": ["www"]},
            {"kind": "put_rrset", "zone": "example.com.", "name": "@", "type": "MX", "ttl": 60, "rdata": ["10 mail"]},
        ]
        for index, obj in enumerate(requests, start=1):
            outcome = state.apply(index, 1, ok(make_operation_command("r%d" % index, "admin", 1, good(obj))))
            self.assertEqual((outcome.accepted, outcome.code), (True, "applied"), obj["kind"])
        self.assertEqual(state.zones()[ZONE].rrset(n("alias.example.com."), TYPE_CNAME).rdata, (NameData(n("www.example.com.")),))


class MalformedTest(unittest.TestCase):
    base = {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["10.0.0.1"]}

    def test_each_mistake_is_refused_with_a_reason(self):
        def change(**kw):
            obj = dict(self.base)
            for k, v in kw.items():
                if v is KeyError:
                    del obj[k]
                else:
                    obj[k] = v
            return obj

        soa = {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 1}
        create = {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": soa}
        cases = {
            "not an object": [],
            "no kind": change(kind=KeyError),
            "unknown kind": change(kind="rename"),
            "no zone": change(zone=KeyError),
            "zone not a string": change(zone=5),
            "bad zone": change(zone="a..b"),
            "no name": change(name=KeyError),
            "bad name": change(name="a..b"),
            "unknown type": change(type="PTR"),
            "type not a string": change(type=1),
            "no ttl": change(ttl=KeyError),
            "ttl negative": change(ttl=-1),
            "ttl a float": change(ttl=1.5),
            "ttl a bool": change(ttl=True),
            "ttl too big": change(ttl=2**31),
            "ttl text": change(ttl="soon"),
            "no rdata": change(rdata=KeyError),
            "rdata empty": change(rdata=[]),
            "rdata not a list": change(rdata="10.0.0.1"),
            "rdata not text": change(rdata=[10]),
            "bad address": change(rdata=["10.0.0"]),
            "address with a mask": change(rdata=["10.0.0.1/24"]),
            "unknown field": change(extra=1),
            "if_version negative": change(if_version=-1),
            "if_version text": change(if_version="7"),
            "create without a ttl": {k: v for k, v in create.items() if k != "ttl"},
            "create with a serial": {**create, "soa": {**soa, "serial": 5}},
            "create without ns": {**create, "ns": []},
            "create ns not a list": {**create, "ns": "ns1"},
            "create with an if_version": {**create, "if_version": 1},
            "create soa missing a field": {**create, "soa": {k: v for k, v in soa.items() if k != "retry"}},
            "delete_zone with a name": {"kind": "delete_zone", "zone": "example.com.", "name": "x"},
            "delete_rrset with a ttl": {"kind": "delete_rrset", "zone": "example.com.", "name": "x", "type": "A", "ttl": 5},
            "batch empty": {"kind": "batch", "zone": "example.com.", "items": []},
            "batch too long": {"kind": "batch", "zone": "example.com.", "items": [{"kind": "delete_rrset", "name": "x", "type": "A"}] * 101},
            "batch with a create": {"kind": "batch", "zone": "example.com.", "items": [{"kind": "create_zone"}]},
            "batch item not an object": {"kind": "batch", "zone": "example.com.", "items": [5]},
        }
        for label, obj in cases.items():
            with self.subTest(label):
                op, error = parse(obj)
                self.assertIsNone(op)
                self.assertTrue(error)

    def test_the_item_that_is_wrong_is_named(self):
        _, error = parse({"kind": "batch", "zone": "example.com.", "items": [
            {"kind": "delete_rrset", "name": "a", "type": "A"}, {"kind": "put_rrset", "name": "b", "type": "A", "ttl": 1, "rdata": ["nope"]}]})
        self.assertIn("item 1", error)

    def test_a_request_needs_an_id_and_an_operation_and_nothing_else(self):
        op = dict(self.base)
        for body in ({}, {"id": "r1"}, {"op": op}, {"id": "", "op": op}, {"id": "a b", "op": op}, {"id": "x" * 65, "op": op}, {"id": 5, "op": op}, {"id": "r1", "op": op, "extra": 1}, "text", [1]):
            with self.subTest(body):
                self.assertIsNotNone(admin.parse_request(body)[1])
        request, error = admin.parse_request({"id": "x" * 64, "op": op})
        self.assertIsNone(error)
        self.assertEqual(request.op_id, "x" * 64)

    def test_random_damage_never_raises(self):
        rng = random.Random(3)
        seeds = [dict(self.base, if_version=2), {"kind": "batch", "zone": "example.com.", "items": [dict(self.base)]},
                 {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 1}}]
        junk = [None, 0, -1, 2**70, True, "", "zz", [], {}, [1], {"a": 1}, "10.0.0.1", 1.5, "1h", "@"]
        for _ in range(4000):
            obj = json.loads(json.dumps(rng.choice(seeds)))
            node = obj
            for _ in range(rng.randrange(1, 4)):
                if isinstance(node, dict) and node:
                    key = rng.choice(sorted(node))
                    if rng.random() < 0.25:
                        del node[key]
                        break
                    if isinstance(node[key], dict) and node[key] and rng.random() < 0.6:
                        node = node[key]
                        continue
                    node[key] = rng.choice(junk)
                    break
                break
            op, error = parse(obj)
            self.assertTrue((op is None) != (error is None))


class AnswerTest(unittest.TestCase):
    def test_the_table_of_http_statuses(self):
        table = [
            (AdminOutcome("accepted", "applied", 5, 5), 200), (AdminOutcome("accepted", "no_change", 5, 6), 200),
            (AdminOutcome("rejected", "cname_conflict", detail="x"), 409), (AdminOutcome("rejected", "version_mismatch"), 409),
            (AdminOutcome("refused", "malformed"), 400), (AdminOutcome("refused", "too_large"), 413), (AdminOutcome("refused", "id_reused"), 409),
            (AdminOutcome("refused", "not_leader", leader="n2"), 421), (AdminOutcome("refused", "no_leader"), 503), (AdminOutcome("refused", "not_ready"), 503),
            (AdminOutcome("refused", "rate_limited"), 429), (AdminOutcome("refused", "unauthenticated"), 401), (AdminOutcome("refused", "bad_time"), 401),
            (AdminOutcome("refused", "forbidden"), 403), (AdminOutcome("unknown", "unknown"), 504),
        ]
        for outcome, status in table:
            with self.subTest(outcome.code):
                self.assertEqual(admin.outcome_response(outcome)[0], status)

    def test_the_body_says_what_happened(self):
        status, body = admin.outcome_response(AdminOutcome("refused", "not_leader", leader="n2"))
        self.assertEqual((status, body), (421, {"status": "refused", "code": "not_leader", "leader": "n2"}))
        status, body = admin.outcome_response(AdminOutcome("accepted", "applied", 7, 7, duplicate=True))
        self.assertEqual(body, {"status": "accepted", "code": "applied", "version": 7, "index": 7, "duplicate": True})
        _, body = admin.outcome_response(AdminOutcome("rejected", "cname_conflict", detail="item 1: x"))
        self.assertEqual(body["detail"], "item 1: x")

    def test_the_state_of_an_operation(self):
        self.assertEqual(admin.op_state_response("r1", None), (404, {"id": "r1", "status": "not_found"}))
        self.assertEqual(admin.op_state_response("r1", {"accepted": True, "code": "applied", "version": 3, "index": 3})[1]["status"], "accepted")
        self.assertEqual(admin.op_state_response("r1", {"accepted": False, "code": "cname_conflict", "version": None, "index": 9})[1]["status"], "rejected")

    def test_a_zone_in_the_text_form_of_the_interface(self):
        def rrset(name, rtype, *rdata):
            return ok(make_rrset(n(name), rtype, 300, rdata))

        zone = ok(make_zone(ZONE, [
            rrset("example.com.", TYPE_SOA, SOA(n("ns1.example.com."), n("h.example.com."), 7, 3600, 600, 86400, 120)),
            rrset("example.com.", TYPE_NS, NameData(n("ns1.example.com."))),
            rrset("www.example.com.", TYPE_A, A(bytes([10, 0, 0, 1]))),
            rrset("example.com.", TYPE_MX, MX(10, n("mail.example.com."))),
            rrset("t.example.com.", TYPE_TXT, TXT((b"a b",))),
        ], 7))
        body = admin.zone_json(zone, "fresh")
        self.assertEqual((body["zone"], body["version"], body["regime"]), ("example.com.", 7, "fresh"))
        self.assertEqual(len(body["hash"]), 64)
        self.assertEqual([(r["name"], r["type"]) for r in body["records"]],
                         [("example.com.", "NS"), ("example.com.", "SOA"), ("example.com.", "MX"), ("t.example.com.", "TXT"), ("www.example.com.", "A")])
        by = {(r["name"], r["type"]): r["rdata"] for r in body["records"]}
        self.assertEqual(by[("example.com.", "MX")], ["10 mail.example.com."])
        self.assertEqual(by[("t.example.com.", "TXT")], ['"a b"'])
        # what the interface writes it can read back
        again = good({"kind": "put_rrset", "zone": "example.com.", "name": "example.com.", "type": "MX", "ttl": 300, "rdata": by[("example.com.", "MX")]})
        self.assertEqual(again.items[0].rdata, (MX(10, n("mail.example.com.")),))
        json.dumps(body)  # and it is JSON


class OperationToTextTest(unittest.TestCase):
    """``operation_to_text`` is the inverse of ``parse_operation``: what a client sends over HTTP for an operation it holds as a value."""

    def round_trip(self, op):
        back, error = admin.parse_operation(admin.operation_to_text(op))
        self.assertIsNone(error)
        self.assertEqual(back, op)
        text = json.dumps(admin.operation_to_text(op))
        self.assertEqual(admin.parse_operation(json.loads(text))[0], op, "and after it went through JSON")

    def test_every_kind_of_operation_comes_back_as_it_went(self):
        soa = SOA(n("ns1.example.com."), n("hostmaster.example.com."), 0, 3600, 600, 86400, 60)
        self.round_trip(ok(ops.make_create_zone(ZONE, soa, 300, [n("ns1.example.com."), n("ns2.example.com.")], 120)))
        self.round_trip(ok(ops.make_delete_zone(ZONE)))
        self.round_trip(ok(ops.make_delete_zone(ZONE, 7)))
        self.round_trip(ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01"), A(b"\x0a\x00\x00\x02")])), 4)))
        self.round_trip(ok(ops.make_delete_rrset(ZONE, ok(ops.make_delete(n("www.example.com."), TYPE_A)))))
        self.round_trip(ok(ops.make_batch(ZONE, [ok(ops.make_put(n("a.example.com."), TYPE_A, 60, [A(b"\x01\x02\x03\x04")])), ok(ops.make_delete(n("b.example.com."), TYPE_TXT))], 9)))

    def test_every_record_type_the_interface_stores_comes_back_as_it_went(self):
        values = {TYPE_A: [A(b"\xc0\x00\x02\x01")], TYPE_AAAA: [AAAA(bytes(range(16)))], TYPE_CNAME: [NameData(n("target.example.com."))], TYPE_NS: [NameData(n("ns9.example.com."))],
                  TYPE_MX: [MX(10, n("mail.example.com.")), MX(20, n("mail2.example.com."))], TYPE_TXT: [TXT((b"v=spf1 -all",)), TXT((b"two", b"parts"))]}
        for rtype, rdata in values.items():
            self.round_trip(ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("x.example.com."), rtype, 30, rdata)))))

    def test_text_with_quotes_backslashes_spaces_and_any_byte_comes_back_as_it_went(self):
        rng = random.Random(5)
        for _ in range(200):
            raw = bytes(rng.randrange(256) for _ in range(rng.randrange(1, 60)))
            self.round_trip(ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("t.example.com."), TYPE_TXT, 30, [TXT((raw,))])))))
        for raw in (b'say "hi"', b"back\\slash", b"; not a comment", b"a b  c", b"\xff\x00\x01", b"x" * 200):
            self.round_trip(ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("t.example.com."), TYPE_TXT, 30, [TXT((raw,))])))))

    def test_the_operations_a_scenario_makes_come_back_as_they_went(self):
        from p18.core import scenario_ops

        load = {"writes_per_s": 10, "queries_per_s": 10, "names": ["www.example.test.", "m.example.test."], "pairs": True}
        zone = scenario_ops.setup_zone(load, [])
        self.round_trip(scenario_ops.create_zone_op({"zone": "example.test."})[0])
        for k in range(1, 30):
            self.round_trip(scenario_ops.load_request(load, zone, k)[0])
        for kind, value in (("A", "192.0.2.7"), ("CNAME", "www.example.test."), ("TXT", "hello")):
            self.round_trip(scenario_ops.write_op({"zone": "example.test.", "name": "x.example.test.", "type": kind, "value": value}, 1)[0])

    def test_the_names_are_absolute_so_the_zone_of_the_operation_does_not_change_what_they_mean(self):
        op = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_CNAME, 60, [NameData(n("example.com."))]))))
        text = admin.operation_to_text(op)
        self.assertEqual(text["name"], "www.example.com.")
        self.assertEqual(text["rdata"], ["example.com."])


if __name__ == "__main__":
    unittest.main()


class TextThatCannotBeParsedIsRefusedNotRaisedTest(unittest.TestCase):
    """Every function that reads text promises ``(value, error)``. These inputs are legal JSON strings, and each of them used to raise an exception
    that the endpoint turned into a 500 after authentication: a name with a lone surrogate, a TXT string with one, and numbers of thousands of digits."""

    def test_each_is_a_malformed_request_and_none_raises(self):
        digits = "9" * 4400
        lone = chr(0xD800)  # JSON allows it in a string and UTF-8 cannot encode it
        cases = {
            "zone with a lone surrogate": {"kind": "delete_zone", "zone": lone + ".example."},
            "owner with a lone surrogate": {"kind": "put_rrset", "zone": "example.com.", "name": lone, "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]},
            "TXT with a lone surrogate": {"kind": "put_rrset", "zone": "example.com.", "name": "a", "type": "TXT", "ttl": 60, "rdata": ['"' + lone + '"']},
            "MX preference of thousands of digits": {"kind": "put_rrset", "zone": "example.com.", "name": "a", "type": "MX", "ttl": 60, "rdata": [digits + " mail"]},
            "TTL of thousands of digits as text": {"kind": "put_rrset", "zone": "example.com.", "name": "a", "type": "A", "ttl": digits, "rdata": ["10.0.0.1"]},
        }
        for label, op in cases.items():
            with self.subTest(label):
                parsed, error = admin.parse_request({"id": "t1", "op": op})
                self.assertIsNone(parsed)
                self.assertIsInstance(error, str)
