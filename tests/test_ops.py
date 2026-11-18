import random
import unittest

from p18.core import canonical, ops
from p18.core.codec import A, AAAA, MX, SOA, TXT, NameData, TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.names import parse_name


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


ZONE = n("example.com.")
SOA_VALUE = SOA(n("ns1.example.com."), n("Admin.Example.com."), 99, 3600, 600, 86400, 300)


def ok(result):
    value, error = result
    assert error is None, error
    return value


def bad(result):
    value, error = result
    assert value is None and error, "expected an error"
    return error


def put(name, rtype, ttl, rdata):
    return ok(ops.make_put(n(name), rtype, ttl, rdata))


def a(text):
    return A(bytes(int(p) for p in text.split(".")))


class NormalizationTest(unittest.TestCase):
    def test_values_are_deduplicated_and_ordered_by_canonical_bytes(self):
        one = put("www.example.com.", TYPE_A, 300, [a("10.0.0.2"), a("10.0.0.1"), a("10.0.0.2")])
        two = put("www.example.com.", TYPE_A, 300, [a("10.0.0.1"), a("10.0.0.2")])
        self.assertEqual(one, two)
        self.assertEqual([v.address[3] for v in one.rdata], [1, 2])

    def test_names_inside_values_compare_without_case_and_the_first_spelling_stays(self):
        item = put("example.com.", TYPE_MX, 300, [MX(10, n("Mail.Example.com.")), MX(10, n("mail.example.com.")), MX(5, n("z.example.com."))])
        self.assertEqual([(v.preference, v.exchange.to_text()) for v in item.rdata], [(5, "z.example.com."), (10, "Mail.Example.com.")])

    def test_the_soa_serial_is_ignored(self):
        item = put("example.com.", TYPE_SOA, 300, [SOA_VALUE])
        self.assertEqual(item.rdata[0].serial, 0)
        other = put("example.com.", TYPE_SOA, 300, [SOA(n("ns1.example.com."), n("Admin.Example.com."), 12345, 3600, 600, 86400, 300)])
        self.assertEqual(item, other)

    def test_create_zone_normalizes_the_ns_names(self):
        one = ok(ops.make_create_zone(ZONE, SOA_VALUE, 300, [n("ns2.example.com."), n("NS1.example.com."), n("ns1.example.com.")], 300))
        two = ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("Admin.Example.com."), 1, 3600, 600, 86400, 300), 300, [n("NS1.example.com."), n("ns2.example.com.")], 300))
        self.assertEqual([x.to_text() for x in one.ns], ["NS1.example.com.", "ns2.example.com."])
        self.assertEqual(ops.digest(one), ops.digest(two))

    def test_digest_ignores_spelling_but_not_meaning(self):
        base = ops.make_put_rrset(ZONE, put("www.example.com.", TYPE_A, 300, [a("10.0.0.1"), a("10.0.0.2")]))[0]
        reordered = ops.make_put_rrset(ZONE, put("www.example.com.", TYPE_A, 300, [a("10.0.0.2"), a("10.0.0.1")]))[0]
        self.assertEqual(ops.digest(base), ops.digest(reordered))
        for label, other in (
            ("ttl", put("www.example.com.", TYPE_A, 60, [a("10.0.0.1"), a("10.0.0.2")])),
            ("value", put("www.example.com.", TYPE_A, 300, [a("10.0.0.1"), a("10.0.0.3")])),
            ("name", put("www2.example.com.", TYPE_A, 300, [a("10.0.0.1"), a("10.0.0.2")])),
        ):
            with self.subTest(label):
                self.assertNotEqual(ops.digest(base), ops.digest(ok(ops.make_put_rrset(ZONE, other))))
        self.assertNotEqual(ops.digest(base), ops.digest(ok(ops.make_put_rrset(ZONE, put("www.example.com.", TYPE_A, 300, [a("10.0.0.1"), a("10.0.0.2")]), if_version=4))))

    def test_ipv6_spellings_give_the_same_digest(self):
        one = ok(ops.make_put_rrset(ZONE, put("v6.example.com.", TYPE_AAAA, 300, [AAAA(bytes.fromhex("20010db8000000000000000000000001"))])))
        two = ok(ops.make_put_rrset(ZONE, put("v6.example.com.", TYPE_AAAA, 300, [AAAA(bytes([0x20, 0x01, 0x0d, 0xb8] + [0] * 11 + [1]))])))
        self.assertEqual(ops.digest(one), ops.digest(two))


class JsonTest(unittest.TestCase):
    def operations(self):
        www = put("www.example.com.", TYPE_A, 300, [a("10.0.0.1"), a("10.0.0.2")])
        return [
            ok(ops.make_create_zone(ZONE, SOA_VALUE, 300, [n("ns1.example.com."), n("ns2.example.com.")], 600)),
            ok(ops.make_delete_zone(ZONE)),
            ok(ops.make_delete_zone(ZONE, if_version=7)),
            ok(ops.make_put_rrset(ZONE, www)),
            ok(ops.make_put_rrset(ZONE, put("t.example.com.", TYPE_TXT, 60, [TXT((b"a b", b"\x00\xff"))]), if_version=12)),
            ok(ops.make_put_rrset(ZONE, put("alias.example.com.", TYPE_CNAME, 300, [NameData(n("www.example.com."))]))),
            ok(ops.make_delete_rrset(ZONE, ok(ops.make_delete(n("www.example.com."), TYPE_A)), if_version=3)),
            ok(ops.make_batch(ZONE, [www, ok(ops.make_delete(n("old.example.com."), TYPE_TXT)), put("example.com.", TYPE_MX, 300, [MX(10, n("mail.example.com."))])], if_version=9)),
        ]

    def test_every_kind_round_trips_through_canonical_bytes(self):
        for op in self.operations():
            with self.subTest(op.kind):
                data = ops.encode(op)
                self.assertEqual(canonical.decode_json(data)[1], None)
                self.assertEqual(ops.decode(data), (op, None))
                self.assertEqual(ops.encode(ok(ops.decode(data))), data)

    def test_the_form_is_fixed(self):
        """A frozen example: if these bytes change, logs written before the change stop meaning what they meant."""
        op = ok(ops.make_put_rrset(ZONE, put("www.example.com.", TYPE_A, 300, [a("10.0.0.1")]), if_version=4))
        self.assertEqual(
            ops.encode(op),
            b'{"if_version":4,"kind":"put_rrset","name":"www.example.com.","rdata":["0a000001"],"ttl":300,"type":1,"zone":"example.com."}',
        )
        self.assertEqual(ops.digest(op), "4aaa6def7c772e66de969f438c2db7297b2ea91c6810f07d06ec736cc83a2219")

    def test_a_decoded_operation_is_normalized_even_if_the_input_was_not(self):
        raw = {"kind": "put_rrset", "zone": "example.com.", "name": "www.example.com.", "type": 1, "ttl": 300, "rdata": ["0a000002", "0a000001", "0a000002"]}
        op = ok(ops.from_json(raw))
        self.assertEqual([v.address[3] for v in op.items[0].rdata], [1, 2])

    def test_names_without_the_final_dot_are_taken_as_absolute(self):
        raw = {"kind": "delete_zone", "zone": "example.com"}
        self.assertEqual(ok(ops.from_json(raw)).zone, ZONE)


class RefusalTest(unittest.TestCase):
    def base(self):
        return {"kind": "put_rrset", "zone": "example.com.", "name": "www.example.com.", "type": 1, "ttl": 300, "rdata": ["0a000001"]}

    def test_structural_errors_are_refused(self):
        def change(**kw):
            raw = self.base()
            for k, v in kw.items():
                if v is KeyError:
                    del raw[k]
                else:
                    raw[k] = v
            return raw

        cases = {
            "not an object": [],
            "unknown kind": change(kind="rename"),
            "no kind": change(kind=KeyError),
            "unknown field": change(extra=1),
            "missing ttl": change(ttl=KeyError),
            "missing rdata": change(rdata=KeyError),
            "zone not a string": change(zone=5),
            "bad zone": change(zone="a..b"),
            "type not supported": change(type=12),
            "type is a bool": change(type=True),
            "type is a string": change(type="A"),
            "ttl too big": change(ttl=2**31),
            "ttl negative": change(ttl=-1),
            "ttl is a bool": change(ttl=True),
            "empty rdata list": change(rdata=[]),
            "rdata not a list": change(rdata="0a000001"),
            "too many values": change(rdata=["0a%06x" % i for i in range(65)]),
            "uppercase hex": change(rdata=["0A000001"]),
            "odd hex": change(rdata=["0a00001"]),
            "not hex": change(rdata=["zz"]),
            "wrong length for A": change(rdata=["0a0000"]),
            "if_version negative": change(if_version=-1),
            "if_version bool": change(if_version=True),
            "if_version text": change(if_version="7"),
            "if_version too big": change(if_version=2**63),
        }
        for label, raw in cases.items():
            with self.subTest(label):
                self.assertTrue(bad(ops.from_json(raw)))

    def test_create_zone_and_batch_errors(self):
        soa = ops.to_json(ok(ops.make_create_zone(ZONE, SOA_VALUE, 300, [n("ns1.example.com.")], 300)))
        self.assertTrue(bad(ops.from_json({**soa, "ns": []})))
        self.assertTrue(bad(ops.from_json({**soa, "ns": "ns1.example.com."})))
        self.assertTrue(bad(ops.from_json({**soa, "soa": "00"})))
        self.assertTrue(bad(ops.from_json({**soa, "if_version": 1})))  # a zone that does not exist has no version
        item = {"kind": "delete_rrset", "name": "a.example.com.", "type": 1}
        self.assertTrue(bad(ops.from_json({"kind": "batch", "zone": "example.com.", "items": []})))
        self.assertTrue(bad(ops.from_json({"kind": "batch", "zone": "example.com.", "items": [item] * 101})))
        self.assertTrue(bad(ops.from_json({"kind": "batch", "zone": "example.com.", "items": [{"kind": "create_zone"}]})))
        self.assertTrue(bad(ops.from_json({"kind": "batch", "zone": "example.com.", "items": [item, 5]})))
        self.assertIn("item 1", bad(ops.from_json({"kind": "batch", "zone": "example.com.", "items": [item, {"kind": "delete_rrset"}]})))
        self.assertTrue(ok(ops.from_json({"kind": "batch", "zone": "example.com.", "items": [item] * 100})))

    def test_make_functions_refuse_bad_values(self):
        self.assertTrue(bad(ops.make_put(n("a.example.com."), 12, 300, [NameData(n("x."))])))
        self.assertTrue(bad(ops.make_put(n("a.example.com."), TYPE_A, 300, [A(b"\x01")])))
        self.assertTrue(bad(ops.make_put(n("a.example.com."), TYPE_A, 300, [])))
        self.assertTrue(bad(ops.make_put(n("a.example.com."), TYPE_CNAME, 300, [NameData(n("a.")), NameData(n("b."))])))
        self.assertTrue(bad(ops.make_put("a.example.com.", TYPE_A, 300, [a("1.1.1.1")])))
        self.assertTrue(bad(ops.make_create_zone(ZONE, SOA_VALUE, 300, [], 300)))
        self.assertTrue(bad(ops.make_create_zone(ZONE, "soa", 300, [n("ns.")], 300)))
        self.assertTrue(bad(ops.make_batch(ZONE, [])))
        self.assertTrue(bad(ops.make_batch(ZONE, ["x"])))

    def test_random_damage_never_raises(self):
        rng = random.Random(7)
        seeds = [ops.to_json(op) for op in JsonTest().operations()]
        junk = [None, 0, -1, 2**70, True, "", "zz", "0a", [], {}, [1], {"a": 1}, "example.com.", 1.5]
        for _ in range(4000):
            raw = canonical.decode_json(canonical.encode_json(rng.choice(seeds))[0])[0]
            node = raw
            for _ in range(rng.randrange(1, 4)):
                if isinstance(node, dict) and node:
                    key = rng.choice(sorted(node))
                    if rng.random() < 0.3:
                        del node[key]
                        break
                    if isinstance(node[key], (dict, list)) and node[key] and rng.random() < 0.6:
                        node = node[key]
                        if isinstance(node, list):
                            node = node[rng.randrange(len(node))] if isinstance(node[rng.randrange(len(node))], (dict, list)) else node
                        continue
                    node[key] = rng.choice(junk)
                    break
                break
            value, error = ops.from_json(raw)
            self.assertTrue((value is None) != (error is None))


if __name__ == "__main__":
    unittest.main()
