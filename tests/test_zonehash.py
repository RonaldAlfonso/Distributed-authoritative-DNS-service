import hashlib
import itertools
import random
import unittest

from p18.core.codec import A, MX, SOA, TXT, NameData, TYPE_A, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.dnscanon import name_order_key
from p18.core.names import parse_name
from p18.core.zone import make_rrset, make_zone
from p18.core.zonehash import zone_hash, zone_hash_hex


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


def rs(name, rtype, ttl, *rdata):
    value, error = make_rrset(n(name), rtype, ttl, rdata)
    assert error is None, error
    return value


def a(text):
    return A(bytes(int(p) for p in text.split(".")))


def soa(serial=7, mname="ns1.example.com."):
    return rs("example.com.", TYPE_SOA, 300, SOA(n(mname), n("admin.example.com."), serial, 3600, 600, 86400, 120))


def zone(*extra, serial=7, version=7):
    z, error = make_zone(n("example.com."), [soa(serial), rs("example.com.", TYPE_NS, 300, NameData(n("ns1.example.com."))), *extra], version)
    assert error is None, error
    return z


class ZoneHashTest(unittest.TestCase):
    def test_matches_a_hand_assembled_byte_sequence(self):
        """The expected bytes are written out piece by piece from the specification, not by calling the code under test."""
        z = zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.2"), a("10.0.0.1")))
        apex = bytes.fromhex("076578616d706c6503636f6d00")  # 7 "example" 3 "com" 0
        www = bytes.fromhex("03777777") + apex
        ns1 = bytes.fromhex("036e7331") + apex
        admin = bytes.fromhex("0561646d696e") + apex
        soa_rdata = ns1 + admin + (7).to_bytes(4, "big") + (3600).to_bytes(4, "big") + (600).to_bytes(4, "big") + (86400).to_bytes(4, "big") + (120).to_bytes(4, "big")

        def header(owner, rtype, ttl, count):
            return owner + rtype.to_bytes(2, "big") + (1).to_bytes(2, "big") + ttl.to_bytes(4, "big") + count.to_bytes(2, "big")

        def value(data):
            return len(data).to_bytes(2, "big") + data

        expected = b"P18-ZH1" + apex
        # owner order: example.com. (NS=2, SOA=6), then www.example.com.
        expected += header(apex, 2, 300, 1) + value(ns1)
        expected += header(apex, 6, 300, 1) + value(soa_rdata)
        expected += header(www, 1, 60, 2) + value(bytes([10, 0, 0, 1])) + value(bytes([10, 0, 0, 2]))
        self.assertEqual(zone_hash(z), hashlib.sha256(expected).digest())
        self.assertEqual(zone_hash_hex(z), hashlib.sha256(expected).hexdigest())

    def test_it_does_not_depend_on_the_order_things_were_added(self):
        extras = [rs("www.example.com.", TYPE_A, 60, a("10.0.0.1"), a("10.0.0.2")), rs("t.example.com.", TYPE_TXT, 60, TXT((b"x",))), rs("mx.example.com.", TYPE_MX, 60, MX(10, n("mail.example.com.")))]
        hashes = {zone_hash(zone(*perm)) for perm in itertools.permutations(extras)}
        self.assertEqual(len(hashes), 1)
        flipped = rs("www.example.com.", TYPE_A, 60, a("10.0.0.2"), a("10.0.0.1"))
        self.assertEqual(zone_hash(zone(extras[0])), zone_hash(zone(flipped)))

    def test_the_case_of_names_is_not_part_of_the_hash(self):
        lower = zone(rs("www.example.com.", TYPE_CNAME, 60, NameData(n("target.example.com."))))
        upper = zone(rs("WWW.Example.com.", TYPE_CNAME, 60, NameData(n("TARGET.example.com."))))
        self.assertEqual(zone_hash(lower), zone_hash(upper))

    def test_every_field_that_matters_changes_the_hash(self):
        base = zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.1")))
        variants = {
            "ttl": zone(rs("www.example.com.", TYPE_A, 61, a("10.0.0.1"))),
            "value": zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.2"))),
            "name": zone(rs("www2.example.com.", TYPE_A, 60, a("10.0.0.1"))),
            "extra record": zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.1"), a("10.0.0.2"))),
            "serial": zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.1")), serial=8),
            "soa field": make_zone(n("example.com."), [soa(7, "ns9.example.com."), rs("example.com.", TYPE_NS, 300, NameData(n("ns1.example.com."))), rs("www.example.com.", TYPE_A, 60, a("10.0.0.1"))], 7)[0],
            "missing record": zone(),
        }
        seen = {zone_hash(base)}
        for label, other in variants.items():
            with self.subTest(label):
                h = zone_hash(other)
                self.assertNotIn(h, seen)
                seen.add(h)

    def test_the_version_alone_is_not_hashed(self):
        self.assertEqual(zone_hash(zone(version=7)), zone_hash(zone(version=900)))

    def test_canonical_name_order_is_the_example_of_rfc_4034(self):
        in_order = ["example.", "a.example.", "yljkjljk.a.example.", "Z.a.example.", "zABC.a.EXAMPLE.", "z.example.", "\\001.z.example.", "*.z.example.", "\\200.z.example."]
        shuffled = list(in_order)
        random.Random(1).shuffle(shuffled)
        self.assertEqual(sorted(shuffled, key=lambda t: name_order_key(n(t))), in_order)

    def test_random_zones_are_stable_under_reordering(self):
        rng = random.Random(3)
        for _ in range(200):
            records = [rs("h%d.example.com." % i, TYPE_A, rng.choice([30, 60]), *{a("10.0.%d.%d" % (rng.randrange(4), rng.randrange(4))) for _ in range(rng.randrange(1, 4))}) for i in range(rng.randrange(1, 8))]
            shuffled = list(records)
            rng.shuffle(shuffled)
            self.assertEqual(zone_hash(zone(*records)), zone_hash(zone(*shuffled)))


if __name__ == "__main__":
    unittest.main()
