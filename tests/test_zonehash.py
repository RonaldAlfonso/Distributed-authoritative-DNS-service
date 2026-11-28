import hashlib
import itertools
import random
import unittest

from p18.core.codec import A, MX, SOA, TXT, NameData, TYPE_A, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.dnscanon import name_order_key
from p18.core.names import parse_name
from p18.core.zone import MAX_RRSET_RDATA_OCTETS, make_rrset, make_zone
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

        def digest(owner, rtype, ttl, values):
            data = b"P18-RS1" + owner + rtype.to_bytes(2, "big") + (1).to_bytes(2, "big") + ttl.to_bytes(4, "big") + len(values).to_bytes(4, "big")
            for v in sorted(values):
                data += len(v).to_bytes(4, "big") + v
            return int.from_bytes(hashlib.sha256(data).digest(), "big")

        total = digest(apex, 2, 300, [ns1]) + digest(apex, 6, 300, [soa_rdata]) + digest(www, 1, 60, [bytes([10, 0, 0, 1]), bytes([10, 0, 0, 2])])
        expected = b"P18-ZH2" + apex + (3).to_bytes(4, "big") + (total % 2**256).to_bytes(32, "big")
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


class IncrementalHashTest(unittest.TestCase):
    """The zone keeps the sum of the digests of its record sets. After any sequence of changes it must be the sum that a zone
    built from scratch from the same sets has, or two nodes that got there by different paths would see a divergence."""

    def from_scratch(self, z):
        rebuilt, error = make_zone(z.apex, z.rrsets(), z.version)
        self.assertIsNone(error)
        return rebuilt

    def test_a_change_gives_the_hash_of_a_zone_built_from_scratch(self):
        z = zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.1")))
        z2, error = z.with_rrset(rs("www.example.com.", TYPE_A, 60, a("10.0.0.9")))
        self.assertIsNone(error)
        self.assertEqual(zone_hash(z2), zone_hash(self.from_scratch(z2)))
        self.assertNotEqual(zone_hash(z2), zone_hash(z))

    def test_random_sequences_of_puts_and_deletes_agree_with_a_full_rebuild(self):
        rng = random.Random(11)
        for round_ in range(40):
            z = zone()
            for step in range(rng.randrange(5, 40)):
                name = n("h%d.example.com." % rng.randrange(6))
                if rng.random() < 0.7:
                    rtype = rng.choice([TYPE_A, TYPE_TXT])
                    data = a("10.0.%d.%d" % (rng.randrange(3), rng.randrange(3))) if rtype == TYPE_A else TXT((bytes([97 + rng.randrange(3)]),))
                    new, error = z.with_rrset(rs(name.to_text(), rtype, rng.choice([30, 60]), data))
                else:
                    types = list(z.rrsets_at(name))
                    new, error = z.without_rrset(name, rng.choice(types)) if types else (None, "none")
                if error is None:
                    z = new
                self.assertEqual(zone_hash(z), zone_hash(self.from_scratch(z)), "round %d step %d" % (round_, step))
                self.assertEqual(z.rrset_count, len(z.rrsets()))

    def test_putting_the_same_set_again_leaves_the_hash_alone(self):
        z = zone(rs("www.example.com.", TYPE_A, 60, a("10.0.0.1")))
        z2, _ = z.with_rrset(rs("www.example.com.", TYPE_A, 60, a("10.0.0.1")))
        self.assertEqual(zone_hash(z), zone_hash(z2))

    def test_a_change_does_not_visit_the_rest_of_the_zone(self):
        """The cost of a change must not grow with the zone: the old code hashed every record set again."""
        import time

        z = zone(*[rs("h%d.example.com." % i, TYPE_A, 60, a("10.0.%d.%d" % (i // 250, i % 250))) for i in range(5000)])
        started = time.perf_counter()
        for i in range(200):
            z, error = z.with_rrset(rs("h%d.example.com." % (i % 50), TYPE_A, 61 + i, a("10.9.0.1")))
            self.assertIsNone(error)
            zone_hash(z)
        per_change = (time.perf_counter() - started) / 200
        self.assertLess(per_change, 0.01, "a change on a zone of 5000 sets took %.1f ms" % (per_change * 1000))


class NamesAboveTest(unittest.TestCase):
    def test_empty_non_terminals_follow_the_changes(self):
        z = zone()
        self.assertFalse(z.name_exists(n("b.example.com.")))  # builds the set
        z, _ = z.with_rrset(rs("host.b.example.com.", TYPE_A, 60, a("10.0.0.1")))
        self.assertTrue(z.name_exists(n("b.example.com.")))  # added with the owner below it, without building the set again
        z, _ = z.with_rrset(rs("c.d.example.com.", TYPE_A, 60, a("10.0.0.2")))
        self.assertTrue(z.name_exists(n("d.example.com.")))
        z, _ = z.without_rrset(n("host.b.example.com."), TYPE_A)
        self.assertFalse(z.name_exists(n("b.example.com.")))
        self.assertTrue(z.name_exists(n("d.example.com.")))


class SizeLimitTest(unittest.TestCase):
    def test_a_record_set_that_nothing_downstream_could_carry_is_refused(self):
        """257 strings of 255 octets are 65 792 octets of rdata: more than a record can hold on the wire (16-bit RDLENGTH), and the
        old hash overflowed on it. It must be refused when it is applied, the same on every node."""
        big = TXT(tuple(b"x" * 255 for _ in range(257)))
        value, error = make_rrset(n("t.example.com."), TYPE_TXT, 60, [big])
        self.assertIsNone(value)
        self.assertEqual(error.code, "limit_exceeded")

    def test_the_largest_accepted_set_can_be_hashed_and_encoded(self):
        strings = tuple(b"y" * 255 for _ in range(MAX_RRSET_RDATA_OCTETS // 256))  # 256 octets each with its length byte
        value, error = make_rrset(n("t.example.com."), TYPE_TXT, 60, [TXT(strings)])
        self.assertIsNone(error)
        z = zone(value)
        self.assertEqual(len(zone_hash(z)), 32)


if __name__ == "__main__":
    unittest.main()
