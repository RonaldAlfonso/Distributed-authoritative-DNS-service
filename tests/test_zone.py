import unittest

from p18.core.codec import A, AAAA, MX, SOA, TXT, CLASS_IN, Header, Message, NameData, Question, decode_message, encode_message
from p18.core.codec import TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core.names import parse_name
from p18.core.zone import MAX_RECORDS_PER_ZONE, MAX_VALUES_PER_RRSET, RRset, make_rrset, make_zone


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


APEX = n("example.com.")


def rrset(owner, rtype, rdata, ttl=300):
    value, error = make_rrset(n(owner), rtype, ttl, rdata)
    assert error is None, error
    return value


def soa():
    return rrset("example.com.", TYPE_SOA, [SOA(n("ns1.example.com."), n("admin.example.com."), 1, 3600, 600, 86400, 300)])


def ns():
    return rrset("example.com.", TYPE_NS, [NameData(n("ns1.example.com."))])


def base(*extra):
    zone, error = make_zone(APEX, [soa(), ns(), *extra], version=7)
    assert error is None, error
    return zone


def code(result):
    value, error = result
    assert value is None and error is not None, "expected an error"
    return error.code


class MakeRRsetTest(unittest.TestCase):
    def test_duplicates_are_dropped_and_first_spelling_wins(self):
        rs = rrset("example.com.", TYPE_NS, [NameData(n("NS1.example.com.")), NameData(n("ns1.EXAMPLE.com.")), NameData(n("ns2.example.com."))])
        self.assertEqual(len(rs.rdata), 2)
        self.assertEqual(rs.rdata[0].name.to_text(), "NS1.example.com.")

    def test_records_become_codec_records(self):
        rs = rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04"), A(b"\x01\x02\x03\x05")], ttl=60)
        records = rs.records()
        self.assertEqual([r.rdata for r in records], list(rs.rdata))
        self.assertTrue(all(r.ttl == 60 and r.rclass == CLASS_IN and r.rtype == TYPE_A for r in records))

    def test_records_survive_an_encode_and_decode_through_the_codec(self):
        rs = rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04"), A(b"\x01\x02\x03\x05")], ttl=60)
        wire, error = encode_message(Message(Header(id=9, qr=True, aa=True), (Question(rs.name, TYPE_A),), rs.records()))
        self.assertIsNone(error)
        decoded, error = decode_message(wire)
        self.assertIsNone(error)
        self.assertEqual(decoded.answers, rs.records())

    def test_invalid_values(self):
        name = n("www.example.com.")
        cases = {
            "A with 3 octets": (TYPE_A, 300, [A(b"\x01\x02\x03")], "invalid_rdata"),
            "AAAA with 4 octets": (TYPE_AAAA, 300, [AAAA(b"\x01\x02\x03\x04")], "invalid_rdata"),
            "wrong rdata class": (TYPE_A, 300, [TXT((b"x",))], "invalid_rdata"),
            "TXT string too long": (TYPE_TXT, 300, [TXT((b"x" * 256,))], "invalid_rdata"),
            "TXT without strings": (TYPE_TXT, 300, [TXT(())], "invalid_rdata"),
            "MX preference too big": (TYPE_MX, 300, [MX(70000, n("mail.example.com."))], "invalid_rdata"),
            "unsupported type PTR": (12, 300, [NameData(n("x.example.com."))], "invalid_rdata"),
            "empty set": (TYPE_A, 300, [], "invalid_rdata"),
            "TTL above 2^31-1": (TYPE_A, 2**31, [A(b"\x01\x02\x03\x04")], "invalid_ttl"),
            "negative TTL": (TYPE_A, -1, [A(b"\x01\x02\x03\x04")], "invalid_ttl"),
            "two SOA values": (TYPE_SOA, 300, [SOA(n("a.example.com."), n("b.example.com."), 1, 1, 1, 1, 1), SOA(n("c.example.com."), n("d.example.com."), 2, 1, 1, 1, 1)], "soa_invalid"),
            "two CNAME values": (TYPE_CNAME, 300, [NameData(n("a.example.com.")), NameData(n("b.example.com."))], "cname_conflict"),
            "too many values": (TYPE_A, 300, [A(bytes([10, 0, i // 256, i % 256])) for i in range(MAX_VALUES_PER_RRSET + 1)], "limit_exceeded"),
        }
        for label, (rtype, ttl, rdata, expected) in cases.items():
            with self.subTest(label):
                self.assertEqual(code(make_rrset(name, rtype, ttl, rdata)), expected)

    def test_ttl_zero_and_maximum_are_valid(self):
        for ttl in (0, 2**31 - 1):
            value, error = make_rrset(n("a.example.com."), TYPE_A, ttl, [A(b"\x01\x01\x01\x01")])
            self.assertIsNone(error)
            self.assertEqual(value.ttl, ttl)


class MakeZoneTest(unittest.TestCase):
    def test_minimal_zone(self):
        zone = base()
        self.assertEqual(zone.apex, APEX)
        self.assertEqual(zone.version, 7)
        self.assertEqual(zone.record_count, 2)
        self.assertEqual(zone.soa.rdata[0].serial, 1)

    def test_rejections(self):
        www_a = rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")])
        cases = {
            "owner outside the zone": ([soa(), ns(), rrset("other.org.", TYPE_A, [A(b"\x01\x02\x03\x04")])], "name_outside_zone"),
            "sibling of the apex": ([soa(), ns(), rrset("com.", TYPE_A, [A(b"\x01\x02\x03\x04")])], "name_outside_zone"),
            "wildcard owner": ([soa(), ns(), rrset("*.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")])], "wildcard_name"),
            "wildcard deeper": ([soa(), ns(), rrset("a.*.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")])], "wildcard_name"),
            "NS below the apex": ([soa(), ns(), rrset("sub.example.com.", TYPE_NS, [NameData(n("ns.sub.example.com."))])], "ns_below_apex"),
            "CNAME with other data": ([soa(), ns(), www_a, rrset("www.example.com.", TYPE_CNAME, [NameData(n("a.example.com."))])], "cname_conflict"),
            "CNAME at the apex": ([soa(), ns(), rrset("example.com.", TYPE_CNAME, [NameData(n("a.example.com."))])], "apex_cname"),
            "no SOA": ([ns(), www_a], "soa_invalid"),
            "no NS at the apex": ([soa(), www_a], "last_apex_ns"),
            "same set twice": ([soa(), ns(), www_a, www_a], "duplicate_rrset"),
            "SOA with two values (set built by hand)": (
                [RRset(APEX, TYPE_SOA, 300, (SOA(n("a.example.com."), n("b.example.com."), 1, 1, 1, 1, 1), SOA(n("c.example.com."), n("d.example.com."), 2, 1, 1, 1, 1))), ns()],
                "soa_invalid",
            ),
        }
        for label, (rrsets, expected) in cases.items():
            with self.subTest(label):
                self.assertEqual(code(make_zone(APEX, rrsets)), expected)

    def test_names_compare_without_regard_to_case_in_rules(self):
        shouting = rrset("WWW.EXAMPLE.COM.", TYPE_A, [A(b"\x01\x02\x03\x04")])
        zone = base(shouting)
        self.assertIs(zone.rrset(n("www.example.com."), TYPE_A), shouting)
        self.assertEqual(code(make_zone(APEX, [soa(), ns(), shouting, rrset("www.example.com.", TYPE_CNAME, [NameData(n("x.example.com."))])])), "cname_conflict")

    def test_record_limit(self):
        hosts = [rrset("h%d.example.com." % i, TYPE_A, [A(b"\x01\x02\x03\x04")]) for i in range(MAX_RECORDS_PER_ZONE - 1)]
        zone, error = make_zone(APEX, [soa(), ns(), *hosts[:-1]])  # SOA + NS + 9998 = exactly the limit
        self.assertIsNone(error)
        self.assertEqual(zone.record_count, MAX_RECORDS_PER_ZONE)
        self.assertEqual(code(make_zone(APEX, [soa(), ns(), *hosts])), "limit_exceeded")


class LookupTest(unittest.TestCase):
    def setUp(self):
        self.www = rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")])
        self.deep = rrset("a.b.c.example.com.", TYPE_TXT, [TXT((b"hi",))])
        self.zone = base(self.www, self.deep)

    def test_lookup_ignores_case(self):
        self.assertIs(self.zone.rrset(n("WwW.Example.COM."), TYPE_A), self.www)
        self.assertIsNone(self.zone.rrset(n("www.example.com."), TYPE_AAAA))
        self.assertEqual(list(self.zone.rrsets_at(n("WWW.example.com."))), [TYPE_A])
        self.assertEqual(len(self.zone.rrsets_at(n("none.example.com."))), 0)

    def test_name_exists_includes_empty_non_terminals(self):
        for text in ("example.com.", "www.example.com.", "a.b.c.example.com.", "b.c.example.com.", "c.example.com.", "C.Example.Com."):
            with self.subTest(text):
                self.assertTrue(self.zone.name_exists(n(text)))
        for text in ("nope.example.com.", "x.b.c.example.com.", "com.", "other.org."):
            with self.subTest(text):
                self.assertFalse(self.zone.name_exists(n(text)))

    def test_rrsets_at_is_read_only(self):
        view = self.zone.rrsets_at(n("www.example.com."))
        with self.assertRaises(TypeError):
            view[TYPE_A] = None

    def test_rrsets_lists_everything(self):
        self.assertEqual(len(self.zone.rrsets()), 4)


class ChangeTest(unittest.TestCase):
    def test_with_rrset_adds_and_replaces_without_touching_the_old_value(self):
        old = base()
        added, error = old.with_rrset(rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")]))
        self.assertIsNone(error)
        replaced, error = added.with_rrset(rrset("www.example.com.", TYPE_A, [A(b"\x09\x09\x09\x09")], ttl=60))
        self.assertIsNone(error)
        self.assertEqual(old.record_count, 2)
        self.assertEqual(added.rrset(n("www.example.com."), TYPE_A).rdata, (A(b"\x01\x02\x03\x04"),))
        self.assertEqual(replaced.rrset(n("www.example.com."), TYPE_A).rdata, (A(b"\x09\x09\x09\x09"),))
        self.assertEqual(replaced.rrset(n("www.example.com."), TYPE_A).ttl, 60)
        self.assertEqual(replaced.record_count, 3)

    def test_unchanged_record_sets_are_shared(self):
        old = base(rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")]))
        new, error = old.with_rrset(rrset("mail.example.com.", TYPE_A, [A(b"\x05\x05\x05\x05")]))
        self.assertIsNone(error)
        self.assertIs(new.rrset(n("www.example.com."), TYPE_A), old.rrset(n("www.example.com."), TYPE_A))
        self.assertIs(new.soa, old.soa)

    def test_a_refused_change_leaves_the_zone_as_it_was(self):
        zone = base(rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")]))
        self.assertEqual(code(zone.with_rrset(rrset("www.example.com.", TYPE_CNAME, [NameData(n("x.example.com."))]))), "cname_conflict")
        self.assertEqual(code(zone.with_rrset(rrset("*.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")]))), "wildcard_name")
        self.assertEqual(zone.record_count, 3)

    def test_replacing_the_soa_is_allowed(self):
        new_soa = rrset("example.com.", TYPE_SOA, [SOA(n("ns1.example.com."), n("admin.example.com."), 2, 3600, 600, 86400, 300)])
        zone, error = base().with_rrset(new_soa)
        self.assertIsNone(error)
        self.assertEqual(zone.soa.rdata[0].serial, 2)

    def test_without_rrset(self):
        zone = base(rrset("www.example.com.", TYPE_A, [A(b"\x01\x02\x03\x04")]))
        smaller, error = zone.without_rrset(n("WWW.example.com."), TYPE_A)
        self.assertIsNone(error)
        self.assertIsNone(smaller.rrset(n("www.example.com."), TYPE_A))
        self.assertFalse(smaller.name_exists(n("www.example.com.")))
        self.assertIsNotNone(zone.rrset(n("www.example.com."), TYPE_A))
        self.assertEqual(code(zone.without_rrset(n("none.example.com."), TYPE_A)), "no_such_rrset")

    def test_the_apex_keeps_its_soa_and_an_ns(self):
        zone = base()
        self.assertEqual(code(zone.without_rrset(APEX, TYPE_SOA)), "soa_invalid")
        self.assertEqual(code(zone.without_rrset(APEX, TYPE_NS)), "last_apex_ns")

    def test_with_version_keeps_the_content(self):
        zone = base()
        newer = zone.with_version(8)
        self.assertEqual((zone.version, newer.version), (7, 8))
        self.assertIs(newer.soa, zone.soa)


if __name__ == "__main__":
    unittest.main()
