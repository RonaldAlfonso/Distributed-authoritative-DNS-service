import unittest

from p18.core.codec import A, AAAA, MX, SOA, TXT, NameData
from p18.core.codec import TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from p18.core import masterfile
from p18.core.masterfile import format_zone, load_zone
from p18.core.names import parse_name


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


HEAD = """\
$ORIGIN example.com.
$TTL 300
@   IN SOA ns1 admin ( 2024010101 ; serial
                       1h 10m 1d 5m )
    IN NS ns1
"""


def load(text, **kw):
    zone, error = load_zone(text, **kw)
    assert error is None, error
    return zone


def fail(text, **kw):
    zone, error = load_zone(text, **kw)
    assert zone is None and error is not None, "expected an error"
    return error


class LoadTest(unittest.TestCase):
    def test_soa_over_several_lines_with_comments_and_units(self):
        zone = load(HEAD)
        self.assertEqual(zone.apex, n("example.com."))
        soa = zone.soa.rdata[0]
        self.assertEqual(soa, SOA(n("ns1.example.com."), n("admin.example.com."), 2024010101, 3600, 600, 86400, 300))
        self.assertEqual(zone.soa.ttl, 300)
        self.assertEqual(zone.version, 0)

    def test_relative_names_at_sign_and_blank_owner(self):
        zone = load(HEAD + """\
www        A     192.0.2.1
           A     192.0.2.2
           AAAA  2001:db8::1
alias      CNAME www
@          MX    10 mail
mail.example.com. A 192.0.2.9
""")
        www = zone.rrset(n("www.example.com."), TYPE_A)
        self.assertEqual(www.rdata, (A(bytes([192, 0, 2, 1])), A(bytes([192, 0, 2, 2]))))
        self.assertEqual(zone.rrset(n("www.example.com."), TYPE_AAAA).rdata[0].address[:2], b"\x20\x01")
        self.assertEqual(zone.rrset(n("alias.example.com."), TYPE_CNAME).rdata, (NameData(n("www.example.com.")),))
        self.assertEqual(zone.rrset(n("example.com."), TYPE_MX).rdata, (MX(10, n("mail.example.com.")),))
        self.assertIsNotNone(zone.rrset(n("mail.example.com."), TYPE_A))

    def test_origin_directive_changes_the_origin(self):
        zone = load(HEAD + "$ORIGIN sub.example.com.\nhost A 192.0.2.5\n$ORIGIN example.com.\nbox A 192.0.2.6\n")
        self.assertIsNotNone(zone.rrset(n("host.sub.example.com."), TYPE_A))
        self.assertIsNotNone(zone.rrset(n("box.example.com."), TYPE_A))

    def test_origin_argument_and_apex_from_the_soa(self):
        text = "@ 300 IN SOA ns1 admin 1 1 1 1 1\n@ 300 IN NS ns1\nwww 300 IN A 192.0.2.1\n"
        zone = load(text, origin="example.net.", version=12)
        self.assertEqual(zone.apex, n("example.net."))
        self.assertEqual(zone.version, 12)
        self.assertIsNotNone(zone.rrset(n("www.example.net."), TYPE_A))

    def test_ttl_and_class_in_either_order_and_units(self):
        zone = load(HEAD + "a 1h IN A 192.0.2.1\nb IN 2d A 192.0.2.2\nc 1w1d A 192.0.2.3\nd 0 A 192.0.2.4\ne IN A 192.0.2.5\n")
        ttl = lambda name: zone.rrset(n(name + ".example.com."), TYPE_A).ttl
        self.assertEqual([ttl("a"), ttl("b"), ttl("c"), ttl("d"), ttl("e")], [3600, 172800, 691200, 0, 300])

    def test_omitted_ttl_uses_the_last_one_when_there_is_no_ttl_directive(self):
        text = "$ORIGIN example.com.\n@ 600 IN SOA ns1 admin 1 1 1 1 1\n@ IN NS ns1\nwww A 192.0.2.1\n"
        zone = load(text)
        self.assertEqual(zone.rrset(n("www.example.com."), TYPE_A).ttl, 600)

    def test_txt_strings_quotes_escapes_and_comment_characters(self):
        zone = load(HEAD + r'''t1 TXT "v=spf1 -all" "second ; not a comment"
t2 TXT bare
t3 TXT "say \"hi\" \\ done" "tab\009end" ""
t4 TXT "(not a paren)"
''')
        strings = lambda name: zone.rrset(n(name + ".example.com."), TYPE_TXT).rdata[0].strings
        self.assertEqual(strings("t1"), (b"v=spf1 -all", b"second ; not a comment"))
        self.assertEqual(strings("t2"), (b"bare",))
        self.assertEqual(strings("t3"), (b'say "hi" \\ done', b"tab\tend", b""))
        self.assertEqual(strings("t4"), (b"(not a paren)",))

    def test_case_is_kept_and_lookup_ignores_it(self):
        zone = load(HEAD + "WwW A 192.0.2.1\n")
        found = zone.rrset(n("www.example.com."), TYPE_A)
        self.assertEqual(found.name.to_text(), "WwW.example.com.")

    def test_duplicate_values_merge_and_types_share_an_owner(self):
        zone = load(HEAD + "www A 192.0.2.1\nwww A 192.0.2.1\nwww TXT hello\n")
        self.assertEqual(len(zone.rrset(n("www.example.com."), TYPE_A).rdata), 1)
        self.assertEqual(sorted(zone.rrsets_at(n("www.example.com."))), [TYPE_A, TYPE_TXT])

    def test_lower_case_keywords_blank_lines_and_crlf(self):
        text = HEAD.replace("\n", "\r\n") + "\r\n\r\nwww in a 192.0.2.1\r\n"
        zone = load(text)
        self.assertIsNotNone(zone.rrset(n("www.example.com."), TYPE_A))

    def test_escaped_names(self):
        zone = load(HEAD + "a\\.b A 192.0.2.1\nsp\\032ace A 192.0.2.2\n")
        self.assertEqual(zone.rrset(n("a\\.b.example.com."), TYPE_A).name.labels[0], b"a.b")
        self.assertEqual(zone.rrset(n("sp\\032ace.example.com."), TYPE_A).name.labels[0], b"sp ace")

    def test_empty_non_terminal_from_a_deep_name(self):
        zone = load(HEAD + "a.b.c A 192.0.2.1\n")
        self.assertTrue(zone.name_exists(n("b.c.example.com.")))

    def test_round_trip_through_format_zone(self):
        zone = load(HEAD + """\
www A 192.0.2.1
www A 192.0.2.2
v6 300 AAAA 2001:db8::1
alias CNAME www
@ MX 10 mail
@ MX 20 mail2.example.net.
t TXT "a b" "quote\\" and \\\\ and \\010 newline"
Mixed.Case 60 A 192.0.2.7
""")
        again = load(format_zone(zone), version=zone.version)
        self.assertEqual(again.apex, zone.apex)
        self.assertEqual(again.record_count, zone.record_count)
        for rs in zone.rrsets():
            twin = again.rrset(rs.name, rs.rtype)
            self.assertEqual((twin.ttl, twin.rdata), (rs.ttl, rs.rdata))
            self.assertEqual(twin.name.to_text(), rs.name.to_text())
        self.assertEqual(format_zone(again), format_zone(zone))

    def test_the_text_does_not_depend_on_the_order_the_zone_was_built_in(self):
        """Two replicas that hold the same version may have reached it by a different path (the log or a snapshot): they must give the same text."""
        lines = ["www A 192.0.2.1", "b.www AAAA 2001:db8::1", "mail A 192.0.2.9", "www TXT \"x\"", "alias CNAME www", "a.b.c A 192.0.2.3"]
        forward = load(HEAD + "\n".join(lines) + "\n")
        backward = load(HEAD + "\n".join(reversed(lines)) + "\n")
        self.assertEqual(format_zone(forward), format_zone(backward))
        self.assertEqual(format_zone(forward).splitlines()[1].split()[3], "SOA")

    def test_format_puts_the_soa_first(self):
        zone = load(HEAD + "www A 192.0.2.1\n")
        lines = format_zone(zone).splitlines()
        self.assertEqual(lines[0], "$ORIGIN example.com.")
        self.assertIn(" SOA ", lines[1])


class RejectTest(unittest.TestCase):
    def check(self, text, code, line=None, **kw):
        error = fail(text, **kw)
        self.assertEqual(error.code, code, str(error))
        if line is not None:
            self.assertIn("line %d" % line, error.detail)
        return error

    def test_zone_rules_from_r1_5(self):
        self.check(HEAD + "www CNAME other\nwww A 192.0.2.1\n", "cname_conflict")
        self.check(HEAD + "@ CNAME other\n", "apex_cname")
        self.check(HEAD + "sub NS ns.sub\n", "ns_below_apex")
        self.check(HEAD + "*.wild A 192.0.2.1\n", "wildcard_name")
        self.check(HEAD + "a.other.org. A 192.0.2.1\n", "name_outside_zone")
        self.check("$ORIGIN example.com.\n$TTL 60\n@ NS ns1\n", "soa_invalid")
        self.check("$ORIGIN example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n", "last_apex_ns")
        self.check(HEAD + "other.example.com. SOA ns1 admin 1 1 1 1 1\n", "soa_invalid")

    def test_records_of_one_set_must_share_a_ttl(self):
        error = self.check(HEAD + "www 60 A 192.0.2.1\nwww 120 A 192.0.2.2\n", "ttl_mismatch", line=6)
        self.assertIn("line 6 gave 60", error.detail)

    def test_ttl_problems(self):
        self.check("$ORIGIN example.com.\n@ SOA ns1 admin 1 1 1 1 1\n", "missing_ttl", line=2)
        self.check(HEAD + "www 2147483648 A 192.0.2.1\n", "invalid_ttl", line=6)
        self.check("$TTL 2147483648\n", "invalid_ttl", line=1)

    def test_unsupported_content(self):
        self.check(HEAD + "x PTR y\n", "invalid_rdata", line=6)
        self.check(HEAD + "x LOC 1 2 3\n", "invalid_rdata", line=6)
        self.check(HEAD + "x CH A 192.0.2.1\n", "invalid_rdata", line=6)
        self.check(HEAD + "$INCLUDE other.zone\n", "parse_error", line=6)
        self.check(HEAD + "$GENERATE 1-3 h$ A 192.0.2.$\n", "parse_error", line=6)

    def test_bad_syntax_carries_the_line_number(self):
        cases = [
            ("x A 192.0.2.256\n", "bad IPv4"),
            ("x A 192.0.2\n", "bad IPv4"),
            ("x A 192.0.2.01x\n", "bad IPv4"),
            ("x AAAA 2001:db8::g\n", "bad IPv6"),
            ("x AAAA fe80::1%eth0\n", "bad IPv6"),
            ("x A\n", "needs 1 fields"),
            ("x MX ten mail\n", "bad MX preference"),
            ("x MX 70000 mail\n", "bad MX preference"),
            ("x TXT\n", "at least one string"),
            ('x TXT "open\n', "unterminated"),
            ("x TXT bad\\9\n", "bad \\DDD"),
            ("x (A 192.0.2.1\n", "unclosed"),
            ("x A 192.0.2.1 )\n", "unmatched"),
            ("x\n", "without a type"),
            ("x 60\n", "without a type"),
            ("$TTL\n", "$TTL needs"),
            ("$ORIGIN\n", "$ORIGIN needs"),
            ("x A 192.0.2.1 extra\n", "needs 1 fields"),
        ]
        for tail, expected in cases:
            with self.subTest(tail):
                text = HEAD + tail
                error = self.check(text, "parse_error")
                self.assertIn("line 6", error.detail)
                self.assertIn(expected, error.detail)

    def test_owner_and_origin_problems(self):
        self.check("  A 192.0.2.1\n", "parse_error", line=1)
        self.check("@ 60 SOA ns1 admin 1 1 1 1 1\n", "no_origin", line=1)
        self.check("www 60 A 192.0.2.1\n", "no_origin", line=1)
        self.check(HEAD, "parse_error", origin="bad..name")
        long_label = "a" * 64
        self.check(HEAD + long_label + " A 192.0.2.1\n", "parse_error", line=6)

    def test_empty_and_comment_only_text(self):
        self.check("", "soa_invalid")
        self.check("; nothing here\n\n   \n", "soa_invalid")

    def test_a_failure_returns_no_zone(self):
        zone, error = load_zone(HEAD + "x PTR y\n")
        self.assertIsNone(zone)
        self.assertIsNotNone(error)


class TextFormHelpersTest(unittest.TestCase):
    """The pieces the administrative interface uses to read and write one name or one value as text."""

    ORIGIN = n("example.com.")

    def rdata(self, rtype, text):
        value, error = masterfile.parse_rdata_text(rtype, text, self.ORIGIN)
        self.assertIsNone(error, text)
        return value

    def test_types_by_mnemonic_in_any_case(self):
        self.assertEqual([masterfile.type_number(m) for m in ("A", "aaaa", "Ns", "CNAME", "soa", "MX", "txt")], [1, 28, 2, 5, 6, 15, 16])
        self.assertEqual([masterfile.type_name(t) for t in (1, 28, 2, 5, 6, 15, 16)], ["A", "AAAA", "NS", "CNAME", "SOA", "MX", "TXT"])
        for bad in ("PTR", "", "ANY", 5, None):
            self.assertIsNone(masterfile.type_number(bad))
        self.assertIsNone(masterfile.type_name(12))

    def test_times(self):
        self.assertEqual([masterfile.parse_time(v) for v in (0, 300, "300", "1h", "1h30m", "1w")], [0, 300, 300, 3600, 5400, 604800])
        for bad in (-1, True, False, 1.5, "soon", "", None, [], "1x"):
            self.assertIsNone(masterfile.parse_time(bad), bad)

    def test_names_relative_to_the_origin(self):
        for text, expected in (("www", "www.example.com."), ("@", "example.com."), ("a.b.org.", "a.b.org."), (".", "."), ("a\\.b", "a\\.b.example.com.")):
            name, error = masterfile.parse_name_text(text, self.ORIGIN)
            self.assertIsNone(error, text)
            self.assertEqual(name.to_text(), expected)
        for bad in ("a..b", "", 5, None):
            self.assertIsNotNone(masterfile.parse_name_text(bad, self.ORIGIN)[1], bad)
        self.assertIsNotNone(masterfile.parse_name_text("www", None)[1])  # a relative name needs an origin

    def test_rdata_as_text_round_trips_with_format_rdata(self):
        cases = {1: ["192.0.2.1"], 28: ["2001:db8::1", "::1"], 2: ["ns1.example.com."], 5: ["www.example.com."], 15: ["10 mail.example.com."],
                 16: ['"hello"', '"a b" "c;d" "e\\"f"'], 6: ["ns1.example.com. h.example.com. 1 3600 600 86400 120"]}
        for rtype, texts in cases.items():
            for text in texts:
                with self.subTest(rtype=rtype, text=text):
                    value = self.rdata(rtype, text)
                    again = masterfile.format_rdata(rtype, value)
                    self.assertEqual(self.rdata(rtype, again), value)

    def test_ipv4_mapped_addresses_are_written_in_dotted_form_on_every_python(self):
        """RFC 5952 section 5. Python patch releases before 2025 wrote ::ffff:102:304; the text must not depend on the release."""
        self.assertEqual(masterfile.format_rdata(28, self.rdata(28, "::ffff:1.2.3.4")), "::ffff:1.2.3.4")
        self.assertEqual(masterfile.format_rdata(28, self.rdata(28, "::ffff:c000:201")), "::ffff:192.0.2.1")
        self.assertEqual(masterfile.format_rdata(28, self.rdata(28, "::1.2.3.4")), "::102:304")

    def test_relative_names_inside_rdata_use_the_origin(self):
        self.assertEqual(masterfile.format_rdata(15, self.rdata(15, "10 mail")), "10 mail.example.com.")
        self.assertEqual(masterfile.format_rdata(2, self.rdata(2, "ns1")), "ns1.example.com.")

    def test_rdata_that_is_not_one_value_is_refused(self):
        for rtype, bad in ((1, "10.0.0"), (1, "10.0.0.1 10.0.0.2"), (1, ""), (1, "10.0.0.1\n10.0.0.2"), (15, "x mail"), (16, ""), (28, "fe80::1%eth0"), (6, "ns1 h 1"), (1, 5)):
            with self.subTest(rtype=rtype, text=bad):
                value, error = masterfile.parse_rdata_text(rtype, bad, self.ORIGIN)
                self.assertIsNone(value)
                self.assertTrue(error)


if __name__ == "__main__":
    unittest.main()


class NameTextRoundTripTest(unittest.TestCase):
    """The text of a name is what the interface and the zone files carry, so reading it back must give the same name. The characters that mean
    something in a master file (; ( ) " @ $) used to be written as they were, and about half of the names that held one could not be read back."""

    def test_names_with_special_characters_round_trip_through_the_text_of_rdata(self):
        import random

        from p18.core.codec import MX, NameData, TYPE_CNAME, TYPE_MX
        from p18.core.masterfile import format_rdata, parse_rdata_text
        from p18.core.names import make_name

        rng = random.Random(5)
        origin = parse_name("example.test.")[0]
        alphabet = b'ab;()"@$\\. \t\x00\x7f\xffAZ*-_'
        checked = 0
        for _ in range(3000):
            labels = [bytes(rng.choice(alphabet) for _ in range(rng.randint(1, 5))) for _ in range(rng.randint(1, 3))]
            name, error = make_name(labels)
            if error:
                continue
            for rtype, rdata in ((TYPE_CNAME, NameData(name)), (TYPE_MX, MX(5, name))):
                text = format_rdata(rtype, rdata)
                back, problem = parse_rdata_text(rtype, text, origin)
                self.assertIsNone(problem, text)
                self.assertEqual(back, rdata, text)
                checked += 1
        self.assertGreater(checked, 4000)

    def test_a_zone_with_such_a_name_is_written_and_read_back(self):
        from p18.core.masterfile import format_zone, load_zone

        text = r"""$ORIGIN example.test.
$TTL 60
@ SOA ns1 admin 1 1 1 1 1
@ NS ns1
ns1 A 192.0.2.1
weird\;one CNAME target\(x\)
target\(x\) A 192.0.2.2
"""
        zone, error = load_zone(text)
        self.assertIsNone(error)
        again, error = load_zone(format_zone(zone))
        self.assertIsNone(error)
        self.assertEqual(again.digest_sum, zone.digest_sum)
