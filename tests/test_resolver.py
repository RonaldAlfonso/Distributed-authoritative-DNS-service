import random
import unittest

from p18.core.codec import (
    A,
    CLASS_IN,
    MX,
    SOA,
    TXT,
    Header,
    Message,
    NameData,
    Question,
    Raw,
    ResourceRecord,
    ROOT,
    decode_message,
    encode_message,
)
from p18.core.codec import (
    RCODE_FORMERR,
    RCODE_NOERROR,
    RCODE_NOTIMP,
    RCODE_NXDOMAIN,
    RCODE_REFUSED,
    RCODE_SERVFAIL,
    TYPE_A,
    TYPE_AAAA,
    TYPE_CNAME,
    TYPE_MX,
    TYPE_NS,
    TYPE_SOA,
    TYPE_TXT,
)
from p18.core.masterfile import load_zone
from p18.core.names import parse_name
from p18.core.resolver import (
    EDE_INVALID_DATA,
    EDE_NOT_AUTHORITATIVE,
    EDE_NOT_READY,
    EDNS_PAYLOAD,
    MAX_CNAME_CHAIN,
    RCODE_BADVERS,
    TYPE_ANY,
    TYPE_AXFR,
    TYPE_OPT,
    resolve,
)
from p18.core.view import View

NOW = 1000
WINDOW = 30_000


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


EXAMPLE = """\
$ORIGIN example.com.
$TTL 300
@ SOA ns1 admin 7 3600 600 86400 120
@ NS ns1
@ NS ns2.other.net.
@ MX 10 mail
ns1 A 192.0.2.53
mail A 192.0.2.25
mail AAAA 2001:db8::25
www A 192.0.2.1
www A 192.0.2.2
www TXT "hello"
alias CNAME www
alias2 CNAME alias
ext CNAME target.elsewhere.org.
dangling CNAME nothere
a.b.c A 192.0.2.77
loop1 CNAME loop2
loop2 CNAME loop1
other CNAME www.second.org.
Mixed.Case A 192.0.2.9
"""

SECOND = """\
$ORIGIN second.org.
$TTL 60
@ SOA ns1 admin 1 1 1 1 1
@ NS ns1
ns1 A 192.0.2.60
www A 192.0.2.61
"""


def zone(text):
    z, error = load_zone(text)
    assert error is None, error
    return z


def view_of(*texts, state="fresh", divergent=()):
    zones = {z.apex: z for z in (zone(t) for t in texts)}
    kwargs = {
        "fresh": dict(fresh_until=NOW + 1000, last_current=NOW),
        "stale": dict(fresh_until=NOW - 1, last_current=NOW - 500),
        "expired": dict(fresh_until=NOW - 1, last_current=NOW - WINDOW - 1),
        "starting": dict(fresh_until=0, last_current=0, starting=True),
    }[state]
    return View(zones=zones, stale_window_ms=WINDOW, divergent=frozenset(n(d) for d in divergent), **kwargs)


def opt(payload=4096, version=0, do=False, options=b"", name=ROOT):
    return ResourceRecord(name, TYPE_OPT, payload, version << 16 | int(do) << 15, Raw(options))


def query(name, qtype=TYPE_A, qclass=CLASS_IN, rd=True, opcode=0, z=0, additional=(), msg_id=0x1234):
    message = Message(Header(id=msg_id, rd=rd, opcode=opcode, z=z), (Question(n(name), qtype, qclass),), additional=tuple(additional))
    wire, error = encode_message(message)
    assert error is None, error
    return wire


def ask(view, name, qtype=TYPE_A, udp=True, now=NOW, **kw):
    wire = resolve(view, now, query(name, qtype, **kw), udp)
    assert wire is not None
    message, error = decode_message(wire)
    assert error is None, error
    return message


def ede_code(message):
    for record in message.additional:
        if record.rtype == TYPE_OPT:
            data = record.rdata.data
            pos = 0
            while pos < len(data):
                code = int.from_bytes(data[pos:pos + 2], "big")
                length = int.from_bytes(data[pos + 2:pos + 4], "big")
                if code == 15:
                    return int.from_bytes(data[pos + 4:pos + 6], "big")
                pos += 4 + length
    return None


def rdatas(records):
    return [r.rdata for r in records]


class PositiveAnswerTest(unittest.TestCase):
    def setUp(self):
        self.view = view_of(EXAMPLE, SECOND)

    def test_whole_record_set_with_aa_and_copied_rd(self):
        reply = ask(self.view, "www.example.com.", TYPE_A)
        h = reply.header
        self.assertEqual((h.id, h.qr, h.aa, h.rd, h.ra, h.tc, h.rcode, h.opcode), (0x1234, True, True, True, False, False, RCODE_NOERROR, 0))
        self.assertEqual(reply.questions, (Question(n("www.example.com."), TYPE_A, CLASS_IN),))
        self.assertEqual(rdatas(reply.answers), [A(bytes([192, 0, 2, 1])), A(bytes([192, 0, 2, 2]))])
        self.assertTrue(all(r.ttl == 300 for r in reply.answers))
        self.assertEqual(reply.authority, ())
        self.assertEqual(ask(self.view, "www.example.com.", rd=False).header.rd, False)

    def test_names_match_without_case_the_question_keeps_the_query_case_and_the_answer_the_stored_case(self):
        reply = ask(self.view, "WWW.Example.COM.", TYPE_A)
        self.assertEqual(len(reply.answers), 2)
        self.assertEqual(reply.questions[0].name.to_text(), "WWW.Example.COM.")
        self.assertEqual({r.name.to_text() for r in reply.answers}, {"www.example.com."})
        mixed = ask(self.view, "mixed.CASE.example.com.")
        self.assertEqual(mixed.answers[0].rdata, A(bytes([192, 0, 2, 9])))
        self.assertEqual(mixed.answers[0].name.to_text(), "Mixed.Case.example.com.")  # as written in the zone

    def test_other_types(self):
        self.assertEqual(rdatas(ask(self.view, "www.example.com.", TYPE_TXT).answers), [TXT((b"hello",))])
        self.assertEqual(rdatas(ask(self.view, "mail.example.com.", TYPE_AAAA).answers)[0].address[:2], b"\x20\x01")
        soa = ask(self.view, "example.com.", TYPE_SOA).answers[0].rdata
        self.assertEqual((soa.serial, soa.minimum), (7, 120))

    def test_apex_ns_brings_the_addresses_it_hosts(self):
        reply = ask(self.view, "example.com.", TYPE_NS)
        self.assertEqual(len(reply.answers), 2)
        self.assertEqual([(r.name.to_text(), r.rdata) for r in reply.additional], [("ns1.example.com.", A(bytes([192, 0, 2, 53])))])

    def test_mx_brings_a_and_aaaa_of_the_exchange(self):
        reply = ask(self.view, "example.com.", TYPE_MX)
        self.assertEqual(rdatas(reply.answers), [MX(10, n("mail.example.com."))])
        self.assertEqual(sorted(r.rtype for r in reply.additional), [TYPE_A, TYPE_AAAA])

    def test_any_returns_every_record_set(self):
        reply = ask(self.view, "www.example.com.", TYPE_ANY)
        self.assertEqual(sorted(r.rtype for r in reply.answers), [TYPE_A, TYPE_A, TYPE_TXT])

    def test_any_answers_in_the_same_order_whatever_the_order_the_zone_was_built_in(self):
        """Replicas that hold the same version may have built the zone by different paths (the log, a snapshot): their answers must be the same."""
        head = "$ORIGIN example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n"
        one = view_of(head + 'w TXT "x"\nw A 192.0.2.2\nw AAAA 2001:db8::2\n')
        other = view_of(head + 'w AAAA 2001:db8::2\nw A 192.0.2.2\nw TXT "x"\n')
        first, second = ask(one, "w.example.com.", TYPE_ANY), ask(other, "w.example.com.", TYPE_ANY)
        self.assertEqual([r.rtype for r in first.answers], [TYPE_A, TYPE_TXT, TYPE_AAAA])
        self.assertEqual([r.rtype for r in first.answers], [r.rtype for r in second.answers])

    def test_the_nearest_zone_answers(self):
        sub = "$ORIGIN www.example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.99\nx A 192.0.2.100\n"
        view = view_of(EXAMPLE, sub)
        self.assertEqual(ask(view, "x.www.example.com.").answers[0].rdata, A(bytes([192, 0, 2, 100])))
        self.assertEqual(ask(view, "www.example.com.", TYPE_A).answers, ())  # the sub zone owns the name now
        self.assertEqual(ask(view, "mail.example.com.").answers[0].rdata, A(bytes([192, 0, 2, 25])))


class NegativeAnswerTest(unittest.TestCase):
    def setUp(self):
        self.view = view_of(EXAMPLE, SECOND)

    def check_negative(self, reply, rcode):
        self.assertEqual((reply.header.rcode, reply.header.aa), (rcode, True))
        self.assertEqual(reply.answers, ())
        self.assertEqual(len(reply.authority), 1)
        soa = reply.authority[0]
        self.assertEqual((soa.rtype, soa.name.to_text()), (TYPE_SOA, "example.com."))
        self.assertEqual(soa.ttl, 120)  # min(SOA TTL 300, MINIMUM 120)

    def test_nxdomain(self):
        self.check_negative(ask(self.view, "nothing.example.com."), RCODE_NXDOMAIN)
        self.check_negative(ask(self.view, "deep.nothing.example.com."), RCODE_NXDOMAIN)

    def test_nodata(self):
        self.check_negative(ask(self.view, "www.example.com.", TYPE_MX), RCODE_NOERROR)
        self.check_negative(ask(self.view, "ns1.example.com.", TYPE_AAAA), RCODE_NOERROR)

    def test_empty_non_terminal_is_nodata_not_nxdomain(self):
        self.check_negative(ask(self.view, "b.c.example.com.", TYPE_A), RCODE_NOERROR)
        self.check_negative(ask(self.view, "c.example.com.", TYPE_ANY), RCODE_NOERROR)

    def test_soa_ttl_is_the_smaller_one(self):
        view = view_of("$ORIGIN z.test.\n@ 30 SOA ns1 admin 1 1 1 1 900\n@ 30 NS ns1\nns1 30 A 192.0.2.1\n")
        self.assertEqual(ask(view, "nope.z.test.").authority[0].ttl, 30)


class CnameTest(unittest.TestCase):
    def setUp(self):
        self.view = view_of(EXAMPLE, SECOND)

    def test_chain_is_followed_inside_the_zone(self):
        reply = ask(self.view, "alias2.example.com.", TYPE_A)
        self.assertEqual([(r.name.to_text(), r.rtype) for r in reply.answers],
                         [("alias2.example.com.", TYPE_CNAME), ("alias.example.com.", TYPE_CNAME), ("www.example.com.", TYPE_A), ("www.example.com.", TYPE_A)])
        self.assertEqual(reply.header.rcode, RCODE_NOERROR)

    def test_a_query_for_cname_or_any_does_not_follow(self):
        for qtype in (TYPE_CNAME, TYPE_ANY):
            with self.subTest(qtype):
                reply = ask(self.view, "alias.example.com.", qtype)
                self.assertEqual([r.rtype for r in reply.answers], [TYPE_CNAME])

    def test_chain_ending_in_a_missing_name(self):
        reply = ask(self.view, "dangling.example.com.", TYPE_A)
        self.assertEqual(reply.header.rcode, RCODE_NXDOMAIN)
        self.assertEqual([r.rtype for r in reply.answers], [TYPE_CNAME])
        self.assertEqual(reply.authority[0].rtype, TYPE_SOA)

    def test_chain_ending_without_data_of_the_type(self):
        reply = ask(self.view, "alias.example.com.", TYPE_MX)
        self.assertEqual(reply.header.rcode, RCODE_NOERROR)
        self.assertEqual([r.rtype for r in reply.answers], [TYPE_CNAME])
        self.assertEqual(reply.authority[0].rtype, TYPE_SOA)

    def test_target_outside_every_hosted_zone_leaves_the_cname_alone(self):
        reply = ask(self.view, "ext.example.com.", TYPE_A)
        self.assertEqual((reply.header.rcode, reply.header.aa), (RCODE_NOERROR, True))
        self.assertEqual([r.rtype for r in reply.answers], [TYPE_CNAME])
        self.assertEqual(reply.authority, ())

    def test_target_in_another_hosted_zone_is_followed(self):
        reply = ask(self.view, "other.example.com.", TYPE_A)
        self.assertEqual([(r.name.to_text(), r.rtype) for r in reply.answers], [("other.example.com.", TYPE_CNAME), ("www.second.org.", TYPE_A)])

    def test_a_loop_is_servfail(self):
        reply = ask(self.view, "loop1.example.com.", TYPE_A)
        self.assertEqual((reply.header.rcode, reply.header.aa, reply.answers), (RCODE_SERVFAIL, False, ()))

    def test_a_long_chain_is_servfail(self):
        lines = ["$ORIGIN long.test.", "$TTL 60", "@ SOA ns1 admin 1 1 1 1 1", "@ NS ns1", "ns1 A 192.0.2.1"]
        count = MAX_CNAME_CHAIN + 2
        lines += ["c%d CNAME c%d" % (i, i + 1) for i in range(count)] + ["c%d A 192.0.2.2" % count]
        view = view_of("\n".join(lines) + "\n")
        self.assertEqual(ask(view, "c0.long.test.").header.rcode, RCODE_SERVFAIL)
        self.assertEqual(ask(view, "c%d.long.test." % (count - MAX_CNAME_CHAIN + 1)).header.rcode, RCODE_NOERROR)


class OutsideAndMalformedTest(unittest.TestCase):
    def setUp(self):
        self.view = view_of(EXAMPLE)

    def test_outside_every_zone_is_refused(self):
        for name in ("www.other.org.", "com.", "."):
            with self.subTest(name):
                reply = ask(self.view, name)
                self.assertEqual((reply.header.rcode, reply.header.aa, reply.answers), (RCODE_REFUSED, False, ()))

    def test_class_other_than_in_and_transfers_are_refused(self):
        self.assertEqual(ask(self.view, "www.example.com.", qclass=3).header.rcode, RCODE_REFUSED)
        self.assertEqual(ask(self.view, "www.example.com.", qclass=255).header.rcode, RCODE_REFUSED)
        self.assertEqual(ask(self.view, "example.com.", TYPE_AXFR).header.rcode, RCODE_REFUSED)
        self.assertEqual(ask(self.view, "example.com.", 251).header.rcode, RCODE_REFUSED)

    def test_other_opcodes_are_notimp_with_the_question_echoed(self):
        for opcode in (1, 2, 4, 5):
            with self.subTest(opcode):
                reply = ask(self.view, "www.example.com.", opcode=opcode)
                self.assertEqual((reply.header.rcode, reply.header.opcode, reply.header.aa), (RCODE_NOTIMP, opcode, False))
                self.assertEqual(len(reply.questions), 1)

    def test_formerr_for_what_cannot_be_read(self):
        reply, error = decode_message(resolve(self.view, NOW, b"\xab\xcd\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff"))
        self.assertIsNone(error)
        self.assertEqual((reply.header.id, reply.header.rcode, reply.header.qr), (0xABCD, RCODE_FORMERR, True))
        self.assertTrue(reply.header.rd)

    def test_two_questions_or_none_is_formerr(self):
        for questions in ((), (Question(n("a.example.com."), 1), Question(n("b.example.com."), 1))):
            wire, _ = encode_message(Message(Header(id=5), questions))
            reply, _ = decode_message(resolve(self.view, NOW, wire))
            self.assertEqual(reply.header.rcode, RCODE_FORMERR)

    def test_a_response_or_a_short_datagram_gets_no_answer(self):
        wire = query("www.example.com.")
        self.assertIsNone(resolve(self.view, NOW, bytes([wire[0], wire[1], wire[2] | 0x80]) + wire[3:]))
        self.assertIsNone(resolve(self.view, NOW, b""))
        self.assertIsNone(resolve(self.view, NOW, b"\x00" * 11))

    def test_ad_cd_and_z_bits_are_accepted_and_cleared(self):
        for z in range(8):
            reply = ask(self.view, "www.example.com.", z=z)
            self.assertEqual((reply.header.rcode, reply.header.z), (RCODE_NOERROR, 0))

    def test_a_question_of_type_opt_is_formerr(self):
        self.assertEqual(ask(self.view, "example.com.", TYPE_OPT).header.rcode, RCODE_FORMERR)

    def test_resolve_never_raises(self):
        rng = random.Random(18)
        valid = query("www.example.com.", additional=[opt(options=b"\x00\x0a\x00\x02ab")])
        views = [view_of(EXAMPLE, state=state) for state in ("fresh", "expired", "starting")]
        for _ in range(3000):
            if rng.random() < 0.5:
                data = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 80)))
            else:
                data = bytearray(valid)
                for _ in range(rng.randrange(1, 6)):
                    data[rng.randrange(len(data))] = rng.randrange(256)
                data = bytes(data[:rng.randrange(len(data) - 3, len(data) + 1)])
            for view in views:
                reply = resolve(view, NOW, data, udp=rng.random() < 0.5)
                if reply is not None:
                    message, error = decode_message(reply)
                    self.assertIsNone(error)
                    self.assertTrue(message.header.qr)


class EdnsTest(unittest.TestCase):
    def setUp(self):
        self.view = view_of(EXAMPLE)

    def opts_of(self, reply):
        return [r for r in reply.additional if r.rtype == TYPE_OPT]

    def test_no_opt_in_the_query_means_no_opt_in_the_answer(self):
        self.assertEqual(self.opts_of(ask(self.view, "www.example.com.")), [])

    def test_opt_is_answered_with_version_zero_and_our_payload(self):
        reply = ask(self.view, "www.example.com.", additional=[opt(payload=4096, do=True)])
        (record,) = self.opts_of(reply)
        self.assertEqual((record.name, record.rclass, record.ttl), (ROOT, EDNS_PAYLOAD, 0))  # version 0, no flags, no DO
        self.assertEqual(record.rdata.data, b"")
        self.assertEqual(reply.header.rcode, RCODE_NOERROR)
        self.assertEqual(len(reply.answers), 2)

    def test_unknown_options_are_ignored(self):
        reply = ask(self.view, "www.example.com.", additional=[opt(options=b"\x00\x0a\x00\x04abcd\xfd\xe9\x00\x00")])
        self.assertEqual(reply.header.rcode, RCODE_NOERROR)
        self.assertEqual(self.opts_of(reply)[0].rdata.data, b"")

    def test_two_opt_records_or_a_damaged_one_are_formerr(self):
        for extra in ([opt(), opt()], [opt(options=b"\x00\x0a\x00\x09ab")], [opt(options=b"\x00\x0a\x00")], [opt(name=n("x.example.com."))]):
            with self.subTest(extra):
                reply = ask(self.view, "www.example.com.", additional=extra)
                self.assertEqual(reply.header.rcode, RCODE_FORMERR)

    def test_a_bad_opt_gets_formerr_with_the_question_echoed_and_no_opt(self):
        for extra in ([opt(), opt()], [opt(options=b"\x00\x0a\x00\x09ab")]):
            with self.subTest(extra):
                reply = ask(self.view, "www.example.com.", additional=extra)
                self.assertEqual(reply.header.rcode, RCODE_FORMERR)
                self.assertEqual(reply.questions, (Question(n("www.example.com."), TYPE_A, CLASS_IN),))
                self.assertEqual(self.opts_of(reply), [])

    def test_a_higher_version_is_badvers(self):
        reply = ask(self.view, "www.example.com.", additional=[opt(version=1)])
        (record,) = self.opts_of(reply)
        self.assertEqual(reply.header.rcode | (record.ttl >> 24) << 4, RCODE_BADVERS)
        self.assertEqual(record.ttl >> 16 & 0xFF, 0)
        self.assertEqual(reply.answers, ())

    def test_extended_error_only_with_an_opt_record(self):
        plain = ask(self.view, "www.other.org.")
        self.assertEqual((plain.header.rcode, ede_code(plain)), (RCODE_REFUSED, None))
        with_opt = ask(self.view, "www.other.org.", additional=[opt()])
        self.assertEqual((with_opt.header.rcode, ede_code(with_opt)), (RCODE_REFUSED, EDE_NOT_AUTHORITATIVE))


class TruncationTest(unittest.TestCase):
    def setUp(self):
        many = "".join("many A 10.0.%d.%d\n" % (i // 256, i % 256) for i in range(40))
        mx_hosts = "".join("mx A 10.1.0.%d\n" % i for i in range(35))
        self.view = view_of("$ORIGIN t.test.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n@ MX 10 mx\nsmall A 192.0.2.5\n" + many + mx_hosts)

    def test_a_set_that_does_not_fit_over_udp_sets_tc_and_is_removed_whole(self):
        reply = ask(self.view, "many.t.test.")
        self.assertTrue(reply.header.tc)
        self.assertEqual(reply.answers, ())
        self.assertEqual(reply.header.rcode, RCODE_NOERROR)

    def test_tcp_has_no_such_limit(self):
        reply = ask(self.view, "many.t.test.", udp=False)
        self.assertFalse(reply.header.tc)
        self.assertEqual(len(reply.answers), 40)

    def test_tcp_is_limited_to_what_its_length_prefix_can_say(self):
        """Nothing above 65 535 octets can be sent on TCP, so a reply that would be larger is cut down like a UDP one, and never raises."""
        from unittest import mock

        from p18.core import resolver

        with mock.patch.object(resolver, "MAX_TCP_SIZE", 400):
            raw = resolve(self.view, NOW, query("many.t.test."), udp=False)
        self.assertLessEqual(len(raw), 400)
        reply = decode_message(raw)[0]
        self.assertTrue(reply.header.tc)
        self.assertEqual(reply.answers, ())

    def test_edns_raises_the_limit_up_to_our_payload(self):
        reply = ask(self.view, "many.t.test.", additional=[opt(payload=4096)])
        self.assertFalse(reply.header.tc)
        self.assertEqual(len(reply.answers), 40)
        raw = resolve(self.view, NOW, query("many.t.test.", additional=[opt(payload=4096)]))
        self.assertLessEqual(len(raw), EDNS_PAYLOAD)
        small = ask(self.view, "many.t.test.", additional=[opt(payload=100)])
        self.assertTrue(small.header.tc)  # a size below 512 counts as 512

    def test_only_additional_data_that_does_not_fit_is_dropped_without_tc(self):
        reply = ask(self.view, "t.test.", TYPE_MX)
        self.assertFalse(reply.header.tc)
        self.assertEqual(len(reply.answers), 1)
        self.assertEqual(reply.additional, ())
        full = ask(self.view, "t.test.", TYPE_MX, udp=False)
        self.assertEqual(len(full.additional), 35)

    def test_small_answers_are_untouched(self):
        reply = ask(self.view, "small.t.test.")
        self.assertFalse(reply.header.tc)
        self.assertEqual(len(reply.answers), 1)

    def test_every_udp_response_respects_the_limit(self):
        for name, qtype in (("many.t.test.", TYPE_A), ("t.test.", TYPE_MX), ("t.test.", TYPE_ANY), ("nope.t.test.", TYPE_A)):
            wire = resolve(self.view, NOW, query(name, qtype))
            self.assertLessEqual(len(wire), 512)


class RegimeTest(unittest.TestCase):
    NAMES = {"K1": ("www.example.com.", TYPE_A), "K2": ("www.example.com.", TYPE_MX), "K3": ("nope.example.com.", TYPE_A), "K4": ("www.other.org.", TYPE_A)}

    def codes(self, view, kind, edns=True):
        name, qtype = self.NAMES[kind]
        reply = ask(view, name, qtype, additional=[opt()] if edns else [])
        return reply.header.rcode, reply.header.aa, ede_code(reply)

    def test_stale_answers_like_fresh(self):
        fresh, stale = view_of(EXAMPLE, state="fresh"), view_of(EXAMPLE, state="stale")
        for kind in self.NAMES:
            with self.subTest(kind):
                self.assertEqual(self.codes(stale, kind), self.codes(fresh, kind))
        self.assertEqual(self.codes(stale, "K1"), (RCODE_NOERROR, True, None))
        self.assertEqual(self.codes(stale, "K3"), (RCODE_NXDOMAIN, True, None))
        self.assertEqual(self.codes(stale, "K4"), (RCODE_REFUSED, False, EDE_NOT_AUTHORITATIVE))

    def test_expired_is_servfail_for_hosted_names_and_refused_for_others(self):
        view = view_of(EXAMPLE, state="expired")
        for kind in ("K1", "K2", "K3"):
            with self.subTest(kind):
                self.assertEqual(self.codes(view, kind), (RCODE_SERVFAIL, False, EDE_INVALID_DATA))
        self.assertEqual(self.codes(view, "K4"), (RCODE_REFUSED, False, EDE_NOT_AUTHORITATIVE))
        self.assertEqual(ask(view, "www.example.com.").answers, ())

    def test_starting_is_servfail_for_everything_a_zone_question_covers(self):
        view = view_of(EXAMPLE, state="starting")
        for kind in self.NAMES:
            with self.subTest(kind):
                self.assertEqual(self.codes(view, kind), (RCODE_SERVFAIL, False, EDE_NOT_READY))

    def test_a_node_without_any_zone_that_is_starting_answers_servfail(self):
        view = View(zones={}, fresh_until=0, last_current=0, stale_window_ms=WINDOW, starting=True)
        self.assertEqual(ask(view, "www.example.com.").header.rcode, RCODE_SERVFAIL)

    def test_a_divergent_zone_is_servfail_but_other_zones_answer(self):
        view = view_of(EXAMPLE, SECOND, divergent=["example.com."])
        self.assertEqual(self.codes(view, "K1"), (RCODE_SERVFAIL, False, EDE_INVALID_DATA))
        self.assertEqual(self.codes(view, "K4"), (RCODE_REFUSED, False, EDE_NOT_AUTHORITATIVE))
        self.assertEqual(ask(view, "www.second.org.").header.rcode, RCODE_NOERROR)

    def test_a_cname_into_a_divergent_zone_is_not_followed(self):
        view = view_of(EXAMPLE, SECOND, divergent=["second.org."])
        reply = ask(view, "other.example.com.", TYPE_A)
        self.assertEqual([r.rtype for r in reply.answers], [TYPE_CNAME])

    def test_the_k5_rule_holds_in_every_regime(self):
        for state in ("fresh", "stale", "expired", "starting"):
            view = view_of(EXAMPLE, state=state)
            with self.subTest(state):
                self.assertEqual(ask(view, "www.example.com.", opcode=4).header.rcode, RCODE_NOTIMP)
                self.assertEqual(ask(view, "www.example.com.", qclass=3).header.rcode, RCODE_REFUSED)
                reply, _ = decode_message(resolve(view, NOW, b"\x00\x01\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff"))
                self.assertEqual(reply.header.rcode, RCODE_FORMERR)

    def test_the_regime_follows_the_clock(self):
        view = view_of(EXAMPLE, state="fresh")
        self.assertEqual(ask(view, "www.example.com.", now=NOW).header.rcode, RCODE_NOERROR)
        self.assertEqual(ask(view, "nope.example.com.", now=NOW + 5000).header.rcode, RCODE_NXDOMAIN)  # stale
        self.assertEqual(ask(view, "www.example.com.", now=NOW + WINDOW + 5000).header.rcode, RCODE_SERVFAIL)  # expired


if __name__ == "__main__":
    unittest.main()
