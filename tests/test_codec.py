import random
import unittest

from p18.core.codec import (
    A, AAAA, CLASS_IN, MX, SOA, TXT, TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_PTR,
    TYPE_SOA, TYPE_TXT, Header, Message, NameData, Question, Raw, ResourceRecord, decode_message,
    decode_rdata, encode_message, encode_rdata,
)
from p18.core.names import make_name, parse_name


def n(text):
    name, err = parse_name(text)
    assert err is None, err
    return name


def decode_ok(data):
    message, err = decode_message(data)
    assert err is None, err
    return message


def encode_ok(message, compress=True):
    data, err = encode_message(message, compress)
    assert err is None, err
    return data


# What `dig example.com A +noedns` sends, with id 0x1234.
QUERY = b"\x12\x34\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x07example\x03com\x00\x00\x01\x00\x01"

# A response with one A record. The answer owner is a pointer to the question name at offset 12.
RESPONSE = (
    b"\x12\x34\x85\x80\x00\x01\x00\x01\x00\x00\x00\x00"
    b"\x07example\x03com\x00\x00\x01\x00\x01"
    b"\xc0\x0c\x00\x01\x00\x01\x00\x00\x01\x2c\x00\x04\x5d\xb8\xd8\x22"
)


class HeaderTest(unittest.TestCase):
    def test_flags_decode(self):
        message = decode_ok(RESPONSE)
        self.assertEqual(
            message.header,
            Header(id=0x1234, qr=True, opcode=0, aa=True, tc=False, rd=True, ra=True, z=0, rcode=0),
        )

    def test_every_flag_round_trips(self):
        for bit in range(16):
            data = b"\x00\x01" + (1 << bit).to_bytes(2, "big") + b"\x00" * 8
            message = decode_ok(data)
            self.assertEqual(encode_ok(message), data, "flag bit %d" % bit)

    def test_opcode_and_rcode_values(self):
        data = b"\xab\xcd" + (0x2000 | 0x0003).to_bytes(2, "big") + b"\x00" * 8  # opcode 4, rcode 3
        header = decode_ok(data).header
        self.assertEqual((header.opcode, header.rcode, header.id), (4, 3, 0xABCD))


class KnownMessagesTest(unittest.TestCase):
    def test_query_decodes_and_re_encodes_to_the_same_bytes(self):
        message = decode_ok(QUERY)
        self.assertEqual(message.header, Header(id=0x1234, rd=True))
        self.assertEqual(message.questions, (Question(n("example.com"), TYPE_A, CLASS_IN),))
        self.assertEqual(encode_ok(message), QUERY)

    def test_response_with_pointer(self):
        message = decode_ok(RESPONSE)
        record = message.answers[0]
        self.assertEqual(record.name, n("example.com"))
        self.assertEqual((record.rtype, record.rclass, record.ttl), (TYPE_A, CLASS_IN, 300))
        self.assertEqual(record.rdata, A(b"\x5d\xb8\xd8\x22"))

    def test_encoder_produces_the_pointer(self):
        message = decode_ok(RESPONSE)
        self.assertEqual(encode_ok(message), RESPONSE)

    def test_rfc1035_compression_example(self):
        # RFC 1035 section 4.1.4: F.ISI.ARPA, FOO.F.ISI.ARPA and ARPA share their tails.
        message = Message(
            questions=(
                Question(n("F.ISI.ARPA"), TYPE_A),
                Question(n("FOO.F.ISI.ARPA"), TYPE_A),
                Question(n("ARPA"), TYPE_A),
            )
        )
        data = encode_ok(message)
        self.assertEqual(data[12:24], b"\x01F\x03ISI\x04ARPA\x00")
        self.assertEqual(data[28:34], b"\x03FOO\xc0\x0c")  # pointer to F.ISI.ARPA at offset 12
        self.assertEqual(data[38:40], b"\xc0\x12")  # pointer to ARPA at offset 18
        self.assertEqual(decode_ok(data), message)

    def test_uncompressed_encoding_has_no_pointers(self):
        data = encode_ok(decode_ok(RESPONSE), compress=False)
        self.assertNotIn(b"\xc0\x0c", data)
        self.assertEqual(decode_ok(data), decode_ok(RESPONSE))

    def test_trailing_bytes_are_ignored(self):
        self.assertEqual(decode_ok(QUERY + b"junk"), decode_ok(QUERY))


class RecordTypesTest(unittest.TestCase):
    def test_all_supported_types_round_trip(self):
        origin = n("example.com")
        records = (
            ResourceRecord(origin, TYPE_SOA, CLASS_IN, 3600,
                           SOA(n("ns1.example.com"), n("hostmaster.example.com"), 2026110101, 7200, 900, 1209600, 300)),
            ResourceRecord(origin, TYPE_NS, CLASS_IN, 3600, NameData(n("ns1.example.com"))),
            ResourceRecord(n("ns1.example.com"), TYPE_A, CLASS_IN, 3600, A(b"\x0a\x00\x00\x01")),
            ResourceRecord(n("ns1.example.com"), TYPE_AAAA, CLASS_IN, 3600, AAAA(bytes(range(16)))),
            ResourceRecord(origin, TYPE_MX, CLASS_IN, 3600, MX(10, n("mail.example.com"))),
            ResourceRecord(n("www.example.com"), TYPE_CNAME, CLASS_IN, 300, NameData(origin)),
            ResourceRecord(n("1.0.0.10.in-addr.arpa"), TYPE_PTR, CLASS_IN, 300, NameData(n("ns1.example.com"))),
            ResourceRecord(origin, TYPE_TXT, CLASS_IN, 60, TXT((b"v=spf1 -all", b"", b"x" * 255))),
            ResourceRecord(origin, 65280, CLASS_IN, 60, Raw(b"\x01\x02\x03")),
            ResourceRecord(origin, TYPE_TXT, CLASS_IN, 60, TXT(())),
        )
        message = Message(Header(id=7, qr=True, aa=True), (Question(origin, TYPE_SOA),), records[:5], records[5:8], records[8:])
        for compress in (True, False):
            self.assertEqual(decode_ok(encode_ok(message, compress)), message)

    def test_names_inside_rdata_use_compression(self):
        origin = n("example.com")
        message = Message(answers=(ResourceRecord(origin, TYPE_NS, CLASS_IN, 1, NameData(n("ns1.example.com"))),))
        compressed = encode_ok(message)
        plain = encode_ok(message, compress=False)
        self.assertLess(len(compressed), len(plain))
        self.assertEqual(decode_ok(compressed), message)

    def test_root_owner_name(self):
        message = Message(answers=(ResourceRecord(n("."), TYPE_NS, CLASS_IN, 1, NameData(n("a.root-servers.net"))),))
        self.assertEqual(decode_ok(encode_ok(message)), message)

    def test_case_is_kept_for_a_name_that_is_not_repeated(self):
        message = Message(questions=(Question(n("WwW.ExAmPlE.com"), TYPE_A),))
        data = encode_ok(message)
        self.assertIn(b"\x03WwW\x07ExAmPlE", data)
        self.assertEqual(decode_ok(data).questions[0].name.labels[0], b"WwW")

    def test_every_name_keeps_its_own_case_even_when_a_name_with_other_case_came_first(self):
        question = Question(n("WwW.ExAmPlE.com"), TYPE_A)
        stored = ResourceRecord(n("www.example.com"), TYPE_A, CLASS_IN, 1, A(b"\x01\x02\x03\x04"))
        decoded = decode_ok(encode_ok(Message(questions=(question,), answers=(stored,))))
        self.assertEqual(decoded.questions[0].name.to_text(), "WwW.ExAmPlE.com.")
        self.assertEqual(decoded.answers[0].name.to_text(), "www.example.com.")

    def test_a_repeated_name_with_the_same_case_is_still_compressed(self):
        question = Question(n("www.example.com"), TYPE_A)
        answer = ResourceRecord(n("www.example.com"), TYPE_A, CLASS_IN, 1, A(b"\x01\x02\x03\x04"))
        message = Message(questions=(question,), answers=(answer,))
        self.assertLess(len(encode_ok(message)), len(encode_ok(message, compress=False)))


class MalformedInputTest(unittest.TestCase):
    def assert_rejected(self, data, fragment=None):
        message, err = decode_message(data)
        self.assertIsNone(message)
        self.assertIsNotNone(err)
        if fragment:
            self.assertIn(fragment, err)

    def header(self, qd=1, an=0, ns=0, ar=0):
        return b"\x00\x01\x00\x00" + b"".join(c.to_bytes(2, "big") for c in (qd, an, ns, ar))

    def test_short_messages(self):
        self.assert_rejected(b"")
        self.assert_rejected(QUERY[:11], "header")
        self.assert_rejected(QUERY[:-1])
        self.assert_rejected(QUERY[:20])

    def test_counts_larger_than_the_message(self):
        self.assert_rejected(self.header(qd=1), "counts")
        self.assert_rejected(self.header(qd=0xFFFF, an=0xFFFF), "counts")

    def test_count_without_records(self):
        self.assert_rejected(RESPONSE[:6] + b"\x00\x02" + RESPONSE[8:])

    def test_pointer_to_itself(self):
        self.assert_rejected(self.header() + b"\xc0\x0c\x00\x01\x00\x01", "backwards")

    def test_forward_pointer(self):
        self.assert_rejected(self.header() + b"\xc0\x30\x00\x01\x00\x01", "backwards")

    def test_pointer_loop_between_labels_is_cut_by_the_length_limit(self):
        # offset 12: a 49 octet label, then a pointer back to offset 12 at offset 62.
        data = self.header() + bytes([49]) + b"a" * 49 + b"\xc0\x0c" + b"\x00\x01\x00\x01"
        self.assert_rejected(data, "255")

    def test_reserved_label_types(self):
        self.assert_rejected(self.header() + b"\x40abc\x00\x00\x01\x00\x01", "reserved")
        self.assert_rejected(self.header() + b"\x80abc\x00\x00\x01\x00\x01", "reserved")

    def test_label_past_the_end(self):
        self.assert_rejected(self.header() + b"\x3fabc")

    def test_name_longer_than_255_octets(self):
        name = (bytes([63]) + b"a" * 63) * 5 + b"\x00"
        self.assert_rejected(self.header() + name + b"\x00\x01\x00\x01", "255")

    def test_pointer_cut_in_half(self):
        self.assert_rejected(self.header() + b"\xc0")

    def test_rdata_length_past_the_end(self):
        data = RESPONSE[:-6] + b"\x00\xff" + RESPONSE[-4:]
        self.assert_rejected(data)

    def test_a_record_with_wrong_length(self):
        data = RESPONSE[:-6] + b"\x00\x03" + RESPONSE[-4:-1]
        self.assert_rejected(data, "A RDATA")

    def test_rdata_length_that_disagrees_with_content(self):
        # NS RDATA declares 5 octets but its name takes 3 (one label of one octet plus the root).
        data = self.header(qd=0, an=1) + b"\x00\x00\x02\x00\x01\x00\x00\x00\x01\x00\x05\x01a\x00\x00\x00"
        self.assert_rejected(data, "length")

    def test_txt_string_past_the_rdata(self):
        data = self.header(qd=0, an=1) + b"\x00\x00\x10\x00\x01\x00\x00\x00\x01\x00\x03\x05ab"
        self.assert_rejected(data)


class EncodeValidationTest(unittest.TestCase):
    def assert_not_encoded(self, message):
        data, err = encode_message(message)
        self.assertIsNone(data)
        self.assertIsNotNone(err)

    def test_out_of_range_numbers(self):
        origin = n("example.com")
        self.assert_not_encoded(Message(Header(id=0x10000)))
        self.assert_not_encoded(Message(Header(opcode=16)))
        self.assert_not_encoded(Message(Header(z=8)))
        self.assert_not_encoded(Message(Header(rcode=16)))
        self.assert_not_encoded(Message(questions=(Question(origin, 70000),)))
        self.assert_not_encoded(Message(answers=(ResourceRecord(origin, TYPE_A, CLASS_IN, 2**32, A(b"\x01\x02\x03\x04")),)))
        self.assert_not_encoded(Message(answers=(ResourceRecord(origin, TYPE_A, CLASS_IN, -1, A(b"\x01\x02\x03\x04")),)))

    def test_bad_rdata(self):
        origin = n("example.com")
        for rtype, rdata in (
            (TYPE_A, A(b"\x01\x02\x03")),
            (TYPE_AAAA, AAAA(b"\x01" * 15)),
            (TYPE_A, Raw(b"\x01\x02\x03\x04")),  # supported type needs typed RDATA
            (TYPE_NS, A(b"\x01\x02\x03\x04")),
            (65280, A(b"\x01\x02\x03\x04")),  # unknown type needs Raw
            (TYPE_TXT, TXT((b"x" * 256,))),
            (65280, Raw(b"x" * 65536)),
        ):
            self.assert_not_encoded(Message(answers=(ResourceRecord(origin, rtype, CLASS_IN, 1, rdata),)))


def random_name(rng):
    labels = [bytes(rng.choice(b"abcXYZ-019") for _ in range(rng.randint(1, 8))) for _ in range(rng.randint(0, 4))]
    name, err = make_name(labels)
    assert err is None
    return name


def random_record(rng):
    owner = random_name(rng)
    rtype = rng.choice((TYPE_A, TYPE_AAAA, TYPE_NS, TYPE_CNAME, TYPE_PTR, TYPE_MX, TYPE_SOA, TYPE_TXT, 4242))
    if rtype == TYPE_A:
        rdata = A(bytes(rng.randrange(256) for _ in range(4)))
    elif rtype == TYPE_AAAA:
        rdata = AAAA(bytes(rng.randrange(256) for _ in range(16)))
    elif rtype in (TYPE_NS, TYPE_CNAME, TYPE_PTR):
        rdata = NameData(random_name(rng))
    elif rtype == TYPE_MX:
        rdata = MX(rng.randrange(65536), random_name(rng))
    elif rtype == TYPE_SOA:
        rdata = SOA(random_name(rng), random_name(rng), *(rng.randrange(2**32) for _ in range(5)))
    elif rtype == TYPE_TXT:
        rdata = TXT(tuple(bytes(rng.randrange(256) for _ in range(rng.randint(0, 20))) for _ in range(rng.randint(0, 3))))
    else:
        rdata = Raw(bytes(rng.randrange(256) for _ in range(rng.randint(0, 30))))
    return ResourceRecord(owner, rtype, rng.choice((1, 3, 255)), rng.randrange(2**32), rdata)


def random_message(rng):
    header = Header(
        id=rng.randrange(65536), qr=rng.random() < 0.5, opcode=rng.randrange(16), aa=rng.random() < 0.5,
        tc=rng.random() < 0.5, rd=rng.random() < 0.5, ra=rng.random() < 0.5, z=rng.randrange(8), rcode=rng.randrange(16),
    )
    questions = tuple(Question(random_name(rng), rng.randrange(65536), rng.randrange(65536)) for _ in range(rng.randint(0, 2)))
    sections = [tuple(random_record(rng) for _ in range(rng.randint(0, 4))) for _ in range(3)]
    return Message(header, questions, *sections)


class FuzzTest(unittest.TestCase):
    def test_random_messages_round_trip(self):
        rng = random.Random(1035)
        for _ in range(400):
            message = random_message(rng)
            for compress in (True, False):
                self.assertEqual(decode_ok(encode_ok(message, compress)), message)

    def test_random_bytes_never_raise(self):
        rng = random.Random(2181)
        for _ in range(3000):
            data = bytes(rng.randrange(256) for _ in range(rng.randint(0, 80)))
            message, err = decode_message(data)
            self.assertTrue((message is None) != (err is None))

    def test_corrupted_valid_messages_never_raise(self):
        rng = random.Random(1982)
        for _ in range(300):
            data = bytearray(encode_ok(random_message(rng)))
            for _ in range(rng.randint(1, 4)):
                if data:
                    data[rng.randrange(len(data))] = rng.randrange(256)
            for cut in (len(data), rng.randrange(len(data) + 1)):
                message, err = decode_message(bytes(data[:cut]))
                self.assertTrue((message is None) != (err is None))


if __name__ == "__main__":
    unittest.main()


class RdataWireTest(unittest.TestCase):
    def values(self):
        return [
            (TYPE_A, A(b"\x01\x02\x03\x04")),
            (TYPE_AAAA, AAAA(bytes(range(16)))),
            (TYPE_NS, NameData(n("Ns1.Example.com"))),
            (TYPE_CNAME, NameData(n("target.example.com"))),
            (TYPE_MX, MX(10, n("Mail.Example.com"))),
            (TYPE_SOA, SOA(n("ns1.example.com"), n("admin.example.com"), 7, 3600, 600, 86400, 300)),
            (TYPE_TXT, TXT((b"one", b"", b"three"))),
        ]

    def test_round_trip_keeps_the_case_and_never_compresses(self):
        for rtype, rdata in self.values():
            with self.subTest(rtype):
                data, error = encode_rdata(rtype, rdata)
                self.assertIsNone(error)
                back, error = decode_rdata(rtype, data)
                self.assertIsNone(error)
                self.assertEqual(back, rdata)
                if isinstance(rdata, NameData):
                    self.assertEqual(back.name.to_text(), rdata.name.to_text())
        data, _ = encode_rdata(TYPE_SOA, self.values()[5][1])
        self.assertEqual(len(data), 17 + 19 + 20)  # both names in full, then five 32-bit numbers

    def test_names_are_written_in_full(self):
        data, _ = encode_rdata(TYPE_MX, MX(5, n("mail.example.com")))
        self.assertEqual(data, b"\x00\x05\x04mail\x07example\x03com\x00")

    def test_bad_input_is_refused(self):
        self.assertIsNotNone(encode_rdata(TYPE_A, A(b"\x01"))[1])
        self.assertIsNotNone(encode_rdata(TYPE_A, TXT((b"x",)))[1])
        for rtype, data in (
            (TYPE_A, b"\x01\x02\x03"),
            (TYPE_A, b"\x01\x02\x03\x04\x05"),
            (TYPE_NS, b"\x02ab"),  # no root label
            (TYPE_NS, b"\x01a\x00\x00"),  # trailing octet
            (TYPE_NS, b"\x01a\xc0\x00"),  # a compression pointer
            (TYPE_MX, b"\x00"),
            (TYPE_TXT, b"\x05ab"),
            (TYPE_SOA, b""),
        ):
            with self.subTest(rtype=rtype, data=data):
                value, error = decode_rdata(rtype, data)
                self.assertIsNone(value)
                self.assertIsNotNone(error)

    def test_random_bytes_never_raise(self):
        rng = random.Random(5)
        for _ in range(3000):
            data = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 40)))
            for rtype in (TYPE_A, TYPE_AAAA, TYPE_NS, TYPE_MX, TYPE_SOA, TYPE_TXT):
                value, error = decode_rdata(rtype, data)
                self.assertTrue((value is None) != (error is None))


def chained_questions(count: int) -> bytes:
    """``count`` questions. The first is the root name, and each of the others is a pointer to the name of the one before, so that the k-th has
    to follow k - 1 pointers to be read."""
    body = bytearray(b"\x00" + (1).to_bytes(2, "big") + (1).to_bytes(2, "big"))
    previous = 12
    for _ in range(count - 1):
        here = 12 + len(body)
        body += (0xC000 | previous).to_bytes(2, "big") + (1).to_bytes(2, "big") + (1).to_bytes(2, "big")
        previous = here
    return (1).to_bytes(2, "big") + bytes(2) + count.to_bytes(2, "big") + bytes(6) + bytes(body)


class PointerBudgetTest(unittest.TestCase):
    """A pointer to a pointer reads no label, so the limit on the length of a name does not count it. Without a bound, a packet of a few
    thousand octets made the decoder do hundreds of thousands of hops."""

    def test_a_few_levels_of_sharing_decode(self):
        message, error = decode_message(chained_questions(8))  # the last one follows 7 pointers
        self.assertIsNone(error)
        self.assertEqual(len(message.questions), 8)
        self.assertTrue(all(q.name.labels == () for q in message.questions))

    def test_the_chain_that_made_one_packet_cost_900_queries_is_refused_at_once(self):
        import time

        wire = chained_questions(340)  # 57 630 hops if nothing stopped it, in 2 000 octets
        started = time.perf_counter()
        message, error = decode_message(wire)
        spent = time.perf_counter() - started
        self.assertIsNone(message)
        self.assertIn("pointers", error)
        self.assertLess(spent, 0.01, "decoding took %.1f ms" % (spent * 1000))

    def test_the_bound_grows_with_the_number_of_names(self):
        """The same depth of sharing is fine in a message with more names: the budget is for the message and not a fixed number."""
        www = parse_name("www.example.com.")[0]
        answers = tuple(ResourceRecord(parse_name("h%d.example.com." % i)[0], TYPE_A, CLASS_IN, 60, A(bytes([10, 0, 0, i % 250]))) for i in range(300))
        wire, error = encode_message(Message(Header(id=1, qr=True), (Question(www, TYPE_A, CLASS_IN),), answers))
        self.assertIsNone(error)
        decoded, error = decode_message(wire)
        self.assertIsNone(error)
        self.assertEqual(len(decoded.answers), 300)

    def test_an_honest_message_with_compressed_names_is_unaffected(self):
        www, mail = parse_name("www.example.com.")[0], parse_name("mail.example.com.")[0]
        answers = tuple(ResourceRecord(www, TYPE_A, CLASS_IN, 60, A(bytes([10, 0, 0, i]))) for i in range(40)) + (ResourceRecord(mail, TYPE_A, CLASS_IN, 60, A(b"\x0a\x00\x01\x01")),)
        wire, error = encode_message(Message(Header(id=1, qr=True), (Question(www, TYPE_A, CLASS_IN),), answers))
        self.assertIsNone(error)
        decoded, error = decode_message(wire)
        self.assertIsNone(error)
        self.assertEqual(len(decoded.answers), 41)
