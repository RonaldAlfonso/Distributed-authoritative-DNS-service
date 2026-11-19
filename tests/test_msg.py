import hashlib
import hmac
import random
import unittest

from p18.core import canonical, msg, ops
from p18.core.codec import A, MX, SOA, TYPE_A, TYPE_MX
from p18.core.names import parse_name
from p18.core.state import NOOP_COMMAND, make_operation_command

CLUSTER = "p18-test"
KEY = b"0123456789abcdef0123456789abcdef"
HASH = "ab" * 32


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


def ok(result):
    value, error = result
    assert error is None, error
    return value


def entry(index, term=2, name="www.example.com.", octet=1):
    put = ok(ops.make_put(n(name), TYPE_A, 300, [A(bytes([10, 0, 0, octet]))]))
    op = ok(ops.make_put_rrset(n("example.com."), put))
    return (index, term, ok(make_operation_command("req-%d" % index, "admin", 1_700_000_000_000 + index, op)))


def samples():
    return [
        msg.PreVote(5, "n1", 40, 4),
        msg.PreVoteReply(5, 6, True),
        msg.RequestVote(6, "n2", 41, 5),
        msg.VoteReply(6, False),
        msg.AppendEntries(6, "n2", 41, 5, (entry(42), (43, 6, NOOP_COMMAND)), 41, True, 1_700_000_000_123_456, (("example.com.", 41, HASH),)),
        msg.AppendEntries(6, "n2", 43, 6, (), 43, False, 1, ()),
        msg.AppendReply(6, True, 43, 1_700_000_000_123_456, 0),
        msg.InstallSnapshot(6, "n2", 40, 4, 1000, HASH, 0, bytes(range(256)) * 2, False),
        msg.SnapshotReply(6, 40, 512, True),
    ]


def frame(message, seq=1, key=None, sender="n1", boot=1000):
    data, error = msg.encode_frame(message, CLUSTER, sender, boot, seq, key)
    assert error is None, error
    return data


def body_of(data):
    return canonical.decode_json(data[msg.HEADER:msg.HEADER + int.from_bytes(data[8:12], "big")])[0]


def rebuild(body, kind, key=None, flags=None):
    """A frame around an arbitrary body, with a correct header and MAC, to test what the receiver does with the body."""
    raw = canonical.encode_json(body)[0]
    f = (msg.FLAG_MAC if key else 0) if flags is None else flags
    data = msg.MAGIC + bytes([1, kind]) + f.to_bytes(2, "big") + len(raw).to_bytes(4, "big") + raw
    return data + hmac.new(key, data, hashlib.sha256).digest() if key and f & 1 else data


def rebuild_raw(raw: bytes, kind):
    return msg.MAGIC + bytes([1, kind]) + b"\x00\x00" + len(raw).to_bytes(4, "big") + raw


class RoundTripTest(unittest.TestCase):
    def test_every_message_survives_a_frame_with_and_without_a_mac(self):
        for key in (None, KEY):
            for message in samples():
                with self.subTest(type(message).__name__, mac=bool(key)):
                    envelope, error = msg.decode_frame(frame(message, seq=7, key=key), CLUSTER, key)
                    self.assertIsNone(error)
                    self.assertEqual(envelope, msg.Envelope(CLUSTER, "n1", 1000, 7, message))

    def test_the_header_is_laid_out_as_specified(self):
        data = frame(msg.VoteReply(6, True))
        self.assertEqual(data[:4], b"P18N")
        self.assertEqual((data[4], data[5]), (1, 4))
        self.assertEqual(data[6:8], b"\x00\x00")
        self.assertEqual(int.from_bytes(data[8:12], "big"), len(data) - 12)
        self.assertEqual(data[12:], b'{"boot":1000,"cluster":"p18-test","from":"n1","granted":true,"seq":1,"term":6}')
        with_mac = frame(msg.VoteReply(6, True), key=KEY)
        self.assertEqual(with_mac[6:8], b"\x00\x01")
        self.assertEqual(len(with_mac), len(data) + 32)
        self.assertEqual(with_mac[-32:], hmac.new(KEY, with_mac[:-32], hashlib.sha256).digest())

    def test_the_type_numbers_are_those_of_the_table(self):
        self.assertEqual([msg.TYPE_NUMBER[type(m)] for m in samples()][:9], [1, 2, 3, 4, 5, 5, 6, 7, 8])

    def test_total_length_lets_a_stream_reader_cut_frames(self):
        for key in (None, KEY):
            data = frame(samples()[4], key=key)
            self.assertEqual(msg.total_length(data[:12]), len(data))
        self.assertIsNone(msg.total_length(b"short"))
        self.assertIsNone(msg.total_length(b"XXXX" + bytes(8)))
        self.assertIsNone(msg.total_length(b"P18N\x01\x01\x00\x00\xff\xff\xff\xff"))

    def test_random_messages_round_trip(self):
        rng = random.Random(11)
        for _ in range(300):
            entries = tuple(entry(100 + i, rng.randrange(1, 9), "h%d.example.com." % rng.randrange(50), rng.randrange(1, 200)) for i in range(rng.randrange(0, 6)))
            digests = tuple(("zone%d.test." % i, rng.randrange(10**6), "%064x" % rng.getrandbits(256)) for i in range(rng.randrange(0, 4)))
            message = msg.AppendEntries(rng.randrange(1, 99), "n%d" % rng.randrange(5), rng.randrange(10**6), rng.randrange(1, 99), entries, rng.randrange(10**6), rng.random() < 0.5, rng.randrange(10**15), digests)
            envelope, error = msg.decode_frame(frame(message, rng.randrange(1, 10**6)), CLUSTER)
            self.assertIsNone(error)
            self.assertEqual(envelope.message, message)


class DropTest(unittest.TestCase):
    def setUp(self):
        self.good = frame(msg.AppendEntries(6, "n2", 41, 5, (entry(42),), 41, True, 99, ()))

    def code(self, data, key=None, cluster=CLUSTER):
        envelope, error = msg.decode_frame(data, cluster, key)
        self.assertIsNone(envelope)
        return error.code

    def test_header_problems(self):
        self.assertEqual(self.code(b""), "bad_length")
        self.assertEqual(self.code(self.good[:11]), "bad_length")
        self.assertEqual(self.code(b"XXXX" + self.good[4:]), "bad_magic")
        self.assertEqual(self.code(self.good[:4] + b"\x02" + self.good[5:]), "bad_version")
        self.assertEqual(self.code(self.good[:-1]), "bad_length")
        self.assertEqual(self.code(self.good + b"\x00"), "bad_length")
        big = self.good[:8] + (msg.MAX_BODY + 1).to_bytes(4, "big") + self.good[12:]
        self.assertEqual(self.code(big), "bad_length")
        self.assertEqual(self.code("a string"), "malformed")

    def test_unknown_types(self):
        for kind in (0, 9, 200):
            self.assertEqual(self.code(self.good[:5] + bytes([kind]) + self.good[6:]), "unknown_type")

    def test_other_cluster(self):
        self.assertEqual(self.code(self.good, cluster="other"), "wrong_cluster")

    def test_mac_rules(self):
        signed = frame(msg.VoteReply(6, True), key=KEY)
        self.assertEqual(msg.decode_frame(signed, CLUSTER, KEY)[1], None)
        self.assertEqual(self.code(signed, key=b"another key"), "bad_mac")
        self.assertEqual(self.code(signed[:-1] + bytes([signed[-1] ^ 1]), key=KEY), "bad_mac")  # a flipped MAC bit
        self.assertEqual(self.code(signed[:20] + bytes([signed[20] ^ 1]) + signed[21:], key=KEY), "bad_mac")  # a flipped body bit
        self.assertEqual(self.code(frame(msg.VoteReply(6, True)), key=KEY), "bad_mac")  # no MAC where one is required
        self.assertEqual(self.code(signed), "bad_mac")  # a MAC but no key
        flags_off = signed[:6] + b"\x00\x00" + signed[8:-32]
        self.assertEqual(self.code(flags_off, key=KEY), "bad_mac")  # clearing the flag and the MAC does not turn the check off
        self.assertEqual(self.code(signed[:6] + b"\x00\x00" + signed[8:], key=KEY), "bad_length")  # clearing only the flag breaks the length

    def test_a_replayed_frame_with_changed_envelope_fails_the_mac(self):
        signed = bytearray(frame(msg.VoteReply(6, True), seq=5, key=KEY))
        signed[signed.index(b'"seq":5') + 6] = ord("6")
        self.assertEqual(self.code(bytes(signed), key=KEY), "bad_mac")

    def test_the_body_must_be_an_object_with_the_envelope(self):
        base = body_of(frame(msg.VoteReply(6, True)))
        for label, body in (("list", []), ("no from", {k: v for k, v in base.items() if k != "from"}), ("no boot", {k: v for k, v in base.items() if k != "boot"}),
                            ("seq text", {**base, "seq": "1"}), ("boot negative", {**base, "boot": -1}), ("empty from", {**base, "from": ""})):
            with self.subTest(label):
                self.assertEqual(self.code(rebuild(body, 4)), "malformed")
        data = msg.MAGIC + bytes([1, 4, 0, 0]) + (3).to_bytes(4, "big") + b"{x}"
        self.assertEqual(self.code(data), "malformed")

    def test_fields_that_are_missing_or_of_the_wrong_type(self):
        for sample in samples():
            data = frame(sample)
            kind = data[5]
            base = body_of(data)
            for name, value in base.items():
                if name in ("cluster", "from", "boot", "seq") or (kind == 5 and name == "digests"):
                    continue
                with self.subTest(type(sample).__name__, field=name, case="missing"):
                    self.assertEqual(self.code(rebuild({k: v for k, v in base.items() if k != name}, kind)), "malformed")
                wrong = {"u": "x", "s": 5, "b": 1, "h": "zz", "e": "x", "d": "x"}
                swapped = "x" if isinstance(value, (int, bool)) and not isinstance(value, bool) else 5
                with self.subTest(type(sample).__name__, field=name, case="wrong type"):
                    self.assertEqual(self.code(rebuild({**base, name: swapped if not isinstance(value, bool) else 1}, kind)), "malformed")

    def test_unknown_fields_are_ignored(self):
        message = msg.AppendReply(6, True, 43, 77, 0)
        data = frame(message)
        newer = rebuild({**body_of(data), "future_field": [1, 2, 3], "another": {"x": 1}}, data[5])
        envelope, error = msg.decode_frame(newer, CLUSTER)
        self.assertIsNone(error)
        self.assertEqual(envelope.message, message)

    def test_digests_are_optional_on_an_append_entries(self):
        data = frame(msg.AppendEntries(6, "n2", 43, 6, (), 43, True, 5, ()))
        body = {k: v for k, v in body_of(data).items() if k != "digests"}
        envelope, error = msg.decode_frame(rebuild(body, 5), CLUSTER)
        self.assertIsNone(error)
        self.assertEqual(envelope.message.digests, ())

    def test_values_out_of_range(self):
        base = canonical.encode_json(body_of(frame(msg.AppendReply(6, True, 43, 77, 0))))[0].decode()  # {"boot":...,"hint":0,...,"term":6}
        for label, wrong in (("negative", '"term":-1'), ("too big", '"term":9223372036854775808'), ("float", '"term":6.0'), ("bool as int", '"term":true'), ("text", '"term":"6"')):
            with self.subTest(label):
                raw = base.replace('"term":6', wrong).encode()
                self.assertIn(wrong, raw.decode())
                self.assertEqual(self.code(rebuild_raw(raw, 6)), "malformed")

    def test_entries_digests_and_snapshot_data_are_checked(self):
        base = body_of(self.good)
        e = base["entries"][0]
        cases = {
            "more than 64 entries": {**base, "entries": [dict(e, i=i) for i in range(65)]},
            "entry that is not an object": {**base, "entries": [5]},
            "entry with a bad kind": {**base, "entries": [dict(e, k="other")]},
            "entry whose operation cannot be read": {**base, "entries": [dict(e, op={"kind": "put_rrset", "zone": "example.com."})]},
            "digests not a list": {**base, "digests": "x"},
            "digest with a short hash": {**base, "digests": [{"zone": "a.", "version": 1, "hash": "abc"}]},
            "digest with uppercase hash": {**base, "digests": [{"zone": "a.", "version": 1, "hash": "AB" * 32}]},
            "more than 64 digests": {**base, "digests": [{"zone": "z%d." % i, "version": 1, "hash": HASH} for i in range(65)]},
        }
        for label, body in cases.items():
            with self.subTest(label):
                self.assertEqual(self.code(rebuild(body, 5)), "malformed")
        snap = body_of(frame(samples()[7]))
        for label, body in (("bad base64", {**snap, "data": "not base64!"}), ("data not text", {**snap, "data": 5}), ("short sha", {**snap, "sha256": "ab"}),
                            ("chunk too big", {**snap, "data": __import__("base64").b64encode(bytes(msg.MAX_SNAPSHOT_CHUNK + 1)).decode()})):
            with self.subTest(label):
                self.assertEqual(self.code(rebuild(body, 7)), "malformed")


class EncodeLimitsTest(unittest.TestCase):
    def test_a_sender_cannot_build_what_a_receiver_would_drop(self):
        cases = {
            "negative term": msg.VoteReply(-1, True),
            "term as text": msg.VoteReply("6", True),
            "granted as int": msg.VoteReply(6, 1),
            "empty candidate": msg.PreVote(1, "", 0, 0),
            "long name": msg.PreVote(1, "n" * 129, 0, 0),
            "65 entries": msg.AppendEntries(1, "n", 0, 0, tuple(entry(i + 1) for i in range(65)), 0, True, 1, ()),
            "entry of the wrong shape": msg.AppendEntries(1, "n", 0, 0, ("x",), 0, True, 1, ()),
            "65 digests": msg.AppendEntries(1, "n", 0, 0, (), 0, True, 1, tuple(("z%d." % i, 1, HASH) for i in range(65))),
            "bad digest": msg.AppendEntries(1, "n", 0, 0, (), 0, True, 1, (("z.", 1, "abc"),)),
            "chunk too big": msg.InstallSnapshot(1, "n", 1, 1, 9, HASH, 0, bytes(msg.MAX_SNAPSHOT_CHUNK + 1), False),
            "data as text": msg.InstallSnapshot(1, "n", 1, 1, 9, HASH, 0, "x", False),
            "not a message": "hello",
        }
        for label, message in cases.items():
            with self.subTest(label):
                data, error = msg.encode_frame(message, CLUSTER, "n1", 1, 1)
                self.assertIsNone(data)
                self.assertIsNotNone(error)
        self.assertIsNotNone(msg.encode_frame(msg.VoteReply(1, True), "", "n1", 1, 1)[1])
        self.assertIsNotNone(msg.encode_frame(msg.VoteReply(1, True), CLUSTER, "n1", -1, 1)[1])

    def test_the_largest_legal_messages_fit(self):
        full = msg.InstallSnapshot(1, "n", 1, 1, 10**9, HASH, 0, bytes(msg.MAX_SNAPSHOT_CHUNK), True)
        data = frame(full, key=KEY)
        self.assertLess(len(data), msg.MAX_BODY)
        self.assertEqual(msg.decode_frame(data, CLUSTER, KEY)[0].message, full)
        big = msg.AppendEntries(1, "n", 0, 0, tuple(entry(i + 1, name="h%d.example.com." % i) for i in range(64)), 0, True, 1, tuple(("z%d.test." % i, 1, HASH) for i in range(64)))
        self.assertEqual(msg.decode_frame(frame(big), CLUSTER)[0].message, big)

    def test_the_entries_of_one_message_are_at_most_a_mebibyte(self):
        from p18.core.codec import TXT

        many = [ok(ops.make_put(n("t%d.example.com." % i), 16, 60, [TXT((bytes([65 + k]) * 200,)) for k in range(42)])) for i in range(64)]
        entries = tuple((i + 1, 1, ok(make_operation_command("r%d" % i, "a", 1, ok(ops.make_put_rrset(n("example.com."), put))))) for i, put in enumerate(many))
        data, error = msg.encode_frame(msg.AppendEntries(1, "n", 0, 0, entries, 0, True, 1, ()), CLUSTER, "n1", 1, 1)
        self.assertIsNone(data)
        self.assertEqual(error.code, "too_large")
        self.assertIn("entries", error.detail)  # the entries limit, not just the body limit


class SenderAndTrackerTest(unittest.TestCase):
    def test_the_sender_numbers_frames_from_one(self):
        sender = msg.Sender(CLUSTER, "n1", 1000, KEY)
        seqs = [msg.decode_frame(sender.frame(msg.VoteReply(1, True))[0], CLUSTER, KEY)[0].seq for _ in range(3)]
        self.assertEqual(seqs, [1, 2, 3])
        self.assertIsNone(sender.frame(msg.VoteReply(-1, True))[0])
        self.assertEqual(msg.decode_frame(sender.frame(msg.VoteReply(1, True))[0], CLUSTER, KEY)[0].seq, 4)  # a failed frame used no number

    def env(self, seq, boot=1000, sender="n1", message=None):
        return msg.Envelope(CLUSTER, sender, boot, seq, message or msg.AppendEntries(1, "n1", 0, 0, (), 0, True, 1, ()))

    def test_a_heartbeat_that_is_not_newer_does_not_extend_the_lease(self):
        tracker = msg.PeerTracker()
        self.assertEqual(tracker.check(self.env(5)), msg.Verdict(True, True))
        self.assertEqual(tracker.check(self.env(6)), msg.Verdict(True, True))
        self.assertEqual(tracker.check(self.env(6)), msg.Verdict(True, False))  # a duplicate
        self.assertEqual(tracker.check(self.env(5)), msg.Verdict(True, False))  # an old one that arrived late
        self.assertEqual(tracker.check(self.env(7)), msg.Verdict(True, True))

    def test_other_messages_are_always_processed(self):
        tracker = msg.PeerTracker()
        tracker.check(self.env(9))
        verdict = tracker.check(self.env(3, message=msg.VoteReply(1, True)))
        self.assertTrue(verdict.process)

    def test_a_frame_from_an_older_boot_is_dropped_and_a_newer_boot_resets_the_counter(self):
        tracker = msg.PeerTracker()
        tracker.check(self.env(50, boot=2000))
        self.assertEqual(tracker.check(self.env(51, boot=1000)), msg.Verdict(False, False))
        self.assertEqual(tracker.check(self.env(1, boot=3000)), msg.Verdict(True, True))  # a restart: its seq starts again
        self.assertEqual(tracker.check(self.env(60, boot=2000)), msg.Verdict(False, False))  # the old process is gone for good

    def test_senders_are_independent(self):
        tracker = msg.PeerTracker()
        tracker.check(self.env(10, sender="n1"))
        self.assertEqual(tracker.check(self.env(1, sender="n2")), msg.Verdict(True, True))


class FuzzTest(unittest.TestCase):
    def test_nothing_makes_decode_raise(self):
        rng = random.Random(5)
        frames = [frame(m, key=KEY if i % 2 else None) for i, m in enumerate(samples())]
        for _ in range(6000):
            if rng.random() < 0.3:
                data = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 80)))
            else:
                data = bytearray(rng.choice(frames))
                for _ in range(rng.randrange(1, 5)):
                    data[rng.randrange(len(data))] = rng.randrange(256)
                data = bytes(data[: rng.randrange(max(1, len(data) - 6), len(data) + 1)])
            for key in (None, KEY):
                envelope, error = msg.decode_frame(data, CLUSTER, key)
                self.assertTrue((envelope is None) != (error is None))
                msg.total_length(data)


if __name__ == "__main__":
    unittest.main()
