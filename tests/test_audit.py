"""The audit record and its hash chain (C7; DS-03 section 8.5; test plan SEC-10)."""
import json
import unittest

from p18.core.audit import MAX_PATH, Entry, Report, Tail, check_chain, encode_record, line_hash, read_tail


def entry(number=1, **fields):
    base = dict(time_ms=1_700_000_000_000 + number, node="n0", remote="127.0.0.1", method="POST", path="/v1/ops",
                status=200, outcome="accepted", key="alice-1", principal="alice", op_id="r%d" % number,
                kind="put_rrset", zone="example.com.", code="applied", version=number, index=number)
    base.update(fields)
    return Entry(**base)


def chain(count):
    """``count`` records as a writer leaves them, and their lines."""
    lines, prev = [], None
    for number in range(1, count + 1):
        line = encode_record(entry(number), number, prev)
        lines.append(line)
        prev = line_hash(line)
    return b"".join(lines), lines


def edited(line, **fields):
    """The same line with fields changed, still in canonical form, as a careful editor would leave it."""
    value = json.loads(line)
    value.update(fields)
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"


class RecordTest(unittest.TestCase):
    def test_a_record_is_one_line_of_canonical_json_with_the_fields_of_ds03(self):
        line = encode_record(entry(), 1, None)
        self.assertTrue(line.endswith(b"\n"))
        self.assertEqual(line.count(b"\n"), 1)
        value = json.loads(line)
        self.assertEqual(value["request"], {"method": "POST", "path": "/v1/ops", "id": "r1", "kind": "put_rrset",
                                            "zone": "example.com."})
        self.assertEqual((value["seq"], value["prev"], value["principal"], value["outcome"]),
                         (1, None, "alice", "accepted"))
        self.assertEqual(line, encode_record(entry(), 1, None))  # the same record gives the same bytes

    def test_a_request_with_line_feeds_still_makes_one_line(self):
        line = encode_record(entry(path="/v1/ops\n{\"seq\":9}\n", outcome="refused", status=401), 1, None)
        self.assertEqual(line.count(b"\n"), 1)
        self.assertEqual(check_chain(line).broken, None)

    def test_a_long_path_is_cut(self):
        value = json.loads(encode_record(entry(path="/" + "x" * 5000, outcome="refused", status=401), 1, None))
        self.assertEqual(len(value["request"]["path"]), MAX_PATH + 3)
        self.assertTrue(value["request"]["path"].endswith("..."))

    def test_an_unknown_outcome_is_a_mistake_of_the_caller(self):
        with self.assertRaises(ValueError):
            encode_record(entry(outcome="maybe"), 1, None)


class ChainTest(unittest.TestCase):
    def test_an_untouched_file_is_whole(self):
        data, _ = chain(5)
        self.assertEqual(check_chain(data), Report(5))
        self.assertEqual(check_chain(b"").records, 0)

    def test_a_changed_record_breaks_the_chain_at_the_next_line(self):
        # SEC-10: someone changes who made record 3.
        _, lines = chain(5)
        lines[2] = edited(lines[2], principal="mallory")
        report = check_chain(b"".join(lines))
        self.assertEqual((report.records, report.broken), (3, 4))
        self.assertIn("prev is not the hash of line 3", report.reason)

    def test_a_changed_first_record_shows_at_line_two(self):
        _, lines = chain(3)
        lines[0] = edited(lines[0], outcome="rejected")
        self.assertEqual(check_chain(b"".join(lines)).broken, 2)

    def test_a_removed_record_breaks_the_chain_where_it_was(self):
        _, lines = chain(5)
        del lines[2]
        report = check_chain(b"".join(lines))
        self.assertEqual(report.broken, 3)
        self.assertIn("seq 4 where 3 was due", report.reason)

    def test_an_inserted_or_reordered_record_breaks_the_chain(self):
        _, lines = chain(5)
        self.assertEqual(check_chain(b"".join(lines[:2] + [lines[3], lines[2]] + lines[4:])).broken, 3)
        forged = encode_record(entry(9, principal="mallory"), 3, line_hash(lines[1]))  # fits after line 2
        report = check_chain(b"".join(lines[:2] + [forged] + lines[2:]))
        self.assertEqual(report.broken, 4)  # but the old line 3 no longer fits after it

    def test_records_removed_from_the_start_are_seen(self):
        _, lines = chain(5)
        report = check_chain(b"".join(lines[2:]))
        self.assertEqual(report.broken, 1)
        self.assertIn("removed from the start", report.reason)
        renumbered = edited(lines[2], seq=1)
        self.assertIn("first record has a prev", check_chain(renumbered).reason)
        report = check_chain(edited(lines[0], seq=True) + lines[1])  # true is 1 in Python, but not a seq
        self.assertEqual(report.broken, 1)
        self.assertIn("first record has seq True", report.reason)

    def test_a_line_that_is_not_a_record_breaks_the_chain(self):
        _, lines = chain(3)
        cases = {
            "canonical JSON": b'{"seq": 2}\n',
            "fields": edited(lines[1], extra=1),
            "request fields": edited(lines[1], request={"method": "GET"}),
            "unknown outcome": edited(lines[1], outcome="maybe"),
            "seq": edited(lines[1], seq=True),
        }
        for words, line in cases.items():
            with self.subTest(words):
                report = check_chain(lines[0] + line + lines[2])
                self.assertEqual(report.broken, 2)
                self.assertIn(words, report.reason)

    def test_what_an_unsigned_chain_cannot_show(self):
        # The limits written in DS-03 8.5: the end of the file has no witness after it.
        _, lines = chain(5)
        self.assertIsNone(check_chain(b"".join(lines[:3])).broken)  # the last two records removed
        self.assertIsNone(check_chain(b"".join(lines[:4] + [edited(lines[4], principal="mallory")])).broken)

    def test_a_torn_last_line_is_reported_apart_from_a_break(self):
        data, lines = chain(3)
        report = check_chain(data + lines[0][:20])
        self.assertEqual((report.records, report.broken, report.torn), (3, None, True))


class TailTest(unittest.TestCase):
    def test_a_writer_goes_on_after_the_last_whole_record(self):
        data, lines = chain(4)
        self.assertEqual(read_tail(data), Tail(5, line_hash(lines[3]), len(data)))
        self.assertEqual(read_tail(b""), Tail(1, None, 0))

    def test_a_torn_line_is_left_out_so_the_writer_cuts_it(self):
        data, lines = chain(2)
        tail = read_tail(data + b'{"seq":3,"ti')
        self.assertEqual(tail, Tail(3, line_hash(lines[1]), len(data)))
        self.assertEqual(read_tail(lines[0][:-1]), Tail(1, None, 0))  # one record, its line feed never written

    def test_records_written_after_a_restart_continue_the_chain(self):
        data, _ = chain(3)
        tail = read_tail(data + b'{"torn')
        more = data[:tail.size] + encode_record(entry(4), tail.seq, tail.prev)
        self.assertEqual(check_chain(more).records, 4)
        self.assertIsNone(check_chain(more).broken)

    def test_a_damaged_last_line_still_lets_the_node_go_on(self):
        data, _ = chain(3)
        damaged = data + b"not a record\n"
        tail = read_tail(damaged)
        self.assertEqual((tail.seq, tail.size), (5, len(damaged)))  # numbered by its place; the tool reports it
        self.assertEqual(check_chain(damaged).broken, 4)


if __name__ == "__main__":
    unittest.main()
