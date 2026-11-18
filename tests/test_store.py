import random
import struct
import unittest
import zlib

from p18.adapters.storage_mem import MemFileStore
from p18.core.canonical import encode_json
from p18.core.raft import Entry, Restored
from p18.core.store import (HEADER_SIZE, MAX_PAYLOAD, Record, Scan, Store, Tail, decode_entry, encode_entry,
                            encode_record, read_records, segment_path)


def record(payload):
    data, error = encode_record(payload)
    assert error is None, error
    return data


PAYLOADS = [b'{"i":1,"t":1}', b'{"i":2,"t":1}', b"", b'{"i":3,"t":2,"op":"' + b"x" * 300 + b'"}']


def log_bytes(payloads=PAYLOADS):
    return b"".join(record(p) for p in payloads)


def offsets(payloads=PAYLOADS):
    result, at = [], 0
    for p in payloads:
        result.append(at)
        at += HEADER_SIZE + len(p)
    return result


def flip(data, index):
    return data[:index] + bytes([data[index] ^ 0x01]) + data[index + 1:]


class EncodeRecordTest(unittest.TestCase):
    def test_golden_vectors(self):
        # Fixed bytes so that the Go version can check it writes the same records.
        self.assertEqual(record(b"").hex(), "000000002144df1c")
        self.assertEqual(record(b'{"i":1,"t":1}').hex(), "0000000dc06ed9437b2269223a312c2274223a317d")

    def test_layout(self):
        payload = b'{"zone":"example.test."}'
        data = record(payload)
        length, crc = struct.unpack(">II", data[:HEADER_SIZE])
        self.assertEqual(length, len(payload))
        self.assertEqual(crc, zlib.crc32(data[:4] + payload))
        self.assertEqual(data[HEADER_SIZE:], payload)

    def test_the_limit(self):
        self.assertEqual(len(record(b"x" * MAX_PAYLOAD)), HEADER_SIZE + MAX_PAYLOAD)
        data, error = encode_record(b"x" * (MAX_PAYLOAD + 1))
        self.assertIsNone(data)
        self.assertEqual(error.code, "too_large")


class ReadRecordsTest(unittest.TestCase):
    def test_empty_data(self):
        self.assertEqual(read_records(b""), Scan((), 0, Tail.CLEAN))

    def test_round_trip(self):
        data = log_bytes()
        scan = read_records(data)
        self.assertEqual(scan.records, tuple(Record(o, p) for o, p in zip(offsets(), PAYLOADS)))
        self.assertEqual(scan.end, len(data))
        self.assertEqual(scan.tail, Tail.CLEAN)

    def test_a_write_cut_at_any_byte_is_a_torn_tail(self):
        whole = log_bytes(PAYLOADS[:3])
        last = record(PAYLOADS[3])
        for cut in range(1, len(last)):
            with self.subTest(cut=cut):
                scan = read_records(whole + last[:cut])
                self.assertEqual(len(scan.records), 3)
                self.assertEqual(scan.end, len(whole))
                self.assertEqual(scan.tail, Tail.TORN)

    def test_a_bad_crc_in_the_last_record_is_a_torn_tail(self):
        data = log_bytes()
        last = offsets()[-1]
        for index in (last + 4, last + HEADER_SIZE + 10, len(data) - 1):
            with self.subTest(index=index):
                scan = read_records(flip(data, index))
                self.assertEqual(scan.end, last)
                self.assertEqual(scan.tail, Tail.TORN)

    def test_zeros_after_the_last_record_are_a_torn_tail(self):
        # After a kernel crash a file can be longer than what was written, filled with zeros.
        data = log_bytes()
        for zeros in (1, 7, 8, 4096, 1024 * 1024):
            with self.subTest(zeros=zeros):
                scan = read_records(data + b"\x00" * zeros)
                self.assertEqual((len(scan.records), scan.end, scan.tail), (4, len(data), Tail.TORN))

    def test_garbage_after_the_last_record_is_a_torn_tail(self):
        data = log_bytes()
        for garbage in (b"\xff" * 8, b"\x7f" * 3, b"\x00\x00\x00\x05abc", b"\x00\x20\x00\x00" + b"\x00" * 20):
            with self.subTest(garbage=garbage):
                scan = read_records(data + garbage)
                self.assertEqual((scan.end, scan.tail), (len(data), Tail.TORN))

    def test_a_flipped_byte_in_the_middle_is_damage(self):
        data = log_bytes()
        second = offsets()[1]
        for index in (second, second + 3, second + 5, second + HEADER_SIZE + 2):
            with self.subTest(index=index):
                scan = read_records(flip(data, index))
                self.assertEqual(len(scan.records), 1)
                self.assertEqual(scan.end, second)
                self.assertEqual(scan.tail, Tail.DAMAGED)

    def test_a_damaged_length_pointing_past_the_end_is_damage_not_a_torn_tail(self):
        # Without the search for later records this would truncate three good records.
        data = bytearray(log_bytes())
        struct.pack_into(">I", data, offsets()[1], MAX_PAYLOAD)
        scan = read_records(bytes(data))
        self.assertEqual((len(scan.records), scan.end, scan.tail), (1, offsets()[1], Tail.DAMAGED))

    def test_a_length_above_the_limit_is_damage_in_the_middle(self):
        data = bytearray(log_bytes())
        struct.pack_into(">I", data, offsets()[1], 0xFFFFFFFF)
        scan = read_records(bytes(data))
        self.assertEqual((scan.end, scan.tail), (offsets()[1], Tail.DAMAGED))

    def test_zeros_in_the_middle_are_damage(self):
        # The record after the zeros starts with zero bytes itself: the search must not skip it.
        head, rest = log_bytes(PAYLOADS[:1]), log_bytes(PAYLOADS[1:])
        for zeros in (1, 8, 9, 4096):
            with self.subTest(zeros=zeros):
                scan = read_records(head + b"\x00" * zeros + rest)
                self.assertEqual((len(scan.records), scan.end, scan.tail), (1, len(head), Tail.DAMAGED))

    def test_damage_is_found_in_a_large_file(self):
        payloads = [b'{"i":%d,"t":1,"op":"%s"}' % (i, b"y" * 200) for i in range(1, 2001)]
        data = log_bytes(payloads)
        middle = offsets(payloads)[1000]
        scan = read_records(flip(data, middle + HEADER_SIZE + 1))
        self.assertEqual((len(scan.records), scan.end, scan.tail), (1000, middle, Tail.DAMAGED))


def payload_of(index, entry):
    payload, error = encode_entry(index, entry)
    assert error is None, error
    return payload


class EntryTest(unittest.TestCase):
    def test_golden_vectors(self):
        # The store adds i, t and k to the fields of the command, in canonical key order.
        self.assertEqual(payload_of(5, Entry(2, None)), b'{"i":5,"k":"noop","t":2}')
        command = b'{"at":1,"id":"x","op":{},"p":"admin"}'
        self.assertEqual(payload_of(7, Entry(2, command)), b'{"at":1,"i":7,"id":"x","k":"op","op":{},"p":"admin","t":2}')

    def test_round_trip(self):
        unicode_command, _ = encode_json({"zone": "caf" + chr(0xE9) + ".test.", "ttl": 300})
        for index, entry in [(1, Entry(1, None)), (2, Entry(1, b'{"c":1}')), (3, Entry(4, b"{}")),
                             (2 ** 40, Entry(9, unicode_command))]:
            with self.subTest(index=index):
                self.assertEqual(decode_entry(payload_of(index, entry)), ((index, entry), None))

    def test_a_command_that_is_not_a_canonical_json_object_is_refused(self):
        for command in (b"c1", b'{ "c": 1 }', b'{"b":1,"a":2}', b"[1]", b'"text"', b"null", b'{"i":3}',
                        b'{"k":"noop","t":1}'):
            with self.subTest(command=command):
                payload, error = encode_entry(1, Entry(1, command))
                self.assertIsNone(payload)
                self.assertEqual(error.code, "bad_command")

    def test_a_payload_that_is_not_a_log_entry_is_refused(self):
        for payload in (b"", b"not json", b'{"t":1, "i":1,"k":"noop"}', b"[]", b'{"k":"noop","t":1}',
                        b'{"i":1,"k":"noop"}', b'{"i":0,"k":"noop","t":1}', b'{"i":1,"k":"noop","t":0}',
                        b'{"i":true,"k":"noop","t":1}', b'{"i":"1","k":"noop","t":1}', b'{"i":1,"t":1}',
                        b'{"i":1,"k":"other","t":1}', b'{"c":1,"i":1,"k":"noop","t":1}'):
            with self.subTest(payload=payload):
                entry, error = decode_entry(payload)
                self.assertIsNone(entry)
                self.assertEqual(error.code, "bad_entry")


# The entry records below are 32 to 38 bytes, so with SMALL a segment holds 3 entries and
# closes: segments start at entries 1, 4, 7, 10...
SMALL = 100


def op(term, number):
    return Entry(term, b'{"c":%d}' % number)


def ops(count, term=1, first=1):
    return [op(term, n) for n in range(first, first + count)]


def open_store(files, segment_size=SMALL):
    opened, error = Store.open(files, segment_size=segment_size)
    assert error is None, error
    return opened


def open_error(files):
    opened, error = Store.open(files, segment_size=SMALL)
    assert opened is None
    return error.code


def files_of(files):
    return {path: files.read(path) for path in files.list("")}


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.files = MemFileStore()
        self.store, _ = open_store(self.files)

    def reopen(self):
        self.store, restored = open_store(self.files)
        return restored

    def test_a_new_store_is_empty_and_writes_nothing(self):
        self.assertEqual(self.reopen(), Restored())
        self.assertEqual(self.files.list(""), [])

    def test_the_term_and_the_vote_are_read_back(self):
        self.store.save_hard_state(3, "n1")
        self.assertEqual(self.files.read("hardstate"), record(b'{"term":3,"voted_for":"n1"}'))
        self.assertEqual(self.reopen(), Restored(3, "n1"))
        self.store.save_hard_state(4, None)
        self.assertEqual(self.reopen(), Restored(4, None))

    def test_entries_are_read_back_and_appends_continue_after_a_reopen(self):
        self.store.save_hard_state(1, "n0")
        log = [Entry(1, None)] + ops(2)
        self.store.replace_log_suffix(1, log)
        self.assertEqual(self.files.list("log/"), ["log/00000000000000000001.seg"])
        self.assertEqual(self.reopen().log, tuple(log))
        self.store.replace_log_suffix(4, ops(2, first=3))
        self.assertEqual(self.reopen().log, tuple(log + ops(2, first=3)))

    def test_a_suffix_is_replaced(self):
        self.store.save_hard_state(2, None)
        self.store.replace_log_suffix(1, ops(3))
        self.store.replace_log_suffix(2, [op(2, 9)])
        self.assertEqual(self.reopen().log, (op(1, 1), op(2, 9)))
        self.store.replace_log_suffix(2, [])
        self.assertEqual(self.reopen().log, (op(1, 1),))

    def test_a_write_that_would_leave_a_gap_is_refused(self):
        self.store.replace_log_suffix(1, ops(2))
        for from_index in (0, 4):
            with self.subTest(from_index=from_index), self.assertRaises(ValueError):
                self.store.replace_log_suffix(from_index, ops(1))

    def test_a_bad_entry_changes_nothing(self):
        self.store.save_hard_state(1, None)
        self.store.replace_log_suffix(1, ops(5))
        before = files_of(self.files)
        with self.assertRaises(ValueError):
            self.store.replace_log_suffix(2, [op(1, 7), Entry(1, b"not json")])
        self.assertEqual(files_of(self.files), before)
        self.assertEqual(self.store.last_index(), 5)


class SegmentTest(unittest.TestCase):
    def setUp(self):
        self.files = MemFileStore()
        self.store, _ = open_store(self.files)
        self.store.save_hard_state(1, None)
        self.store.replace_log_suffix(1, ops(10))

    def segments(self):
        return self.files.list("log/")

    def log(self):
        return list(open_store(self.files)[1].log)

    def test_a_full_segment_is_closed_and_the_next_is_named_by_its_first_entry(self):
        self.assertEqual(self.segments(), [segment_path(i) for i in (1, 4, 7, 10)])
        self.assertEqual(self.log(), ops(10))

    def test_a_cut_in_an_earlier_segment_removes_the_later_ones(self):
        self.store.replace_log_suffix(5, [op(2, 50), op(2, 60)])
        self.assertEqual(self.segments(), [segment_path(1), segment_path(4)])
        self.assertEqual(self.log(), ops(4) + [op(2, 50), op(2, 60)])

    def test_a_cut_at_the_first_entry_of_a_segment_removes_it(self):
        self.store.replace_log_suffix(7, [])
        self.assertEqual(self.segments(), [segment_path(1), segment_path(4)])
        self.store.replace_log_suffix(4, [op(2, 40)])
        self.assertEqual(self.segments(), [segment_path(1), segment_path(4)])
        self.assertEqual(self.log(), ops(3) + [op(2, 40)])

    def test_a_segment_left_short_by_a_cut_is_filled_before_a_new_one_starts(self):
        self.store.replace_log_suffix(5, ops(4, term=2, first=50))
        self.assertEqual(self.segments(), [segment_path(1), segment_path(4), segment_path(7)])
        self.assertEqual(self.log(), ops(4) + ops(4, term=2, first=50))


class Recorder:
    """A FileStore that writes the order of the calls that change files."""

    def __init__(self, files):
        self.files = files
        self.calls = []

    def __getattr__(self, name):
        method = getattr(self.files, name)
        if name in ("read", "list"):
            return method

        def call(path, *args):
            self.calls.append((name, path))
            return method(path, *args)
        return call


class WriteOrderTest(unittest.TestCase):
    """A crash in the middle of a call must not leave a gap (DS-03 6.3). WP2.3 crashes there."""

    def setUp(self):
        self.recorder = Recorder(MemFileStore())
        self.store, _ = open_store(self.recorder)
        self.store.save_hard_state(1, None)
        self.store.replace_log_suffix(1, ops(10))
        self.recorder.calls.clear()

    def test_later_segments_are_removed_from_the_last_one_backwards(self):
        self.store.replace_log_suffix(2, [])
        self.assertEqual(self.recorder.calls, [("remove", segment_path(10)), ("remove", segment_path(7)),
                                               ("remove", segment_path(4)), ("truncate", segment_path(1)),
                                               ("flush", segment_path(1))])

    def test_a_segment_is_flushed_before_the_next_one_is_written(self):
        self.store.replace_log_suffix(11, ops(5, first=11))
        self.assertEqual(self.recorder.calls, [
            ("append", segment_path(10)), ("append", segment_path(10)), ("flush", segment_path(10)),
            ("append", segment_path(13)), ("append", segment_path(13)), ("append", segment_path(13)),
            ("flush", segment_path(13))])

    def test_one_flush_for_a_batch(self):
        self.store.replace_log_suffix(11, ops(2, first=11))
        self.assertEqual([call for call in self.recorder.calls if call[0] == "flush"], [("flush", segment_path(10))])


class CrashTest(unittest.TestCase):
    def test_nothing_a_call_returned_is_lost_in_a_crash(self):
        # Random calls like the ones Raft makes, a power cut after each one, and a reopen.
        for seed in range(20):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                files = MemFileStore()
                store, _ = open_store(files)
                store.save_hard_state(1, None)  # as in Raft: a term is saved before any entry
                expected = Restored(1, None)
                for step in range(150):
                    if rng.random() < 0.2:
                        term = expected.term + rng.randint(0, 1)
                        vote = rng.choice([None, "n1", "n2"])
                        store.save_hard_state(term, vote)
                        expected = Restored(term, vote, expected.log)
                    else:
                        start = rng.randint(max(1, len(expected.log) - 6), len(expected.log) + 1)
                        new = [op(expected.term, step * 10 + k) for k in range(rng.randint(0, 5))]
                        store.replace_log_suffix(start, new)
                        expected = Restored(expected.term, expected.voted_for, expected.log[:start - 1] + tuple(new))
                    files.crash()
                    store, restored = open_store(files)
                    self.assertEqual(restored, expected, "step %d" % step)


class OpenTest(unittest.TestCase):
    """What recovery does with the files it finds (DS-03 6.5)."""

    def setUp(self):
        self.files = MemFileStore()
        store, _ = open_store(self.files)
        store.save_hard_state(1, "n1")
        store.replace_log_suffix(1, ops(10))  # segments 1, 4, 7 and 10

    def edit(self, path, change):
        self.files.replace(path, change(self.files.read(path)))

    def test_a_torn_tail_of_the_last_segment_is_cut_off(self):
        whole = self.files.read(segment_path(10))
        self.files.append(segment_path(10), record(b'{"c":11,"i":11,"k":"op","t":1}')[:20])
        store, restored = open_store(self.files)
        self.assertEqual(list(restored.log), ops(10))
        self.assertEqual(self.files.read(segment_path(10)), whole)
        store.replace_log_suffix(11, ops(1, first=11))
        self.assertEqual(list(open_store(self.files)[1].log), ops(11))

    def test_a_last_segment_without_a_whole_entry_is_removed(self):
        for content in (b"", b"\x00" * 30, record(b'{"c":13,"i":13,"k":"op","t":1}')[:30]):
            with self.subTest(content=content):
                self.files.replace(segment_path(13), content)
                self.edit(segment_path(10), lambda data: data + record(b'{"c":11,"i":11,"k":"op","t":1}')
                          + record(b'{"c":12,"i":12,"k":"op","t":1}'))
                _, restored = open_store(self.files)
                self.assertEqual(len(restored.log), 12)
                self.assertNotIn(segment_path(13), self.files.list("log/"))
                open_store(self.files)[0].replace_log_suffix(11, [])

    def test_damage_in_the_middle_stops_the_node(self):
        self.edit(segment_path(4), lambda data: flip(data, HEADER_SIZE + 2))
        self.assertEqual(open_error(self.files), "damaged_log")

    def test_a_torn_tail_in_a_segment_that_is_not_the_last_stops_the_node(self):
        # Cut short, an entry is missing. With bytes after the last record none is, but the
        # segment was flushed before the next one started, so those bytes are damage too.
        whole = self.files.read(segment_path(4))
        for content in (whole[:-3], whole + b"\x00" * 5):
            with self.subTest(content=content):
                self.files.replace(segment_path(4), content)
                self.assertEqual(open_error(self.files), "damaged_log")

    def test_a_missing_segment_stops_the_node(self):
        self.files.remove(segment_path(4))
        self.assertEqual(open_error(self.files), "damaged_log")

    def test_a_segment_named_after_another_entry_stops_the_node(self):
        data = self.files.read(segment_path(1))
        self.files.remove(segment_path(1))
        self.files.replace(segment_path(2), data)
        self.assertEqual(open_error(self.files), "damaged_log")

    def test_a_record_that_is_not_the_next_entry_stops_the_node(self):
        for payload in (b'{"x":1}', b'{"c":12,"i":12,"k":"op","t":1}', b'{"c":11, "i":11,"k":"op","t":1}'):
            with self.subTest(payload=payload):
                self.files.append(segment_path(10), record(payload))
                self.assertEqual(open_error(self.files), "damaged_log")
                self.edit(segment_path(10), lambda data: data[:-len(record(payload))])

    def test_an_unexpected_file_in_the_log_directory_stops_the_node(self):
        self.files.append("log/notes.txt", b"")
        self.assertEqual(open_error(self.files), "damaged_log")

    def test_a_missing_or_damaged_hardstate_stops_a_node_that_has_a_log(self):
        good = self.files.read("hardstate")
        for content in (None, b"", good[:-1], flip(good, 12), good + good, record(b'{"term":1}'),
                        record(b'{"term":-1,"voted_for":null}'), record(b'{"term":1,"voted_for":7}'), record(b"[]")):
            with self.subTest(content=content):
                self.files.remove("hardstate")
                if content is not None:
                    self.files.replace("hardstate", content)
                self.assertEqual(open_error(self.files), "damaged_hardstate")

    def test_nothing_is_changed_when_the_node_stops(self):
        self.files.append(segment_path(10), b"torn")
        self.files.remove("hardstate")
        before = files_of(self.files)
        self.assertEqual(open_error(self.files), "damaged_hardstate")
        self.assertEqual(files_of(self.files), before)


if __name__ == "__main__":
    unittest.main()
