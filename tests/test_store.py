import hashlib
import random
import struct
import unittest
import zlib

from p18.adapters.storage_mem import MemFileStore
from p18.core.canonical import encode_json
from p18.core.raft import Entry, Restored
from p18.core.store import (HEADER_SIZE, MAX_PAYLOAD, Hint, Meta, Record, Scan, Snapshot, Tail, decode_entry,
                            decode_hint, decode_meta, decode_snapshot, encode_entry, encode_meta, encode_record,
                            encode_snapshot, read_records, recover, segment_path, snapshot_indexes, snapshot_path)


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
        self.assertEqual(payload_of(7, Entry(2, command)),
                         b'{"at":1,"i":7,"id":"x","k":"op","op":{},"p":"admin","t":2}')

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


NODE = Meta("n1", "g1")


def recovered_from(files, meta=NODE, segment_size=SMALL):
    recovered, error = recover(files, meta, segment_size=segment_size)
    assert error is None, error
    return recovered


def open_store(files, segment_size=SMALL):
    recovered = recovered_from(files, segment_size=segment_size)
    return recovered.store, recovered.restored


def open_error(files, meta=NODE):
    recovered, error = recover(files, meta, segment_size=SMALL)
    assert recovered is None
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

    def test_a_new_node_is_empty_and_writes_only_meta(self):
        self.assertEqual(self.reopen(), Restored())
        self.assertEqual(files_of(self.files), {"meta": encode_meta(NODE)})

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
        for content in (None, b"", good[:-1], flip(good, 12), good + good, good + b"\x00", record(b'{"term":1}'),
                        record(b'{"term":-1,"voted_for":null}'), record(b'{"term":1,"voted_for":7}'), record(b"[]")):
            with self.subTest(content=content):
                self.files.remove("hardstate")
                if content is not None:
                    self.files.replace("hardstate", content)
                self.assertEqual(open_error(self.files), "damaged_hardstate")

    def test_nothing_is_changed_when_the_node_stops(self):
        # Every check comes before any repair, so the files stay as they were for an operator.
        self.files.append(segment_path(10), b"torn")
        self.files.append("hardstate.tmp", b"half")
        for damage, code in ((lambda: self.files.remove("hardstate"), "damaged_hardstate"),
                             (lambda: self.files.remove("meta"), "damaged_meta")):
            with self.subTest(code=code):
                damage()
                before = files_of(self.files)
                self.assertEqual(open_error(self.files), code)
                self.assertEqual(files_of(self.files), before)


class RecoverTest(unittest.TestCase):
    """The parts of DS-03 6.5 beyond the log and the hardstate."""

    def setUp(self):
        self.files = MemFileStore()
        self.store, _ = open_store(self.files)
        self.store.save_hard_state(2, "n1")
        self.store.replace_log_suffix(1, ops(4) + ops(6, term=2, first=5))  # entries 1-4 in term 1, 5-10 in term 2

    def recovered(self):
        return recovered_from(self.files)

    def test_a_new_node_writes_meta_and_starts_empty(self):
        recovered = recovered_from(MemFileStore())
        self.assertEqual((recovered.restored, recovered.snapshot, recovered.last_current_ms, recovered.notes),
                         (Restored(), None, None, ()))

    def test_the_files_of_another_node_or_group_are_refused(self):
        for meta in (Meta("n2", "g1"), Meta("n1", "g2")):
            with self.subTest(meta=meta):
                self.assertEqual(open_error(self.files, meta), "wrong_node")

    def test_a_missing_meta_or_another_format_stops_the_node(self):
        self.files.replace("meta", record(b'{"format":2}'))
        self.assertEqual(open_error(self.files), "unknown_format")
        self.files.remove("meta")
        self.assertEqual(open_error(self.files), "damaged_meta")

    def test_tmp_files_are_deleted_and_reported(self):
        for path in ("hardstate.tmp", "snapshots/00000000000000000008.snap.tmp"):
            self.files.append(path, b"half")
        recovered = self.recovered()
        self.assertEqual([path for path in self.files.list("") if path.endswith(".tmp")], [])
        self.assertEqual(len([note for note in recovered.notes if note.startswith("deleted")]), 2)

    def test_a_crash_while_the_node_was_created_leaves_a_new_node(self):
        files = MemFileStore()
        files.append("meta.tmp", b"half")
        recovered = recovered_from(files)
        self.assertEqual(recovered.restored, Restored())
        self.assertEqual(files_of(files), {"meta": encode_meta(NODE)})

    def test_the_newest_snapshot_is_used(self):
        self.store.save_snapshot(Snapshot(4, 1, b'{"at":4}'))
        self.store.save_snapshot(Snapshot(8, 2, b'{"at":8}'))
        recovered = self.recovered()
        self.assertEqual(recovered.snapshot, Snapshot(8, 2, b'{"at":8}'))
        self.assertEqual(recovered.restored.applied, 8)
        self.assertEqual(len(recovered.restored.log), 10, "the whole log, until compaction exists")

    def test_a_damaged_snapshot_is_skipped_for_the_previous_one_or_the_log(self):
        self.store.save_snapshot(Snapshot(4, 1, b'{"at":4}'))
        self.store.save_snapshot(Snapshot(8, 2, b'{"at":8}'))
        good = self.files.read(snapshot_path(8))
        self.files.replace(snapshot_path(8), flip(good, 30))
        recovered = self.recovered()
        self.assertEqual(recovered.snapshot, Snapshot(4, 1, b'{"at":4}'))
        self.assertIn("skipped snapshots/00000000000000000008.snap: bad_snapshot", recovered.notes[0])
        self.files.replace(snapshot_path(4), b"")
        recovered = self.recovered()
        self.assertIsNone(recovered.snapshot)
        self.assertEqual((recovered.restored.applied, len(recovered.notes)), (0, 2))

    def test_a_snapshot_named_after_another_entry_is_skipped(self):
        self.files.replace(snapshot_path(9), snapshot_bytes(Snapshot(4, 1, b"{}")))  # named after another entry
        recovered = self.recovered()
        self.assertIsNone(recovered.snapshot)
        self.assertTrue(recovered.notes[0].startswith("skipped " + snapshot_path(9)))

    def test_a_snapshot_that_disagrees_with_the_log_means_an_installation_was_cut(self):
        """A node never disagrees with its own snapshot (it holds applied entries, and those are not replaced). A whole snapshot with another
        term at its entry is one received from the leader, written before the old log was removed: the log is what is left of the old one."""
        self.files.replace(snapshot_path(8), snapshot_bytes(Snapshot(8, 1, b'{"at":8}')))  # entry 8 has term 2 in the log
        recovered = self.recovered()
        self.assertEqual(recovered.snapshot, Snapshot(8, 1, b'{"at":8}'))
        self.assertEqual((recovered.restored.log, recovered.restored.base, recovered.restored.base_term, recovered.restored.applied), ((), 8, 1, 8))
        self.assertTrue(any("interrupted" in note for note in recovered.notes))
        self.assertEqual(self.files.list("log/"), [])
        self.assertEqual(self.recovered().notes, (), "the repair is complete: the next start has nothing to note")

    def test_a_crash_in_the_middle_of_installing_a_snapshot_over_a_divergent_log_recovers(self):
        """The case that used to stop the node with `damaged_snapshot` on a disk that was not damaged: many segments, the snapshot durable, and the
        oldest segments already removed, so that what is left starts at an entry after the first and does not agree with the snapshot."""
        files = MemFileStore()
        store, _ = open_store(files)
        store.save_hard_state(9, "n1")
        store.replace_log_suffix(1, ops(40, term=1))
        self.assertGreater(len(files.list("log/")), 3, "the test needs several segments")
        store.save_snapshot(Snapshot(25, 9, b'{"at":25}'))
        for path in files.list("log/")[:3]:  # the installation removed the oldest segments, and the power went
            files.remove(path)
        recovered = recovered_from(files)
        self.assertEqual(recovered.snapshot, Snapshot(25, 9, b'{"at":25}'))
        self.assertEqual((recovered.restored.base, recovered.restored.log, recovered.restored.applied), (25, (), 25))

    def test_a_damaged_snapshot_that_the_log_cannot_replace_stops_the_node(self):
        """A follower that installed a snapshot at 5000 has no log behind it. If that file is damaged, starting blank would keep its term and its
        vote and forget 5000 applied entries; with an older snapshot present it would silently go back to that one."""
        files = MemFileStore()
        store, _ = open_store(files)
        store.save_hard_state(3, "n2")
        store.install_snapshot(Snapshot(5000, 3, b'{"at":5000}'))
        files.replace(snapshot_path(5000), flip(files.read(snapshot_path(5000)), 30))
        self.assertEqual(open_error(files), "damaged_snapshot")

    def test_an_older_snapshot_does_not_hide_the_loss_of_the_newest(self):
        files = MemFileStore()
        store, _ = open_store(files)
        store.save_hard_state(3, "n2")
        store.save_snapshot(Snapshot(40, 3, b'{"at":40}'))
        store.install_snapshot(Snapshot(5000, 3, b'{"at":5000}'))
        files.replace(snapshot_path(5000), b"")
        self.assertEqual(open_error(files), "damaged_snapshot")

    def test_a_damaged_newest_snapshot_is_skipped_when_the_log_still_reaches_it(self):
        self.store.save_snapshot(Snapshot(4, 1, b'{"at":4}'))
        self.store.save_snapshot(Snapshot(8, 2, b'{"at":8}'))
        self.files.replace(snapshot_path(8), b"")
        self.assertEqual(self.recovered().snapshot, Snapshot(4, 1, b'{"at":4}'))  # the log ends at 10: nothing is missing

    def test_installing_a_snapshot_removes_the_log_newest_first(self):
        """A crash at any point of the removal then leaves a log without a gap, behind a snapshot that is ahead of it."""
        files = MemFileStore()
        store, _ = open_store(files)
        store.save_hard_state(1, None)
        store.replace_log_suffix(1, ops(40, term=1))
        order = []
        real = files.remove
        files.remove = lambda path: (order.append(path), real(path))[1]
        store.install_snapshot(Snapshot(25, 9, b'{"at":25}'))
        logs = [path for path in order if path.startswith("log/")]
        self.assertEqual(logs, sorted(logs, reverse=True))

    def test_a_snapshot_ahead_of_the_whole_log_is_taken_and_the_log_is_dropped(self):
        """A snapshot installed from the leader is written before the old log is removed, so a crash in between leaves this."""
        self.store.save_snapshot(Snapshot(12, 2, b'{"at":12}'))
        recovered = self.recovered()
        self.assertEqual(recovered.snapshot, Snapshot(12, 2, b'{"at":12}'))
        self.assertEqual((recovered.restored.log, recovered.restored.base, recovered.restored.base_term, recovered.restored.applied), ((), 12, 2, 12))
        self.assertTrue(any(note.startswith("dropped the log") for note in recovered.notes))
        self.assertEqual(self.files.list("log/"), [])  # the repair removed it, and the next recovery has nothing to note
        self.assertEqual(self.recovered().notes, ())

    def test_applied_is_the_snapshot_or_the_committed_entries_of_the_hint(self):
        self.store.save_snapshot(Snapshot(4, 1, b"{}"))
        for commit, applied in ((7, 7), (2, 4), (0, 4), (10, 10)):
            with self.subTest(commit=commit):
                self.store.save_hint(Hint(1000, commit))
                recovered = self.recovered()
                self.assertEqual((recovered.restored.applied, recovered.last_current_ms), (applied, 1000))
                self.assertEqual(recovered.notes, ())

    def test_a_node_whose_log_ends_before_its_commit_hint_does_not_start(self):
        """The hint only covers entries that were on the disk, and the node acknowledged them. Missing ones were part of a majority, and a node that
        votes without them can elect a leader that does not have them."""
        self.store.save_hint(Hint(1000, 50))
        before = files_of(self.files)
        self.assertEqual(open_error(self.files), "damaged_log")
        self.assertEqual(files_of(self.files), before, "a node that stops leaves its files as they were")

    def test_the_log_shortened_below_the_hint_is_refused_and_a_torn_tail_above_it_is_not(self):
        self.store.save_hint(Hint(1000, 8))
        path = self.files.list("log/")[-1]
        data = self.files.read(path)
        self.files.truncate(path, len(data) - 5)  # the last entry cut short: entry 10, above the hint
        self.assertEqual(self.recovered().restored.applied, 8)
        self.store, _ = open_store(self.files)
        for entry_path in reversed(self.files.list("log/")):  # now remove entries down to below the hint
            self.files.remove(entry_path)
            if len(self.files.list("log/")) < 2:
                break
        self.assertEqual(open_error(self.files), "damaged_log")

    def test_without_a_good_hint_the_node_starts_expired_and_replays_nothing(self):
        recovered = self.recovered()
        self.assertEqual((recovered.restored.applied, recovered.last_current_ms, recovered.notes), (0, None, ()))
        self.files.replace("hint", b"damaged")
        recovered = self.recovered()
        self.assertEqual((recovered.restored.applied, recovered.last_current_ms), (0, None))
        self.assertEqual(recovered.notes, ("ignored a damaged hint: the node starts Expired",))

    def test_a_snapshot_without_a_hardstate_stops_the_node(self):
        files = MemFileStore()
        store, _ = open_store(files)
        store.save_snapshot(Snapshot(4, 1, b"{}"))
        self.assertEqual(open_error(files), "damaged_hardstate")

    def test_a_torn_tail_is_reported(self):
        self.files.append(segment_path(10), b"\x00\x00\x00")
        end = len(record(b'{"c":10,"i":10,"k":"op","t":2}'))  # entry 10 is alone in its segment
        self.assertEqual(self.recovered().notes, ("cut a torn tail off %s at offset %d" % (segment_path(10), end),))


def snapshot_bytes(snapshot):
    data, error = encode_snapshot(snapshot)
    assert error is None, error
    return data


def envelope(body, extra_length=0):
    """A snapshot file around any body, with a good digest."""
    data = b"P18SNAP1" + struct.pack(">Q", len(body) + extra_length) + body
    return data + hashlib.sha256(data).digest()


class SnapshotFormatTest(unittest.TestCase):
    def test_golden_vector(self):
        # Fixed bytes so that the Go version can check it writes the same snapshots.
        expected = (bytes.fromhex("503138534e4150310000000000000021") + b'{"clock_hi":7,"index":5,"term":2}'
                    + bytes.fromhex("87ce1f0deff3bcf5192d889545998b257521def0ff71750217860bf5df600d99"))
        self.assertEqual(snapshot_bytes(Snapshot(5, 2, b'{"clock_hi":7}')), expected)
        self.assertEqual(envelope(b'{"clock_hi":7,"index":5,"term":2}'), expected)

    def test_round_trip(self):
        zones, _ = encode_json({"zones": {"caf" + chr(0xE9) + ".test.": {"version": 3}}, "clock_hi": 12})
        for snapshot in (Snapshot(1, 1, b"{}"), Snapshot(5, 2, b'{"clock_hi":7}'), Snapshot(2 ** 40, 9, zones)):
            with self.subTest(snapshot=snapshot):
                self.assertEqual(decode_snapshot(snapshot_bytes(snapshot)), (snapshot, None))

    def test_a_state_that_is_not_a_canonical_json_object_is_refused(self):
        for snapshot in (Snapshot(1, 1, b"state"), Snapshot(1, 1, b"{ }"), Snapshot(1, 1, b"[]"),
                         Snapshot(1, 1, b'{"index":3}'), Snapshot(1, 1, b'{"term":3}'), Snapshot(0, 1, b"{}"),
                         Snapshot(1, 0, b"{}"), Snapshot(True, 1, b"{}")):
            with self.subTest(snapshot=snapshot):
                data, error = encode_snapshot(snapshot)
                self.assertIsNone(data)
                self.assertEqual(error.code, "bad_state")

    def test_damage_is_found(self):
        good = snapshot_bytes(Snapshot(5, 2, b'{"clock_hi":7}'))
        for data in (b"", good[:20], good[:-1], good + b"\x00", b"P18SNAP2" + good[8:], flip(good, 15),
                     flip(good, 20), flip(good, len(good) - 1), envelope(b'{"index":5, "term":2}'), envelope(b"[]"),
                     envelope(b'{"index":5}'), envelope(b'{"index":0,"term":2}'),
                     envelope(b'{"index":5,"term":2}', extra_length=1)):
            with self.subTest(data=data):
                snapshot, error = decode_snapshot(data)
                self.assertIsNone(snapshot)
                self.assertEqual(error.code, "bad_snapshot")


class SaveSnapshotTest(unittest.TestCase):
    def setUp(self):
        self.files = MemFileStore()
        self.store, _ = open_store(self.files)

    def saved(self):
        return {index: decode_snapshot(self.files.read(snapshot_path(index)))[0]
                for index in snapshot_indexes(self.files)}

    def test_a_snapshot_is_written_and_read_back(self):
        snapshot = Snapshot(5, 2, b'{"clock_hi":7}')
        self.store.save_snapshot(snapshot)
        self.assertEqual(self.files.list("snapshots/"), ["snapshots/00000000000000000005.snap"])
        self.assertEqual(self.saved(), {5: snapshot})

    def test_only_the_latest_two_are_kept(self):
        for index in (3, 5, 9):
            self.store.save_snapshot(Snapshot(index, 1, b"{}"))
        self.assertEqual(snapshot_indexes(self.files), [5, 9])

    def test_the_older_ones_are_deleted_after_the_new_one_is_written(self):
        recorder = Recorder(MemFileStore())
        store, _ = open_store(recorder)
        store.save_snapshot(Snapshot(3, 1, b"{}"))
        store.save_snapshot(Snapshot(5, 1, b"{}"))
        recorder.calls.clear()
        store.save_snapshot(Snapshot(9, 1, b"{}"))
        self.assertEqual(recorder.calls, [("replace", snapshot_path(9)), ("remove", snapshot_path(3))])

    def test_a_snapshot_survives_a_crash(self):
        self.store.save_snapshot(Snapshot(5, 2, b'{"clock_hi":7}'))
        self.files.crash()
        self.assertEqual(self.saved(), {5: Snapshot(5, 2, b'{"clock_hi":7}')})

    def test_a_snapshot_at_the_same_index_replaces_it(self):
        # Two snapshots of one index are equal, because applying is deterministic (DS-03 6.4).
        self.store.save_snapshot(Snapshot(5, 2, b'{"clock_hi":7}'))
        self.store.save_snapshot(Snapshot(5, 2, b'{"clock_hi":7}'))
        self.assertEqual(snapshot_indexes(self.files), [5])

    def test_an_older_snapshot_or_a_bad_state_changes_nothing(self):
        self.store.save_snapshot(Snapshot(9, 1, b"{}"))
        before = files_of(self.files)
        for snapshot in (Snapshot(5, 1, b"{}"), Snapshot(10, 1, b"not json")):
            with self.subTest(snapshot=snapshot), self.assertRaises(ValueError):
                self.store.save_snapshot(snapshot)
        self.assertEqual(files_of(self.files), before)

    def test_a_tmp_file_is_not_a_snapshot(self):
        self.files.append("snapshots/00000000000000000009.snap.tmp", b"half a snapshot")
        for index in (3, 5):
            self.store.save_snapshot(Snapshot(index, 1, b"{}"))
        self.assertEqual(snapshot_indexes(self.files), [3, 5])


class HintTest(unittest.TestCase):
    def setUp(self):
        self.files = MemFileStore()
        self.store, _ = open_store(self.files)

    def test_the_hint_is_one_record_read_back_after_a_crash(self):
        self.store.save_hint(Hint(1763490727000, 12))
        self.assertEqual(self.files.read("hint"), record(b'{"commit":12,"last_current_ms":1763490727000}'))
        self.store.save_hint(Hint(1763490728000, 15))
        self.files.crash()
        self.assertEqual(decode_hint(self.files.read("hint")), Hint(1763490728000, 15))

    def test_a_missing_or_damaged_hint_reads_as_none(self):
        good = record(b'{"commit":12,"last_current_ms":5}')
        for data in (None, b"", good[:-1], flip(good, 12), good + good, good + b"\x00", record(b'{"commit":12}'),
                     record(b'{"commit":-1,"last_current_ms":5}'), record(b'{"commit":true,"last_current_ms":5}'),
                     record(b'{"commit":12, "last_current_ms":5}'), record(b'{"commit":1,"last_current_ms":5,"x":0}')):
            with self.subTest(data=data):
                self.assertIsNone(decode_hint(data))

    def test_a_bad_hint_is_refused_and_changes_nothing(self):
        self.store.save_hint(Hint(5, 3))
        for hint in (Hint(-1, 3), Hint(5, -1), Hint(5, True), Hint(5.0, 3)):
            with self.subTest(hint=hint), self.assertRaises(ValueError):
                self.store.save_hint(hint)
        self.assertEqual(decode_hint(self.files.read("hint")), Hint(5, 3))


class JoiningTest(unittest.TestCase):
    """A node created in a group that already exists is marked, and the mark survives until it is cleared (DS-03 6.5 step 2)."""

    def test_a_new_node_keeps_the_joining_flag_it_was_created_with(self):
        files = MemFileStore()
        recovered, error = recover(files, NODE, segment_size=SMALL, joining=True)
        self.assertIsNone(error)
        self.assertTrue(recovered.store.meta.joining)
        again, error = recover(files, NODE, segment_size=SMALL)  # the next start does not ask again: the files say what the node is
        self.assertTrue(again.store.meta.joining)
        again, error = recover(files, NODE, segment_size=SMALL, joining=False)
        self.assertTrue(again.store.meta.joining, "a configuration cannot clear it")

    def test_a_node_created_as_a_founder_is_not_joining(self):
        recovered, _ = recover(MemFileStore(), NODE, segment_size=SMALL)
        self.assertFalse(recovered.store.meta.joining)

    def test_update_meta_is_durable_and_leaves_the_owner_alone(self):
        files = MemFileStore()
        recovered, _ = recover(files, NODE, segment_size=SMALL, joining=True)
        recovered.store.update_meta(joining=False, boot_ms=1234)
        again, error = recover(files, NODE, segment_size=SMALL)
        self.assertIsNone(error)
        self.assertEqual(again.store.meta, Meta("n1", "g1", False, 1234))
        self.assertEqual(open_error(files, Meta("n2", "g1")), "wrong_node")  # still the files of n1

    def test_what_else_is_in_meta_is_checked(self):
        for body in (b'{"boot":-1,"format":1,"group":"g1","joining":false,"node":"n1"}', b'{"boot":0,"format":1,"group":"g1","joining":"no","node":"n1"}',
                     b'{"boot":0,"format":1,"group":"g1","node":"n1"}'):
            with self.subTest(body=body):
                value, error = decode_meta(record(body))
                self.assertIsNone(value)
                self.assertEqual(error.code, "damaged_meta")


class MetaTest(unittest.TestCase):
    def test_golden_vector_and_round_trip(self):
        data = encode_meta(Meta("n1", "g1"))
        self.assertEqual(data, record(b'{"boot":0,"format":1,"group":"g1","joining":false,"node":"n1"}'))
        old = record(b'{"format":1,"group":"g1","node":"n1"}')  # what the first version wrote: a member of a group created with it, no boot number
        self.assertEqual(decode_meta(old)[0], Meta("n1", "g1", False, 0))
        self.assertEqual(decode_meta(data), (Meta("n1", "g1"), None))

    def test_another_format_version_is_reported_as_such(self):
        # Checked before the other fields: a later version may have different ones.
        for payload in (b'{"format":2}', b'{"format":2,"group":"g1","node":"n1","shards":4}'):
            with self.subTest(payload=payload):
                meta, error = decode_meta(record(payload))
                self.assertIsNone(meta)
                self.assertEqual(error.code, "unknown_format")

    def test_damage_is_found(self):
        good = encode_meta(Meta("n1", "g1"))
        for data in (b"", good[:-1], flip(good, 12), good + good, good + b"\x00", record(b"[]"),
                     record(b'{"node":"n1"}'),
                     record(b'{"format":0,"group":"g1","node":"n1"}'),
                     record(b'{"format":true,"group":"g1","node":"n1"}'),
                     record(b'{"format":1,"group":"g1"}'), record(b'{"format":1,"group":"g1","node":""}'),
                     record(b'{"format":1,"group":"g1","node":7}'),
                     record(b'{"format":1,"group":"g1","node":"n1","x":0}'),
                     record(b'{"format":1, "group":"g1","node":"n1"}')):
            with self.subTest(data=data):
                meta, error = decode_meta(data)
                self.assertIsNone(meta)
                self.assertEqual(error.code, "damaged_meta")

    def test_a_node_and_a_group_need_names(self):
        for meta in (Meta("", "g1"), Meta("n1", ""), Meta(1, "g1")):
            with self.subTest(meta=meta), self.assertRaises(ValueError):
                encode_meta(meta)


if __name__ == "__main__":
    unittest.main()


class CompactionTest(unittest.TestCase):
    """DS-03 6.4: whole segments before a snapshot are removed, and a node whose log starts late recovers from the snapshot and what follows."""

    def setUp(self):
        self.files = MemFileStore()
        self.store, _ = open_store(self.files)
        self.store.save_hard_state(1, None)
        self.store.replace_log_suffix(1, ops(12))  # four segments of three entries with SMALL

    def segments(self):
        return self.files.list("log/")

    def test_only_whole_segments_before_the_point_are_removed_and_the_newest_stays(self):
        self.assertEqual(len(self.segments()), 4)
        self.assertEqual(self.store.compact(5), 1)  # segment 1-3 holds only entries before 5, segment 4-6 holds entry 5
        self.assertEqual([p[-24:] for p in self.segments()], ["00000000000000000004.seg", "00000000000000000007.seg", "00000000000000000010.seg"])
        self.assertEqual(self.store.compact(5), 0)
        self.assertEqual(self.store.compact(1000), 2)  # the last segment is never removed
        self.assertEqual(len(self.segments()), 1)
        self.assertEqual(self.store.last_index(), 12)

    def test_a_log_that_starts_late_is_read_back_with_its_base_and_with_a_snapshot(self):
        self.store.save_snapshot(Snapshot(8, 1, b'{"at":8}'))
        self.store.compact(8)
        recovered = recovered_from(self.files)
        self.assertEqual((recovered.restored.base, len(recovered.restored.log), recovered.snapshot.index), (6, 6, 8))
        self.assertIsNone(recovered.restored.base_term)  # the term of entry 6 is not on disk; nothing needs it while the log holds entries
        self.assertEqual(recovered.restored.applied, 8)
        self.assertEqual(recovered.store.last_index(), 12)

    def test_the_store_goes_on_writing_after_a_compaction_and_a_restart(self):
        self.store.save_snapshot(Snapshot(8, 1, b"{}"))
        self.store.compact(8)
        recovered = recovered_from(self.files)
        recovered.store.replace_log_suffix(13, ops(2, first=13))
        recovered.store.replace_log_suffix(11, ops(1, term=2, first=11))  # a cut inside the log that is held
        again = recovered_from(self.files)
        self.assertEqual((again.restored.base, again.restored.log[-1].term, again.store.last_index()), (6, 2, 11))
        with self.assertRaises(ValueError):
            again.store.replace_log_suffix(6, ops(1, first=6))  # compacted: cannot be written

    def test_a_log_that_starts_late_without_a_snapshot_stops_the_node(self):
        self.store.save_snapshot(Snapshot(8, 1, b"{}"))
        self.store.compact(8)
        self.files.replace(snapshot_path(8), flip(self.files.read(snapshot_path(8)), 30))
        self.assertEqual(open_error(self.files), "damaged_snapshot")

    def test_an_older_snapshot_is_used_when_the_newest_is_damaged_and_the_log_reaches_back_to_it(self):
        self.store.save_snapshot(Snapshot(7, 1, b'{"at":7}'))
        self.store.save_snapshot(Snapshot(10, 1, b'{"at":10}'))
        self.store.compact(7)  # keeps the segment of entry 7
        self.files.replace(snapshot_path(10), flip(self.files.read(snapshot_path(10)), 30))
        recovered = recovered_from(self.files)
        self.assertEqual((recovered.snapshot.index, recovered.restored.base), (7, 6))

    def test_a_snapshot_that_ends_before_the_log_starts_leaves_a_gap_and_is_skipped(self):
        self.store.save_snapshot(Snapshot(2, 1, b"{}"))
        self.store.save_snapshot(Snapshot(8, 1, b"{}"))
        self.store.compact(8)
        self.files.replace(snapshot_path(8), flip(self.files.read(snapshot_path(8)), 30))
        self.assertEqual(open_error(self.files), "damaged_snapshot")  # the one at 2 is older than the log: entries 3 to 6 are nowhere

    def test_installing_a_snapshot_replaces_the_log_and_the_next_entry_follows_it(self):
        self.store.install_snapshot(Snapshot(20, 3, b'{"at":20}'))
        self.assertEqual((self.segments(), self.store.last_index()), ([], 20))
        self.store.replace_log_suffix(21, ops(2, term=3, first=21))
        recovered = recovered_from(self.files)
        self.assertEqual((recovered.restored.base, recovered.restored.base_term, len(recovered.restored.log), recovered.restored.applied), (20, 3, 2, 20))
        with self.assertRaises(ValueError):
            self.store.replace_log_suffix(5, ops(1, first=5))

    def test_a_crash_in_the_middle_of_an_install_is_recovered(self):
        """The snapshot is written first. Whatever of the old log is left when the power goes off, recovery drops it."""
        self.store.save_snapshot(Snapshot(20, 3, b'{"at":20}'))
        self.files.remove(self.segments()[0])  # the first of the removals, and then the power went off
        recovered = recovered_from(self.files)
        self.assertEqual((recovered.restored.log, recovered.restored.base, recovered.restored.applied), ((), 20, 20))
        self.assertEqual(self.segments(), [])

    def test_the_snapshot_file_and_the_indexes_can_be_read_back_for_sending(self):
        self.store.save_snapshot(Snapshot(4, 1, b"{}"))
        self.assertEqual(self.store.snapshot_indexes(), [4])
        self.assertEqual(self.store.snapshot_file(4), snapshot_bytes(Snapshot(4, 1, b"{}")))
        self.assertIsNone(self.store.snapshot_file(5))
