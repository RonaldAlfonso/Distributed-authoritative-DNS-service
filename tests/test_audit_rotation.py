"""The audit file cut in segments (DS-03 8.5): the names of the files, the chain across them, the writer that moves to a new file
and removes the oldest, and the check of the files of one node.
"""
import os
import subprocess
import sys
import tempfile
import unittest

from p18.adapters import audit_check
from p18.adapters.audit_log import PATH, AuditLog
from p18.adapters.storage_fs import FsFileStore
from p18.adapters.storage_mem import MemFileStore
from p18.core import audit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_audit_log import Calls, FailingDisk, entry  # noqa: E402

LINE = len(audit.encode_record(entry(10), 10, "ab" * 32))  # the longest record of these tests
MAX = 3 * LINE + LINE // 4  # three records to a file


def segments(files):
    """``[(first seq, bytes)]`` of the audit files on ``files``."""
    found = [(audit.segment_first(name), name) for name in files.list(PATH)]
    return sorted((first, files.read(name)) for first, name in found if first is not None)


def write(log, count, start=1):
    return [log.write(entry(number), durable=False) for number in range(start, start + count)]


class NamesTest(unittest.TestCase):
    def test_the_first_file_and_the_ones_after_it(self):
        self.assertEqual([audit.segment_name(n) for n in (1, 2, 1000)], ["audit.log", "audit.log.2", "audit.log.1000"])
        for first in (1, 2, 17, 10 ** 12):
            self.assertEqual(audit.segment_first(audit.segment_name(first)), first)

    def test_names_that_are_not_audit_files(self):
        for name in ("audit.log.1", "audit.log.0", "audit.log.07", "audit.log.", "audit.log.x", "audit.log.-3", "audit.log.3.tmp",
                     "audit.logs", "audit.log.\u0663", "log/0001", "audit.log.+5", "audit.log. 5"):
            self.assertIsNone(audit.segment_first(name), name)

    def test_a_tail_is_numbered_from_the_first_seq_of_its_file(self):
        line = audit.encode_record(entry(1), 41, "ab" * 32)
        self.assertEqual(audit.read_tail(b"", 41), audit.Tail(41, None, 0))
        self.assertEqual(audit.read_tail(line, 41), audit.Tail(42, audit.line_hash(line), len(line)))
        self.assertEqual(audit.read_tail(b"damaged\n" * 2, 41).seq, 43)  # a damaged last line: its place in the file


class WriterTest(unittest.TestCase):
    def setUp(self):
        self.files = MemFileStore()
        self.log = AuditLog(self.files, "n0", max_bytes=MAX, keep=3)

    def test_a_record_that_would_pass_the_size_starts_a_new_file_and_the_chain_goes_on(self):
        self.assertEqual(write(self.log, 7), list(range(1, 8)))
        self.assertEqual(self.files.list(PATH), ["audit.log", "audit.log.4", "audit.log.7"])
        self.assertTrue(all(len(data) <= MAX for _, data in segments(self.files)))
        self.assertEqual(audit.check_segments(segments(self.files)), audit.SegmentsReport(7, 1))

    def test_one_record_larger_than_the_size_has_a_file_of_its_own(self):
        log = AuditLog(self.files, "n0", max_bytes=LINE // 2, keep=8)
        write(log, 3)
        self.assertEqual(self.files.list(PATH), ["audit.log", "audit.log.2", "audit.log.3"])
        self.assertEqual(audit.check_segments(segments(self.files)).records, 3)

    def test_the_oldest_files_beyond_keep_are_removed_and_the_check_says_where_the_rest_start(self):
        write(self.log, 13)
        self.assertEqual(self.files.list(PATH), ["audit.log.10", "audit.log.13", "audit.log.7"])
        self.assertEqual(audit.check_segments(segments(self.files)), audit.SegmentsReport(7, 7))

    def test_a_reopened_node_goes_on_in_its_newest_file(self):
        write(self.log, 5)
        again = AuditLog(self.files, "n0", max_bytes=MAX, keep=3)
        self.assertEqual(write(again, 4, 6), [6, 7, 8, 9])
        self.assertEqual(self.files.list(PATH), ["audit.log", "audit.log.4", "audit.log.7"])
        self.assertEqual(audit.check_segments(segments(self.files)), audit.SegmentsReport(9, 1))

    def test_a_torn_line_in_the_newest_file_is_cut_and_said(self):
        write(self.log, 5)
        whole = len(self.files.read("audit.log.4"))
        self.files.append("audit.log.4", b'{"torn')
        again = AuditLog(self.files, "n0", max_bytes=MAX, keep=3)
        self.assertEqual(again.notes, ("cut a torn last line off audit.log.4 at offset %d" % whole,))
        write(again, 1, 6)
        self.assertEqual(audit.check_segments(segments(self.files)), audit.SegmentsReport(6, 1))

    def test_a_new_file_with_nothing_whole_in_it_takes_the_chain_from_the_file_before(self):
        write(self.log, 3)
        self.files.append("audit.log.4", b'{"seq":4,"to')  # a crash in the first record of a new file
        again = AuditLog(self.files, "n0", max_bytes=MAX, keep=3)
        self.assertEqual(write(again, 2, 4), [4, 5])
        self.assertEqual(audit.check_segments(segments(self.files)), audit.SegmentsReport(5, 1))

    def test_the_file_left_is_flushed_and_so_is_the_first_record_of_the_new_one(self):
        files = Calls()
        log = AuditLog(files, "n0", max_bytes=MAX, keep=3)
        write(log, 4)
        self.assertEqual(files.calls, [("append", "audit.log")] * 3 + [("flush", "audit.log"), ("append", "audit.log.4"),
                                                                        ("flush", "audit.log.4")])
        files.crash()
        self.assertEqual(audit.check_segments(segments(files)), audit.SegmentsReport(4, 1))

    def test_a_power_cut_after_a_new_file_keeps_every_file_before_it_whole(self):
        write(self.log, 8)
        self.files.crash()  # the reads of the newest file were not flushed; every file before it was
        report = audit.check_segments(segments(self.files))
        self.assertEqual((report.records, report.broken_file), (7, None))

    def test_the_bounds_must_make_sense(self):
        for max_bytes, keep in ((0, 3), (MAX, 1)):
            with self.assertRaises(ValueError):
                AuditLog(MemFileStore(), "n0", max_bytes=max_bytes, keep=keep)

    def test_a_real_disk(self):
        with tempfile.TemporaryDirectory() as root:
            files = FsFileStore(root)
            write(AuditLog(files, "n0", max_bytes=MAX, keep=3), 8)
            again = FsFileStore(root)
            write(AuditLog(again, "n0", max_bytes=MAX, keep=3), 3, 9)
            self.assertEqual(sorted(os.listdir(root)), ["audit.log.10", "audit.log.4", "audit.log.7"])
            self.assertEqual(audit.check_segments(segments(again)), audit.SegmentsReport(8, 4))


class FailureTest(unittest.TestCase):
    """A failure at each step of a change of file leaves files that a reopened node and the check accept."""

    def setUp(self):
        self.files = FailingDisk()
        self.log = AuditLog(self.files, "n0", max_bytes=MAX, keep=3)
        write(self.log, 3)

    def assert_goes_on(self, log, start, count):
        write(log, count, start)
        report = audit.check_segments(segments(self.files))
        self.assertEqual((report.broken_file, report.records), (None, start + count - 1), report.reason)

    def test_the_flush_of_the_file_left_fails(self):
        self.files.fail_flush = True
        with self.assertRaises(OSError):
            self.log.write(entry(4), durable=False)
        self.assertEqual(self.files.list(PATH), ["audit.log"])  # the new file was not begun
        self.assert_goes_on(self.log, 4, 3)

    def test_the_first_append_of_the_new_file_is_cut_short(self):
        self.log.flush()
        self.files.cut_append = True
        with self.assertRaises(OSError):
            self.log.write(entry(4), durable=False)
        self.assertEqual(self.files.list(PATH), ["audit.log"])  # the file with half a record is removed, as if never made
        self.assert_goes_on(self.log, 4, 3)
        self.assert_goes_on(AuditLog(self.files, "n0", max_bytes=MAX, keep=3), 7, 2)

    def test_the_first_flush_of_the_new_file_fails(self):
        self.log.flush()
        self.files.fail_flush = True
        with self.assertRaises(OSError):
            self.log.write(entry(4), durable=False)
        self.assert_goes_on(self.log, 4, 1)

    def test_a_crash_before_the_failed_new_file_is_removed(self):
        self.log.flush()
        self.files.append("audit.log.4", b"")  # what a crash between making the file and writing in it leaves
        self.assert_goes_on(AuditLog(self.files, "n0", max_bytes=MAX, keep=3), 4, 3)

    def test_a_file_that_cannot_be_removed_is_kept_and_tried_again(self):
        refused = []
        remove = self.files.remove

        def refuse_once(path):
            if not refused:
                refused.append(path)
                raise OSError(13, "permission denied")
            remove(path)

        self.files.remove = refuse_once
        write(self.log, 7, 4)  # the files 1, 4, 7: then 10 makes four, and 1 cannot go
        self.assertEqual((refused, self.files.list(PATH)), (["audit.log"], ["audit.log", "audit.log.10", "audit.log.4", "audit.log.7"]))
        write(self.log, 3, 11)  # 13: the next change of file removes both
        self.assertEqual(self.files.list(PATH), ["audit.log.10", "audit.log.13", "audit.log.7"])
        self.assertEqual(audit.check_segments(segments(self.files)), audit.SegmentsReport(7, 7))


class CheckSegmentsTest(unittest.TestCase):
    def setUp(self):
        files = MemFileStore()
        write(AuditLog(files, "n0", max_bytes=MAX, keep=8), 10)
        self.files = segments(files)  # 1-3, 4-6, 7-9, 10

    def check(self, files):
        return audit.check_segments(files)

    def test_whole(self):
        self.assertEqual(self.check(self.files), audit.SegmentsReport(10, 1))
        self.assertEqual(self.check([]), audit.SegmentsReport(0, 0))

    def test_one_file_alone_is_the_old_check(self):
        first, data = self.files[0]
        self.assertEqual(self.check([(first, data)]).records, audit.check_chain(data).records)

    def test_a_file_removed_between_two_others(self):
        report = self.check(self.files[:1] + self.files[2:])
        self.assertEqual((report.records, report.broken_file, report.broken_line), (3, "audit.log.7", 1))
        self.assertIn("starts at seq 7 where 4 was due", report.reason)

    def test_a_changed_record_in_a_file_shows_at_the_first_line_of_the_next_file(self):
        first, data = self.files[1]
        changed = data.replace(b'"time_ms":6', b'"time_ms":9')
        report = self.check(self.files[:1] + [(first, changed)] + self.files[2:])
        self.assertEqual((report.records, report.broken_file, report.broken_line), (6, "audit.log.7", 1))
        self.assertIn("the last line of audit.log.4", report.reason)

    def test_a_file_put_in_from_another_node(self):
        other = MemFileStore()
        write(AuditLog(other, "n1", max_bytes=MAX, keep=8), 6, 100)  # other requests: other records
        report = self.check(self.files[:1] + segments(other)[1:2] + self.files[2:])
        self.assertEqual((report.broken_file, report.broken_line), ("audit.log.4", 1))

    def test_a_torn_line_is_allowed_only_at_the_end_of_the_newest_file(self):
        first, data = self.files[-1]
        self.assertEqual(self.check(self.files[:-1] + [(first, data + b'{"to')]), audit.SegmentsReport(10, 1, torn=True))
        first, data = self.files[1]
        report = self.check(self.files[:1] + [(first, data + b'{"to')] + self.files[2:])
        self.assertEqual((report.broken_file, report.broken_line, report.torn), ("audit.log.4", 4, False))

    def test_the_oldest_files_removed_by_the_writer_are_not_a_break(self):
        self.assertEqual(self.check(self.files[2:]), audit.SegmentsReport(4, 7))

    def test_records_cut_from_the_start_of_the_only_file_left_are_a_break(self):
        first, data = self.files[1]
        report = self.check([(first, data.split(b"\n", 1)[1])] + self.files[2:])  # seq 5 in a file named for 4
        self.assertEqual((report.broken_file, report.broken_line), ("audit.log.4", 1))


class CommandTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        files = FsFileStore(self.root)
        write(AuditLog(files, "n0", max_bytes=MAX, keep=3), 11)  # 4-6, 7-9, 10-11 left

    def run_check(self, *argv):
        import io
        out, err = io.StringIO(), io.StringIO()
        return audit_check.main(list(argv), out=out, err=err), out.getvalue() + err.getvalue()

    def test_a_directory_and_its_audit_log_path_check_every_file(self):
        for where in (self.root, os.path.join(self.root, "audit.log")):
            status, text = self.run_check(where)
            self.assertEqual(status, 0, text)
            self.assertIn("3 files, 8 records from seq 4", text)
            self.assertIn("removed with their files", text)

    def test_a_file_removed_from_the_middle_is_reported(self):
        os.remove(os.path.join(self.root, "audit.log.7"))
        status, text = self.run_check(self.root)
        self.assertEqual(status, 1)
        self.assertIn("audit.log.10 line 1", text)

    def test_a_directory_with_no_audit_file(self):
        status, text = self.run_check(tempfile.mkdtemp())
        self.assertEqual(status, 2)
        self.assertIn("no audit file", text)


class GoldenTest(unittest.TestCase):
    def test_the_file_the_go_writer_replays_is_up_to_date(self):
        golden = os.path.join(os.path.dirname(os.path.abspath(__file__)), "golden")
        env = dict(os.environ, PYTHONPATH=os.path.join(os.path.dirname(golden), "..", "src"))
        done = subprocess.run([sys.executable, os.path.join(golden, "build_audit_rotation.py"), "--check"], env=env,
                              capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)


if __name__ == "__main__":
    unittest.main()
