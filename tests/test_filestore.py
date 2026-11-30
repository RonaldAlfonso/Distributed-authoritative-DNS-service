import os
import tempfile
import threading
import unittest
from unittest import mock

from p18.adapters.storage_fs import MAX_OPEN, FsFileStore
from p18.adapters.storage_mem import MemFileStore


class FileStoreContract:
    """What every FileStore does. The file system adapter (A5) runs these tests too."""

    def make_store(self):
        raise NotImplementedError

    def setUp(self):
        self.store = self.make_store()

    def test_a_missing_file_reads_as_none(self):
        self.assertIsNone(self.store.read("hardstate"))

    def test_append_creates_the_file_and_adds_at_the_end(self):
        self.store.append("log/1.seg", b"ab")
        self.store.append("log/1.seg", b"cd")
        self.assertEqual(self.store.read("log/1.seg"), b"abcd")

    def test_an_empty_append_creates_an_empty_file(self):
        self.store.append("audit.log", b"")
        self.assertEqual(self.store.read("audit.log"), b"")

    def test_replace_sets_the_whole_content(self):
        self.store.append("hardstate", b"old content")
        self.store.replace("hardstate", b"new")
        self.assertEqual(self.store.read("hardstate"), b"new")

    def test_truncate_cuts_the_file(self):
        self.store.append("log/1.seg", b"abcdef")
        self.store.truncate("log/1.seg", 2)
        self.assertEqual(self.store.read("log/1.seg"), b"ab")
        self.store.truncate("log/1.seg", 0)
        self.assertEqual(self.store.read("log/1.seg"), b"")

    def test_truncate_beyond_the_end_or_of_a_missing_file_is_refused(self):
        self.store.append("log/1.seg", b"abc")
        with self.assertRaises(ValueError):
            self.store.truncate("log/1.seg", 4)
        with self.assertRaises(ValueError):
            self.store.truncate("log/2.seg", 0)
        self.assertEqual(self.store.read("log/1.seg"), b"abc")

    def test_remove_deletes_and_ignores_a_missing_file(self):
        self.store.append("snapshots/7.snap", b"x")
        self.store.remove("snapshots/7.snap")
        self.store.remove("snapshots/7.snap")
        self.assertIsNone(self.store.read("snapshots/7.snap"))

    def test_flush_of_a_missing_file_does_nothing(self):
        self.store.flush("hint")
        self.assertIsNone(self.store.read("hint"))

    def test_list_returns_matching_files_sorted_and_no_directories(self):
        for path in ("log/2.seg", "hardstate", "log/1.seg", "snapshots/7.snap"):
            self.store.append(path, b"x")
        self.assertEqual(self.store.list("log/"), ["log/1.seg", "log/2.seg"])
        self.assertEqual(self.store.list(""), ["hardstate", "log/1.seg", "log/2.seg", "snapshots/7.snap"])
        self.assertEqual(self.store.list("audit"), [])
        self.store.remove("snapshots/7.snap")
        self.assertEqual(self.store.list("snapshots/"), [])

    def test_invalid_paths_are_refused(self):
        for path in ("", "/hardstate", "log/", "log//1.seg", "./hardstate", "log/../meta", "hard" + chr(0) + "state"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.store.append(path, b"x")


class MemFileStoreContractTest(FileStoreContract, unittest.TestCase):
    def make_store(self):
        return MemFileStore()


def temporary_root(test):
    tmp = tempfile.TemporaryDirectory()
    test.addCleanup(tmp.cleanup)
    return os.path.join(os.path.realpath(tmp.name), "node-a")


class FsFileStoreContractTest(FileStoreContract, unittest.TestCase):
    def make_store(self):
        return FsFileStore(temporary_root(self))


class FsFileStoreTest(unittest.TestCase):
    def setUp(self):
        self.root = temporary_root(self)
        self.store = FsFileStore(self.root)

    def test_the_root_is_created(self):
        self.assertTrue(os.path.isdir(self.root))

    def test_files_are_real_and_another_store_reads_them(self):
        self.store.append("log/1.seg", b"entry")
        self.store.flush("log/1.seg")
        with open(os.path.join(self.root, "log", "1.seg"), "rb") as f:
            self.assertEqual(f.read(), b"entry")
        self.assertEqual(FsFileStore(self.root).read("log/1.seg"), b"entry")

    def test_replace_leaves_no_tmp_file(self):
        self.store.replace("snapshots/7.snap", b"one")
        self.store.replace("snapshots/7.snap", b"two")
        self.assertEqual(os.listdir(os.path.join(self.root, "snapshots")), ["7.snap"])
        self.assertEqual(self.store.read("snapshots/7.snap"), b"two")

    def test_a_tmp_file_left_by_a_crash_is_listed_so_recovery_can_delete_it(self):
        os.makedirs(os.path.join(self.root, "snapshots"))
        with open(os.path.join(self.root, "snapshots", "7.snap.tmp"), "wb") as f:
            f.write(b"half a snapshot")
        self.assertEqual(self.store.list("snapshots/"), ["snapshots/7.snap.tmp"])
        self.store.remove("snapshots/7.snap.tmp")
        self.assertEqual(self.store.list(""), [])

    def test_a_directory_is_not_a_file(self):
        self.store.append("log/1.seg", b"x")
        self.assertIsNone(self.store.read("log"))
        self.store.flush("log")
        self.store.remove("log")
        self.assertEqual(self.store.read("log/1.seg"), b"x")


@unittest.skipUnless(os.path.isdir("/proc/self/fd"), "needs /proc to name what was synced")
class FsFileStoreSyncTest(unittest.TestCase):
    """What reaches the disk cannot be observed without a power cut, so check the fsync calls."""

    def setUp(self):
        self.root = temporary_root(self)
        self.store = FsFileStore(self.root)
        self.synced = []
        real_fsync = os.fsync

        def record(fd):
            self.synced.append(os.path.relpath(os.readlink("/proc/self/fd/%d" % fd), self.root))
            real_fsync(fd)

        patcher = mock.patch("p18.adapters.storage_fs.os.fsync", side_effect=record)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_append_alone_syncs_nothing(self):
        self.store.append("log/1.seg", b"entry")
        self.assertEqual(self.synced, [])

    def test_the_first_flush_of_a_file_also_syncs_its_directories(self):
        self.store.append("log/1.seg", b"entry1")
        self.store.flush("log/1.seg")
        self.assertEqual(self.synced, ["log/1.seg", "log", "."])
        self.synced.clear()
        self.store.append("log/1.seg", b"entry2")
        self.store.flush("log/1.seg")
        self.assertEqual(self.synced, ["log/1.seg"])

    def test_a_new_process_syncs_the_directories_again(self):
        self.store.append("log/1.seg", b"entry1")
        self.store.flush("log/1.seg")
        again = FsFileStore(self.root)
        self.synced.clear()
        again.append("log/1.seg", b"entry2")
        again.flush("log/1.seg")
        self.assertEqual(self.synced, ["log/1.seg", "log", "."])

    def test_replace_syncs_the_new_content_before_the_rename_and_the_directory_after(self):
        self.store.replace("hardstate", b"term 3")
        self.assertEqual(self.synced, ["hardstate.tmp", "."])

    def test_remove_syncs_the_directory(self):
        self.store.append("log/1.seg", b"entry")
        self.store.flush("log/1.seg")
        self.synced.clear()
        self.store.remove("log/1.seg")
        self.assertEqual(self.synced, ["log"])


class FsFileStoreDescriptorTest(unittest.TestCase):
    """The descriptor that writes a file is the one that syncs it (the 'fsyncgate' lesson): a write-back error is reported to the descriptor that was open
    when it happened, so an fsync on a descriptor opened afterwards would say that all is well for data that never reached the disk."""

    def setUp(self):
        self.root = temporary_root(self)
        self.store = FsFileStore(self.root)
        self.addCleanup(self.store.close)
        self.opened, self.written, self.synced, self.closed, self.events = [], [], [], [], []
        real_open, real_write, real_fsync, real_close = os.open, os.write, os.fsync, os.close

        def spy_open(path, flags, *args, **kwargs):
            fd = real_open(path, flags, *args, **kwargs)
            if not flags & os.O_DIRECTORY:
                self.opened.append((os.path.relpath(path, self.root), fd))
            return fd

        def spy_write(fd, data):
            self.written.append(fd)
            return real_write(fd, data)

        def spy_fsync(fd):
            self.synced.append(fd)
            self.events.append(("fsync", fd))
            return real_fsync(fd)

        def spy_close(fd):
            self.closed.append(fd)
            self.events.append(("close", fd))
            return real_close(fd)

        for name, spy in (("open", spy_open), ("write", spy_write), ("fsync", spy_fsync), ("close", spy_close)):
            patcher = mock.patch("p18.adapters.storage_fs.os." + name, side_effect=spy)
            patcher.start()
            self.addCleanup(patcher.stop)

    def descriptors_of(self, path):
        return [fd for opened, fd in self.opened if opened == path.replace("/", os.sep)]

    def test_the_descriptor_that_wrote_is_the_one_that_syncs(self):
        self.store.append("log/1.seg", b"entry1")
        self.store.flush("log/1.seg")
        self.store.append("log/1.seg", b"entry2")
        self.store.flush("log/1.seg")
        (fd,) = self.descriptors_of("log/1.seg")  # opened once, for the whole life of the file in this store
        self.assertEqual(self.written, [fd, fd])
        self.assertEqual([f for f in self.synced if f == fd], [fd, fd])
        self.assertEqual(self.store.read("log/1.seg"), b"entry1entry2")

    def test_a_flush_without_a_write_in_this_store_opens_a_descriptor_and_syncs_it(self):
        FsFileStore(self.root).append("hint", b"x")  # written by another store (a previous process)
        self.opened.clear()
        self.store.flush("hint")
        (fd,) = self.descriptors_of("hint")
        self.assertIn(fd, self.synced)

    def test_a_write_that_is_short_is_finished(self):
        real_write = os.write

        def three_at_a_time(fd, data):
            return real_write(fd, bytes(data[:3]))

        with mock.patch("p18.adapters.storage_fs.os.write", side_effect=three_at_a_time):
            self.store.append("log/1.seg", b"0123456789")
        self.assertEqual(self.store.read("log/1.seg"), b"0123456789")

    def test_many_files_never_hold_more_descriptors_than_the_bound(self):
        for number in range(5 * MAX_OPEN):
            self.store.append("log/%d.seg" % number, b"x")
            self.assertLessEqual(self.store.open_descriptors(), MAX_OPEN)
        self.assertEqual(len(self.store.list("log/")), 5 * MAX_OPEN)
        self.assertEqual(len(self.closed), 5 * MAX_OPEN - MAX_OPEN)  # each one beyond the bound closed one
        self.store.close()
        self.assertEqual(self.store.open_descriptors(), 0)
        self.assertEqual(sorted(self.closed), sorted(fd for _, fd in self.opened))  # all that were opened are closed: none leaked

    def test_the_least_recently_used_descriptor_is_synced_before_it_is_closed(self):
        for number in range(MAX_OPEN):
            self.store.append("log/%d.seg" % number, b"x")
        self.store.append("log/0.seg", b"y")  # the first file is in use again, so the second is the one that goes
        (second,) = self.descriptors_of("log/1.seg")
        self.assertNotIn(second, self.synced)
        self.store.append("log/new.seg", b"z")
        self.assertEqual([fd for fd in self.synced if fd == second], [second])
        self.assertEqual([fd for fd in self.closed if fd == second], [second])
        self.assertLess(self.events.index(("fsync", second)), self.events.index(("close", second)))  # synced first, then closed
        self.assertEqual(self.store.read("log/1.seg"), b"x")  # and the file is as it was

    def test_a_store_that_is_dropped_gives_its_descriptors_back(self):
        import gc

        store = FsFileStore(os.path.join(self.root, "other"))
        for number in range(MAX_OPEN):
            store.append("%d.seg" % number, b"x")
        closed_before = len(self.closed)
        del store
        gc.collect()
        self.assertEqual(len(self.closed) - closed_before, MAX_OPEN)

    def test_appending_after_a_truncate_goes_to_the_new_end(self):
        self.store.append("log/1.seg", b"abcdef")
        self.store.truncate("log/1.seg", 2)
        self.store.append("log/1.seg", b"XY")
        self.store.flush("log/1.seg")
        self.assertEqual(self.store.read("log/1.seg"), b"abXY")

    def test_appending_after_a_replace_goes_to_the_new_file(self):
        self.store.append("hardstate", b"old")
        self.store.replace("hardstate", b"new")
        self.store.append("hardstate", b"!")
        self.assertEqual(self.store.read("hardstate"), b"new!")
        self.assertEqual(self.store.list(""), ["hardstate"])

    def test_appending_after_a_remove_makes_a_new_file(self):
        self.store.append("log/1.seg", b"first")
        self.store.remove("log/1.seg")
        self.store.append("log/1.seg", b"second")
        self.store.flush("log/1.seg")
        self.assertEqual(self.store.read("log/1.seg"), b"second")

    def test_a_remove_closes_the_descriptor(self):
        self.store.append("log/1.seg", b"x")
        (fd,) = self.descriptors_of("log/1.seg")
        self.store.remove("log/1.seg")
        self.assertIn(fd, self.closed)
        self.assertEqual(self.store.open_descriptors(), 0)

    def test_threads_writing_more_files_than_the_bound_lose_nothing(self):
        files, per_file, writers = 3 * MAX_OPEN, 40, 6
        errors = []

        def write(first):
            try:
                for n in range(per_file):
                    for number in range(first, files, writers):
                        self.store.append("log/%d.seg" % number, b"%d:%d\n" % (number, n))
                        if n % 10 == 0:
                            self.store.flush("log/%d.seg" % number)
            except BaseException as failure:  # noqa: BLE001 reported below, in the main thread
                errors.append(failure)

        threads = [threading.Thread(target=write, args=(first,)) for first in range(writers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        for number in range(files):
            lines = self.store.read("log/%d.seg" % number).splitlines()
            self.assertEqual(lines, [b"%d:%d" % (number, n) for n in range(per_file)])
        self.assertLessEqual(self.store.open_descriptors(), MAX_OPEN)

    def test_read_tail_returns_the_end_of_the_file_and_where_it_starts(self):
        self.store.append("audit.log", b"0123456789")
        self.assertEqual(self.store.read_tail("audit.log", 4), (6, b"6789"))
        self.assertEqual(self.store.read_tail("audit.log", 10), (0, b"0123456789"))
        self.assertEqual(self.store.read_tail("audit.log", 100), (0, b"0123456789"))
        self.assertIsNone(self.store.read_tail("missing", 4))


class MemFileStoreCrashTest(unittest.TestCase):
    def setUp(self):
        self.store = MemFileStore()

    def test_read_tail_returns_the_end_of_the_file_and_where_it_starts(self):
        self.store.append("audit.log", b"0123456789")
        self.assertEqual(self.store.read_tail("audit.log", 4), (6, b"6789"))
        self.assertEqual(self.store.read_tail("audit.log", 100), (0, b"0123456789"))
        self.assertIsNone(self.store.read_tail("missing", 4))

    def test_flushed_content_survives_and_unflushed_appends_are_lost(self):
        self.store.append("log/1.seg", b"entry1")
        self.store.flush("log/1.seg")
        self.store.append("log/1.seg", b"entry2")
        self.store.crash()
        self.assertEqual(self.store.read("log/1.seg"), b"entry1")

    def test_a_file_never_flushed_is_gone(self):
        self.store.append("log/2.seg", b"entry")
        self.store.crash()
        self.assertIsNone(self.store.read("log/2.seg"))
        self.assertEqual(self.store.list(""), [])

    def test_replace_and_remove_are_durable_without_flush(self):
        self.store.replace("hardstate", b"term 3")
        self.store.append("snapshots/7.snap", b"x")
        self.store.flush("snapshots/7.snap")
        self.store.remove("snapshots/7.snap")
        self.store.crash()
        self.assertEqual(self.store.read("hardstate"), b"term 3")
        self.assertIsNone(self.store.read("snapshots/7.snap"))

    def test_an_unflushed_truncate_is_undone(self):
        self.store.append("log/1.seg", b"abcdef")
        self.store.flush("log/1.seg")
        self.store.truncate("log/1.seg", 2)
        self.store.append("log/1.seg", b"XY")
        self.store.crash(keep=lambda path, pending: pending)
        self.assertEqual(self.store.read("log/1.seg"), b"abcdef")

    def test_a_flushed_truncate_survives(self):
        self.store.append("log/1.seg", b"abcdef")
        self.store.flush("log/1.seg")
        self.store.truncate("log/1.seg", 2)
        self.store.flush("log/1.seg")
        self.store.crash()
        self.assertEqual(self.store.read("log/1.seg"), b"ab")

    def test_keep_leaves_a_torn_tail(self):
        self.store.append("log/1.seg", b"entry1")
        self.store.flush("log/1.seg")
        self.store.append("log/1.seg", b"entry2")
        self.store.append("log/2.seg", b"entry3")
        self.store.crash(keep=lambda path, pending: 3)
        self.assertEqual(self.store.read("log/1.seg"), b"entry1ent")
        self.assertEqual(self.store.read("log/2.seg"), b"ent")

    def test_keep_is_bounded_by_what_was_written(self):
        self.store.append("log/1.seg", b"abc")
        self.store.crash(keep=lambda path, pending: pending + 100)
        self.assertEqual(self.store.read("log/1.seg"), b"abc")
        self.store.append("log/1.seg", b"def")
        self.store.crash(keep=lambda path, pending: -5)
        self.assertEqual(self.store.read("log/1.seg"), b"abc")

    def test_what_survives_a_crash_is_durable(self):
        self.store.append("log/1.seg", b"abc")
        self.store.crash(keep=lambda path, pending: 2)
        self.store.crash()
        self.assertEqual(self.store.read("log/1.seg"), b"ab")


if __name__ == "__main__":
    unittest.main()
