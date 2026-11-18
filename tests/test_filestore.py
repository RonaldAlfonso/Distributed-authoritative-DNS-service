import unittest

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
        for path in ("", "/hardstate", "log/", "log//1.seg", "./hardstate", "log/../meta"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.store.append(path, b"x")


class MemFileStoreContractTest(FileStoreContract, unittest.TestCase):
    def make_store(self):
        return MemFileStore()


class MemFileStoreCrashTest(unittest.TestCase):
    def setUp(self):
        self.store = MemFileStore()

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
