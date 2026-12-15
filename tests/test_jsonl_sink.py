"""The sink of node events (``adapters/jsonl_sink.py``): what it counts, how it keeps itself bounded, and that it never raises."""
import json
import os
import tempfile
import threading
import unittest

from p18.adapters.jsonl_sink import MAX_BYTES, MAX_RECORDS, JsonlSink


def lines(path):
    with open(path, encoding="utf-8") as handle:
        return [json.loads(line) for line in handle]


class CountersTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = os.path.join(self.directory.name, "events.jsonl")

    def test_stats_say_how_many_events_were_written_and_how_many_were_lost(self):
        sink = JsonlSink(self.path, clock=lambda: 1.0)
        self.assertEqual(sink.stats(), {"written": 0, "write_errors": 0, "rotated": 0})
        for number in range(5):
            sink.log({"event": "role", "n": number})
        self.assertEqual(sink.stats(), {"written": 5, "write_errors": 0, "rotated": 0})
        sink.close()
        sink.log({"event": "after the close"})  # lost, counted, and not raised
        self.assertEqual(sink.stats(), {"written": 5, "write_errors": 1, "rotated": 0})
        self.assertEqual(sink.write_errors, 1)
        self.assertEqual(len(lines(self.path)), 5)

    def test_an_event_that_cannot_be_encoded_is_a_write_error(self):
        sink = JsonlSink(self.path)
        self.addCleanup(sink.close)
        sink.log({"event": "odd", 1: "a key that cannot be sorted with a text", "a": 1})
        self.assertEqual(sink.stats()["write_errors"], 1)
        sink.log({"event": "fine"})
        self.assertEqual(sink.stats()["written"], 1)

    def test_memory_mode_counts_what_it_keeps(self):
        sink = JsonlSink(None, clock=lambda: 1.0)
        sink.log({"event": "a"})
        sink.log({"event": "b"})
        self.assertEqual(sink.stats(), {"written": 2, "write_errors": 0, "rotated": 0})

    def test_counting_from_many_threads_loses_none(self):
        sink = JsonlSink(self.path)
        self.addCleanup(sink.close)
        threads = [threading.Thread(target=lambda: [sink.log({"event": "x"}) for _ in range(200)]) for _ in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sink.stats()["written"], 1000)
        self.assertEqual(len(lines(self.path)), 1000)


class RotationTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = os.path.join(self.directory.name, "events.jsonl")

    def test_the_default_limit_is_64_mib(self):
        self.assertEqual(MAX_BYTES, 64 * 1024 * 1024)
        self.assertEqual(MAX_RECORDS, 100_000)

    def test_a_file_that_would_pass_the_limit_is_renamed_and_a_new_one_is_started(self):
        sink = JsonlSink(self.path, clock=lambda: 1.0, max_bytes=1000)
        self.addCleanup(sink.close)
        for number in range(60):
            sink.log({"event": "role", "n": number})
        self.assertGreaterEqual(sink.stats()["rotated"], 2)
        self.assertEqual(sink.stats()["write_errors"], 0)
        self.assertTrue(os.path.exists(self.path + ".1"))
        self.assertLessEqual(os.path.getsize(self.path), 1000)
        self.assertLessEqual(os.path.getsize(self.path + ".1"), 1000)
        newest = lines(self.path)
        older = lines(self.path + ".1")
        self.assertEqual(newest[-1]["n"], 59)
        self.assertEqual(older[-1]["n"] + 1, newest[0]["n"])  # the .1 file is the one just before the current one, and no event is cut in two
        self.assertEqual([os.path.basename(f) for f in sorted(os.listdir(self.directory.name))], ["events.jsonl", "events.jsonl.1"])  # only one older file is kept

    def test_the_older_file_is_replaced_not_accumulated(self):
        sink = JsonlSink(self.path, max_bytes=500)
        self.addCleanup(sink.close)
        for number in range(100):
            sink.log({"event": "role", "n": number})
        first_rotations = sink.stats()["rotated"]
        self.assertGreater(first_rotations, 2)
        total = sum(os.path.getsize(os.path.join(self.directory.name, name)) for name in os.listdir(self.directory.name))
        self.assertLessEqual(total, 2 * 500)  # the current file and one older, never more

    def test_a_file_that_is_opened_again_counts_what_it_already_holds(self):
        first = JsonlSink(self.path, max_bytes=1000)
        for number in range(16):
            first.log({"event": "role", "n": number})
        first.close()
        size = os.path.getsize(self.path)
        self.assertTrue(700 < size < 1000, size)  # under the limit: no rotation yet
        self.assertEqual(first.stats()["rotated"], 0)
        second = JsonlSink(self.path, max_bytes=1000)
        self.addCleanup(second.close)
        for number in range(16, 24):
            second.log({"event": "role", "n": number})
        self.assertEqual(second.stats()["rotated"], 1)
        self.assertLessEqual(os.path.getsize(self.path), 1000)

    def test_a_rotation_that_fails_is_counted_and_the_sink_goes_on(self):
        sink = JsonlSink(self.path, max_bytes=300)
        self.addCleanup(sink.close)
        os.mkdir(self.path + ".1")  # the rename onto a directory fails
        for number in range(20):
            sink.log({"event": "role", "n": number})
        self.assertGreaterEqual(sink.stats()["write_errors"], 1)
        self.assertEqual(sink.stats()["rotated"], 0)
        self.assertEqual(sink.stats()["written"], 20)  # no event was lost
        self.assertEqual(len(lines(self.path)), 20)


class PipeTest(unittest.TestCase):
    """The standard output of a container is a pipe (``docker logs`` reads it), and a pipe has no position: ``tell`` raises on it. A node writes its
    events there as well as to its file, so a sink on a pipe must start, write, and never try to rotate."""

    def test_a_sink_on_a_pipe_writes_every_line_and_never_rotates(self):
        read_end, write_end = os.pipe()
        self.addCleanup(os.close, read_end)
        sink = JsonlSink("/dev/fd/%d" % write_end, clock=lambda: 1.0, max_bytes=64)
        os.close(write_end)  # the sink opened its own descriptor of the pipe
        for k in range(5):
            sink.log({"event": "e", "k": k})  # each line is past the limit of 64 bytes
        sink.close()
        received = os.read(read_end, 65536).decode("utf-8").splitlines()
        self.assertEqual([json.loads(line)["k"] for line in received], [0, 1, 2, 3, 4])
        self.assertEqual(sink.stats(), {"written": 5, "write_errors": 0, "rotated": 0})


class BoundedMemoryTest(unittest.TestCase):
    def test_the_events_kept_in_memory_are_the_newest_ones(self):
        sink = JsonlSink(None, clock=lambda: 1.0, max_records=100)
        for number in range(250):
            sink.log({"event": "x", "n": number})
        self.assertEqual(len(sink.records), 100)
        self.assertEqual([r["n"] for r in sink.records][:2], [150, 151])
        self.assertEqual(sink.records[-1]["n"], 249)
        self.assertEqual(sink.stats()["written"], 250)

    def test_the_default_bound_is_a_deque_of_100000(self):
        sink = JsonlSink(None)
        self.assertEqual(sink.records.maxlen, 100_000)


if __name__ == "__main__":
    unittest.main()
