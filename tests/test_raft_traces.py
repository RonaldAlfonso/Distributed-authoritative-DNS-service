"""The Raft traces the Go port replays (tests/golden/raft-traces.jsonl.gz): the file matches what the Python core does today, and every run
in it ended live and without a violation."""
import gzip
import json
import os
import pathlib
import subprocess
import sys
import unittest

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


class RaftTracesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_raft_traces.py"), "--check"], env=env, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_every_run_is_live_and_has_no_violation(self):
        with gzip.open(GOLDEN / "raft-traces.jsonl.gz", "rt", encoding="utf-8") as handle:
            results = [record for record in map(json.loads, handle) if record["op"] == "result"]
        self.assertEqual(len(results), 10)
        for record in results:
            self.assertEqual((record["violations"], record["live"]), ([], True), record["name"])
            self.assertGreater(record["committed"], 0, record["name"])


if __name__ == "__main__":
    unittest.main()
