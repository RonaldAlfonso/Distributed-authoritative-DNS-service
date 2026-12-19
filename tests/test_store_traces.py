"""The store traces the Go port replays (tests/golden/store-traces.jsonl.gz): the file matches what the Python store does today, and the
runs reach the recoveries, refusals and repairs they are meant to compare."""
import collections
import gzip
import json
import os
import pathlib
import subprocess
import sys
import unittest

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


class StoreTracesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_store_traces.py"), "--check"], env=env, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_runs_reach_every_outcome_of_recovery(self):
        outcomes, notes, tails = collections.Counter(), collections.Counter(), collections.Counter()
        with gzip.open(GOLDEN / "store-traces.jsonl.gz", "rt", encoding="utf-8") as handle:
            for line in map(json.loads, handle):
                if line["op"] == "decode":
                    tails[line["tail"]] += 1
                    continue
                for step in line["steps"]:
                    result = step.get("result")
                    if result is not None:
                        outcomes[result["error"][0] if "error" in result else "ok"] += 1
                        for note in result.get("notes", ()):
                            notes[note.split(" ")[0]] += 1
        for code in ("ok", "damaged_hardstate", "damaged_meta", "wrong_node", "damaged_log", "damaged_snapshot"):
            self.assertGreater(outcomes[code], 0, code)
        for word in ("ignored", "dropped", "deleted", "skipped", "cut"):
            self.assertGreater(notes[word], 0, word)
        self.assertTrue(all(tails[t] > 0 for t in ("clean", "torn", "damaged")))


if __name__ == "__main__":
    unittest.main()
