"""The node traces the Go port replays (tests/golden/node-traces.jsonl.gz): the file matches what the Python node does today, every run in it
ended live and without a violation, and the runs reach what they are meant to compare."""
import collections
import gzip
import json
import os
import pathlib
import subprocess
import sys
import unittest

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


class NodeTracesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_node_traces.py"), "--check"], env=env, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_runs_are_live_and_reach_every_kind_of_event(self):
        lines, events, replies, results = collections.Counter(), collections.Counter(), collections.Counter(), []
        with gzip.open(GOLDEN / "node-traces.jsonl.gz", "rt", encoding="utf-8") as handle:
            for line in map(json.loads, handle):
                lines[line["op"]] += 1
                if line["op"] == "result":
                    results.append(line)
                if line["op"] == "event":
                    events[line["event"]["e"]] += 1
                    for action in line["actions"]:
                        if action[0] == "reply":
                            replies[action[2] + ":" + action[3]] += 1
        self.assertEqual(len(results), 5)
        for result in results:
            self.assertEqual((result["violations"], result["live"]), ([], True), result["name"])
        self.assertGreater(lines["crash"], 5)
        for kind in ("tick", "frame", "admin", "batch", "read", "prepared"):
            self.assertGreater(events[kind], 10, kind)
        for reply in ("accepted:applied", "accepted:no_change", "refused:not_leader", "refused:no_leader", "refused:not_ready", "unknown:unknown",
                      "rejected:version_mismatch"):
            self.assertGreater(replies[reply], 0, reply)


if __name__ == "__main__":
    unittest.main()
