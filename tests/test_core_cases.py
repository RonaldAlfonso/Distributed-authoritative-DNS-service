"""The cases the Go port of the state machine replays (tests/golden/core-cases.jsonl.gz): the file matches what the Python core does
today, and it reaches the outcomes and refusals it is meant to compare."""
import collections
import gzip
import json
import os
import pathlib
import subprocess
import sys
import unittest

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


class CoreCasesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_core_cases.py"), "--check"], env=env, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_runs_reach_every_kind_of_outcome(self):
        kinds, codes = collections.Counter(), collections.Counter()
        with gzip.open(GOLDEN / "core-cases.jsonl.gz", "rt", encoding="utf-8") as handle:
            for case in map(json.loads, handle):
                kinds[case["op"], "error" in case] += 1
                for outcome in case.get("outcomes", ()):
                    if outcome:
                        codes[outcome[1]] += 1
                        codes["duplicate"] += outcome[5]
        for kind in ("name", "wire", "rdata", "op", "snapshot"):
            self.assertGreater(kinds[kind, False], 50, kind)
            self.assertGreater(kinds[kind, True], 50, kind)
        for code in ("applied", "no_change", "duplicate", "id_reused", "malformed", "version_mismatch", "cname_conflict", "apex_cname",
                     "no_such_zone", "no_such_rrset", "zone_exists", "soa_invalid", "last_apex_ns", "name_outside_zone", "wildcard_name"):
            self.assertGreater(codes[code], 0, code)


if __name__ == "__main__":
    unittest.main()
