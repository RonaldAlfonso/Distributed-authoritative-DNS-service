"""The cases the Go port of the master file replays (tests/golden/masterfile-cases.jsonl.gz): the file matches what masterfile.py does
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


class MasterfileCasesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_masterfile_cases.py"), "--check"], env=env, capture_output=True,
                              text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_cases_reach_every_kind_of_outcome(self):
        kinds, codes = collections.Counter(), collections.Counter()
        with gzip.open(GOLDEN / "masterfile-cases.jsonl.gz", "rt", encoding="utf-8") as handle:
            for case in map(json.loads, handle):
                failed = "error" in case or case.get("ok", 0) is None
                kinds[case["op"], failed] += 1
                if case["op"] == "load" and "error" in case:
                    codes[case["error"][0]] += 1
        for kind in ("load", "rdata", "name"):
            self.assertGreater(kinds[kind, False], 300, kind)
            self.assertGreater(kinds[kind, True], 300, kind)
        for kind in ("time", "type"):
            self.assertGreater(kinds[kind, False], 5, kind)
            self.assertGreater(kinds[kind, True], 5, kind)
        self.assertGreater(kinds["aaaa", False], 500)
        for code in ("parse_error", "no_origin", "invalid_rdata", "invalid_ttl", "missing_ttl", "ttl_mismatch", "soa_invalid",
                     "last_apex_ns", "cname_conflict", "apex_cname", "ns_below_apex", "wildcard_name", "name_outside_zone", "limit_exceeded"):
            self.assertGreater(codes[code], 0, code)


if __name__ == "__main__":
    unittest.main()
