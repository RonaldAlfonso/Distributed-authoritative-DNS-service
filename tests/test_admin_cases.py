"""The cases the Go port of the administrative core replays (tests/golden/admin-cases.jsonl.gz): the file matches what admin.py,
auth.py, audit.py and httpwire.py do today, and it reaches the outcomes and refusals it is meant to compare."""
import collections
import gzip
import json
import os
import pathlib
import subprocess
import sys
import unittest

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


def cases():
    with gzip.open(GOLDEN / "admin-cases.jsonl.gz", "rt", encoding="utf-8") as handle:
        yield from map(json.loads, handle)


class AdminCasesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_admin_cases.py"), "--check"], env=env, capture_output=True,
                              text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_cases_reach_every_kind_of_outcome(self):
        kinds, found = collections.Counter(), collections.Counter()
        for case in cases():
            op = case["op"]
            kinds[op, "error" in case] += 1
            if "loose" in case:
                found["loose", op] += 1
            if op == "request" and "error" in case:
                found["request", case["error"][0]] += 1
            elif op == "auth":
                found["auth", case["ok"][0]] += 1
            elif op in ("request_head", "response_head") and "error" in case:
                found[op, case["error"][0]] += 1
            elif op == "audit":
                chain = case["ok"]["chain"]
                found["audit", "torn" if chain[3] else "whole"] += 1
                for words in ("canonical JSON", "the fields are not", "the request fields", "unknown outcome", "first record has seq",
                              "was due", "first record has a prev", "prev is not the hash"):
                    if words in chain[2]:
                        found["audit", words] += 1
        for op in ("request", "keys", "request_head", "response_head", "record"):
            self.assertGreater(kinds[op, False], 100, op)
            self.assertGreater(kinds[op, True], 100, op)
        for op in ("auth", "encode_response", "encode_request", "audit", "zone"):
            self.assertGreater(kinds[op, False], 100, op)
        for key in [("request", "json"), ("request", "request"), ("loose", "request"), ("loose", "keys"), ("loose", "audit"),
                    ("auth", None), ("auth", "unauthenticated"), ("auth", "bad_time"), ("auth", "too_large"),
                    ("response_head", 502), ("audit", "torn"), ("audit", "whole")]:
            self.assertGreater(found[key], 10, key)
        for status in (400, 414, 417, 431, 501, 505):
            self.assertGreater(found["request_head", status], 0, status)
        for words in ("canonical JSON", "the fields are not", "the request fields", "unknown outcome", "first record has seq", "was due",
                      "first record has a prev", "prev is not the hash"):
            self.assertGreater(found["audit", words], 0, words)


if __name__ == "__main__":
    unittest.main()
