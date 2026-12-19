"""The queries the Go port of the resolver replays (tests/golden/resolver-cases.jsonl.gz): the file matches what resolver.py answers
today, and the answers reach every outcome they are meant to compare."""
import collections
import gzip
import json
import os
import pathlib
import subprocess
import sys
import unittest

from p18.core.codec import decode_message

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


class ResolverCasesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_resolver_cases.py"), "--check"], env=env, capture_output=True,
                              text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_answers_reach_every_kind_of_outcome(self):
        seen = collections.Counter()
        with gzip.open(GOLDEN / "resolver-cases.jsonl.gz", "rt", encoding="utf-8") as handle:
            for case in map(json.loads, handle):
                if case["op"] not in ("resolve", "refused"):
                    continue
                if case["response"] is None:
                    seen["silent", case["op"]] += 1
                    continue
                message, error = decode_message(bytes.fromhex(case["response"]))
                self.assertIsNone(error)
                rcode = message.header.rcode
                for record in message.additional:
                    if record.rtype == 41:
                        rcode |= (record.ttl >> 24) << 4
                seen["rcode", rcode] += 1
                seen["tc", message.header.tc] += 1
                seen["answers", bool(message.answers)] += 1
                seen["additional", any(record.rtype != 41 for record in message.additional)] += 1
        for rcode in (0, 1, 2, 3, 4, 5, 16):
            self.assertGreater(seen["rcode", rcode], 100, rcode)
        for key in (("silent", "resolve"), ("silent", "refused"), ("tc", True), ("answers", True), ("additional", True)):
            self.assertGreater(seen[key], 20, key)


if __name__ == "__main__":
    unittest.main()
