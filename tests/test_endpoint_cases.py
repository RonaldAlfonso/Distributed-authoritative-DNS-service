"""The cases the Go port of the administrative endpoint replays (tests/golden/endpoint-cases.jsonl.gz): the file matches what
admin_http.py and audit_log.py do today, and it reaches the answers, refusals and paths it is meant to compare."""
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
    with gzip.open(GOLDEN / "endpoint-cases.jsonl.gz", "rt", encoding="utf-8") as handle:
        yield from map(json.loads, handle)


class EndpointCasesTest(unittest.TestCase):
    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_endpoint_cases.py"), "--check"], env=env, capture_output=True,
                              text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_the_cases_reach_every_kind_of_answer(self):
        kinds, found = collections.Counter(), collections.Counter()
        for case in cases():
            kinds[case["op"]] += 1
            if case["op"] != "endpoint":
                continue
            for request in case["requests"]:
                body = json.loads(request["response"])
                found["status", request["status"]] += 1
                found["code", body.get("code")] += 1
                names = [name for name, _ in request["headers"]]
                found["signed"] += "X-P18-Response-Signature" in names
                found["retry after"] += "Retry-After" in names
                found["admin"] += request["admin"] is not None
                found["metrics"] += request["metrics"]
                if request["status"] == 200 and "schema" in body:  # a metrics document: a running node's, or a stopped node's
                    found["stopped metrics" if "stopped" in body else "metrics shaped"] += 1
                    queries = body.get("queries", {})
                    found["aa share", type(queries.get("aa_share")).__name__] += "stopped" not in body
                    found["unnamed rcode"] += any(name.startswith("RCODE") for name in queries.get("by_rcode", {}))
                    found["disk"] += "disk" in body
                found["audit"] += bool(request["audit"])
                found["loose"] += "loose" in request
                found["unread audit"] += request["audit"] == "" and case["setup"]["audit"]
        for op in ("json", "unquote", "decode", "endpoint"):
            self.assertGreater(kinds[op], 1000, op)
        for status in (200, 400, 401, 403, 404, 405, 409, 413, 421, 429, 503, 504):
            self.assertGreater(found["status", status], 5, status)
        for code in ("applied", "no_change", "unauthenticated", "bad_time", "forbidden", "malformed", "too_large", "rate_limited",
                     "not_ready", "not_leader", "no_leader", "id_reused", "if_version_mismatch", "unknown"):
            self.assertGreater(found["code", code], 5, code)
        for key in ("signed", "retry after", "admin", "metrics", "audit", "loose", "metrics shaped"):
            self.assertGreater(found[key], 20, key)
        for key in ("stopped metrics", ("aa share", "float"), ("aa share", "NoneType"), "unnamed rcode", "disk"):
            self.assertGreater(found[key], 50, key)
        self.assertEqual(found["unread audit"], 0, "every request to an endpoint with an audit file wrote a record")


if __name__ == "__main__":
    unittest.main()
