"""T2: the same questions as the golden vectors, asked with the real `dig` (9.18 measured in RQ-01)."""
import json
import pathlib
import re
import shutil
import subprocess
import unittest

from p18.adapters.dns_frontend import DnsFrontend
from p18.core.masterfile import load_zone
from p18.core.view import View

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"
SECTIONS = {"QUESTION": "question", "ANSWER": "answer", "AUTHORITY": "authority", "ADDITIONAL": "additional"}


def parse_dig(output: str) -> dict:
    """Status, flags and the three sections of `dig +noall +comments +question +answer +authority +additional`."""
    result = {"status": None, "flags": None, "question": [], "answer": [], "authority": [], "additional": []}
    section = None
    for raw in output.splitlines():
        text = raw.strip()
        header = re.search(r"status: (\w+)", text)
        if header:
            result["status"] = header.group(1)
        flags = re.match(r";; flags: ([a-z ]*);", text)
        if flags:
            result["flags"] = set(flags.group(1).split())
        marker = re.match(r";; (QUESTION|ANSWER|AUTHORITY|ADDITIONAL) SECTION:", text)
        if marker:
            section = SECTIONS[marker.group(1)]
            continue
        if not text:
            section = None
        elif section in ("answer", "authority", "additional") and not text.startswith(";"):
            result[section].append(" ".join(text.split()))
    return result


@unittest.skipUnless(shutil.which("dig"), "dig is not installed")
class DigConformanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(GOLDEN / "vectors.json", encoding="utf-8") as handle:
            document = json.load(handle)
        cls.vectors = [v for v in document["vectors"] if v["dig"]]
        with open(GOLDEN / document["zone"], encoding="utf-8") as handle:
            zone, error = load_zone(handle.read())
        assert error is None, error
        view = View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)
        cls.frontend = DnsFrontend("127.0.0.1", 0, lambda: view)
        cls.frontend.start()

    @classmethod
    def tearDownClass(cls):
        cls.frontend.stop()

    def dig(self, spec):
        host, port = self.frontend.address
        command = ["dig", "@%s" % host, "-p", str(port), "+norecurse", "+tries=1", "+time=3", "+noall", "+comments", "+question", "+answer",
                   "+authority", "+additional", *spec["args"], spec["name"], spec["type"]]
        done = subprocess.run(command, capture_output=True, text=True, timeout=15)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        return parse_dig(done.stdout)

    def test_dig_gets_what_every_vector_requires(self):
        self.assertGreaterEqual(len(self.vectors), 20)
        for vector in self.vectors:
            with self.subTest(vector["id"]):
                got = self.dig(vector["dig"])
                expect = vector["expect"]
                self.assertEqual(got["status"], expect["rcode"])
                self.assertEqual(got["flags"] & {"qr", "aa", "tc", "ra"}, set(expect["flags"].split()))
                self.assertEqual(got["answer"], expect["answer"])
                self.assertEqual(got["authority"], expect["authority"])
                self.assertEqual(got["additional"], expect["additional"])

    def test_dig_default_query_with_edns_and_cookie_is_a_normal_question(self):
        got = self.dig(dict(name="www.example.test", type="A", args=["+recurse"]))
        self.assertEqual((got["status"], len(got["answer"])), ("NOERROR", 2))
        self.assertNotIn("ra", got["flags"])
        self.assertIn("rd", got["flags"])

    def test_dig_retries_over_tcp_after_tc_by_itself(self):
        host, port = self.frontend.address
        done = subprocess.run(["dig", "@%s" % host, "-p", str(port), "+noedns", "+tries=1", "+time=3", "+noall", "+answer", "+stats", "big.example.test", "TXT"],
                              capture_output=True, text=True, timeout=15)
        self.assertEqual(len(re.findall(r"IN\s+TXT", done.stdout)), 1)
        # The answer came over TCP: dig 9.11 and later say "(TCP)" in the server line; older ones (9.10 on macOS) print no transport.
        if re.search(r"DiG 9\.(1[1-9]|[2-9]\d)", subprocess.run(["dig", "-v"], capture_output=True, text=True).stderr or ""):
            self.assertIn("(TCP)", done.stdout)


if __name__ == "__main__":
    unittest.main()
