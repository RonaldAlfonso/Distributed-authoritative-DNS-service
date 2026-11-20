"""The golden signed requests of tests/golden/auth.json (DS-03 8.2), shared with the Go version."""
import json
import os
import pathlib
import shutil
import subprocess
import sys
import unittest

from p18.core import auth

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


def openssl_hmac(secret_hex: str, text: str) -> str:
    done = subprocess.run(["openssl", "dgst", "-sha256", "-mac", "HMAC", "-macopt", "hexkey:" + secret_hex],
                          input=text.encode("ascii"), capture_output=True, check=True)
    return done.stdout.decode().split()[-1]


class GoldenAuthTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(GOLDEN / "auth.json", encoding="utf-8") as handle:
            cls.document = json.load(handle)
        cls.secret = bytes.fromhex(cls.document["secret"])

    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_auth.py"), "--check"], env=env,
                              capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_each_request_signs_to_its_text_and_signature_and_is_let_in(self):
        for v in self.document["vectors"]:
            with self.subTest(v["id"]):
                body = v["body"].encode("ascii")
                fields = (v["method"], v["target"], v["time"], v["key_id"], body)
                self.assertEqual(auth.string_to_sign(*fields).decode("ascii"), v["string_to_sign"])
                self.assertEqual(auth.request_signature(self.secret, *fields), v["signature"])
                keys = auth.Keys({v["key_id"]: (self.secret, auth.Identity("test", ()))})
                verdict = auth.authenticate(keys, v["method"], v["target"], v["key_id"], v["time"], v["signature"],
                                            body, now_s=int(v["time"]))
                self.assertIsNone(verdict.code, verdict.reason)

    def test_each_answer_has_its_signature(self):
        for v in self.document["vectors"]:
            with self.subTest(v["id"]):
                answer = v["answer"]
                found = auth.response_signature(self.secret, v["signature"], answer["status"],
                                                 answer["body"].encode("ascii"))
                self.assertEqual(found, answer["signature"])

    @unittest.skipIf(shutil.which("openssl") is None, "needs openssl")
    def test_openssl_gives_the_same_signatures(self):
        # Our HMAC and our SHA-256 checked by another implementation.
        secret_hex = self.document["secret"]
        for v in self.document["vectors"]:
            with self.subTest(v["id"]):
                self.assertEqual(openssl_hmac(secret_hex, v["string_to_sign"]), v["signature"])
                answer = v["answer"]
                body_hash = subprocess.run(["openssl", "dgst", "-sha256"], input=answer["body"].encode("ascii"),
                                           capture_output=True, check=True).stdout.decode().split()[-1]
                text = "%s\n%d\n%s" % (v["signature"], answer["status"], body_hash)
                self.assertEqual(openssl_hmac(secret_hex, text), answer["signature"])


if __name__ == "__main__":
    unittest.main()
