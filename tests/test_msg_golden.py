import json
import os
import pathlib
import subprocess
import sys
import unittest

from p18.core import canonical, msg
from p18.core.state import NOOP_COMMAND

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"


class GoldenFramesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(GOLDEN / "frames.json", encoding="utf-8") as handle:
            cls.document = json.load(handle)

    def test_the_file_is_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build_frames.py"), "--check"], env=env, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_every_type_has_a_vector(self):
        self.assertEqual({v["type"] for v in self.document["vectors"]}, set(range(1, 9)))
        self.assertTrue(any(v["key"] for v in self.document["vectors"]))

    def test_each_frame_decodes_to_its_body_and_encodes_back_to_its_bytes(self):
        for vector in self.document["vectors"]:
            with self.subTest(vector["id"]):
                data = bytes.fromhex(vector["frame"])
                key = bytes.fromhex(vector["key"]) if vector["key"] else None
                envelope, error = msg.decode_frame(data, self.document["cluster"], key)
                self.assertIsNone(error)
                self.assertEqual(data[5], vector["type"])
                body = vector["body"]
                self.assertEqual((envelope.sender, envelope.boot, envelope.seq), (body["from"], body["boot"], body["seq"]))
                again, error = msg.encode_frame(envelope.message, self.document["cluster"], envelope.sender, envelope.boot, envelope.seq, key)
                self.assertIsNone(error)
                self.assertEqual(again, data)
                self.assertEqual(canonical.decode_json(data[msg.HEADER:msg.HEADER + int.from_bytes(data[8:12], "big")])[0], body)

    def test_a_wrong_key_or_cluster_is_refused_for_every_vector(self):
        for vector in self.document["vectors"]:
            data = bytes.fromhex(vector["frame"])
            self.assertIsNotNone(msg.decode_frame(data, "another-cluster", bytes.fromhex(vector["key"]) if vector["key"] else None)[1])
            if vector["key"]:
                self.assertEqual(msg.decode_frame(data, self.document["cluster"], b"x" * 32)[1].code, "bad_mac")


if __name__ == "__main__":
    unittest.main()
