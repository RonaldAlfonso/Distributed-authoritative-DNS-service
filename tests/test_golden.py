import json
import os
import pathlib
import socket
import subprocess
import sys
import unittest

from p18.adapters.dns_frontend import DnsFrontend
from p18.core.codec import decode_message
from p18.core.masterfile import _rdata_text, load_zone
from p18.core.view import View

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"
RCODES = {0: "NOERROR", 1: "FORMERR", 2: "SERVFAIL", 3: "NXDOMAIN", 4: "NOTIMP", 5: "REFUSED", 16: "BADVERS"}
TYPE_NAMES = {1: "A", 2: "NS", 5: "CNAME", 6: "SOA", 15: "MX", 16: "TXT", 28: "AAAA"}


def load_vectors():
    with open(GOLDEN / "vectors.json", encoding="utf-8") as handle:
        document = json.load(handle)
    return document, document["vectors"]


def render(record) -> str:
    return "%s %d IN %s %s" % (record.name.to_text(), record.ttl, TYPE_NAMES[record.rtype], _rdata_text(record.rtype, record.rdata))


def full_rcode(message) -> int:
    for record in message.additional:
        if record.rtype == 41:
            return message.header.rcode | (record.ttl >> 24) << 4
    return message.header.rcode


def flag_names(header) -> str:
    return " ".join(name for name, on in (("qr", header.qr), ("aa", header.aa), ("tc", header.tc), ("ra", header.ra)) if on)


def ask(address, vector, timeout=1.0):
    query = bytes.fromhex(vector["query"])
    if vector["transport"] == "udp":
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(timeout)
            sock.sendto(query, address)
            try:
                return sock.recvfrom(65535)[0]
            except socket.timeout:
                return None
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.sendall(len(query).to_bytes(2, "big") + query)
        size = int.from_bytes(sock.recv(2), "big")
        data = b""
        while len(data) < size:
            data += sock.recv(size - len(data))
        return data


class GoldenVectorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        document, cls.vectors = load_vectors()
        with open(GOLDEN / document["zone"], encoding="utf-8") as handle:
            zone, error = load_zone(handle.read())
        assert error is None, error
        view = View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)
        cls.frontend = DnsFrontend("127.0.0.1", 0, lambda: view)
        cls.frontend.start()
        cls.address = cls.frontend.address

    @classmethod
    def tearDownClass(cls):
        cls.frontend.stop()

    def test_the_files_are_up_to_date(self):
        env = dict(os.environ, PYTHONPATH=str(GOLDEN.parent.parent / "src"))
        done = subprocess.run([sys.executable, str(GOLDEN / "build.py"), "--check"], env=env, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_every_case_of_the_plan_has_a_vector(self):
        ids = {v["id"] for v in self.vectors}
        for needed in ("DNS-%02d" % i for i in list(range(1, 17)) + [22, 23, 25, 32]):
            self.assertIn(needed, ids)
        self.assertTrue({"DNS-20a", "DNS-20b", "DNS-21a", "DNS-21b", "DNS-21c", "DNS-24a", "DNS-24b", "DNS-30a", "DNS-30b", "DNS-31a", "DNS-31b"} <= ids)

    def test_each_vector_gets_exactly_its_bytes_and_meets_its_expectations(self):
        for vector in self.vectors:
            with self.subTest(vector["id"]):
                reply = ask(self.address, vector)
                if vector["response"] is None:
                    self.assertIsNone(reply)
                    continue
                self.assertIsNotNone(reply)
                self.assertEqual(reply.hex(), vector["response"])
                message, error = decode_message(reply)
                self.assertIsNone(error)
                expect = vector["expect"]
                query, _ = decode_message(bytes.fromhex(vector["query"]))
                if query is not None:
                    self.assertEqual(message.header.id, query.header.id)
                    self.assertEqual(message.header.rd, query.header.rd)
                    if message.questions:
                        self.assertEqual(message.questions, query.questions)  # echoed with the case it came with
                self.assertEqual(RCODES[full_rcode(message)], expect["rcode"])
                self.assertEqual(flag_names(message.header), expect["flags"])
                self.assertEqual([len(message.questions), len(message.answers), len(message.authority), len(message.additional)], expect["counts"])
                self.assertEqual([render(r) for r in message.answers], expect["answer"])
                self.assertEqual([render(r) for r in message.authority], expect["authority"])
                self.assertEqual([render(r) for r in message.additional if r.rtype != 41], expect["additional"])

    def test_the_same_answer_comes_over_both_transports(self):
        by_id = {v["id"]: v for v in self.vectors}
        udp = dict(by_id["DNS-32"], transport="udp")
        self.assertEqual(ask(self.address, udp).hex(), by_id["DNS-32"]["response"])


if __name__ == "__main__":
    unittest.main()
