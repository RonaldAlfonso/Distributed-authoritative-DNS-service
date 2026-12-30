"""Limits on failed administrative requests (DS-03 8.6; test plan SEC-09).

The rule alone with exact times first, then a node whose wall clock the test moves, asked from two loopback
addresses: on Linux the whole of 127.0.0.0/8 is the loopback, so a client can send from 127.0.0.2.
"""
import http.client
import json
import os
import socket
import sys
import unittest

from p18.adapters.audit_log import PATH
from p18.adapters.localnet import LocalNet
from p18.adapters.runtime import NodeRuntime
from p18.adapters.storage_mem import MemFileStore
from p18.core import auth, node as nodemod
from p18.core.auth import FailureLimit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_admin_auth_http import KEYS, SECRETS  # noqa: E402
from test_runtime import FAST  # noqa: E402


def _has_address(address):
    """On Linux the whole of 127.0.0.0/8 is the loopback; macOS has only 127.0.0.1 unless an alias is added."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.bind((address, 0))
        return True
    except OSError:
        return False
    finally:
        probe.close()


NEEDS_ALIAS = unittest.skipUnless(_has_address("127.0.0.2") and _has_address("127.5.5.5"),
                                  "127.0.0.2 is not a loopback address of this machine (on macOS: sudo ifconfig lo0 alias 127.0.0.2)")

T = 1_700_000_000


class FailureLimitTest(unittest.TestCase):
    def test_the_twentieth_failure_in_a_minute_blocks_the_address_for_a_minute(self):
        limit = FailureLimit()
        self.assertEqual([limit.failed("a", T + i) for i in range(20)], [False] * 19 + [True])
        self.assertTrue(limit.blocked("a", T + 19))
        self.assertTrue(limit.blocked("a", T + 19 + 59.9))
        self.assertFalse(limit.blocked("a", T + 19 + 60))
        self.assertFalse(limit.failed("a", T + 80))  # the count starts again

    def test_the_count_starts_from_zero_after_a_block_even_a_short_one(self):
        limit = FailureLimit(block_s=10)  # a block shorter than the window: old failures are still recent
        for i in range(20):
            limit.failed("a", T + i)
        self.assertFalse(limit.blocked("a", T + 29))
        self.assertFalse(limit.failed("a", T + 29))  # one failure after the block, not the 21st

    def test_failures_spread_over_more_than_a_minute_never_block(self):
        limit = FailureLimit()
        self.assertFalse(any(limit.failed("a", T + 4 * i) for i in range(100)))
        on_the_edge = FailureLimit()
        self.assertTrue([on_the_edge.failed("b", T + 3.1 * i) for i in range(20)][-1])  # 58.9 s from first to last
        just_over = FailureLimit()
        self.assertFalse(any(just_over.failed("c", T + 3.2 * i) for i in range(20)))  # 60.8 s: the first one is old

    def test_another_address_is_not_affected(self):
        limit = FailureLimit()
        for i in range(20):
            limit.failed("a", T)
        self.assertTrue(limit.blocked("a", T))
        self.assertFalse(limit.blocked("b", T))
        self.assertFalse(limit.failed("b", T))

    def test_the_addresses_it_remembers_are_bounded(self):
        limit = FailureLimit(max_addresses=100)
        for i in range(1000):
            limit.failed("10.0.%d.%d" % (i // 256, i % 256), T)
        self.assertEqual(limit.watched(), 100)
        self.assertFalse(limit.blocked("10.0.0.0", T))  # the oldest were forgotten first
        old = FailureLimit(max_addresses=10)
        for i in range(10):
            old.failed("old-%d" % i, T)
        old.failed("new", T + 120)
        self.assertEqual(old.watched(), 1)  # failures older than the window go before anything recent


class Reply:
    def __init__(self, status, body, signed):
        self.status, self.body, self.signed = status, body, signed


class RateLimitedNodeTest(unittest.TestCase):
    """SEC-09 on a node with a key file and a wall clock that the test moves."""

    def setUp(self):
        self.now = [T * 1000]  # the node's wall clock, in milliseconds
        self.files = MemFileStore()
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        self.runtime = NodeRuntime.recover(config, self.files, LocalNet().transport("n0"), admin_host="127.0.0.1",
                                           admin_keys=KEYS, wall=lambda: self.now[0])
        self.runtime.start()
        self.addCleanup(self.runtime.stop)

    def ask(self, source, key_id="reader-1", secret=None, method="GET", path="/v1/status", body=b"", off_s=0):
        """A request signed at the node's time plus ``off_s`` seconds, sent from the address ``source``."""
        secret = bytes.fromhex(secret or SECRETS[key_id])
        when = str(self.now[0] // 1000 + off_s)
        headers = {auth.HEADER_KEY: key_id, auth.HEADER_TIME: when,
                   auth.HEADER_SIGNATURE: auth.request_signature(secret, method, path, when, key_id, body)}
        host, port = self.runtime.admin_address
        connection = http.client.HTTPConnection(host, port, timeout=10, source_address=(source, 0))
        try:
            connection.request(method, path, body=body if method == "POST" else None, headers=headers)
            response = connection.getresponse()
            return Reply(response.status, json.loads(response.read()),
                         response.getheader(auth.HEADER_RESPONSE_SIGNATURE) is not None)
        finally:
            connection.close()

    def bad(self, source="127.0.0.1"):
        return self.ask(source, secret=SECRETS["root-1"])  # the reader's key ID, with another secret

    def test_after_twenty_failures_in_a_minute_the_address_is_refused_at_once(self):
        # SEC-09: 30 bad requests in a minute from one address.
        statuses = [self.bad().status for _ in range(30)]
        self.assertEqual(statuses, [401] * 20 + [429] * 10)
        refused = self.ask("127.0.0.1")  # even a good request: no signature is checked any more
        self.assertEqual((refused.status, refused.body["code"], refused.signed), (429, "rate_limited", False))

    def unreadable(self, source="127.0.0.1", raw=b"NOT AN HTTP REQUEST\r\n\r\n"):
        """A connection whose head cannot be read: the server refuses it before the handler, and the sender signed nothing."""
        host, port = self.runtime.admin_address
        with socket.create_connection((host, port), timeout=10, source_address=(source, 0)) as sock:
            sock.sendall(raw)
            data = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
        return int(data.split(b" ", 2)[1])

    @NEEDS_ALIAS
    def test_a_head_that_cannot_be_read_counts_as_a_failure_like_a_bad_signature(self):
        """DS-03 8.6: what the server refuses before the handler (a malformed head here) is counted against the address, so a flood of heads that cost
        their sender nothing is blocked like a flood of bad signatures. The 429 that it then gets is not counted again."""
        statuses = [self.unreadable() for _ in range(20)]
        self.assertEqual(set(statuses), {400})
        refused = self.ask("127.0.0.1")  # a good, signed request: the address is blocked
        self.assertEqual((refused.status, refused.body["code"]), (429, "rate_limited"))
        self.assertEqual(self.ask("127.0.0.2").status, 200, "another address is not affected")

    @NEEDS_ALIAS
    def test_a_good_request_from_another_address_still_works(self):
        for _ in range(20):
            self.bad()
        good = self.ask("127.0.0.2")
        self.assertEqual((good.status, good.signed), (200, True))

    def test_the_block_ends_after_a_minute_and_the_count_starts_again(self):
        for _ in range(20):
            self.bad()
        self.now[0] += 59_000
        self.assertEqual(self.ask("127.0.0.1").status, 429)
        self.now[0] += 1_000
        self.assertEqual(self.ask("127.0.0.1").status, 200)
        self.assertEqual([self.bad().status for _ in range(19)], [401] * 19)

    def test_a_time_off_counts_as_a_failure(self):
        late = [self.ask("127.0.0.1", off_s=-600) for _ in range(20)]
        self.assertEqual({(r.status, r.body["code"]) for r in late}, {(401, "bad_time")})
        self.assertEqual(self.ask("127.0.0.1").status, 429)

    def test_good_requests_in_between_do_not_wipe_the_count(self):
        for _ in range(19):
            self.bad()
            self.assertEqual(self.ask("127.0.0.1").status, 200)
        self.assertEqual([self.bad().status, self.ask("127.0.0.1").status], [401, 429])

    def test_a_refusal_for_a_valid_identity_is_not_a_failure(self):
        # A 403 comes after a right signature: whoever sent it holds a key.
        op = json.dumps({"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com."}}).encode()
        statuses = {self.ask("127.0.0.1", method="POST", path="/v1/ops", body=op).status for _ in range(25)}
        self.assertEqual(statuses, {403})

    def test_a_blocked_address_is_refused_before_its_body_is_read(self):
        for _ in range(20):
            self.bad()
        host, port = self.runtime.admin_address
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(b"POST /v1/ops HTTP/1.0\r\nContent-Length: 300000\r\n\r\n")  # and no body at all
            first = sock.recv(4096).split(b"\r\n")[0]
        self.assertIn(b" 429 ", first)

    @NEEDS_ALIAS
    def test_the_refusals_are_audited(self):
        for _ in range(21):
            self.bad()
        self.ask("127.0.0.2")
        records = [json.loads(line) for line in self.files.read(PATH).splitlines()]
        self.assertEqual([r["status"] for r in records], [401] * 20 + [429, 200])
        blocked = records[20]
        self.assertEqual((blocked["outcome"], blocked["code"], blocked["key"], blocked["principal"], blocked["remote"]),
                         ("refused", "rate_limited", None, None, "127.0.0.1"))
        self.assertEqual(records[21]["remote"], "127.0.0.2")


if __name__ == "__main__":
    unittest.main()
