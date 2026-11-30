"""The audit file written by the administrative endpoint (A4; DS-03 8.5; test plan SEC-01, SEC-02, SEC-04, SEC-06).

First the writer alone on an in-memory disk that knows what a power cut keeps, then a signed group of three nodes
where every request must leave exactly one record, then a node that restarts on its file.
"""
import json
import os
import socket
import sys
import threading
import time
import unittest
import urllib.error
import urllib.request

from p18.adapters.admin_http import AdminHttp
from p18.adapters.audit_log import PATH, AuditLog
from p18.adapters.localnet import LocalNet
from p18.adapters.runtime import NodeRuntime
from p18.adapters.storage_mem import MemFileStore
from p18.core import audit, auth, node as nodemod

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_admin_auth_http import KEYS, READER, WRITER, Client, without  # noqa: E402
from test_admin_http import CREATE, put  # noqa: E402
from test_runtime import FAST, Cluster, wait_for  # noqa: E402


def entry(number=1):
    return audit.Entry(time_ms=number, node="n0", remote="127.0.0.1", method="GET", path="/v1/status", status=200,
                       outcome="read", principal="admin")


def records(files):
    return [json.loads(line) for line in (files.read(PATH) or b"").splitlines()]


class Calls(MemFileStore):
    """An in-memory disk that remembers the order of the calls."""

    def __init__(self):
        super().__init__()
        self.calls = []

    def append(self, path, data):
        self.calls.append(("append", path))
        super().append(path, data)

    def flush(self, path):
        self.calls.append(("flush", path))
        super().flush(path)


class SlowDisk(MemFileStore):
    """An in-memory disk that lets other threads run in the middle of every append, as a real disk would."""

    def append(self, path, data):
        time.sleep(0.001)
        super().append(path, data)


class AuditLogTest(unittest.TestCase):
    def test_records_are_chained_and_numbered(self):
        files = MemFileStore()
        log = AuditLog(files, "n0")
        self.assertEqual([log.write(entry(i)) for i in range(1, 4)], [1, 2, 3])
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(3))

    def test_a_record_is_flushed_before_write_returns(self):
        files = Calls()
        AuditLog(files, "n0").write(entry())
        self.assertEqual(files.calls, [("append", PATH), ("flush", PATH)])

    def test_a_power_cut_after_a_write_keeps_its_record(self):
        files = MemFileStore()
        AuditLog(files, "n0").write(entry())
        files.crash()  # every byte that was not flushed is lost
        self.assertEqual(len(records(files)), 1)

    def test_a_reopened_file_goes_on_with_the_chain(self):
        files = MemFileStore()
        AuditLog(files, "n0").write(entry(1))
        again = AuditLog(files, "n0")
        self.assertEqual((again.notes, again.write(entry(2))), ((), 2))
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(2))

    def test_a_torn_last_line_is_cut_when_the_file_is_opened(self):
        files = MemFileStore()
        AuditLog(files, "n0").write(entry(1))
        whole = len(files.read(PATH))
        files.append(PATH, b'{"code":null,"ind')  # a write cut short by a crash
        files.flush(PATH)
        reopened = AuditLog(files, "n0")
        self.assertEqual(reopened.notes, ("cut a torn last line off audit.log at offset %d" % whole,))
        self.assertEqual(len(files.read(PATH)), whole)
        reopened.write(entry(2))
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(2))

    def test_the_cut_is_flushed_so_a_power_cut_cannot_undo_it(self):
        files = MemFileStore()
        AuditLog(files, "n0").write(entry(1))
        files.append(PATH, b'{"torn')
        files.flush(PATH)
        AuditLog(files, "n0")
        files.crash()
        self.assertFalse(audit.check_chain(files.read(PATH)).torn)

    def test_writes_from_many_threads_make_one_unbroken_chain(self):
        # The endpoint answers on several threads; each record must take the next seq and the hash before it.
        files = SlowDisk()
        log = AuditLog(files, "n0")
        threads = [threading.Thread(target=lambda: [log.write(entry()) for _ in range(10)]) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(60))


class EndpointAuditTest(unittest.TestCase):
    """Every request to a signed group leaves exactly one record on the node that answered it."""

    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster(3, admin_host="127.0.0.1", admin_keys=KEYS).start()
        assert wait_for(lambda: cls.cluster.leader() and cls.cluster.fresh()), "no stable leader"
        root = Client("root-1")
        assert root.post(cls.leader(), "zone-1", CREATE).status == 200

    @classmethod
    def tearDownClass(cls):
        cls.cluster.stop()

    @classmethod
    def leader(cls):
        return cls.cluster.runtimes[cls.cluster.leader()]

    def files(self):
        return self.cluster.files[self.cluster.leader()]

    def one_record(self, send):
        """Run ``send``, and return the single record it added on the leader."""
        before = len(records(self.files()))
        send()
        after = records(self.files())
        self.assertEqual(len(after), before + 1, "one request, one record")
        self.assertIsNone(audit.check_chain(self.files().read(PATH)).broken)
        return after[-1]

    def assertRecord(self, record, **expected):
        found = {field: record["request"][field[8:]] if field.startswith("request_") else record[field]
                 for field in expected}
        self.assertEqual(found, expected)

    def test_an_accepted_write(self):
        replies = []
        record = self.one_record(lambda: replies.append(WRITER.post(self.leader(), "w-1", put("w1", "192.0.2.1"))))
        body = replies[0].body
        self.assertRecord(record, status=200, outcome="accepted", code="applied", key="writer-1", principal="writer",
                          request_method="POST", request_path="/v1/ops", request_id="w-1", request_kind="put_rrset",
                          request_zone="example.com.", version=body["version"], index=body["index"],
                          node=self.cluster.leader(), remote="127.0.0.1")

    def test_a_request_with_no_signature(self):
        # SEC-01
        record = self.one_record(lambda: WRITER.post(self.leader(), "u-1", put("u1", "192.0.2.2"), change=without(
            auth.HEADER_KEY, auth.HEADER_TIME, auth.HEADER_SIGNATURE)))
        self.assertRecord(record, status=401, outcome="refused", code="unauthenticated", key=None, principal=None,
                          request_id=None, version=None, index=None)

    def test_a_wrong_signature_and_an_unknown_key(self):
        # SEC-02: the key that was claimed is kept, the identity is not.
        forged = Client("writer-1", "a1" * 32)
        record = self.one_record(lambda: forged.post(self.leader(), "f-1", put("f1", "192.0.2.3")))
        self.assertRecord(record, status=401, code="unauthenticated", key="writer-1", principal=None)
        record = self.one_record(lambda: Client("carol-1", "f6" * 32).get(self.leader(), "/v1/status"))
        self.assertRecord(record, status=401, key="carol-1", principal=None)

    def test_a_time_ten_minutes_off(self):
        # SEC-04: the signature was right, so who sent it is known.
        late = lambda: WRITER.get(self.leader(), "/v1/status", at=int(time.time()) - 600)  # noqa: E731
        self.assertRecord(self.one_record(late), status=401, outcome="refused", code="bad_time", principal="writer")

    def test_a_write_with_no_grant(self):
        # SEC-06: refused, with who tried and what.
        elsewhere = put("x1", "192.0.2.4") | {"zone": "other.test."}
        record = self.one_record(lambda: WRITER.post(self.leader(), "x-1", elsewhere))
        self.assertRecord(record, status=403, outcome="refused", code="forbidden", principal="writer",
                          request_id="x-1", request_kind="put_rrset", request_zone="other.test.")

    def test_reads_and_other_methods(self):
        self.assertRecord(self.one_record(lambda: READER.get(self.leader(), "/v1/zones/example.com.")),
                          status=200, outcome="read", code=None, principal="reader")
        self.assertRecord(self.one_record(lambda: READER.request(self.leader(), "PUT", "/v1/ops")),
                          status=405, outcome="refused", principal="reader", request_method="PUT")

    def test_a_body_that_is_too_large(self):
        def oversize():
            host, port = self.leader().admin_address
            with socket.create_connection((host, port), timeout=5) as sock:
                sock.sendall(b"POST /v1/ops HTTP/1.0\r\nContent-Length: 300000\r\n\r\n")  # no headers, no body
                sock.recv(4096)

        self.assertRecord(self.one_record(oversize), status=413, outcome="refused", code="too_large", key=None)


class Broken:
    """An audit file that cannot be written."""

    node = "n0"

    def write(self, entry):
        raise OSError("the disk is full")


class NodeAuditTest(unittest.TestCase):
    def node(self, files, **options):
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, files, LocalNet().transport("n0"), admin_host="127.0.0.1", **options)
        runtime.start()
        self.addCleanup(runtime.stop)
        return runtime

    def status(self, address):
        request = urllib.request.Request("http://%s:%d/v1/status" % address)
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read())

    def test_no_answer_goes_out_without_its_record(self):
        runtime = self.node(MemFileStore())
        server = AdminHttp(runtime, audit=Broken())
        server.start()
        self.addCleanup(server.stop)
        status, body = self.status(server.address)
        self.assertEqual((status, body["error"]), (500, "the audit record could not be written"))

    def test_a_restarted_node_cuts_a_torn_line_says_so_and_goes_on(self):
        files = MemFileStore()
        first = self.node(files)
        self.assertEqual(self.status(first.admin_address)[0], 200)
        first.stop()
        files.append(PATH, b'{"seq":2,"ti')  # the crash came in the middle of the next record
        files.flush(PATH)
        notes = []
        sink = type("Sink", (), {"log": lambda self, record: notes.append(record), "metric": lambda *a, **k: None})()
        second = self.node(files, sink=sink)
        self.assertIn({"event": "audit", "node": "n0", "note": "cut a torn last line off audit.log at offset %d"
                       % len(files.read(PATH))}, notes)
        self.assertEqual(self.status(second.admin_address)[0], 200)
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(2))
        self.assertEqual([r["principal"] for r in records(files)], ["admin", "admin"])  # the open mode's principal




class FailingDisk(MemFileStore):
    """A disk whose flush fails once, or whose append is cut short once."""

    def __init__(self):
        super().__init__()
        self.fail_flush = self.cut_append = False
        self.fail_truncate = False

    def append(self, path, data):
        if self.cut_append:
            self.cut_append = False
            super().append(path, data[: len(data) // 2])
            raise OSError(28, "no space left on device")
        super().append(path, data)

    def flush(self, path):
        if self.fail_flush:
            self.fail_flush = False
            raise OSError(28, "no space left on device")
        super().flush(path)

    def truncate(self, path, size):
        if self.fail_truncate:
            raise OSError(5, "input/output error")
        super().truncate(path, size)


class WriteFailureTest(unittest.TestCase):
    """A write that fails must leave the chain as it was, so that the file stays one that `audit_check` can judge: a full disk is not tampering."""

    def chain_ok(self, disk):
        return audit.check_chain(disk.read(PATH) or b"")

    def test_a_flush_that_fails_leaves_no_trace_in_the_chain(self):
        disk = FailingDisk()
        log = AuditLog(disk, "n0")
        log.write(entry(1))
        disk.fail_flush = True
        with self.assertRaises(OSError):
            log.write(entry(2))
        log.write(entry(3))
        rows = records(disk)
        self.assertEqual([r["seq"] for r in rows], [1, 2])
        self.assertEqual([r["time_ms"] for r in rows], [1, 3])
        self.assertIsNone(self.chain_ok(disk).broken)

    def test_an_append_cut_short_does_not_swallow_the_next_record(self):
        disk = FailingDisk()
        log = AuditLog(disk, "n0")
        log.write(entry(1))
        disk.cut_append = True
        with self.assertRaises(OSError):
            log.write(entry(2))
        log.write(entry(3))
        self.assertEqual([r["time_ms"] for r in records(disk)], [1, 3])
        self.assertIsNone(self.chain_ok(disk).broken)

    def test_when_the_file_cannot_be_put_back_nothing_more_is_written(self):
        disk = FailingDisk()
        log = AuditLog(disk, "n0")
        log.write(entry(1))
        disk.fail_flush = disk.fail_truncate = True
        with self.assertRaises(OSError):
            log.write(entry(2))
        disk.fail_truncate = False
        with self.assertRaises(OSError):
            log.write(entry(3))  # an answer without its record is never sent


if __name__ == "__main__":
    unittest.main()
