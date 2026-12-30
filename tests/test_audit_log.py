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


def write_entry(number=1):
    """A request that changed something: its record must be durable before the answer."""
    return audit.Entry(time_ms=number, node="n0", remote="127.0.0.1", method="POST", path="/v1/ops", status=200, outcome="accepted",
                       principal="admin", op_id="w-%d" % number, kind="put_rrset", zone="example.com.", version=number, index=number)


def flushes(files):
    return [call for call in files.calls if call == ("flush", PATH)]


class LazyFlushTest(unittest.TestCase):
    """The record of a read is appended without an fsync of its own (a poller doubled the cost of a write), and made durable by the next flush, by a
    write of any record after a second, or by ``flush()``, which the runtime calls when it stops."""

    def setUp(self):
        self.files = Calls()
        self.now = [100.0]
        self.log = AuditLog(self.files, "n0", clock=lambda: self.now[0])

    def test_a_record_that_must_be_durable_is_flushed_and_a_read_is_not(self):
        self.log.write(write_entry(1))
        self.log.write(entry(2), durable=False)
        self.log.write(entry(3), durable=False)
        self.log.write(write_entry(4), durable=True)
        self.assertEqual([c[0] for c in self.files.calls], ["append", "flush", "append", "append", "append", "flush"])  # one flush for each write, none for the reads

    def test_the_default_is_durable(self):
        self.log.write(entry())
        self.assertEqual(len(flushes(self.files)), 1)

    def test_reads_are_lost_by_a_power_cut_until_something_flushes_them(self):
        for number in range(3):
            self.log.write(entry(number), durable=False)
        self.assertEqual(len(records(self.files)), 3)  # the file has them: a process that is killed loses nothing
        self.files.crash()
        self.assertEqual(len(records(self.files)), 0)

    def test_flush_makes_them_durable_and_a_second_flush_does_nothing(self):
        for number in range(3):
            self.log.write(entry(number), durable=False)
        self.log.flush()
        self.log.flush()
        self.assertEqual(len(flushes(self.files)), 1)
        self.files.crash()
        self.assertEqual(audit.check_chain(self.files.read(PATH)), audit.Report(3))

    def test_a_write_that_must_be_durable_makes_the_reads_before_it_durable(self):
        for number in range(3):
            self.log.write(entry(number), durable=False)
        self.log.write(write_entry(4))
        self.files.crash()
        self.assertEqual(audit.check_chain(self.files.read(PATH)), audit.Report(4))

    def test_a_write_of_any_record_after_a_second_flushes_what_is_overdue_with_no_timer(self):
        self.log.write(entry(1), durable=False)  # the oldest record that is not flushed, at 100.0
        self.now[0] = 100.9
        self.log.write(entry(2), durable=False)
        self.assertEqual(flushes(self.files), [])
        self.now[0] = 101.0
        self.log.write(entry(3), durable=False)  # a second since the first: this write flushes all three
        self.assertEqual(len(flushes(self.files)), 1)
        self.files.crash()
        self.assertEqual(audit.check_chain(self.files.read(PATH)), audit.Report(3))
        self.now[0] = 101.5
        self.log.write(entry(4), durable=False)  # the clock starts again from this one
        self.now[0] = 102.4
        self.log.write(entry(5), durable=False)
        self.assertEqual(len(flushes(self.files)), 1)

    def test_a_node_that_has_no_requests_has_nothing_to_flush_and_no_thread_does_it(self):
        threads = threading.active_count()
        self.log.write(entry(1), durable=False)
        self.now[0] += 60
        time.sleep(0.1)
        self.assertEqual(flushes(self.files), [])  # nothing flushes until another write or flush(): there is no timer
        self.assertEqual(threading.active_count(), threads)

    def test_a_failed_read_append_leaves_the_chain_whole(self):
        files = FailingDisk()
        log = AuditLog(files, "n0")
        log.write(entry(1), durable=False)
        files.cut_append = True
        with self.assertRaises(OSError):
            log.write(entry(2), durable=False)
        log.write(entry(3), durable=False)
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(2))


@unittest.skipUnless(os.path.isdir("/proc/self/fd"), "needs /proc to name what was synced")
class RealFsyncTest(unittest.TestCase):
    """The same, counted in ``fsync`` calls on a real disk."""

    def test_writes_fsync_every_record_and_reads_do_not(self):
        import tempfile
        from unittest import mock

        from p18.adapters.storage_fs import FsFileStore

        with tempfile.TemporaryDirectory() as directory:
            files = FsFileStore(os.path.join(os.path.realpath(directory), "node"))
            self.addCleanup(files.close)
            log = AuditLog(files, "n0")
            synced = []
            real = os.fsync

            def spy(fd):
                synced.append(os.readlink("/proc/self/fd/%d" % fd).endswith(PATH))
                return real(fd)

            with mock.patch("p18.adapters.storage_fs.os.fsync", side_effect=spy):
                for number in range(5):
                    log.write(entry(number), durable=False)
                self.assertEqual(synced.count(True), 0)  # five reads, no fsync
                log.flush()
                self.assertEqual(synced.count(True), 1)
                for number in range(5):
                    log.write(write_entry(number))
                self.assertEqual(synced.count(True), 6)  # five writes, five fsyncs
            self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(10))


class Tracked(MemFileStore):
    """A disk that remembers what was read of the audit file, and how."""

    def __init__(self):
        super().__init__()
        self.reads, self.tails = [], []

    def read(self, path):
        self.reads.append(path)
        return super().read(path)

    def read_tail(self, path, size):
        self.tails.append((path, size))
        return super().read_tail(path, size)


class NoTail:
    """A FileStore of the port: read, append, flush, truncate, and no ``read_tail``."""

    def __init__(self, inner):
        self._inner = inner
        for name in ("read", "append", "flush", "truncate", "replace", "list", "remove"):
            setattr(self, name, getattr(inner, name))


BIG = 600  # records: about 190 KB, three times the part of the file that is read at start


def big_file(records_count=BIG):
    files = Tracked()
    log = AuditLog(files, "n0")
    for number in range(records_count):
        log.write(entry(number), durable=False)
    log.flush()
    return files


class TailReadTest(unittest.TestCase):
    """Opening the file reads only its end (``TAIL_BYTES``), not all of it, if the disk can."""

    def test_the_file_of_the_test_is_larger_than_the_tail(self):
        from p18.adapters.audit_log import TAIL_BYTES

        self.assertGreater(len(big_file().read(PATH)), 2 * TAIL_BYTES)

    def test_a_big_file_is_opened_from_its_end_and_the_chain_goes_on(self):
        from p18.adapters.audit_log import TAIL_BYTES

        files = big_file()
        total = len(files.read(PATH))
        files.reads.clear()
        files.tails.clear()
        log = AuditLog(files, "n0")
        self.assertEqual(files.reads, [], "the whole file was read to find its end")
        self.assertEqual(files.tails, [(PATH, TAIL_BYTES)])
        self.assertEqual((log.notes, log.write(entry(9999))), ((), BIG + 1))
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(BIG + 1))
        self.assertEqual(len(files.read(PATH)) - total, len(audit.encode_record(entry(9999), BIG + 1, "x" * 64)))

    def test_the_same_state_as_reading_everything(self):
        files = big_file()
        by_tail, by_all = AuditLog(files, "n0"), AuditLog(NoTail(files), "n0")
        self.assertEqual((by_tail._seq, by_tail._prev, by_tail._size), (by_all._seq, by_all._prev, by_all._size))
        self.assertEqual(by_all._seq, BIG + 1)

    def test_a_torn_last_line_of_a_big_file_is_cut_at_the_right_offset(self):
        files = big_file()
        whole = len(files.read(PATH))
        files.append(PATH, b'{"code":null,"ind')
        files.flush(PATH)
        log = AuditLog(files, "n0")
        self.assertEqual(log.notes, ("cut a torn last line off audit.log at offset %d" % whole,))
        self.assertEqual(len(files.read(PATH)), whole)
        log.write(entry(9999))
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(BIG + 1))

    def test_a_damaged_last_line_is_numbered_by_its_place_as_before_so_the_whole_file_is_read(self):
        files = big_file()
        files.append(PATH, b"not a record\n")
        files.flush(PATH)
        files.reads.clear()
        by_tail = AuditLog(files, "n0")
        self.assertEqual(files.reads, [PATH])  # the end does not tell the place of the line: the file is read
        by_all = AuditLog(NoTail(files), "n0")
        self.assertEqual((by_tail._seq, by_tail._prev, by_tail._size), (by_all._seq, by_all._prev, by_all._size))
        self.assertEqual(by_all._seq, BIG + 2)

    def test_a_small_file_and_a_missing_file_and_a_disk_without_read_tail(self):
        files = Tracked()
        log = AuditLog(files, "n0")  # missing
        self.assertEqual(log.write(entry(1)), 1)
        self.assertEqual(AuditLog(files, "n0").write(entry(2)), 2)  # small: the buffer is the whole file
        self.assertEqual(AuditLog(NoTail(files), "n0").write(entry(3)), 3)  # falls back to read
        self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(3))

    def test_a_line_longer_than_the_tail_falls_back_to_reading_the_file(self):
        files = Tracked()
        files.append(PATH, b"x" * 100000 + b"\n")
        files.flush(PATH)
        files.reads.clear()
        AuditLog(files, "n0")
        self.assertEqual(files.reads, [PATH])

    def test_a_real_disk_does_not_read_the_whole_file_at_start(self):
        import tempfile
        from unittest import mock

        from p18.adapters.storage_fs import FsFileStore

        with tempfile.TemporaryDirectory() as directory:
            files = FsFileStore(os.path.join(os.path.realpath(directory), "node"))
            self.addCleanup(files.close)
            log = AuditLog(files, "n0")
            for number in range(BIG):
                log.write(entry(number), durable=False)
            log.flush()
            with mock.patch.object(FsFileStore, "read", side_effect=AssertionError("the whole file was read")):
                again = AuditLog(files, "n0")
            self.assertEqual(again.write(entry(9999)), BIG + 1)
            self.assertEqual(audit.check_chain(files.read(PATH)), audit.Report(BIG + 1))


class StubRuntime:
    stopped_reason = None

    def __init__(self):
        self.fail_reads = False

    def read(self, *args, **kwargs):
        if self.fail_reads:
            raise RuntimeError("a bug in the runtime")
        return {"regime": "fresh", "zones": [], "role": "leader"}

    def admin(self, op, op_id, principal, timeout):
        return nodemod.AdminOutcome("accepted", "applied", version=1, index=1)


class EndpointDurabilityTest(unittest.TestCase):
    """Which records the endpoint writes with an fsync before the answer, and which it only appends."""

    def setUp(self):
        self.files = Calls()
        self.runtime = StubRuntime()
        self.errors = []
        self.http = AdminHttp(self.runtime, "127.0.0.1", 0, audit=AuditLog(self.files, "n0"), on_error=lambda where, failure: self.errors.append((where, type(failure).__name__)))
        self.http.start()
        self.addCleanup(self.http.stop)

    def send(self, method, path, body=b""):
        request = urllib.request.Request("http://%s:%d%s" % ((self.http.address[0], self.http.address[1], path)), data=body or None, method=method)
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status
        except urllib.error.HTTPError as error:
            return error.code

    def test_only_a_write_the_node_took_is_flushed_and_reads_and_refusals_wait(self):
        self.assertEqual(self.send("GET", "/v1/status"), 200)
        self.assertEqual(self.send("GET", "/v1/nothing"), 404)  # a read that was answered, whatever the answer
        self.assertEqual(flushes(self.files), [])
        self.assertEqual([r["outcome"] for r in records(self.files)], ["read", "read"])
        accepted = json.dumps({"id": "w-1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.1"]}}).encode()
        self.assertEqual(self.send("POST", "/v1/ops", accepted), 200)
        self.assertEqual(len(flushes(self.files)), 1)  # the write, and with it the two reads before it
        self.assertEqual(self.send("POST", "/v1/ops", b"not json"), 400)  # refused
        self.assertEqual(self.send("PUT", "/v1/ops"), 405)  # refused
        self.assertEqual(len(flushes(self.files)), 1)  # a refusal changed nothing: the next flush makes it durable
        self.assertEqual([r["outcome"] for r in records(self.files)], ["read", "read", "accepted", "refused", "refused"])

    def test_a_handler_that_fails_is_reported_and_the_audit_record_says_what_failed(self):
        self.runtime.fail_reads = True
        self.assertEqual(self.send("GET", "/v1/status"), 500)
        self.assertEqual(self.errors, [("admin.handler", "RuntimeError")])
        record = records(self.files)[-1]
        self.assertEqual((record["status"], record["outcome"], record["code"]), (500, "unknown", "internal_error:RuntimeError"))
        self.assertEqual(len(flushes(self.files)), 1)  # not a read that was answered: flushed

    def test_an_audit_file_that_cannot_be_written_is_reported(self):
        self.http._audit = Broken()
        self.assertEqual(self.send("GET", "/v1/status"), 500)
        self.assertEqual(self.errors, [("admin.audit", "OSError")])


class FlushOnStopTest(unittest.TestCase):
    def test_a_node_that_stops_makes_the_records_of_its_reads_durable(self):
        files = Calls()
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, files, None, admin_host="127.0.0.1")
        runtime.start()
        self.addCleanup(runtime.stop)
        url = "http://%s:%d/v1/status" % runtime.admin_address
        with urllib.request.urlopen(url, timeout=10) as response:
            self.assertEqual(response.status, 200)
        self.assertEqual(len(records(files)), 1)
        self.assertEqual(flushes(files), [])
        runtime.stop()
        self.assertEqual(len(flushes(files)), 1)
        files.crash()
        self.assertEqual(len(records(files)), 1)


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

    def write(self, entry, durable=True):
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
