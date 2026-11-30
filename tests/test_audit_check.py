"""The tool that checks audit files (DS-03 8.5; test plan SEC-10).

A node on a real disk answers a few requests, then its audit.log is edited by hand, as someone hiding a change would.
"""
import io
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request

from p18.adapters import audit_check
from p18.adapters.localnet import LocalNet
from p18.adapters.runtime import NodeRuntime
from p18.adapters.storage_fs import FsFileStore
from p18.core import node as nodemod

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_runtime import FAST  # noqa: E402

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")


def check(*paths):
    out, err = io.StringIO(), io.StringIO()
    code = audit_check.main(list(paths), out, err)
    return code, out.getvalue(), err.getvalue()


class AuditCheckTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        """A node with its files on disk answers four requests, so its audit.log has four records."""
        cls.directory = tempfile.TemporaryDirectory()
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, FsFileStore(cls.directory.name), LocalNet().transport("n0"),
                                      admin_host="127.0.0.1")
        runtime.start()
        try:
            host, port = runtime.admin_address
            for path in ("/v1/status", "/v1/zones", "/v1/status", "/v1/zones/example.com."):
                try:
                    urllib.request.urlopen("http://%s:%d%s" % (host, port, path), timeout=10).read()
                except urllib.error.HTTPError:
                    pass  # a 404 is a request too
        finally:
            runtime.stop()
        with open(os.path.join(cls.directory.name, "audit.log"), "rb") as handle:
            cls.original = handle.read()

    @classmethod
    def tearDownClass(cls):
        cls.directory.cleanup()

    def file(self, data, name="audit.log"):
        path = os.path.join(self.directory.name, "copy-" + name)
        with open(path, "wb") as handle:
            handle.write(data)
        self.addCleanup(os.remove, path)
        return path

    def test_the_file_of_a_node_is_whole(self):
        code, out, err = check(self.file(self.original))
        self.assertEqual((code, err), (0, ""))
        self.assertIn("4 records, the chain is whole", out)

    def test_a_record_edited_by_hand_is_reported(self):
        # SEC-10: someone changes who made the second request.
        lines = self.original.splitlines(keepends=True)
        self.assertIn(b'"principal":"admin"', lines[1])
        lines[1] = lines[1].replace(b'"principal":"admin"', b'"principal":"mallory"')
        code, out, err = check(self.file(b"".join(lines)))
        self.assertEqual((code, out), (1, ""))
        self.assertIn("the chain breaks at line 3, after 2 whole records", err)
        self.assertIn("prev is not the hash of line 2", err)

    def test_a_removed_record_is_reported(self):
        lines = self.original.splitlines(keepends=True)
        code, _, err = check(self.file(b"".join(lines[:1] + lines[2:])))
        self.assertEqual(code, 1)
        self.assertIn("line 2", err)
        self.assertIn("seq 3 where 2 was due", err)

    def test_a_torn_last_line_is_not_a_break(self):
        code, out, _ = check(self.file(self.original + b'{"seq":5,"ti'))
        self.assertEqual(code, 0)
        self.assertIn("4 records, the chain is whole; its last line is torn", out)

    def test_several_files_give_the_worst_status(self):
        broken = self.original.replace(b'"seq":2', b'"seq":7', 1)
        code, out, err = check(os.path.join(self.directory.name, "missing.log"), self.file(broken, "b"),
                               self.file(self.original, "a"))  # the whole one last: the worst one counts
        self.assertEqual(code, 2)
        self.assertEqual(check(self.file(broken, "c"), self.file(self.original, "d"))[0], 1)
        self.assertIn("copy-a: 4 records", out)
        self.assertIn("copy-b: the chain breaks at line 2", err)
        self.assertIn("missing.log", err)

    def test_the_command_line(self):
        done = subprocess.run([sys.executable, "-m", "p18.adapters.audit_check", self.file(self.original)],
                              env=dict(os.environ, PYTHONPATH=SRC), capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("4 records", done.stdout)


if __name__ == "__main__":
    unittest.main()
