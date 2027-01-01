"""La versión de Python: la consola no arranca con un intérprete, suyo o de --python, anterior a 3.10."""
import contextlib
import io
import os
import stat
import sys
import tempfile
import unittest

from p18ui import runtime


def fake_python(folder, body):
    """Un ejecutable que hace de intérprete: imprime o sale como diga ``body`` (un script de sh)."""
    path = os.path.join(folder, "python-fake")
    with open(path, "w") as handle:
        handle.write("#!/bin/sh\n" + body + "\n")
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
    return path


@unittest.skipIf(os.name != "posix", "usa un script de sh como intérprete falso")
class ProblemTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = temp.name

    def test_this_interpreter_serves(self):
        self.assertEqual(runtime.version_of(sys.executable), tuple(sys.version_info[:3]))
        self.assertIsNone(runtime.problem(sys.executable, own=(3, 12, 0)))

    def test_own_version_older_than_310_is_refused(self):
        reason = runtime.problem(sys.executable, own=(3, 9, 6))
        self.assertIn("3.10", reason)
        self.assertIn("3.9.6", reason)
        self.assertNotIn("\n", reason)

    def test_python_option_older_than_310_is_refused(self):
        old = fake_python(self.folder, "echo 3.9.6")
        reason = runtime.problem(old, own=(3, 12, 0))
        self.assertIn(old, reason)
        self.assertIn("3.9.6", reason)
        self.assertNotIn("\n", reason)

    def test_python_option_310_serves(self):
        self.assertIsNone(runtime.problem(fake_python(self.folder, "echo 3.10.0"), own=(3, 12, 0)))

    def test_python_option_that_cannot_run_is_refused(self):
        missing = os.path.join(self.folder, "no-existe")
        self.assertIn(missing, runtime.problem(missing, own=(3, 12, 0)))
        self.assertIn("código 1", runtime.problem(fake_python(self.folder, "exit 1"), own=(3, 12, 0)))
        self.assertIn("inesperada", runtime.problem(fake_python(self.folder, "echo hola"), own=(3, 12, 0)))


@unittest.skipIf(os.name != "posix", "usa un script de sh como intérprete falso")
class ServerTest(unittest.TestCase):
    def test_server_exits_nonzero_before_listening(self):
        import server  # ui/server.py: los tests corren desde ui

        with tempfile.TemporaryDirectory() as folder:
            old = fake_python(folder, "echo 3.9.6")
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = server.main(["--python", old, "--port", "0", "--no-open", "--dir", folder])
        self.assertEqual(code, 2)
        lines = err.getvalue().strip().splitlines()
        self.assertEqual(len(lines), 1)
        self.assertIn("3.10", lines[0])


if __name__ == "__main__":
    unittest.main()
