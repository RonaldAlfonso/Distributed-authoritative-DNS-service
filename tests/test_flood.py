"""The load generators of the flood scenarios are programs written as text and run in another process: a mistake in the text is found only there."""
import json
import socket
import subprocess
import sys
import threading
import unittest

from p18.adapters import flood


class FlooderTest(unittest.TestCase):
    def test_both_programs_are_valid_python(self):
        """The HTTP one was an ordinary string, so its \\r\\n became line breaks in the program and it died with a SyntaxError: SC-12b sent nothing."""
        for name in ("DNS_FLOODER", "HTTP_FLOODER"):
            with self.subTest(name):
                compile(getattr(flood, name), name, "exec")

    def test_the_http_flooder_sends_requests_with_a_real_head_and_counts_the_answers(self):
        seen = []
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(64)
        server.settimeout(5)

        def serve():
            try:
                while True:
                    conn, _ = server.accept()
                    seen.append(conn.recv(4096))
                    conn.sendall(b"HTTP/1.0 429 Too Many Requests\r\n\r\n")
                    conn.close()
            except OSError:
                pass

        threading.Thread(target=serve, daemon=True).start()
        process = flood.start_admin_flood(server.getsockname()[1], 1.5, 100, "example.test.")  # 50 threads at 2 a second each
        counts = json.loads(flood.finish(process, 30))
        server.close()
        self.assertGreater(counts.get("429", 0), 0, counts)
        self.assertTrue(all(request.startswith(b"POST /v1/ops HTTP/1.0\r\n") and b"\r\n\r\n" in request for request in seen))


if __name__ == "__main__":
    unittest.main()
