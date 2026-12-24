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

    def test_with_credentials_every_request_of_the_flood_is_signed_as_the_node_checks_it(self):
        """SC-12b on a signed endpoint: an unsigned flood is refused at the door, and after 20 failures the address it shares with the probes
        is refused for a minute (DS-03 8.6). The flood signs as an administrator who sends too much, with the signature of a client."""
        from p18.core import auth

        seen = []
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(64)
        server.settimeout(5)

        def serve():
            try:
                while True:
                    conn, _ = server.accept()
                    data = b""
                    while b"\r\n\r\n" not in data:
                        data += conn.recv(4096)
                    head, body = data.split(b"\r\n\r\n", 1)
                    length = int([line.split(b":")[1] for line in head.split(b"\r\n") if line.lower().startswith(b"content-length")][0])
                    while len(body) < length:
                        body += conn.recv(4096)
                    seen.append((head, body))
                    conn.sendall(b"HTTP/1.0 429 Too Many Requests\r\n\r\n")
                    conn.close()
            except OSError:
                pass

        threading.Thread(target=serve, daemon=True).start()
        secret = bytes(range(32))
        process = flood.start_admin_flood(server.getsockname()[1], 1.0, 40, "example.test.", ("root-1", secret))
        flood.finish(process, 30)
        server.close()
        self.assertTrue(seen)
        for head, body in seen:
            headers = {line.split(b":", 1)[0].decode().lower(): line.split(b":", 1)[1].strip().decode() for line in head.split(b"\r\n")[1:]}
            self.assertEqual(headers.get("x-p18-key"), "root-1")
            expected = auth.request_signature(secret, "POST", "/v1/ops", headers["x-p18-time"], "root-1", body)  # what a client signs, and the node checks
            self.assertEqual(headers.get("x-p18-signature"), expected)


if __name__ == "__main__":
    unittest.main()
