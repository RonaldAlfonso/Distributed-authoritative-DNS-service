"""Builds tests/golden/auth.json: signed administrative requests and answers, for the Python and the Go versions.

    PYTHONPATH=src python3 tests/golden/build_auth.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_auth.py --check  # fail if it is out of date

Each vector gives a request, the exact text that is signed, its X-P18-Signature, and an answer with its
X-P18-Response-Signature (DS-03 8.2). The key is public and only for tests. The signatures come from
``p18.core.auth``; tests/test_auth_golden.py also checks each one with ``openssl dgst -sha256 -mac HMAC``, so they do
not rest on our own code alone.
"""
from __future__ import annotations

import json
import pathlib
import sys

from p18.core import auth

HERE = pathlib.Path(__file__).resolve().parent
SECRET = bytes(range(32))
KEY_ID = "test-key"
TIME = "1700000000"

REQUESTS = [
    ("AUTH-01", "A write", "POST", "/v1/ops",
     b'{"id":"r1","op":{"kind":"put_rrset","zone":"example.com.","name":"www","type":"A","ttl":300,'
     b'"rdata":["192.0.2.1"]}}',
     200, b'{"code":"applied","index":7,"status":"accepted","version":7}'),
    ("AUTH-02", "A read with no body", "GET", "/v1/status", b"", 200, b'{"role":"leader"}'),
    ("AUTH-03", "A read of an unknown operation", "GET", "/v1/ops/r404", b"", 404, b'{"status":"not_found"}'),
]


def build() -> dict:
    vectors = []
    for vector_id, description, method, target, body, status, answer in REQUESTS:
        signature = auth.request_signature(SECRET, method, target, TIME, KEY_ID, body)
        vectors.append({
            "id": vector_id,
            "description": description,
            "method": method,
            "target": target,
            "time": TIME,
            "key_id": KEY_ID,
            "body": body.decode("ascii"),
            "string_to_sign": auth.string_to_sign(method, target, TIME, KEY_ID, body).decode("ascii"),
            "signature": signature,
            "answer": {
                "status": status,
                "body": answer.decode("ascii"),
                "signature": auth.response_signature(SECRET, signature, status, answer),
            },
        })
    return {"secret": SECRET.hex(), "vectors": vectors}


def main(argv) -> int:
    text = json.dumps(build(), indent=1) + "\n"
    path = HERE / "auth.json"
    if "--check" in argv:
        if not path.exists() or path.read_text() != text:
            print("out of date: auth.json", file=sys.stderr)
            return 1
        return 0
    path.write_text(text)
    print("wrote auth.json")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
