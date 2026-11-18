"""Builds tests/golden/frames.json: one frame per message type, for the Python and the Go versions.

    PYTHONPATH=src python3 tests/golden/build_frames.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_frames.py --check  # fail if it is out of date

Each vector gives the frame as hexadecimal and the decoded envelope and body, so another implementation
can check both directions: decode the frame and get these fields, and encode these fields and get
these bytes. The key of the signed vectors is public and only for tests. The frame bytes come from the
Python encoder; the MAC of every signed vector was also checked with ``openssl dgst -sha256 -hmac``.
"""
from __future__ import annotations

import json
import pathlib
import sys

from p18.core import canonical, msg, ops
from p18.core.codec import A, TYPE_A
from p18.core.names import parse_name
from p18.core.state import NOOP_COMMAND, make_operation_command

HERE = pathlib.Path(__file__).resolve().parent
CLUSTER = "p18-test"
KEY = b"0123456789abcdef0123456789abcdef"
HASH = "ab" * 32
BOOT = 1_700_000_000_000


def entry(index, term, octet):
    name = parse_name("www.example.com.")[0]
    put = ops.make_put(name, TYPE_A, 300, [A(bytes([10, 0, 0, octet]))])[0]
    op = ops.make_put_rrset(parse_name("example.com.")[0], put)[0]
    return (index, term, make_operation_command("req-%d" % index, "admin", 1_700_000_000_000 + index, op)[0])


def cases():
    return [
        ("MSG-01", "PreVote", msg.PreVote(5, "n1", 40, 4), False),
        ("MSG-02", "PreVoteReply", msg.PreVoteReply(5, 6, True), False),
        ("MSG-03", "RequestVote", msg.RequestVote(6, "n2", 41, 5), False),
        ("MSG-04", "VoteReply", msg.VoteReply(6, False), False),
        ("MSG-05", "AppendEntries with an operation, a no-op and a digest", msg.AppendEntries(6, "n2", 41, 5, (entry(42, 6, 1), (43, 6, NOOP_COMMAND)), 41, True, 1_700_000_000_123_456, (("example.com.", 41, HASH),)), False),
        ("MSG-06", "AppendEntries, an empty heartbeat", msg.AppendEntries(6, "n2", 43, 6, (), 43, False, 1, ()), False),
        ("MSG-07", "AppendReply", msg.AppendReply(6, True, 43, 1_700_000_000_123_456, 0), False),
        ("MSG-08", "InstallSnapshot, one chunk", msg.InstallSnapshot(6, "n2", 40, 4, 8, HASH, 0, bytes(range(8)), True), False),
        ("MSG-09", "SnapshotReply", msg.SnapshotReply(6, 40, 8, True), False),
        ("MSG-10", "AppendEntries with a MAC", msg.AppendEntries(6, "n2", 41, 5, (entry(42, 6, 1),), 41, True, 77, ()), True),
        ("MSG-11", "VoteReply with a MAC", msg.VoteReply(6, True), True),
    ]


def build() -> dict:
    vectors = []
    for number, (vid, description, message, signed) in enumerate(cases(), start=1):
        data, error = msg.encode_frame(message, CLUSTER, "n1", BOOT, number, KEY if signed else None)
        assert error is None, error
        body = canonical.decode_json(data[msg.HEADER:msg.HEADER + int.from_bytes(data[8:12], "big")])[0]
        vectors.append({"id": vid, "description": description, "type": data[5], "key": KEY.hex() if signed else None, "frame": data.hex(), "body": body})
    return {"cluster": CLUSTER, "vectors": vectors}


def main(argv) -> int:
    text = json.dumps(build(), indent=1) + "\n"
    path = HERE / "frames.json"
    if "--check" in argv:
        if not path.exists() or path.read_text() != text:
            print("out of date: frames.json", file=sys.stderr)
            return 1
        return 0
    path.write_text(text)
    print("wrote frames.json")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
