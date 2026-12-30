"""Builds tests/golden/audit-rotation.json: the audit file cut in segments, for the Python and the Go versions.

    PYTHONPATH=src python3 tests/golden/build_audit_rotation.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_audit_rotation.py --check  # fail if it is out of date

Three parts, all from ``p18.core.audit`` and ``p18.adapters.audit_log`` on an in-memory disk:

- ``names``: file names, with the first seq ``segment_first`` gives them (null for a name that is not an audit file).
- ``entries``: the requests the runs write, record 1 first.
- ``runs``: records written one by one with ``max_bytes`` and ``keep``, the writer reopened where a step says so, and then
  the bytes of every audit file, before and after a power cut (``MemFileStore.crash``). native/internal/adminhttp replays each
  run on memfs and must leave the same bytes.
- ``checks``: sets of files, most of them damaged on purpose, with what ``check_segments`` reported. native/internal/admin
  must report the same; where the reason is the text of an error of the JSON decoder, which differs between the two, ``loose``
  is the prefix the Go reason must start with.
"""
from __future__ import annotations

import dataclasses
import json
import pathlib
import sys

from p18.adapters.audit_log import PATH, AuditLog
from p18.adapters.storage_mem import MemFileStore
from p18.core import audit

HERE = pathlib.Path(__file__).resolve().parent
NAME = "audit-rotation.json"
DECODER = "not a record in canonical JSON: "  # what follows is the decoder's own text

NAMES = ["audit.log", "audit.log.2", "audit.log.10", "audit.log.18446744073709551615", "audit.log.18446744073709551616",
         "audit.log.1", "audit.log.0", "audit.log.007", "audit.log.", "audit.log.x", "audit.log.-3", "audit.log.+3", "audit.log.3.tmp",
         "audit.logs", "audit", "log/0001", "audit.log. 5", "audit.log.\u0663"]


def entry(number: int) -> audit.Entry:
    """A record of each kind in turn, so the lines have different lengths and fields."""
    kind = number % 4
    if kind == 0:
        return audit.Entry(time_ms=1700000000000 + number, node="n0", remote="192.0.2.%d" % (number % 250), method="GET",
                           path="/v1/status", status=200, outcome="read", principal="reader", key="k-read")
    if kind == 1:
        return audit.Entry(time_ms=1700000000000 + number, node="n0", remote="2001:db8::%x" % number, method="POST", path="/v1/ops",
                           status=200, outcome="accepted", key="k-write", principal="writer", op_id="op-%d" % number,
                           kind="put_rrset", zone="example.com.", code="applied", version=number, index=number * 3)
    if kind == 2:
        return audit.Entry(time_ms=1700000000000 + number, node="n0", remote="198.51.100.7", method="-", path="-", status=401,
                           outcome="refused", code="http_401")
    return audit.Entry(time_ms=1700000000000 + number, node="n0", remote="203.0.113.9", method="POST", path="/v1/ops", status=409,
                       outcome="rejected", key="k-write", principal="writer", op_id="op-%d" % number, kind="delete_zone",
                       zone="example.org.", code="not_found", version=0, index=number)


RUNS = [
    # (id, max_bytes, keep, number of records, steps after which the writer is reopened, which records are durable)
    ("one-file", 1 << 20, 8, 12, (), "writes"),
    ("cut-every-few", 900, 8, 20, (), "writes"),
    ("cut-and-drop", 900, 3, 40, (), "writes"),
    ("reads-only", 700, 2, 25, (), "none"),
    ("reopened", 900, 3, 30, (5, 11, 12, 23), "writes"),
    ("each-record-alone", 10, 4, 9, (4,), "all"),
]


def durable(rule: str, number: int) -> bool:
    return rule == "all" or (rule == "writes" and entry(number).outcome in ("accepted", "rejected"))


def files_of(store: MemFileStore) -> dict:
    return {name: store.read(name).decode("ascii") for name in store.list(PATH) if audit.segment_first(name) is not None}


def run(case) -> dict:
    run_id, max_bytes, keep, count, reopen, rule = case
    store = MemFileStore()
    log = AuditLog(store, "n0", max_bytes=max_bytes, keep=keep)
    seqs = []
    for number in range(1, count + 1):
        seqs.append(log.write(entry(number), durable=durable(rule, number)))
        if number in reopen:
            log = AuditLog(store, "n0", max_bytes=max_bytes, keep=keep)
    files = files_of(store)
    store.crash()
    return {"id": run_id, "max_bytes": max_bytes, "keep": keep, "reopen": list(reopen),
            "durable": [durable(rule, number) for number in range(1, count + 1)], "seqs": seqs, "files": files, "after_crash": files_of(store)}


def segments_of(store: MemFileStore):
    return sorted((audit.segment_first(name), store.read(name)) for name in store.list(PATH) if audit.segment_first(name) is not None)


def checks() -> list:
    store = MemFileStore()
    log = AuditLog(store, "n0", max_bytes=900, keep=20)
    for number in range(1, 21):
        log.write(entry(number))
    whole = segments_of(store)
    other = MemFileStore()
    log = AuditLog(other, "n1", max_bytes=900, keep=20)
    for number in range(101, 121):
        log.write(entry(number))
    foreign = segments_of(other)

    def changed(place, old, new):
        first, data = whole[place]
        assert old in data
        return whole[:place] + [(first, data.replace(old, new, 1))] + whole[place + 1:]

    def changed_last(place):
        first, data = whole[place]
        head, last = data[:-1].rsplit(b"\n", 1)
        return whole[:place] + [(first, head + b"\n" + last.replace(b'"status":', b'"status":5', 1) + b"\n")] + whole[place + 1:]

    def torn(place):
        first, data = whole[place]
        return whole[:place] + [(first, data + b'{"seq":')] + whole[place + 1:]

    cases = [
        ("whole", whole),
        ("none", []),
        ("first-file-only", whole[:1]),
        ("oldest-removed", whole[2:]),
        ("only-the-newest", whole[-1:]),
        ("middle-removed", whole[:1] + whole[2:]),
        ("two-middle-removed", whole[:1] + whole[3:]),
        ("changed-a-line-inside-a-file", changed(1, b'"time_ms":17000000000', b'"time_ms":27000000000')),
        ("changed-last-line-of-a-file", changed_last(1)),
        ("changed-first-line-of-a-file", changed(2, b'"status":', b'"status": ')),
        ("foreign-file", whole[:1] + foreign[1:2] + whole[2:]),
        ("torn-newest", torn(len(whole) - 1)),
        ("torn-middle", torn(1)),
        ("records-cut-from-the-start-of-the-oldest", [(whole[1][0], whole[1][1].split(b"\n", 1)[1])] + whole[2:]),
        ("first-file-renamed-as-the-next", whole[1:] + [(21, whole[0][1])]),
        ("damaged-line", [(first, data.replace(b"}\n", b"\n", 1)) if place == 1 else (first, data) for place, (first, data) in enumerate(whole)]),
        ("empty-newest", whole + [(21, b"")]),
    ]
    out = []
    for case_id, segments in cases:
        report = dataclasses.asdict(audit.check_segments(segments))
        case = {"id": case_id, "segments": [[first, data.decode("ascii")] for first, data in segments], "report": report}
        if report["reason"].startswith(DECODER):
            case["loose"] = DECODER
        out.append(case)
    return out


def build() -> dict:
    return {
        "names": [[name, audit.segment_first(name)] for name in NAMES],
        "entries": [dataclasses.asdict(entry(number)) for number in range(1, max(case[3] for case in RUNS) + 1)],
        "runs": [run(case) for case in RUNS],
        "checks": checks(),
    }


def main(argv) -> int:
    text = json.dumps(build(), indent=1, sort_keys=True) + "\n"
    path = HERE / NAME
    if "--check" in argv:
        if not path.exists() or path.read_text() != text:
            print("out of date: " + NAME, file=sys.stderr)
            return 1
        return 0
    path.write_text(text)
    print("wrote " + NAME)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
