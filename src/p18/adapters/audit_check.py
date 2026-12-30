"""Check the hash chain of audit files (DS-03 8.5; test plan SEC-10).

    PYTHONPATH=src python3 -m p18.adapters.audit_check /var/lib/p18/n0 /var/lib/p18/n1/audit.log

Each argument is one node: its data directory, or its ``audit.log``. Both mean every audit file of the node, ``audit.log``
and the files the writer started after it (``audit.log.<seq>``, ``p18.adapters.audit_log``), checked as one chain; a
file removed from between two others, or put back, breaks it at the first line of the file after. The oldest files the
writer removed are not a break: the report says from which seq the records kept start. Any other file name is checked
alone, as one file whose records start at seq 1.

For each node it prints how many records are whole, and where the chain first breaks if it does: a record that was
changed, removed or inserted shows at the next line, whose ``prev`` or ``seq`` no longer fits. A torn last line is a
write that a crash cut short, not a change, so it is reported apart and does not count as a break.

The exit status is 0 when every chain is whole, 1 when some chain is broken, and 2 when a file cannot be read. What a
chain cannot show is said in DS-03 8.5: whole records removed from the end, and a change to the last record.
"""
from __future__ import annotations

import argparse
import os
import sys

from p18.core import audit


def describe(path: str, data: bytes) -> tuple[int, str]:
    """``(exit status, text)`` for one audit file."""
    report = audit.check_chain(data)
    torn = "; its last line is torn (a write that a crash cut short)" if report.torn else ""
    if report.broken is None:
        return 0, "%s: %d records, the chain is whole%s" % (path, report.records, torn)
    return 1, "%s: the chain breaks at line %d, after %d whole records: %s%s" % (
        path, report.broken, report.records, report.reason, torn)


def describe_node(where: str, segments) -> tuple[int, str]:
    """``(exit status, text)`` for the audit files of one node, ``[(first seq, bytes)]``."""
    report = audit.check_segments(segments)
    torn = "; its last line is torn (a write that a crash cut short)" if report.torn else ""
    kept = "%d files, %d records from seq %d" % (len(segments), report.records, report.start)
    if report.start > 1:
        kept += " (the records before it were removed with their files)"
    if report.broken_file is None:
        return 0, "%s: %s, the chain is whole%s" % (where, kept, torn)
    return 1, "%s: the chain breaks at %s line %d, after %s: %s%s" % (
        where, report.broken_file, report.broken_line, kept, report.reason, torn)


def node_files(path: str):
    """``(directory, names)`` when ``path`` names the audit files of a node, its directory or one of them; None for any other file."""
    if os.path.isdir(path):
        directory = path
    elif audit.segment_first(os.path.basename(path)) is not None:
        directory = os.path.dirname(path) or "."
    else:
        return None
    return directory, sorted((name for name in os.listdir(directory) if audit.segment_first(name) is not None), key=audit.segment_first)


def check_node(path: str) -> tuple[int, str]:
    """``(exit status, text)`` for one argument of the command."""
    found = node_files(path)
    if found is None:
        with open(path, "rb") as handle:
            return describe(path, handle.read())
    directory, names = found
    if not names:
        return 2, "%s: no audit file" % path
    segments = []
    for name in names:
        with open(os.path.join(directory, name), "rb") as handle:
            segments.append((audit.segment_first(name), handle.read()))
    return describe_node(path, segments)


def main(argv=None, out=sys.stdout, err=sys.stderr) -> int:
    parser = argparse.ArgumentParser(prog="p18.adapters.audit_check", description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="+", help="one per node: its data directory or its audit.log (or any one audit file, checked alone)")
    args = parser.parse_args(argv)
    worst = 0
    for path in args.files:
        try:
            status, text = check_node(path)
        except OSError as error:
            print("%s: %s" % (path, error), file=err)
            worst = 2
            continue
        print(text, file=out if status == 0 else err)
        worst = max(worst, status)
    return worst


if __name__ == "__main__":
    sys.exit(main())
