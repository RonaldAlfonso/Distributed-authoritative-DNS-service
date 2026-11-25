"""Check the hash chain of audit files (DS-03 8.5; test plan SEC-10).

    PYTHONPATH=src python3 -m p18.adapters.audit_check /var/lib/p18/n0/audit.log /var/lib/p18/n1/audit.log

For each file it prints how many records are whole, and where the chain first breaks if it does: a record that was
changed, removed or inserted shows at the next line, whose ``prev`` or ``seq`` no longer fits. A torn last line is a
write that a crash cut short, not a change, so it is reported apart and does not count as a break.

The exit status is 0 when every chain is whole, 1 when some chain is broken, and 2 when a file cannot be read. What a
chain cannot show is said in DS-03 8.5: whole records removed from the end, and a change to the last record.
"""
from __future__ import annotations

import argparse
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


def main(argv=None, out=sys.stdout, err=sys.stderr) -> int:
    parser = argparse.ArgumentParser(prog="p18.adapters.audit_check", description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="+", help="audit.log files, one per node")
    args = parser.parse_args(argv)
    worst = 0
    for path in args.files:
        try:
            with open(path, "rb") as handle:
                data = handle.read()
        except OSError as error:
            print("%s: %s" % (path, error), file=err)
            worst = 2
            continue
        status, text = describe(path, data)
        print(text, file=out if status == 0 else err)
        worst = max(worst, status)
    return worst


if __name__ == "__main__":
    sys.exit(main())
