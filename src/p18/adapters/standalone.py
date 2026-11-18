"""Run one node of the first delivery's layer L1: master files in, DNS on UDP and TCP out.

    PYTHONPATH=src python3 -m p18.adapters.standalone --listen 127.0.0.1:5300 \
        --zone example.com.zone=example.com.

The node never leaves the Fresh regime, since nothing replicates yet. It is
meant for trying the resolver with ``dig`` and for the conformance tests.
"""
from __future__ import annotations

import argparse
import sys
import threading

from p18.adapters.dns_frontend import DnsFrontend
from p18.core.masterfile import load_zone
from p18.core.view import View

_FOREVER = 2**62


def load_view(specs, stale_window_ms: int = 0) -> View:
    """Build a Fresh view from ``path`` or ``path=origin`` specs. Raises ValueError with the reason."""
    zones = {}
    for spec in specs:
        path, _, origin = spec.partition("=")
        try:
            with open(path, encoding="utf-8") as handle:
                text = handle.read()
        except OSError as error:
            raise ValueError("%s: %s" % (path, error.strerror or error)) from None
        zone, error = load_zone(text, origin or None)
        if error:
            raise ValueError("%s: %s" % (path, error))
        if zone.apex in zones:
            raise ValueError("%s: zone %s is already loaded" % (path, zone.apex.to_text()))
        zones[zone.apex] = zone
    return View(zones=zones, fresh_until=_FOREVER, last_current=0, stale_window_ms=stale_window_ms)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--listen", default="127.0.0.1:5300", help="HOST:PORT for UDP and TCP (default %(default)s)")
    parser.add_argument("--zone", action="append", required=True, metavar="PATH[=ORIGIN]", help="a master file; repeat for more zones")
    args = parser.parse_args(argv)
    host, _, port = args.listen.rpartition(":")
    try:
        view = load_view(args.zone)
    except ValueError as error:
        print("error: %s" % error, file=sys.stderr)
        return 1
    frontend = DnsFrontend(host, int(port), lambda: view)
    frontend.start()
    print("serving %d zone(s) on %s:%d (udp and tcp)" % (len(view.zones), *frontend.address), flush=True)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
    frontend.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
