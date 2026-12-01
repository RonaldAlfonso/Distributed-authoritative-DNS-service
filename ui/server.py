#!/usr/bin/env python3
"""Start the console:

    python3 ui/server.py                      # then open the address that it prints
    python3 ui/server.py --ray-python ~/.venvs/p18-ray/bin/python --dir /tmp/p18

The nodes are started with ``--ray-python`` (the interpreter that has Ray); every other command uses ``--python``. The console listens on the
loopback address by default, and its address carries a token that is made at each start. In a container, see ``ui/README.md``.
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import webbrowser

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
for path in (HERE, os.path.join(ROOT, "src")):
    if path not in sys.path:
        sys.path.insert(0, path)

from p18ui.app import Console, ConsoleServer  # noqa: E402
from p18ui.commands import Settings  # noqa: E402


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="The console of the P18 DNS service.")
    parser.add_argument("--bind", default="127.0.0.1", help="address to listen on (default 127.0.0.1; a container needs 0.0.0.0 and publishes the port on the loopback of the host)")
    parser.add_argument("--port", type=int, default=8080, help="port of the console (default 8080; 0 picks a free one)")
    parser.add_argument("--public-port", type=int, default=None, help="the port that the browser uses, if the container publishes another (default: --port)")
    parser.add_argument("--dir", default="/tmp/p18", help="where the group keeps its keys and files (default /tmp/p18)")
    parser.add_argument("--python", default=sys.executable, help="the interpreter for the commands that do not need Ray (default: this one)")
    parser.add_argument("--ray-python", default=None, help="the interpreter that has Ray, for the nodes (default: --python)")
    parser.add_argument("--no-open", action="store_true", help="do not open the page in the browser")
    args = parser.parse_args(argv)
    settings = Settings(root=ROOT, group_dir=os.path.abspath(args.dir), python=args.python, ray_python=args.ray_python or args.python)
    try:
        console = Console(settings)
        server = ConsoleServer((args.bind, args.port), console, public_port=args.public_port)
    except OSError as error:
        print("cannot listen on %s:%d: %s" % (args.bind, args.port, error), file=sys.stderr)
        return 2
    if args.bind not in ("127.0.0.1", "localhost", "::1"):
        print("warning: listening on %s. Only the token and the check of the Host protect it: publish the port on the loopback only "
              "(docker run -p 127.0.0.1:%d:%d)." % (args.bind, server.public_port, args.port), file=sys.stderr, flush=True)
    # A process that was started in the background by a shell may have SIGINT ignored, and the commands that it starts would inherit that: the Ctrl-C
    # that the console sends to stop the nodes would do nothing. A handler of our own puts the default back, for the console and for what it starts.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    print("console: %s" % server.url, flush=True)
    print("Ctrl-C stops it, and the group of nodes if it is running.", flush=True)
    if not args.no_open:
        try:
            webbrowser.open(server.url)
        except Exception:
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping ...", flush=True)
    finally:
        server.server_close()
        console.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
