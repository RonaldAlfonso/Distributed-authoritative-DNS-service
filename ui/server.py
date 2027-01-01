#!/usr/bin/env python3
"""Arranca la consola del servicio P18:

    python3 ui/server.py                       # después abre la dirección que imprime
    python3 ui/server.py --dir ~/p18-consola   # otra carpeta para el grupo

La consola levanta y maneja el grupo de nodos Go en Docker con deploy, y muestra lo que pasa. Escucha solo en la dirección de loopback, y su
dirección lleva un token que se crea en cada arranque.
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
from p18ui.runtime import problem  # noqa: E402


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="La consola del servicio DNS P18: el grupo de nodos Go en Docker, paso a paso.")
    parser.add_argument("--bind", default="127.0.0.1", help="dirección donde escucha (por defecto 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="puerto de la consola (por defecto 8080; 0 elige uno libre)")
    parser.add_argument("--dir", default=os.path.join(os.path.expanduser("~"), "p18-consola"),
                        help="carpeta del grupo: claves, datos de cada nodo y deployment.json (por defecto ~/p18-consola)")
    parser.add_argument("--name", default="p18c", help="nombre del grupo: prefijo de los contenedores y de la red (por defecto p18c)")
    parser.add_argument("--dns-port", type=int, default=5401, help="puerto DNS del primer nodo en el host (por defecto 5401)")
    parser.add_argument("--admin-port", type=int, default=8901, help="puerto de administración del primer nodo en el host (por defecto 8901)")
    parser.add_argument("--python", default=sys.executable, help="intérprete para los comandos del proyecto (por defecto este)")
    parser.add_argument("--no-open", action="store_true", help="no abrir la página en el navegador")
    args = parser.parse_args(argv)
    reason = problem(args.python)
    if reason:
        print("consola: %s" % reason, file=sys.stderr)
        return 2
    settings = Settings(root=ROOT, group_dir=os.path.abspath(args.dir), python=args.python, name=args.name, dns_port=args.dns_port,
                        admin_port=args.admin_port)
    try:
        console = Console(settings)
        server = ConsoleServer((args.bind, args.port), console)
    except OSError as error:
        print("no puedo escuchar en %s:%d: %s" % (args.bind, args.port, error), file=sys.stderr)
        return 2
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    print("consola: %s" % server.url, flush=True)
    print("grupo en: %s (Ctrl-C detiene la consola; el grupo queda corriendo hasta «Apagar el grupo»)" % settings.group_dir, flush=True)
    if not args.no_open:
        try:
            webbrowser.open(server.url)
        except Exception:
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\ndeteniendo la consola ...", flush=True)
    finally:
        server.server_close()
        console.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
