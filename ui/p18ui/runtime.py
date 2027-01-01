"""La versión de Python que piden los comandos del proyecto: se revisa antes de arrancar la consola."""
from __future__ import annotations

import subprocess
import sys
from typing import Optional, Tuple

MINIMUM = (3, 10)
_PROBE = "import sys; print('%d.%d.%d' % sys.version_info[:3])"


def version_of(python: str, timeout: float = 10.0) -> Tuple[int, int, int]:
    """La versión del intérprete ``python``; OSError o ValueError si no se puede correr o no responde como Python."""
    try:
        done = subprocess.run([python, "-c", _PROBE], capture_output=True, text=True, timeout=timeout, check=False)
    except subprocess.TimeoutExpired as error:
        raise OSError("no respondió en %gs" % timeout) from error
    if done.returncode != 0:
        raise ValueError("salió con código %d" % done.returncode)
    parts = done.stdout.strip().split(".")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        raise ValueError("respuesta inesperada %r" % done.stdout.strip())
    return int(parts[0]), int(parts[1]), int(parts[2])


def _too_old(version) -> bool:
    return tuple(version[:2]) < MINIMUM


def problem(python: str, own=None) -> Optional[str]:
    """Una línea que dice por qué no se puede arrancar, o None si este intérprete y ``python`` sirven."""
    own = tuple(sys.version_info[:3]) if own is None else tuple(own)
    need = "%d.%d" % MINIMUM
    if _too_old(own):
        return "la consola necesita Python %s o más nuevo y corre con %s (%s); arráncala con otro intérprete, por ejemplo python3.12 ui/server.py" % (
            need, ".".join(map(str, own)), sys.executable)
    try:
        version = version_of(python)
    except (OSError, ValueError) as error:
        return "no puedo usar --python %s para los comandos del proyecto: %s" % (python, error)
    if _too_old(version):
        return "los comandos del proyecto necesitan Python %s o más nuevo y --python %s es %s; pasa --python con un intérprete %s+" % (
            need, python, ".".join(map(str, version)), need)
    return None
