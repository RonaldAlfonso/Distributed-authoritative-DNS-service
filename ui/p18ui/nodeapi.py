"""Reads of a node through its administrative endpoint, with the key of the group.

This is the one place where the console uses the project as a library and not as a command: ``p18.adapters.admin_client`` signs the request and
checks the signature of the answer, as ``admin_client status`` does. It only reads (``GET /v1/status``, ``GET /v1/zones``, ``GET /v1/zones/{zone}``).
The key is read here, on the server, and it is never sent to the page.
"""
from __future__ import annotations

import os
import threading

TIMEOUT = 1.5


class NodeApi:
    def __init__(self, credentials_path: str, host: str = "127.0.0.1"):
        self._path, self._host = credentials_path, host
        self._key = None
        self._lock = threading.Lock()

    def _credentials(self):
        with self._lock:
            if self._key is None:
                from p18.adapters.admin_client import read_credentials

                try:
                    with open(self._path, "rb") as handle:
                        found, _ = read_credentials(handle.read())
                except OSError:
                    return None
                self._key = found
            return self._key

    def forget(self) -> None:
        """Read the key again at the next call: the group was started again and may have made a new one."""
        with self._lock:
            self._key = None

    def _get(self, port: int, what: str, name: str = ""):
        found = self._credentials()
        if found is None:
            return None
        from p18.adapters.admin_client import AdminClient

        client = AdminClient(self._host, port, found[0], found[1], timeout=TIMEOUT)
        calls = {"status": client.status, "zones": client.zones, "zone": lambda: client.zone(name)}
        try:
            answer, _ = calls[what]()
        except Exception:
            return None
        return answer.body if answer is not None and answer.status == 200 and isinstance(answer.body, dict) else None

    def status(self, port: int):
        return self._get(port, "status")

    def zones(self, port: int):
        body = self._get(port, "zones")
        return body.get("zones") if body else None

    def zone(self, port: int, name: str):
        return self._get(port, "zone", name)


def credentials_exist(path: str) -> bool:
    return os.path.exists(path)
