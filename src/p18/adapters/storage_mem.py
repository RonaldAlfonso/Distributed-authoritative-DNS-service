"""FileStore in memory that knows what a crash would keep (p18.ports.filestore).

Each file has its current content and its durable content: the bytes that are on the
disk for sure. `crash()` keeps only the durable content, as a power cut or a kernel
crash would. A process kill (`kill -9`) is different: it loses nothing that reached the
store, so it needs no call here.

Used by the tests of the store core (C6) and by the simulator. A missing `flush` in the
code under test shows up as lost data after `crash()`.
"""
from typing import Callable, Dict, List, Optional

from p18.ports.filestore import is_valid_path

# keep(path, pending) -> how many of the `pending` bytes appended after the last flush
# reach the disk anyway in a crash (a torn write).
Keep = Callable[[str, int], int]


def _check(path: str) -> None:
    if not is_valid_path(path):
        raise ValueError(f"invalid path {path!r}")


class MemFileStore:
    def __init__(self):
        self._files: Dict[str, bytes] = {}  # current content
        self._durable: Dict[str, bytes] = {}  # content a crash keeps; no key: the file is lost

    def read(self, path: str) -> Optional[bytes]:
        _check(path)
        return self._files.get(path)

    def read_tail(self, path: str, size: int) -> Optional[tuple]:
        """The last ``size`` bytes as ``(offset, data)``, where ``offset`` is where ``data`` starts in the file (0: all of it), or None if missing.
        The same as ``FsFileStore.read_tail``: a file that is only appended to is read from its end."""
        _check(path)
        content = self._files.get(path)
        if content is None:
            return None
        offset = max(0, len(content) - max(0, size))
        return offset, content[offset:]

    def append(self, path: str, data: bytes) -> None:
        _check(path)
        self._files[path] = self._files.get(path, b"") + bytes(data)

    def flush(self, path: str) -> None:
        _check(path)
        if path in self._files:
            self._durable[path] = self._files[path]

    def replace(self, path: str, data: bytes) -> None:
        _check(path)
        self._files[path] = self._durable[path] = bytes(data)

    def list(self, prefix: str) -> List[str]:
        return sorted(path for path in self._files if path.startswith(prefix))

    def remove(self, path: str) -> None:
        _check(path)
        self._files.pop(path, None)
        self._durable.pop(path, None)

    def truncate(self, path: str, size: int) -> None:
        _check(path)
        content = self._files.get(path)
        if content is None or not 0 <= size <= len(content):
            raise ValueError(f"cannot truncate {path!r} to {size} bytes")
        self._files[path] = content[:size]

    def crash(self, keep: Optional[Keep] = None) -> None:
        """Lose every change that was not flushed.

        Only bytes appended after the last flush can survive in part, and only if `keep`
        says so. A truncate that was not flushed is undone. A file never flushed is gone
        unless some of its bytes are kept.
        """
        files = {}
        for path, content in self._files.items():
            durable = self._durable.get(path)
            base = durable if durable is not None else b""
            kept = 0
            if keep is not None and content.startswith(base):
                pending = len(content) - len(base)
                kept = max(0, min(pending, keep(path, pending)))
            if durable is not None or kept > 0:
                files[path] = base + content[len(base):len(base) + kept]
        self._files = files
        self._durable = dict(files)
