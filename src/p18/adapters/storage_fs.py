"""FileStore on the file system (A5): the real disk of one node (p18.ports.filestore).

It follows the write discipline of DS-03 6.3, so that what the port calls durable survives
a power cut, not only a process kill:

- `flush` syncs the file. The first flush of a file in this process also syncs its
  directory and every directory up to the root: a new file, or a new directory, is not
  durable until the directory that names it is synced. After a restart the process cannot
  know whether that happened, so it does it again.
- `replace` writes `<path>.tmp`, syncs it, renames it over the path with `os.replace` and
  syncs the directories. A crash leaves the old content or the new one, and at worst a
  `.tmp` file, which `list` shows so that recovery can delete it.
- `remove` syncs the directory after unlinking, so a removed file cannot come back.

A missing file reads as None. Any other input or output failure is raised and stops the
node (P7): after a failed `fsync` the content of the disk is unknown, so it is never
retried. Needs a POSIX system, where a directory can be opened and synced.
"""
import os
from typing import List, Optional, Set

from p18.ports.filestore import is_valid_path

TMP_SUFFIX = ".tmp"

# What a path that names no file raises. The port treats all of them as a missing file.
_NO_FILE = (FileNotFoundError, IsADirectoryError, NotADirectoryError)


class FsFileStore:
    def __init__(self, root: str):
        self._root = os.path.abspath(root)
        if not os.path.isdir(self._root):
            os.makedirs(self._root)
            _sync_dir(os.path.dirname(self._root))
        self._named: Set[str] = set()  # files whose directory entries this process has synced

    def read(self, path: str) -> Optional[bytes]:
        try:
            with open(self._full(path), "rb") as f:
                return f.read()
        except _NO_FILE:
            return None

    def append(self, path: str, data: bytes) -> None:
        full = self._full(path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "ab") as f:
            f.write(data)

    def flush(self, path: str) -> None:
        try:
            fd = os.open(self._full(path), os.O_WRONLY)
        except _NO_FILE:
            return
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        if path not in self._named:
            self._sync_parents(path)
            self._named.add(path)

    def replace(self, path: str, data: bytes) -> None:
        full = self._full(path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        tmp = full + TMP_SUFFIX
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, full)
        self._sync_parents(path)
        self._named.add(path)

    def list(self, prefix: str) -> List[str]:
        found = []
        for directory, _, names in os.walk(self._root):
            relative = os.path.relpath(directory, self._root)
            base = "" if relative == "." else relative.replace(os.sep, "/") + "/"
            found.extend(base + name for name in names if (base + name).startswith(prefix))
        return sorted(found)

    def remove(self, path: str) -> None:
        full = self._full(path)
        try:
            os.remove(full)
        except _NO_FILE:
            return
        self._named.discard(path)
        _sync_dir(os.path.dirname(full))

    def truncate(self, path: str, size: int) -> None:
        full = self._full(path)
        if not os.path.isfile(full) or not 0 <= size <= os.path.getsize(full):
            raise ValueError(f"cannot truncate {path!r} to {size} bytes")
        os.truncate(full, size)

    def _full(self, path: str) -> str:
        if not is_valid_path(path):
            raise ValueError(f"invalid path {path!r}")
        return os.path.join(self._root, *path.split("/"))

    def _sync_parents(self, path: str) -> None:
        """Sync the directory of the file and each one above it, up to the root."""
        parts = path.split("/")[:-1]
        for depth in range(len(parts), -1, -1):
            _sync_dir(os.path.join(self._root, *parts[:depth]))


def _sync_dir(directory: str) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
