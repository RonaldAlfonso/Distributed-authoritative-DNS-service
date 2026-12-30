"""FileStore on the file system (A5): the real disk of one node (p18.ports.filestore).

It follows the write discipline of DS-03 6.3, so that what the port calls durable survives
a power cut, not only a process kill:

- `append` writes through a descriptor that this store keeps open for the file, and `flush`
  syncs that same descriptor. On Linux a write-back error that happens after the write is
  reported once, to a descriptor that was open at the time; a descriptor opened for the
  `fsync` afterwards sees nothing and reports success for data that never reached the disk
  (the "fsyncgate" lesson). So the descriptor that wrote is the one that syncs. At most
  `MAX_OPEN` descriptors are kept: the one used longest ago is synced and closed to make
  room, so an error on it still stops the node, and `close()` releases them all.
- The first flush of a file in this process also syncs its directory and every directory
  up to the root: a new file, or a new directory, is not durable until the directory that
  names it is synced. After a restart the process cannot know whether that happened, so it
  does it again.
- `replace` writes `<path>.tmp`, syncs it, renames it over the path with `os.replace` and
  syncs the directories. A crash leaves the old content or the new one, and at worst a
  `.tmp` file, which `list` shows so that recovery can delete it.
- `remove` syncs the directory after unlinking, so a removed file cannot come back.

A missing file reads as None. Any other input or output failure is raised and stops the
node (P7): after a failed `fsync` the content of the disk is unknown, so it is never
retried. Needs a POSIX system, where a directory can be opened and synced.

The store may be used from several threads (the loop writes the log while the HTTP threads
write the audit file). One lock guards the table of descriptors and each descriptor has a
lock of its own, so a slow `fsync` of one file never holds up the writes of another.
"""
import collections
import errno
import os
import threading
import weakref
from typing import Dict, List, Optional, Set

from p18.ports.filestore import is_valid_path

TMP_SUFFIX = ".tmp"
MAX_OPEN = 8  # descriptors kept open for appending: the log segment, the audit file and a few more

# What a path that names no file raises. The port treats all of them as a missing file.
_NO_FILE = (FileNotFoundError, IsADirectoryError, NotADirectoryError)


class _Handle:
    """A descriptor open for appending, and the lock that keeps its use apart from its closing. ``fd`` is -1 once it is closed."""

    __slots__ = ("fd", "lock")

    def __init__(self, fd: int) -> None:
        self.fd, self.lock = fd, threading.Lock()


def _retire(handle: _Handle, sync: bool) -> None:
    """Close the descriptor, after syncing it if ``sync``. Waits for a write or a sync in progress on it. A failed sync is raised, and the
    descriptor is closed all the same."""
    with handle.lock:
        if handle.fd < 0:
            return
        try:
            if sync:
                os.fsync(handle.fd)
        finally:
            os.close(handle.fd)
            handle.fd = -1


def _close_all(handles: Dict[str, _Handle]) -> None:
    """Close what is left when a store is dropped without ``close()``, so that a store that is garbage collected does not leak descriptors."""
    for handle in list(handles.values()):
        try:
            os.close(handle.fd)
        except OSError:
            pass
    handles.clear()


def _write_all(fd: int, data: bytes) -> None:
    """``os.write`` may write less than it was given: go on until every byte is in the file."""
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(errno.EIO, "a write made no progress")
        view = view[written:]


class FsFileStore:
    def __init__(self, root: str):
        self._root = os.path.abspath(root)
        if not os.path.isdir(self._root):
            os.makedirs(self._root)
            _sync_dir(os.path.dirname(self._root))
        self._named: Set[str] = set()  # files whose directory entries this process has synced
        self._handles: "collections.OrderedDict[str, _Handle]" = collections.OrderedDict()  # path -> its descriptor, the least recently used first
        self._table = threading.Lock()  # guards the table above, never held across a write or a sync
        weakref.finalize(self, _close_all, self._handles)

    def read(self, path: str) -> Optional[bytes]:
        try:
            with open(self._full(path), "rb") as f:
                return f.read()
        except _NO_FILE:
            return None

    def read_tail(self, path: str, size: int) -> Optional[tuple]:
        """The last ``size`` bytes of the file as ``(offset, data)``, where ``offset`` is the position of the first byte returned (0 when ``data`` is
        the whole file), or None if the file does not exist. For a file that is only ever appended to and whose end is what matters, such as the
        audit file: reading all of it at each start would cost its whole length."""
        try:
            with open(self._full(path), "rb") as f:
                end = f.seek(0, os.SEEK_END)
                offset = max(0, end - max(0, size))
                f.seek(offset)
                return offset, f.read()
        except _NO_FILE:
            return None

    def append(self, path: str, data: bytes) -> None:
        full = self._full(path)
        while True:
            handle = self._handle(path, full, create=True)
            with handle.lock:
                if handle.fd >= 0:
                    _write_all(handle.fd, data)
                    return
            # The descriptor was closed (evicted, or the file was replaced or removed) between the lookup and the lock: look again.

    def flush(self, path: str) -> None:
        full = self._full(path)
        while True:
            handle = self._handle(path, full, create=False)
            if handle is None:
                return
            with handle.lock:
                if handle.fd >= 0:
                    os.fsync(handle.fd)  # the descriptor that wrote: an error of an earlier write is reported to it and to no other
                    break
        if path not in self._named:
            self._sync_parents(path)
            self._named.add(path)

    def replace(self, path: str, data: bytes) -> None:
        full = self._full(path)
        self._drop(path)  # the descriptor would go on pointing at the file that is about to be replaced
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
        self._drop(path)  # a descriptor on an unlinked file would take writes that nobody can read
        if os.path.isdir(full):  # not a file: Linux says IsADirectoryError, macOS PermissionError (EPERM), so ask first
            return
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
        # Cut through the descriptor that wrote the file when there is one: it stays valid (it appends at the new end) and it still carries the
        # error of a write-back that failed on the part of the file that is kept. Closing it here would lose that error.
        while True:
            handle = self._handle(path, full, create=False)
            if handle is None:
                os.truncate(full, size)
                return
            with handle.lock:
                if handle.fd >= 0:
                    os.ftruncate(handle.fd, size)
                    return

    def close(self) -> None:
        """Close every descriptor the store keeps. The store is still usable: a descriptor is opened again when the file is next written."""
        with self._table:
            handles = list(self._handles.values())
            self._handles.clear()
        for handle in handles:
            _retire(handle, sync=False)  # what was appended and not flushed was never promised to be durable

    def open_descriptors(self) -> int:
        """How many descriptors the store keeps open now (at most ``MAX_OPEN``)."""
        with self._table:
            return len(self._handles)

    def _handle(self, path: str, full: str, create: bool) -> Optional[_Handle]:
        """The descriptor for appending to the file, opened if there is none. None if the file does not exist and ``create`` is false.
        The descriptor that has gone unused longest is synced and closed when there are more than ``MAX_OPEN``."""
        evicted = []
        with self._table:
            handle = self._handles.get(path)
            if handle is not None:
                self._handles.move_to_end(path)
                return handle
            if create:
                os.makedirs(os.path.dirname(full), exist_ok=True)
            try:
                fd = os.open(full, os.O_WRONLY | os.O_APPEND | (os.O_CREAT if create else 0), 0o644)
            except _NO_FILE:
                return None
            handle = self._handles[path] = _Handle(fd)
            while len(self._handles) > MAX_OPEN:
                evicted.append(self._handles.popitem(last=False)[1])
        for old in evicted:
            _retire(old, sync=True)  # an error on it must still be heard: its writes may never have been synced
        return handle

    def _drop(self, path: str) -> None:
        with self._table:
            handle = self._handles.pop(path, None)
        if handle is not None:
            _retire(handle, sync=False)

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
