"""Port for the files of one node (docs/architecture/architecture.md section 3.1).

The store core (C6) reads and writes the node's data directory only through this port.
The file system adapter (A5) implements it with real files and `fsync`;
`p18.adapters.storage_mem` implements it in memory for tests and the simulator.

Paths are relative to the data directory and use "/" between parts, for example
"hardstate" or "log/00000000000000000001.seg". A part is never empty, "." or "..".
Directories are created as needed and are never listed.

Durability [DS-03 6.3, 6.5]. What `append` and `truncate` do may be lost in a crash
until `flush` returns for that file. `replace` and `remove` are durable when they
return. After a crash, a file that was never flushed may be missing, and bytes appended
after the last flush may be partly present (a torn write). A crash in the middle of
`replace` may also leave the new content under the name of the file plus TMP_SUFFIX;
`list` shows such files, and recovery deletes them.

Errors. A missing file is a value: `read` returns None. An input or output failure is
not: a node that cannot trust its disk stops (P7).
"""
from typing import List, Optional, Protocol


def is_valid_path(path: str) -> bool:
    """The path rule above. Every implementation refuses the paths for which this is False."""
    return bool(path) and chr(0) not in path and all(part not in ("", ".", "..") for part in path.split("/"))


class FileStore(Protocol):
    def read(self, path: str) -> Optional[bytes]:
        """Return the current content of the file, or None if it does not exist."""

    def append(self, path: str, data: bytes) -> None:
        """Add data at the end of the file, creating it if missing. Not durable until flush."""

    def flush(self, path: str) -> None:
        """Make the content and the existence of the file durable. Does nothing if it is missing."""

    def replace(self, path: str, data: bytes) -> None:
        """Set the whole content in one atomic and durable step: a crash leaves the old or the new."""

    def list(self, prefix: str) -> List[str]:
        """Return the paths of the existing files that start with prefix, sorted."""

    def remove(self, path: str) -> None:
        """Delete the file if it exists. Durable when it returns."""

    def truncate(self, path: str, size: int) -> None:
        """Cut an existing file to size bytes, at most its length. Not durable until flush."""


TMP_SUFFIX = ".tmp"
