"""The inter-node transport over TCP, with the standard library only (AR-01 section 3.1, port ``Transport``).

``TcpTransport`` is the sending side: ``send(dst, frame)`` writes one frame to the peer ``dst`` and never raises, as a network
never promises delivery. ``PeerServer`` is the receiving side: it accepts connections from the peers and hands every frame to
``deliver``. A frame on the wire is a four-byte big-endian length and then the frame the core made (``core/msg.py``), which carries
its own MAC when the group has a key. So a peer that cannot make a valid frame is heard and ignored by the core, and nothing here
decides who may talk.

Rules, in the order the failures come:

- A peer that is down, slow or unreachable costs the sender at most ``CONNECT_TIMEOUT_S`` per try, and a try is made at most once
  every ``RETRY_S``; in between the frames for that peer are dropped. The runtime gives each peer a thread and a bounded queue of its
  own (``runtime._Outbound``), so one peer that does not answer delays no other peer and never the node loop.
- A connection that the peer closed (it was restarted, or it was killed and started again) is found before the frame is written: an idle connection is
  readable only when the peer closed it. The frame then goes on a new connection at once. Without this the first frame after a restart is written to a
  dead connection and lost, and an election reply is such a frame (found by the failure scenarios on real processes: it delayed an election by a whole
  election timeout). A write that fails or takes longer than ``SEND_TIMEOUT_S`` closes the connection and the frame is sent once more on a new one; only
  when that fails too is it dropped.
- A length above ``MAX_FRAME``, a message that stops half way for ``READ_TIMEOUT_S`` and the connection above the limit are closed.
  The server holds at most ``MAX_CONNECTIONS`` connections, one thread each.
- Counters (``stats()``) say how many frames were sent, dropped and received, and how many connections were refused or closed.
"""
from __future__ import annotations

import select
import socket
import struct
import threading
import time

from p18.core import msg

MAX_FRAME = msg.MAX_BODY + 4096  # the header, the body and the MAC, with room
CONNECT_TIMEOUT_S = 0.5
SEND_TIMEOUT_S = 2.0
READ_TIMEOUT_S = 10.0  # for the rest of a message once its first byte has come
RETRY_S = 0.25
MAX_CONNECTIONS = 64
_LENGTH = struct.Struct(">I")


class TcpTransport:
    """The sending side. ``peers`` maps a node ID to ``(host, port)`` of its ``PeerServer``."""

    def __init__(self, peers: dict) -> None:
        self._peers = dict(peers)
        self._sockets: dict = {}
        self._failed_at: dict = {}
        self._lock = threading.Lock()
        self._counts = {"sent": 0, "dropped": 0, "connects": 0, "connect_errors": 0}

    def send(self, dst: str, frame: bytes) -> None:
        address = self._peers.get(dst)
        if address is None or len(frame) > MAX_FRAME:
            self._count("dropped")
            return
        data = _LENGTH.pack(len(frame)) + frame
        sock = self._sockets.get(dst)
        if sock is not None and not self._usable(sock):
            self._close(dst, remember=False)  # the peer closed it: this is not a failure of the peer, which may be back already
            sock = None
        for attempt in (1, 2):
            if sock is None:
                sock = self._connect(dst, address)
                if sock is None:
                    break
            try:
                sock.sendall(data)
                self._count("sent")
                return
            except OSError:
                self._close(dst, remember=False)
                sock = None  # a second try on a new connection, at once
        self._count("dropped")

    def stop(self) -> None:
        for dst in list(self._sockets):
            self._close(dst)

    def stats(self) -> dict:
        with self._lock:
            return dict(self._counts)

    def _connect(self, dst, address):
        if time.monotonic() - self._failed_at.get(dst, -RETRY_S) < RETRY_S:
            return None
        try:
            sock = socket.create_connection(address, timeout=CONNECT_TIMEOUT_S)
            sock.settimeout(SEND_TIMEOUT_S)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:  # includes a name that does not resolve yet: the container of the peer may not be up
            self._failed_at[dst] = time.monotonic()
            self._count("connect_errors")
            return None
        self._failed_at.pop(dst, None)
        self._sockets[dst] = sock
        self._count("connects")
        return sock

    @staticmethod
    def _usable(sock) -> bool:
        """Whether an idle connection is still open at the other end. Nothing is ever sent back on it, so if it is readable the peer closed it (or broke
        the protocol), and either way it is not to be used."""
        try:
            readable, _, _ = select.select([sock], [], [], 0)
            return not readable
        except (OSError, ValueError):
            return False

    def _close(self, dst, remember: bool = True) -> None:
        sock = self._sockets.pop(dst, None)
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if remember:
            self._failed_at[dst] = time.monotonic()

    def _count(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1


class PeerServer:
    """The receiving side: ``deliver(frame)`` is called, in the thread of the connection, for every whole frame."""

    def __init__(self, host: str, port: int, deliver) -> None:
        self._deliver = deliver
        self._listener = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((host, port))
        self._listener.listen(16)
        self._listener.settimeout(0.2)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept, name="p18-peers", daemon=True)
        self._lock = threading.Lock()
        self._open = set()
        self._counts = {"received": 0, "accepted": 0, "refused": 0, "closed_bad": 0}

    @property
    def address(self):
        return self._listener.getsockname()

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        with self._lock:
            sockets = list(self._open)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self._thread.join(timeout=1.0)

    def stats(self) -> dict:
        with self._lock:
            return dict(self._counts, connections=len(self._open))

    def _count(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                sock, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock:
                full = len(self._open) >= MAX_CONNECTIONS
                if not full:
                    self._open.add(sock)
            if full:
                self._count("refused")
                sock.close()
                continue
            self._count("accepted")
            threading.Thread(target=self._serve, args=(sock,), name="p18-peer-conn", daemon=True).start()

    def _serve(self, sock) -> None:
        try:
            while not self._stop.is_set():
                sock.settimeout(None)  # a quiet peer is normal: heartbeats stop when the sender is cut off
                first = sock.recv(1)
                if not first:
                    return
                sock.settimeout(READ_TIMEOUT_S)
                header = first + self._read(sock, _LENGTH.size - 1)
                (length,) = _LENGTH.unpack(header)
                if length > MAX_FRAME or length == 0:
                    self._count("closed_bad")
                    return
                frame = self._read(sock, length)
                self._count("received")
                try:
                    self._deliver(frame)
                except Exception:  # a bug in the receiver must not end the connection of a healthy peer
                    pass
        except (OSError, EOFError):
            return
        finally:
            with self._lock:
                self._open.discard(sock)
            try:
                sock.close()
            except OSError:
                pass

    @staticmethod
    def _read(sock, count: int) -> bytes:
        chunks, left = [], count
        while left:
            data = sock.recv(min(left, 65536))
            if not data:
                raise EOFError
            chunks.append(data)
            left -= len(data)
        return b"".join(chunks)
