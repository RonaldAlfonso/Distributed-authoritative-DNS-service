"""DNS frontend (adapter A1): UDP and TCP servers around the pure resolver.

Rules (docs/architecture/architecture.md section 6, requirements R3.1, R3.11, R3.12):

- UDP: one reader thread reads datagrams and puts them in a bounded work queue.
  A pool of worker threads takes them, calls ``resolve`` and sends the answer
  from the address the query was sent to, to the source address of the query.
  ``resolve`` is pure CPU work, so in Python more workers do not add speed: the
  threads contend for the interpreter lock. Measured with 8 client processes, one
  worker answered about 20 000 queries per second and four answered between
  7 000 and 13 000. The default is therefore one worker. The pool stays for a
  runtime where workers run in parallel, such as the Go version.
  When the queue is full the reader answers REFUSED at once instead of waiting,
  so a flood never blocks the reader or grows memory.
- TCP: an acceptor thread and one thread per connection, at most ``max_tcp`` at
  once; further connections are closed at once. Each message has a two-octet
  length. A connection that stays idle, or takes longer than ``tcp_idle_s`` to
  deliver one message, is closed. A slow TCP client never delays UDP service.
- The query path takes the view from ``view_source()`` and the time from
  ``clock()``, and shares nothing else with the node (no lock, AD4).

Reply source (R3.11). A socket bound to one address replies from it. A socket
bound to every address asks the kernel for the packet information of each
datagram (IP_PKTINFO, IPV6_RECVPKTINFO) and sets it as the source of the reply,
because otherwise the kernel picks the source address and on a host with
several addresses it may differ from the one the query was sent to. This needs
a platform that has those options (Linux has them). Where they are missing, a
wildcard socket falls back to a plain reply and ``pktinfo`` is False.
"""
from __future__ import annotations

import queue
import socket
import struct
import sys
import threading
import time
from collections import Counter

from p18.core.resolver import refused, resolve

UDP_BUFFER = 4096  # a query is far smaller; EDNS clients rarely announce more
_WILDCARDS = ("", "0.0.0.0", "::")
# The constant is missing from the socket module of some Python versions; on Linux it is 8.
_IP_PKTINFO = getattr(socket, "IP_PKTINFO", 8 if sys.platform.startswith("linux") else None)
_V4_PKTINFO = struct.Struct("=I4s4s")  # struct in_pktinfo: ifindex, ipi_spec_dst, ipi_addr
_POLL_S = 0.2  # how often blocked threads look at the stop flag


def monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


class DnsFrontend:
    """Serves one node's view over UDP and TCP on the same port."""

    def __init__(
        self,
        host,
        port,
        view_source,
        clock=monotonic_ms,
        udp_workers: int = 1,
        queue_size: int = 1024,
        max_tcp: int = 64,
        tcp_idle_s: float = 10.0,
        paused=None,
    ) -> None:
        self._paused = paused  # a callable: True while the node is stopped for a test, and then it answers nothing
        self._host = host
        self._port = port
        self._view_source = view_source
        self._clock = clock
        self._udp_workers = udp_workers
        self._queue: queue.Queue = queue.Queue(maxsize=queue_size)
        self._max_tcp = max_tcp
        self._tcp_idle_s = tcp_idle_s
        self._slots = threading.BoundedSemaphore(max_tcp)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._conns: set = set()
        self._lock = threading.Lock()
        self._counts: Counter = Counter()
        self._udp: socket.socket | None = None
        self._tcp: socket.socket | None = None
        self._family = socket.AF_INET
        self.pktinfo = False  # True when replies on a wildcard socket carry the queried address as source
        self.address: tuple | None = None  # (host, port) once started

    # --- lifecycle -----------------------------------------------------------------------------

    def start(self) -> None:
        family = self._family = socket.AF_INET6 if ":" in self._host else socket.AF_INET
        for attempt in range(10):
            udp = socket.socket(family, socket.SOCK_DGRAM)
            tcp = socket.socket(family, socket.SOCK_STREAM)
            tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                udp.bind((self._host, self._port))
                tcp.bind((self._host, udp.getsockname()[1]))
            except OSError:
                udp.close()
                tcp.close()
                if self._port != 0 or attempt == 9:
                    raise
                continue  # the ephemeral UDP port was taken on TCP: try another one
            break
        tcp.listen(socket.SOMAXCONN)
        if self._host in _WILDCARDS:
            self.pktinfo = self._enable_pktinfo(udp, family)
        udp.settimeout(_POLL_S)
        tcp.settimeout(_POLL_S)
        self._udp, self._tcp = udp, tcp
        self.address = udp.getsockname()[:2]
        self._spawn(self._udp_reader, "dns-udp-reader")
        for i in range(self._udp_workers):
            self._spawn(self._udp_worker, "dns-udp-worker-%d" % i)
        self._spawn(self._tcp_acceptor, "dns-tcp-acceptor")

    @staticmethod
    def _enable_pktinfo(udp: socket.socket, family) -> bool:
        try:
            if family == socket.AF_INET6:
                udp.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_RECVPKTINFO, 1)
            elif _IP_PKTINFO is not None:
                udp.setsockopt(socket.IPPROTO_IP, _IP_PKTINFO, 1)
            else:
                return False
        except (AttributeError, OSError):
            return False
        return True

    def _reply_source(self, ancdata):
        """The ancillary data that makes a reply leave from the address a query arrived on, or None."""
        for level, kind, data in ancdata:
            if self._family == socket.AF_INET6:
                if level == socket.IPPROTO_IPV6 and kind == socket.IPV6_PKTINFO:
                    return [(level, kind, data)]  # in6_pktinfo: the destination address and the interface
            elif level == socket.IPPROTO_IP and kind == _IP_PKTINFO and len(data) >= _V4_PKTINFO.size:
                ifindex, _, destination = _V4_PKTINFO.unpack(data[:_V4_PKTINFO.size])
                return [(level, kind, _V4_PKTINFO.pack(ifindex, destination, bytes(4)))]  # use it as the source
        return None

    def stop(self) -> None:
        self._stop.set()
        with self._lock:
            conns = list(self._conns)
        for conn in conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for thread in self._threads:
            thread.join(timeout=2.0)
        for sock in (self._udp, self._tcp):
            if sock is not None:
                sock.close()

    def queue_size(self) -> int:
        """The datagrams waiting for a worker now (the queue is bounded: ``queue_size`` of the constructor)."""
        return self._queue.qsize()

    def stats(self) -> dict:
        """Counters since start. ``rcodes`` counts answers by the low four bits of RCODE; ``aa_answers`` the answers that had the AA flag."""
        with self._lock:
            counts = dict(self._counts)
        rcodes = {key[1]: value for key, value in counts.items() if isinstance(key, tuple)}
        plain = {key: value for key, value in counts.items() if not isinstance(key, tuple)}
        plain["rcodes"] = rcodes
        return plain

    # --- helpers -------------------------------------------------------------------------------

    def _spawn(self, target, name: str) -> None:
        thread = threading.Thread(target=target, name=name, daemon=True)
        thread.start()
        self._threads.append(thread)

    def _count(self, key, amount: int = 1) -> None:
        with self._lock:
            self._counts[key] += amount

    def _answer(self, query: bytes, udp: bool) -> bytes | None:
        if self._paused is not None and self._paused():
            self._count("paused_drops")
            return None
        try:
            reply = resolve(self._view_source(), self._clock(), query, udp)
        except Exception:  # resolve does not raise; a bug in a view source must not kill a thread
            self._count("internal_errors")
            return None
        if reply is not None:
            self._count(("rcode", reply[3] & 0xF))
            if len(reply) > 2 and reply[2] & 0x04:
                self._count("aa_answers")  # the share answered with authority (R10.1) is this over the sum of ``rcodes``
        return reply

    # --- UDP -----------------------------------------------------------------------------------

    def _udp_reader(self) -> None:
        sock = self._udp
        while not self._stop.is_set():
            source = None
            try:
                if self.pktinfo:
                    data, ancdata, _, addr = sock.recvmsg(UDP_BUFFER, socket.CMSG_SPACE(32))
                    source = self._reply_source(ancdata)
                else:
                    data, addr = sock.recvfrom(UDP_BUFFER)
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    return
                self._count("recv_errors")
                continue
            self._count("udp_received")
            try:
                self._queue.put_nowait((data, addr, source))
            except queue.Full:
                self._count("udp_queue_full")
                reply = refused(data)
                if reply is not None:
                    self._count(("rcode", reply[3] & 0xF))  # it is an answer like any other, and R10.1 asks for the queries counted by RCODE
                    self._send(sock, reply, addr, source)

    def _udp_worker(self) -> None:
        sock = self._udp
        while not self._stop.is_set():
            try:
                data, addr, source = self._queue.get(timeout=_POLL_S)
            except queue.Empty:
                continue
            reply = self._answer(data, True)
            if reply is not None:
                self._send(sock, reply, addr, source)

    def _send(self, sock: socket.socket, reply: bytes, addr, source=None) -> None:
        try:
            if source is not None:
                sock.sendmsg([reply], source, 0, addr)
            else:
                sock.sendto(reply, addr)
            self._count("udp_sent")
        except OSError:
            self._count("send_errors")

    # --- TCP -----------------------------------------------------------------------------------

    def _tcp_acceptor(self) -> None:
        sock = self._tcp
        while not self._stop.is_set():
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    return
                self._count("accept_errors")
                continue
            if not self._slots.acquire(blocking=False):
                self._count("tcp_rejected")
                conn.close()
                continue
            self._count("tcp_accepted")
            with self._lock:
                self._conns.add(conn)
            thread = threading.Thread(target=self._tcp_connection, args=(conn,), name="dns-tcp-conn", daemon=True)
            thread.start()

    def _read_exact(self, conn: socket.socket, size: int, deadline: float) -> bytes | None:
        chunks = []
        while size > 0:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            conn.settimeout(remaining)
            try:
                chunk = conn.recv(size)
            except OSError:  # includes the timeout
                return None
            if not chunk:
                return None
            chunks.append(chunk)
            size -= len(chunk)
        return b"".join(chunks)

    def _tcp_connection(self, conn: socket.socket) -> None:
        try:
            while not self._stop.is_set():
                deadline = time.monotonic() + self._tcp_idle_s
                prefix = self._read_exact(conn, 2, deadline)
                if prefix is None:
                    return
                length = int.from_bytes(prefix, "big")
                if length == 0:
                    return
                query = self._read_exact(conn, length, deadline)
                if query is None:
                    return
                self._count("tcp_queries")
                reply = self._answer(query, False)
                if reply is None:
                    return
                if len(reply) > 0xFFFF:  # the resolver keeps replies under this; a reply that is not is a defect to count, never an exception that ends the thread
                    self._count("tcp_reply_too_large")
                    return
                conn.settimeout(self._tcp_idle_s)
                conn.sendall(len(reply).to_bytes(2, "big") + reply)
        except OSError:
            self._count("tcp_errors")
        finally:
            with self._lock:
                self._conns.discard(conn)
            conn.close()
            self._slots.release()
