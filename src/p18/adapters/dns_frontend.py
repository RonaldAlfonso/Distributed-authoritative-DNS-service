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
- TCP: an acceptor thread and one thread per connection, at most ``max_tcp`` (150)
  at once and at most ``max_tcp_per_address`` (16) of one address (of one /64
  for IPv6: ``address_key``); further
  connections are closed at once (counted ``tcp_rejected`` and
  ``tcp_refused_per_address``). Each message has a two-octet length. A
  connection that has not sent its first byte within ``tcp_first_byte_s`` (2 s:
  a resolver sends at once), that stays idle, or that takes longer than
  ``tcp_idle_s`` to deliver one message, is closed. A slow TCP client never
  delays UDP service. The limits are small on purpose: with 64 connection
  threads a write on the node was 6 to 8 times slower, since every thread
  competes for the interpreter lock, and 64 idle connections from one address
  closed TCP DNS for everyone for ten seconds.
- Nothing ends a thread. An accept or a receive that fails (no descriptors left)
  is counted (``accept_errors``, ``recv_errors``) and tried again after a wait
  that doubles up to a second, as ``httpserve`` does; a thread that cannot be
  started (``thread_start_errors``) costs that connection and not the acceptor;
  an exception while answering is counted (``internal_errors``), passed to
  ``on_error(where, failure)`` and answered with SERVFAIL, so the client does not
  wait for a reply that will never come.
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

import errno
import ipaddress
import queue
import socket
import struct
import sys
import threading
import time
from collections import Counter

from p18.core.resolver import refused, resolve

from .errorhook import report

UDP_BUFFER = 4096  # a query is far smaller; EDNS clients rarely announce more
_WILDCARDS = ("", "0.0.0.0", "::")
# The constant is missing from the socket module of some Python versions; on Linux it is 8.
_IP_PKTINFO = getattr(socket, "IP_PKTINFO", 8 if sys.platform.startswith("linux") else None)
_V4_PKTINFO = struct.Struct("=I4s4s")  # struct in_pktinfo: ifindex, ipi_spec_dst, ipi_addr
_POLL_S = 0.2  # how often blocked threads look at the stop flag
MAX_TCP = 150  # connections served at once, all addresses together (the tcp-clients of BIND)
MAX_TCP_PER_ADDRESS = 16  # of one address, or of one IPv6 /64: what one host, or one NAT, may hold
TCP_FIRST_BYTE_S = 2.0  # a resolver that opens a connection sends its query at once
_BACKOFF_S = (0.05, 1.0)  # first and longest wait after an accept or a receive that failed
_CLOSED = (errno.EBADF, errno.ENOTSOCK, errno.EINVAL)  # what a socket that was closed raises
_RCODE_SERVFAIL = 2


def address_key(host: str) -> str:
    """What shares a quota of TCP connections: an IPv4 address, or the /64 of an IPv6 address, since one host or one site gets a whole
    /64 and could otherwise open ``max_tcp_per_address`` connections from each of its addresses."""
    try:
        address = ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return host
    if address.version == 6 and address.ipv4_mapped is not None:
        return str(address.ipv4_mapped)
    if address.version == 4:
        return str(address)
    return str(ipaddress.ip_network((address, 64), strict=False))


def monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


def servfail(query: bytes) -> bytes | None:
    """A header-only SERVFAIL for a query that the node failed to answer: the id of the query, QR set, the opcode and RD of the query when it has
    them, RCODE 2. None for a datagram too short to hold an id, and for one that is itself a response (answering those makes loops)."""
    if len(query) < 2 or (len(query) > 2 and query[2] & 0x80):
        return None
    flags = int.from_bytes(query[2:4], "big") if len(query) >= 4 else 0
    return query[0:2] + (0x8000 | (flags >> 11 & 0xF) << 11 | (flags >> 8 & 1) << 8 | _RCODE_SERVFAIL).to_bytes(2, "big") + bytes(8)


def _wait(stop: threading.Event, failures: int) -> None:
    """The wait after the ``failures``-th failure in a row: 50 ms, then twice as long each time, up to a second."""
    first, longest = _BACKOFF_S
    stop.wait(min(longest, first * 2 ** min(failures, 8)))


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
        max_tcp: int = MAX_TCP,
        tcp_idle_s: float = 10.0,
        paused=None,
        max_tcp_per_address: int = MAX_TCP_PER_ADDRESS,
        tcp_first_byte_s: float = TCP_FIRST_BYTE_S,
        on_error=None,
    ) -> None:
        """``on_error(where, failure)`` is told of every exception a thread caught (``dns.resolve_udp``, ``dns.resolve_tcp``, ``dns.udp_reader``,
        ``dns.udp_worker``, ``dns.tcp_acceptor``, ``dns.tcp_connection``). It is an attribute, so the owner may set it after the front end is made."""
        self.on_error = on_error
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
        self._max_per_address, self._tcp_first_byte_s = max_tcp_per_address, tcp_first_byte_s
        self._per_address: Counter = Counter()  # open TCP connections by address; under ``_lock``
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

    def _report(self, where: str, failure: BaseException) -> None:
        report(self.on_error, where, failure)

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
        except Exception as failure:  # resolve does not raise; a bug in a view source must not kill a thread
            self._count("internal_errors")
            self._report("dns.resolve_udp" if udp else "dns.resolve_tcp", failure)
            reply = servfail(query)  # the client is told, and does not wait for an answer that is not coming (none if the query has no id to answer to)
        if reply is not None:
            self._count(("rcode", reply[3] & 0xF))
            if len(reply) > 2 and reply[2] & 0x04:
                self._count("aa_answers")  # the share answered with authority (R10.1) is this over the sum of ``rcodes``
        return reply

    # --- UDP -----------------------------------------------------------------------------------

    def _udp_reader(self) -> None:
        sock = self._udp
        failures = 0
        while not self._stop.is_set():
            source = None
            try:
                if self.pktinfo:
                    data, ancdata, _, addr = sock.recvmsg(UDP_BUFFER, socket.CMSG_SPACE(32))
                    source = self._reply_source(ancdata)
                else:
                    data, addr = sock.recvfrom(UDP_BUFFER)
            except socket.timeout:
                failures = 0
                continue
            except OSError as failure:
                if self._stop.is_set() or failure.errno in _CLOSED:  # the socket was closed
                    return
                self._count("recv_errors")
                self._report("dns.udp_reader", failure)
                _wait(self._stop, failures)  # a receive that fails at once (no descriptors left) must not spin the thread
                failures += 1
                continue
            failures = 0
            try:
                self._count("udp_received")
                try:
                    self._queue.put_nowait((data, addr, source))
                except queue.Full:
                    self._count("udp_queue_full")
                    reply = refused(data)
                    if reply is not None:
                        self._count(("rcode", reply[3] & 0xF))  # it is an answer like any other, and R10.1 asks for the queries counted by RCODE
                        self._send(sock, reply, addr, source)
            except Exception as failure:  # noqa: BLE001 a datagram that breaks this must not end the only thread that reads them
                self._report("dns.udp_reader", failure)

    def _udp_worker(self) -> None:
        sock = self._udp
        while not self._stop.is_set():
            try:
                data, addr, source = self._queue.get(timeout=_POLL_S)
            except queue.Empty:
                continue
            try:
                reply = self._answer(data, True)
                if reply is not None:
                    self._send(sock, reply, addr, source)
            except Exception as failure:  # noqa: BLE001 the pool must not shrink with each one
                self._report("dns.udp_worker", failure)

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
        failures = 0
        while not self._stop.is_set():
            try:
                conn, peer = sock.accept()
            except socket.timeout:
                failures = 0
                continue
            except OSError as failure:
                if self._stop.is_set() or failure.errno in _CLOSED:  # the listener was closed
                    return
                self._count("accept_errors")
                self._report("dns.tcp_acceptor", failure)
                _wait(self._stop, failures)  # an accept that fails at once (no descriptors left) must not spin the thread
                failures += 1
                continue
            failures = 0
            try:
                self._admit(conn, address_key(peer[0]))
            except Exception as failure:  # noqa: BLE001 nothing a connection does may end the acceptor
                self._report("dns.tcp_acceptor", failure)
                try:
                    conn.close()
                except OSError:
                    pass

    def _admit(self, conn: socket.socket, host: str) -> None:
        """Give the connection a thread, or close it at once if the node has no room for it: too many connections of its address, too many in all, or no
        thread to start."""
        with self._lock:
            if self._per_address[host] >= self._max_per_address:
                self._counts["tcp_refused_per_address"] += 1
                conn.close()
                return
            self._per_address[host] += 1
        if not self._slots.acquire(blocking=False):
            self._count("tcp_rejected")
            self._forget(host)
            conn.close()
            return
        with self._lock:
            self._conns.add(conn)
        try:
            threading.Thread(target=self._tcp_connection, args=(conn, host), name="dns-tcp-conn", daemon=True).start()
        except Exception as failure:  # no threads left: this connection is lost, and the acceptor must not be
            self._count("thread_start_errors")
            self._report("dns.tcp_acceptor", failure)
            with self._lock:
                self._conns.discard(conn)
            self._forget(host)
            self._slots.release()
            conn.close()
            return
        self._count("tcp_accepted")

    def _forget(self, host: str) -> None:
        """A connection of ``host`` is gone: give its place in the count of the address back."""
        with self._lock:
            self._per_address[host] -= 1
            if self._per_address[host] <= 0:
                del self._per_address[host]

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

    def _tcp_connection(self, conn: socket.socket, host: str) -> None:
        try:
            first = True
            while not self._stop.is_set():
                if first:
                    # A resolver sends its query as soon as it has connected: a connection that has sent nothing yet is held for ``tcp_first_byte_s`` and
                    # not for the time of an idle one, so that connections that say nothing cannot keep the few places of the node.
                    head = self._read_exact(conn, 1, time.monotonic() + min(self._tcp_first_byte_s, self._tcp_idle_s))
                    if head is None:
                        return
                    deadline = time.monotonic() + self._tcp_idle_s
                    rest = self._read_exact(conn, 1, deadline)
                    prefix = None if rest is None else head + rest
                    first = False
                else:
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
        except Exception as failure:  # noqa: BLE001 the thread ends here, but its place is given back below and the failure is not lost
            self._count("tcp_errors")
            self._report("dns.tcp_connection", failure)
        finally:
            with self._lock:
                self._conns.discard(conn)
            conn.close()
            self._forget(host)
            self._slots.release()
