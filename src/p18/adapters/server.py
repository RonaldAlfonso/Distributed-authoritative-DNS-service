"""One node of the service as an operating-system process: ``python -m p18.adapters.server`` (AR-01 section 2; DS-03 8).

This is what runs inside each container (``Dockerfile``) and what ``p18.adapters.deploy`` starts. It uses the standard library only: the
peers talk over TCP (``tcptransport``), the files are in a directory (``storage_fs``), and the administrative endpoint takes signed requests.

    python -m p18.adapters.server --id n1 --peer n2=host2:7000 --peer n3=host3:7000 \\
        --data /data --cluster-key-file /keys/cluster.key --admin-keys /keys/admin-keys.json

What the process does, in order: read the cluster key and the admin keys (and refuse a file that others can read), recover the node from
``<data>/store`` (a disk that cannot be trusted stops it: exit status 1, and it never restarts by itself on that), open the three listeners
(peers, DNS over UDP and TCP, administration), and run until SIGTERM or SIGINT (exit 0). If the node stops itself, for instance because a write to its disk failed, the process stays up: its
status view says ``stopped`` and why, it answers DNS until its data are no longer current and then SERVFAIL, and it exits with status 1 when it is
stopped. The events of the node go to ``<data>/events.jsonl``
and to standard output, one JSON object per line, so ``docker logs`` shows them.

**For failure tests only**, ``--faults``, ``--control HOST:PORT`` and ``--control-token-file`` start the node with fault injection and the
control channel of ``control.py``. A node started without them takes no fault and opens no such port.

The ports are ``--peer-listen`` (default 0.0.0.0:7000), ``--dns`` (0.0.0.0:5353) and ``--admin`` (0.0.0.0:8800). Without ``--admin-keys``
the administrative endpoint listens on the loopback address only, as ``AdminHttp`` requires.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time

from p18.core import node as nodemod, raft

from .admin_http import load_keys
from .control import ControlServer
from .faults import Faults
from .filefaults import FaultyFileStore, MeteredFileStore
from .jsonl_sink import JsonlSink
from .runtime import NodeRuntime, RecoveryError
from .storage_fs import FsFileStore
from .tcptransport import PeerServer, TcpTransport


def _address(text: str, what: str):
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ValueError("%s is HOST:PORT, not %r" % (what, text))
    return host, int(port)


def _pairs(items, what: str, allowed=None) -> dict:
    out = {}
    for item in items or []:
        name, _, value = item.partition("=")
        try:
            out[name] = int(value)
        except ValueError:
            raise ValueError("%s is NAME=NUMBER, not %r" % (what, item)) from None
        if allowed is not None and name not in allowed:
            raise ValueError("%s has no %r (it has %s)" % (what, name, ", ".join(sorted(allowed))))
    return out


def read_cluster_key(path: str) -> bytes:
    """The cluster key of ``path``: 64 to 128 hexadecimal digits. A file that others can read is refused, as for the admin keys."""
    try:
        mode = os.stat(path).st_mode
        with open(path, encoding="ascii") as handle:
            text = handle.read().strip()
    except (OSError, UnicodeDecodeError) as failure:
        raise ValueError("the cluster key file %s cannot be read: %s" % (path, getattr(failure, "strerror", None) or failure)) from None
    if mode & 0o077:
        raise ValueError("the cluster key file %s can be read by others (mode %o): use 0600" % (path, mode & 0o777))
    try:
        key = bytes.fromhex(text)
    except ValueError:
        raise ValueError("the cluster key file %s holds something that is not hexadecimal" % path) from None
    if not 32 <= len(key) <= 64:
        raise ValueError("the cluster key must be 32 to 64 bytes (64 to 128 hexadecimal digits), not %d bytes" % len(key))
    return key


class _Tee:
    """The sink of the node: every record goes to each of the sinks."""

    def __init__(self, *sinks) -> None:
        self._sinks = sinks

    def log(self, record: dict) -> None:
        for sink in self._sinks:
            sink.log(record)

    def metric(self, name, value, labels=None) -> None:
        for sink in self._sinks:
            sink.metric(name, value, labels)


def read_token(path: str) -> str:
    """The token of the control channel: a text of 16 to 128 visible characters in a file that others cannot read."""
    try:
        mode = os.stat(path).st_mode
        with open(path, encoding="ascii") as handle:
            text = handle.read().strip()
    except (OSError, UnicodeDecodeError) as failure:
        raise ValueError("the control token file %s cannot be read: %s" % (path, getattr(failure, "strerror", None) or failure)) from None
    if mode & 0o077:
        raise ValueError("the control token file %s can be read by others (mode %o): use 0600" % (path, mode & 0o777))
    if not 16 <= len(text) <= 128 or not text.isprintable() or " " in text:
        raise ValueError("the control token is 16 to 128 visible characters with no space")
    return text


def control_handlers(runtime, stop) -> dict:
    """What the control channel can ask of a node (see ``control.py``)."""
    def status(request):
        return runtime.read("status", timeout=float(request.get("wait", 5.0)))

    def observe(request):
        seen = runtime.observe(bytes.fromhex(request["wire"]))
        return None if seen is None else {"reply": seen["reply"].hex(), "regime": seen["regime"], "divergent": seen["divergent"]}

    def fault(request):
        return runtime.fault(request["command"])

    def halt(request):
        stop.set()
        return {}

    return {"status": status, "stats": lambda request: runtime.stats(), "observe": observe, "fault": fault, "stop": halt}


def build(args):
    """The runtime and the listeners from parsed arguments. Raises ``ValueError`` with the reason for a bad argument and ``RecoveryError`` for
    a disk that cannot be trusted. Nothing is started."""
    peers = {}
    for spec in args.peer or []:
        name, _, where = spec.partition("=")
        if not name or name == args.id or name in peers:
            raise ValueError("--peer is ID=HOST:PORT with an ID that is not this node's and not repeated, not %r" % spec)
        peers[name] = _address(where, "--peer " + name)
    key = read_cluster_key(args.cluster_key_file) if args.cluster_key_file else None
    if key is None and not args.no_cluster_key:
        raise ValueError("--cluster-key-file is required: without a key any host that reaches the peer port can send frames (use --no-cluster-key for a test)")
    keys = None
    if args.admin_keys:
        keys, error = load_keys(args.admin_keys)
        if error is not None:
            raise ValueError(error)
    peer_host, peer_port = _address(args.peer_listen, "--peer-listen")
    dns_host, dns_port = _address(args.dns, "--dns")
    admin_host, admin_port = _address(args.admin, "--admin")
    raft_options = _pairs(args.raft, "--raft", {f for f in raft.Config.__dataclass_fields__})
    node_options = _pairs(args.node_option, "--node-option", {"admin_timeout_ms", "view_refresh_ms", "max_entry_bytes", "snapshot_every", "log_keep", "hint_every_ms",
                                                             "max_write_rate", "write_burst"})
    if node_options.get("max_write_rate") == 0:
        node_options["max_write_rate"] = None  # 0 on the command line is no limit on the rate of writes (NodeConfig.max_write_rate)
    segment_size = _pairs(args.file_option, "--file-option", {"segment_size"}).get("segment_size")
    config = nodemod.NodeConfig(args.cluster, args.id, tuple(sorted(peers)), boot_ms=int(time.time() * 1000), key=key,
                                raft=raft.Config(**raft_options), bootstrap=args.bootstrap, **node_options)
    if args.faults and not args.control:
        raise ValueError("--faults needs --control: a node that takes fault commands must have a way to receive them")
    if args.control and not args.faults:
        raise ValueError("--control is for a node started with --faults")
    if args.control and not args.control_token_file:
        raise ValueError("--control needs --control-token-file")
    token = read_token(args.control_token_file) if args.control else None
    control_host, control_port = _address(args.control, "--control") if args.control else (None, None)
    os.makedirs(args.data, exist_ok=True)
    files = FsFileStore(os.path.join(args.data, "store"))
    faulty = faults = None
    if args.faults:
        faulty = files = FaultyFileStore(files, on_trap=lambda point: os._exit(137))  # a node that reaches a crash point ends as if killed
        faults = Faults(lambda: time.monotonic() * 1000.0, seed=args.fault_seed)
        faults.attach_files(faulty)
    files = MeteredFileStore(files)  # outermost: it times what the node waits for, an injected slow disk included
    events = args.events or os.path.join(args.data, "events.jsonl")
    os.makedirs(os.path.dirname(os.path.abspath(events)), exist_ok=True)
    sink = _Tee(JsonlSink(events), JsonlSink("/dev/stdout")) if not args.quiet else JsonlSink(events)
    transport = TcpTransport(peers)
    runtime = NodeRuntime.recover(config, files, transport, segment_size=segment_size, sink=sink, dns_host=dns_host, dns_port=dns_port,
                                  admin_host=admin_host, admin_port=admin_port, admin_keys=keys, faults=faults)
    transport.on_error = runtime.report_error  # a frame that could not be sent goes to the events of the node, as on Ray (``ray_node``)
    server = PeerServer(peer_host, peer_port, runtime.deliver, on_error=runtime.report_error)  # and so does a failure of the peer port's threads
    control =(control_host, control_port, token) if token else None
    return runtime, server, transport, control


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="p18.adapters.server", description=__doc__.split("\n\n")[0])
    p.add_argument("--id", required=True, help="the ID of this node in the group, for example n1")
    p.add_argument("--cluster", default="p18", help="the name of the group; a frame of another group is dropped (default %(default)s)")
    p.add_argument("--peer", action="append", metavar="ID=HOST:PORT", help="another node of the group and where its peer port is; repeat for each")
    p.add_argument("--bootstrap", action="store_true",
                   help="this node is a founder: it is started with a new group. Without it, a node that starts with no files is joining a group that lives and "
                        "does not vote until a leader has brought it up to date (DS-03 6.5). Give it on the first start of a new group only")
    p.add_argument("--data", required=True, help="the directory where the node keeps its files and its events")
    p.add_argument("--cluster-key-file", help="a file with the key of the group in hexadecimal, mode 0600: the MAC of every frame between nodes")
    p.add_argument("--no-cluster-key", action="store_true", help="run with no MAC on the frames between nodes (tests only)")
    p.add_argument("--admin-keys", help="admin-keys.json (made by p18.adapters.admin_keys): the endpoint then takes signed requests only")
    p.add_argument("--peer-listen", default="0.0.0.0:7000", metavar="HOST:PORT")
    p.add_argument("--dns", default="0.0.0.0:5353", metavar="HOST:PORT", help="UDP and TCP")
    p.add_argument("--admin", default="0.0.0.0:8800", metavar="HOST:PORT")
    p.add_argument("--raft", action="append", metavar="NAME=MS", help="a timer of raft.Config, for example election_min_ms=1000")
    p.add_argument("--node-option", action="append", metavar="NAME=N", help="an option of NodeConfig, for example snapshot_every=1000; max_write_rate=0 is no limit on writes")
    p.add_argument("--file-option", action="append", metavar="NAME=N", help="segment_size, the size of a log segment in bytes")
    p.add_argument("--faults", action="store_true", help="FOR TESTS: take fault commands (network, clock, disk, pause, crash points) on the control channel")
    p.add_argument("--fault-seed", type=int, default=0, help="fixes which frames the loss and delay faults pick")
    p.add_argument("--control", metavar="HOST:PORT", help="FOR TESTS: the control channel (control.py); needs --faults and --control-token-file")
    p.add_argument("--control-token-file", help="the token every request on the control channel carries, mode 0600")
    p.add_argument("--events", metavar="FILE", help="where the events go (default <data>/events.jsonl)")
    p.add_argument("--quiet", action="store_true", help="do not copy the events to standard output")
    return p


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    try:
        runtime, server, transport, control = build(args)
    except ValueError as failure:
        print("error: %s" % failure, file=sys.stderr, flush=True)
        return 2
    except RecoveryError as failure:
        print("error: this node does not start, its files cannot be trusted: %s" % failure, file=sys.stderr, flush=True)
        return 1
    except OSError as failure:
        print("error: %s" % failure, file=sys.stderr, flush=True)
        return 2
    stop = threading.Event()
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: stop.set())
    runtime.start()
    server.start()
    channel = None
    if control is not None:
        channel = ControlServer(control[0], control[1], control[2], control_handlers(runtime, stop))
        channel.start()
    print(json.dumps({"event": "ready", "node": args.id, "peers": server.address[1], "dns": list(runtime.dns_address), "admin": list(runtime.admin_address),
                      **({"control": channel.address[1]} if channel is not None else {})}, sort_keys=True), flush=True)
    code, said = 0, False
    while not stop.wait(0.2):
        if runtime.stopped_reason is not None and not said:
            # The node stopped itself (a write to its disk failed, DS-03 6.5). The process stays up, as the design says: its status view says why, it
            # answers DNS from the last data it proved current until the window W ends, and then SERVFAIL with the extended error 24. An operator
            # sees `stopped` in the status and the reason on standard error; the exit status of the process is 1 when it is finally stopped.
            print("error: the node stopped: %s" % runtime.stopped_reason, file=sys.stderr, flush=True)
            code, said = 1, True
    if channel is not None:
        channel.stop()
    server.stop()
    runtime.stop()
    transport.stop()
    return code


if __name__ == "__main__":
    sys.exit(main())
