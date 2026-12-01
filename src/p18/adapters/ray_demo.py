"""The Phase 1 prototype, on Ray, as a command: ``python -m p18.adapters.ray_demo``.

    pip install ray                                   # Ray is the one dependency of this prototype (tested with 2.60)
    PYTHONPATH=src python3 -m p18.adapters.ray_demo --nodes 3

It starts a group of authoritative DNS nodes, each a **Ray actor in its own process** with its own files, replicating zone changes among
themselves (Ray carries our own frames between the actors), and the administrative endpoint of each node on a port of its own, taking
signed requests only. Then it runs a demonstration:

1. waits for a leader and for every node to prove its data current;
2. creates a zone and some records through the **leader's administrative endpoint**, with signed HTTP requests;
3. asks **every node** for the records over UDP, as ``dig`` would, and prints what each answered and in which regime;
4. kills the actor of one follower (Ray does not restart it for us, and its memory is gone), writes while it is down, starts it again on its
   files, and shows that it catches up and answers the new record;
5. prints the state of every node.

It then waits, so that you can use the nodes yourself from another terminal (the commands are printed), until you press Ctrl-C.

    --exit-after-demo   stop after the demonstration         --no-failure   skip step 4         --no-demo   only start the nodes and wait
    --dir DIR           keep the keys and the files of the nodes in DIR (default: a temporary directory that is removed on exit)

This is the prototype of the work plan's Phase 1. What Ray does for it, and what our code does, is in docs/architecture/ray-dependency-map.md.
"""
from __future__ import annotations

import argparse
import importlib.util
import io
import os
import shutil
import signal
import socket
import sys
import tempfile
import threading
import time

from p18.core import raft
from p18.core.codec import CLASS_IN, Header, Message, Question, TYPE_A, decode_message, encode_message
from p18.core.names import parse_name

from . import admin_keys
from .admin_client import AdminClient, read_credentials

ZONE = "example.test."
ROOT_KEY_ID = "root-1"
HOST = "127.0.0.1"


class DemoError(Exception):
    """A reason to stop, said to the person who ran the command."""


# --- the files --------------------------------------------------------------------------------------------------------------


def make_keys(directory: str) -> str:
    """The administrator of the demo, in ``directory/keys``: ``admin-keys.json`` for the nodes and ``root.json`` for the client, both mode 0600.
    Returns the path of the credentials. Never overwrites what is there."""
    keys = os.path.join(directory, "keys")
    os.makedirs(keys, mode=0o700, exist_ok=True)
    document, credentials = os.path.join(keys, "admin-keys.json"), os.path.join(keys, "root.json")
    if not os.path.exists(document):
        code = admin_keys.main(["add", "--file", document, "--principal", "root", "--key-id", ROOT_KEY_ID, "--grant", "*=read,write,zone_admin",
                                "--credentials", credentials], io.StringIO(), io.StringIO())
        if code != 0:
            raise DemoError("the key tool failed")
    return credentials


def load_credentials(path: str):
    try:
        with open(path, "rb") as handle:
            found, error = read_credentials(handle.read())
    except OSError as failure:
        raise DemoError("cannot read %s: %s" % (path, failure.strerror)) from None
    if error:
        raise DemoError("%s: %s" % (path, error))
    return found


# --- asking the nodes ----------------------------------------------------------------------------------------------------------


def dig(port: int, name: str, timeout: float = 1.5):
    """The answer of the node on ``port`` to an A question over UDP, as a decoded message, or None if nobody answered."""
    wire, _ = encode_message(Message(Header(id=7), (Question(parse_name(name)[0], TYPE_A, CLASS_IN),)))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        try:
            sock.sendto(wire, (HOST, port))
            return decode_message(sock.recvfrom(4096)[0])[0]
        except OSError:
            return None


def answer_text(message) -> str:
    if message is None:
        return "no answer"
    rcode = {0: "NOERROR", 2: "SERVFAIL", 3: "NXDOMAIN", 5: "REFUSED"}.get(message.header.rcode, "rcode %d" % message.header.rcode)
    values = [".".join(str(b) for b in r.rdata.address) for r in message.answers if hasattr(r.rdata, "address") and len(r.rdata.address) == 4]
    return "%s %s%s" % (rcode, ", ".join(values) if values else "(no records)", " aa" if message.header.aa else "")


def format_status(statuses: dict) -> str:
    lines = ["%-5s %-9s %-9s %-5s %-7s %s" % ("node", "role", "regime", "term", "leader", "applied")]
    for node, status in statuses.items():
        if status is None:
            lines.append("%-5s down" % node)
        else:
            lines.append("%-5s %-9s %-9s %-5s %-7s %s" % (node, status.get("role") or "-", status.get("regime") or "-", status.get("term", "-"), status.get("leader") or "-", status.get("last_applied", "-")))
    return "\n".join(lines)


def submit(client: AdminClient, op_id: str, op: dict, out) -> bool:
    """One signed write. The same ID again is a safe retry. Returns whether the change was accepted."""
    answer, error = client.submit(op_id, op)
    if answer is None:
        print("  %-10s no trusted answer: %s" % (op_id, error), file=out)
        return False
    body = answer.body if isinstance(answer.body, dict) else {}
    print("  %-10s HTTP %d  %s %s" % (op_id, answer.status, body.get("status"), body.get("code")), file=out)
    return answer.status == 200 and body.get("status") == "accepted"


# --- the demonstration ------------------------------------------------------------------------------------------------------


SOA = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}


def ask_everyone(cluster, name: str, out, wait: float = 20.0, nodes=None) -> bool:
    """Ask each node (UDP) for ``name`` until it answers with a record, and print each answer with the regime of the node. True if all did."""
    everyone = True
    for node in nodes or cluster.ids:
        end, message = time.monotonic() + wait, None
        while time.monotonic() < end:
            message = dig(cluster.dns_port(node), name)
            if message is not None and message.header.rcode == 0 and message.answers:
                break
            time.sleep(0.2)
        status = cluster.status(node) or {}
        print("  %-4s %-10s %s" % (node, status.get("regime", "-"), answer_text(message)), file=out)
        everyone = everyone and message is not None and bool(message.answers)
    return everyone


def run_demo(cluster, credentials, out, failure: bool = True, wait: float = 40.0) -> bool:
    """Steps 1 to 5 of the module docstring. True if every step did what it should."""
    key_id, secret = credentials
    ok = True

    def client_for(node):
        return AdminClient(HOST, cluster.admin_port(node), key_id, secret, timeout=15)

    print("\n1. waiting for a leader, and for every node to prove its data current ...", file=out, flush=True)
    if not cluster.wait_until(lambda: cluster.leader() is not None and cluster.all_fresh(), wait):
        print("   the group did not become stable in %d s" % wait, file=out)
        return False
    leader = cluster.leader()
    print("   leader: %s\n%s" % (leader, "\n".join("   " + line for line in format_status(cluster.statuses()).splitlines())), file=out)

    print("\n2. writing through the administrative endpoint of the leader (%s), signed requests:" % leader, file=out, flush=True)
    steps = [("demo-zone", {"kind": "create_zone", "zone": ZONE, "ttl": 300, "ns": ["ns1"], "soa": SOA}),
             ("demo-ns1", {"kind": "put_rrset", "zone": ZONE, "name": "ns1", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]}),
             ("demo-www", {"kind": "put_rrset", "zone": ZONE, "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]})]
    for op_id, op in steps:
        ok = submit(client_for(leader), op_id, op, out) and ok

    print("\n3. asking every node for www.%s over UDP:" % ZONE, file=out, flush=True)
    ok = ask_everyone(cluster, "www." + ZONE, out, wait=min(wait, 20.0)) and ok

    if failure:
        follower = next(i for i in cluster.ids if i != leader)
        print("\n4. killing the Ray actor of %s (its memory is lost; Ray does not bring it back) ..." % follower, file=out, flush=True)
        print("   (Ray will report that a worker died, and its message mentions the OOM killer: it is the process that is being killed here, with SIGKILL, on purpose)", file=out, flush=True)
        cluster.stop_node(follower)
        print("   state now:\n%s" % "\n".join("   " + line for line in format_status(cluster.statuses()).splitlines()), file=out)
        print("   writing while it is down (a majority is enough):", file=out)
        ok = submit(client_for(leader), "demo-mail", {"kind": "put_rrset", "zone": ZONE, "name": "mail", "type": "A", "ttl": 60, "rdata": ["192.0.2.20"]}, out) and ok
        print("   starting %s again on its own files ..." % follower, file=out, flush=True)
        cluster.start_node(follower)
        if not cluster.wait_until(lambda: (cluster.status(follower) or {}).get("regime") == "fresh", wait):
            print("   %s did not become fresh in %d s" % (follower, wait), file=out)
            ok = False
        print("   asking it for mail.%s, written while it was down:" % ZONE, file=out)
        ok = ask_everyone(cluster, "mail." + ZONE, out, wait=min(wait, 20.0), nodes=[follower]) and ok

    print("\n5. state of every node:\n%s" % "\n".join("   " + line for line in format_status(cluster.statuses()).splitlines()), file=out, flush=True)
    return ok


def usage_text(cluster, credentials_path: str) -> str:
    node = cluster.ids[0]
    lines = ["", "The nodes are up. From another terminal, with PYTHONPATH=src:", "", "  DNS (any node):"]
    lines += ["    dig @%s -p %d www.%s +norecurse      # %s" % (HOST, cluster.dns_port(i), ZONE, i) for i in cluster.ids]
    lines += ["", "  administration (signed; only the leader takes a write, the others name it):",
              "    python3 -m p18.adapters.admin_client --node %s:%d --credentials %s status" % (HOST, cluster.admin_port(node), credentials_path),
              "    python3 -m p18.adapters.admin_client --node %s:%d --credentials %s zones" % (HOST, cluster.admin_port(node), credentials_path),
              "", "Press Ctrl-C to stop the nodes."]
    return "\n".join(lines)


# --- the command --------------------------------------------------------------------------------------------------------------


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="p18.adapters.ray_demo", description=__doc__.split("\n\n")[0])
    p.add_argument("--nodes", type=int, default=3, help="the size of the group: 3, 5, 7 or 9 (default %(default)s)")
    p.add_argument("--dir", help="keep the keys and the files of the nodes here (default: a temporary directory, removed on exit)")
    p.add_argument("--no-demo", action="store_true", help="only start the nodes and wait")
    p.add_argument("--no-failure", action="store_true", help="skip step 4, the kill and the restart of a node")
    p.add_argument("--exit-after-demo", action="store_true", help="stop when the demonstration ends")
    p.add_argument("--wait", type=int, default=40, help="seconds to wait for each step (default %(default)s)")
    return p


def main(argv=None, out=None, err=None, stop: threading.Event | None = None) -> int:
    """``stop`` is for tests: setting it has the effect of Ctrl-C."""
    args = parser().parse_args(argv)
    out, err = out or sys.stdout, err or sys.stderr
    if not 3 <= args.nodes <= 9 or args.nodes % 2 == 0:
        print("error: a group has an odd number of nodes, from 3 to 9, not %d" % args.nodes, file=err)
        return 2
    if importlib.util.find_spec("ray") is None:
        print("error: this prototype runs on Ray, which is not installed: pip install ray (it was tested with 2.60 on Python 3.10)", file=err)
        return 2
    directory = os.path.abspath(args.dir) if args.dir else tempfile.mkdtemp(prefix="p18-ray-")
    temporary = not args.dir
    from .cluster import RayCluster

    cluster = None
    stop = stop or threading.Event()
    try:
        credentials_path = make_keys(directory)
        credentials = load_credentials(credentials_path)
        print("starting %d nodes as Ray actors (files in %s) ..." % (args.nodes, directory), file=out, flush=True)
        cluster = RayCluster(args.nodes, cluster="demo", raft_config=raft.Config(), key=os.urandom(32), data_dir=os.path.join(directory, "data"),
                             admin_keys=os.path.join(directory, "keys", "admin-keys.json")).start(timeout=90)
        print("%-5s %-22s %s" % ("node", "DNS (UDP and TCP)", "administration (HTTP)"), file=out)
        for node in cluster.ids:
            print("%-5s %-22s %s" % (node, "%s:%d" % (HOST, cluster.dns_port(node)), "%s:%d" % (HOST, cluster.admin_port(node))), file=out)
        passed = True
        if not args.no_demo:
            passed = run_demo(cluster, credentials, out, failure=not args.no_failure, wait=args.wait)
            print("\n%s" % ("the demonstration did what it should" if passed else "SOMETHING DID NOT HAPPEN as it should: see above"), file=out, flush=True)
        if args.exit_after_demo:
            return 0 if passed else 1
        print(usage_text(cluster, credentials_path), file=out, flush=True)
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, lambda *_: stop.set())
            signal.signal(signal.SIGTERM, lambda *_: stop.set())
        stop.wait()
        return 0 if passed else 1
    except DemoError as failure:
        print("error: %s" % failure, file=err)
        return 2
    except KeyboardInterrupt:
        return 0
    finally:
        if cluster is not None:
            cluster.shutdown()
        if temporary:
            shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
