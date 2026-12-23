"""Start, watch and stop the service as Docker containers, with the standard library and the ``docker`` command only (docs/operations.md).

One container per node, all on one user-defined Docker network, started with plain ``docker run``. There is no Compose file and no
orchestrator: this module builds the ``docker`` command lines, and each of them can be read in ``docker ps`` and ``docker inspect``.

    python -m p18.adapters.deploy up                        # make keys, build the image of the Go node, start 5 nodes (--nodes 3, 7 or 9)
    python -m p18.adapters.deploy up --python               # the same with the Python node of Phase 1 and delivery 2 (image p18-node)
    python -m p18.adapters.deploy status                    # role, regime and term of each node, from its signed status
    python -m p18.adapters.deploy demo                      # create a zone through the leader and query every node
    python -m p18.adapters.deploy kill n2                   # docker kill: a crash. ``start n2`` brings it back with its data
    python -m p18.adapters.deploy down                      # remove the containers and the network (``--purge`` also the data)

Everything lives in one directory (``--dir``, default ``./p18-deploy``):

    deployment.json      what was started: the network and its subnet, the image, and for each node its container, its fixed address and its host ports
    keys/cluster.key     the key of the group: the MAC of every frame between nodes (mode 0600)
    keys/admin-keys.json the identities and grants of the administrative endpoint, and keys/root.json the credentials of the one made here
    data/<node>/         what each node keeps: its store (term, vote, log, snapshots, hint) and its events

The containers run as the user that ran ``up`` (``--user``), so the files they write belong to that user and the keys stay mode 0600.
Ports are published on ``--listen`` (default 127.0.0.1) only: DNS on ``--dns-port`` + index, administration on ``--admin-port`` + index.
"""
from __future__ import annotations

import argparse
import io
import hashlib
import ipaddress
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import time

from p18.adapters import admin_keys
from p18.adapters.admin_client import AdminClient, read_credentials
from p18.core.codec import CLASS_IN, Header, Message, Question, TYPE_A, decode_message, encode_message
from p18.core.names import parse_name

STATE_FILE = "deployment.json"
CONTAINER_PEER_PORT, CONTAINER_DNS_PORT, CONTAINER_ADMIN_PORT = 7000, 5353, 8800
ROOT_KEY_ID = "root-1"
ZONE = "example.test."


class DeployError(Exception):
    """A reason to stop, said to the person who ran the command."""


def repo_root() -> pathlib.Path:
    """The directory that holds the ``Dockerfile``: the root of the repository this module is in."""
    here = pathlib.Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "Dockerfile").is_file() and (parent / "src" / "p18").is_dir():
            return parent
    raise DeployError("cannot find the Dockerfile above %s: run this from a checkout of the repository" % here)


class Docker:
    """The ``docker`` command. ``run`` is the function that runs one command line, so tests can put a fake in its place."""

    def __init__(self, run=None) -> None:
        self._run = run or self._subprocess

    @staticmethod
    def _subprocess(argv):
        try:
            done = subprocess.run(argv, capture_output=True, text=True, timeout=900)
        except FileNotFoundError:
            raise DeployError("the docker command was not found: install Docker") from None
        except subprocess.TimeoutExpired:
            raise DeployError("%s took more than 15 minutes" % " ".join(argv[:3])) from None
        return done.returncode, done.stdout, done.stderr

    def call(self, *args):
        """``(status, stdout, stderr)`` of ``docker ARGS``."""
        return self._run(["docker", *args])

    def must(self, *args) -> str:
        status, out, err = self.call(*args)
        if status != 0:
            what = args[0] if len(args) < 2 or args[1].startswith("-") else " ".join(args[:2])
            raise DeployError("docker %s failed: %s" % (what, (err or out).strip() or "status %d" % status))
        return out


# --- the plan -------------------------------------------------------------------------------------------------------------


def node_ids(count: int) -> list:
    return ["n%d" % (i + 1) for i in range(count)]


FIRST_NODE_OFFSET = 10  # the first node is the tenth address of the network: the first ones are the gateway and what Docker keeps for itself


def make_state(name: str, image: str, count: int, listen: str, dns_port: int, admin_port: int) -> dict:
    if not 3 <= count <= 9 or count % 2 == 0:
        raise DeployError("a group has an odd number of nodes, from 3 to 9, not %d" % count)
    if not name.replace("-", "").replace("_", "").isalnum():
        raise DeployError("--name is letters, digits, - and _, not %r" % name)
    for what, base in (("--dns-port", dns_port), ("--admin-port", admin_port)):
        if not 1024 <= base <= 65535 - count:
            raise DeployError("%s is from 1024 to %d" % (what, 65535 - count))
    return {
        "name": name, "image": image, "network": name + "-net", "listen": listen,
        "nodes": [{"id": node, "container": "%s-%s" % (name, node), "dns_port": dns_port + i, "admin_port": admin_port + i} for i, node in enumerate(node_ids(count))],
    }


def assign_addresses(state: dict, subnet: str) -> None:
    """Give each node a fixed address of ``subnet`` (the network of the group): the nodes are reached by address, never by name, so nothing
    but our own configuration says where a peer is. Raises ``DeployError`` for a network with no room."""
    try:
        network = ipaddress.ip_network(subnet, strict=False)
    except ValueError:
        raise DeployError("the subnet of the network is %r, which is not an address range" % subnet) from None
    if network.version != 4 or network.num_addresses < FIRST_NODE_OFFSET + len(state["nodes"]) + 1:
        raise DeployError("the network %s has no room for %d nodes: pass --subnet with an IPv4 range of at least 32 addresses" % (subnet, len(state["nodes"])))
    state["subnet"] = str(network)
    for index, node in enumerate(state["nodes"]):
        node["ip"] = str(network.network_address + FIRST_NODE_OFFSET + index)


def network_subnet(docker: "Docker", network: str) -> str:
    """The IPv4 range of a Docker network, read back from Docker."""
    text = docker.must("network", "inspect", "-f", "{{range .IPAM.Config}}{{.Subnet}} {{end}}", network)
    for word in text.split():
        try:
            if ipaddress.ip_network(word, strict=False).version == 4:
                return word
        except ValueError:
            continue
    raise DeployError("the network %s has no IPv4 subnet" % network)


CANDIDATE_SUBNETS = 24
_BLOCKS = (("172.16.0.0/12", 4096), ("192.168.0.0/16", 256))  # the private ranges tried, and how many /24 each holds


def candidate_subnets(name: str, used=()) -> list:
    """The /24 ranges tried, in order, for the network of a group that was not given one: those of 172.16.0.0/12 and then of 192.168.0.0/16 that do not overlap
    any range in ``used`` (the ranges of the networks Docker already has), starting from a place that depends on the name of the group, so two groups
    on one machine do not start at the same one. At most ``CANDIDATE_SUBNETS`` are returned."""
    start = int.from_bytes(hashlib.sha256(name.encode("utf-8")).digest()[:4], "big")
    taken = [ipaddress.ip_network(u, strict=False) for u in used]
    out = []
    for block, count in _BLOCKS:
        base = ipaddress.ip_network(block)
        for i in range(count):
            candidate = ipaddress.ip_network((int(base.network_address) + 256 * ((start + 37 * i) % count), 24))
            if not any(candidate.overlaps(t) for t in taken) and str(candidate) not in out:
                out.append(str(candidate))
            if len(out) == CANDIDATE_SUBNETS:
                return out
    return out


def used_subnets(docker: "Docker") -> list:
    """The IPv4 ranges of the networks Docker has now (best effort: an answer that cannot be read is no ranges, and creating the network says if one collides)."""
    status, ids, _ = docker.call("network", "ls", "-q")
    names = ids.split() if status == 0 else []
    if not names:
        return []
    status, text, _ = docker.call("network", "inspect", "-f", "{{range .IPAM.Config}}{{.Subnet}} {{end}}", *names)
    found = []
    for word in (text.split() if status == 0 else []):
        try:
            if ipaddress.ip_network(word, strict=False).version == 4:
                found.append(word)
        except ValueError:
            continue
    return found


def create_network(docker: "Docker", name: str, subnet: str | None, group: str) -> None:
    """Make the network of the group with a range of our own: Docker takes ``--ip`` only on a network with a user-configured subnet. With ``subnet`` that
    range, or an error; without it the first of ``candidate_subnets`` that Docker accepts (a range that collides with something Docker does not list, such
    as a route of the machine, is refused, and the next is tried)."""
    if subnet:
        docker.must("network", "create", "--subnet", subnet, name)
        return
    last = ""
    for candidate in candidate_subnets(group, used_subnets(docker)):
        status, _, err = docker.call("network", "create", "--subnet", candidate, name)
        if status == 0:
            return
        last = err.strip()
        if "overlap" not in last.lower() and "pool" not in last.lower():
            break  # not a collision of ranges: another try would fail the same way
    raise DeployError("docker network create failed for every range tried (%s); pass --subnet with a free IPv4 range" % (last or "no free range"))


def run_command(state: dict, node: dict, directory: str, uid: int, gid: int, bootstrap: bool = False) -> list:
    """The ``docker run`` argument list that starts one node. The node has the fixed address of its entry and is told the address of each peer.
    ``bootstrap``: the node is a founder of a new group (``server --bootstrap``), which only the first ``up`` of a group gives."""
    keys, data = os.path.join(directory, "keys"), os.path.join(directory, "data", node["id"])
    args = ["run", "-d", "--name", node["container"], "--hostname", node["id"], "--network", state["network"], "--ip", node["ip"],
            "--user", "%d:%d" % (uid, gid),
            "-v", "%s:/data" % data, "-v", "%s:/keys:ro" % keys,
            "-p", "%s:%d:%d/udp" % (state["listen"], node["dns_port"], CONTAINER_DNS_PORT),
            "-p", "%s:%d:%d/tcp" % (state["listen"], node["dns_port"], CONTAINER_DNS_PORT),
            "-p", "%s:%d:%d/tcp" % (state["listen"], node["admin_port"], CONTAINER_ADMIN_PORT),
            state["image"],
            "--id", node["id"], "--cluster", state["name"], "--data", "/data",
            "--cluster-key-file", "/keys/cluster.key", "--admin-keys", "/keys/admin-keys.json",
            "--peer-listen", "0.0.0.0:%d" % CONTAINER_PEER_PORT, "--dns", "0.0.0.0:%d" % CONTAINER_DNS_PORT, "--admin", "0.0.0.0:%d" % CONTAINER_ADMIN_PORT]
    for other in state["nodes"]:
        if other["id"] != node["id"]:
            args += ["--peer", "%s=%s:%d" % (other["id"], other["ip"], CONTAINER_PEER_PORT)]
    if bootstrap:
        args.append("--bootstrap")
    return args


# --- the files ------------------------------------------------------------------------------------------------------------


def make_keys(directory: str) -> None:
    """The cluster key and one administrator, in ``keys/``. Never overwrites: a second ``up`` keeps the keys of the first."""
    keys = os.path.join(directory, "keys")
    os.makedirs(keys, mode=0o700, exist_ok=True)
    cluster = os.path.join(keys, "cluster.key")
    if not os.path.exists(cluster):
        error = admin_keys.write_private(cluster, os.urandom(32).hex().encode("ascii") + b"\n", overwrite=False)
        if error:
            raise DeployError(error)
    document = os.path.join(keys, "admin-keys.json")
    if not os.path.exists(document):
        code = admin_keys.main(["add", "--file", document, "--principal", "root", "--key-id", ROOT_KEY_ID, "--grant", "*=read,write,zone_admin",
                                "--credentials", os.path.join(keys, "root.json")], io.StringIO(), io.StringIO())
        if code != 0:
            raise DeployError("the key tool failed")
    os.chmod(keys, 0o755)  # the container reads it as the same user, and a mounted directory must be searchable; the files stay 0600


def load_state(directory: str) -> dict:
    path = os.path.join(directory, STATE_FILE)
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except FileNotFoundError:
        raise DeployError("there is no deployment in %s (run `up` first, or pass --dir)" % directory) from None
    except ValueError as failure:
        raise DeployError("%s is not valid: %s" % (path, failure)) from None


def save_state(directory: str, state: dict) -> None:
    path = os.path.join(directory, STATE_FILE)
    with open(path + ".tmp", "w", encoding="utf-8") as handle:
        json.dump(state, handle, indent=1, sort_keys=True)
        handle.write("\n")
    os.replace(path + ".tmp", path)


def client(directory: str, node: dict, timeout: float = 4.0) -> AdminClient:
    try:
        with open(os.path.join(directory, "keys", "root.json"), "rb") as handle:
            found, error = read_credentials(handle.read())
    except OSError as failure:
        raise DeployError("cannot read the credentials in %s/keys/root.json: %s" % (directory, failure.strerror)) from None
    if error:
        raise DeployError("keys/root.json: %s" % error)
    return AdminClient("127.0.0.1" if node.get("host", "") in ("", "0.0.0.0") else node["host"], node["admin_port"], found[0], found[1], timeout=timeout)


# --- commands -------------------------------------------------------------------------------------------------------------


GO_IMAGE = "p18-node-go:latest"  # the service handed in: the Go node of native/
PYTHON_IMAGE = "p18-node:latest"  # the Python node, kept as the reference the Go node was checked against
DEFAULT_IMAGE = GO_IMAGE


def image_of(args) -> str:
    """The image to run: the one asked for, or the default of the node chosen (the Go node, or ``--python``)."""
    if getattr(args, "image", None):
        return args.image
    return PYTHON_IMAGE if getattr(args, "python", False) else GO_IMAGE


def build_command(image: str, go: bool) -> list:
    """The ``docker build`` of the node: the Python one from the root of the repository, the Go one from ``native/`` (its own Dockerfile, which
    compiles the binary in a first stage and keeps only the binary). Both take the same command line (docs/architecture/node-process.md)."""
    if go:
        return ["build", "-t", image, "-f", str(repo_root() / "native" / "Dockerfile"), str(repo_root() / "native")]
    return ["build", "-t", image, "-f", str(repo_root() / "Dockerfile"), str(repo_root())]


def up(docker: Docker, directory: str, args, out) -> int:
    if os.path.exists(os.path.join(directory, STATE_FILE)):
        raise DeployError("%s already has a deployment: `status` shows it, `down` removes it" % directory)
    state = make_state(args.name, image_of(args), args.nodes, args.listen, args.dns_port, args.admin_port)
    state["go"] = not getattr(args, "python", False)
    docker.must("info", "--format", "{{.ServerVersion}}")
    os.makedirs(directory, exist_ok=True)
    make_keys(directory)
    # A new group only if no node has files: after ``down`` (which keeps the data) the nodes come back with their files and none is a founder, so a
    # node whose directory was emptied joins the group instead of voting with an empty log (DS-03 6.5).
    founders = not any(os.listdir(os.path.join(directory, "data", n["id"])) for n in state["nodes"] if os.path.isdir(os.path.join(directory, "data", n["id"])))
    for node in state["nodes"]:
        os.makedirs(os.path.join(directory, "data", node["id"]), exist_ok=True)
    # Always built: Docker's layer cache makes it quick when nothing changed, and an image older than the source is a node that is not the one in the repository.
    if not args.no_build or docker.call("image", "inspect", state["image"])[0] != 0:
        print("building %s ..." % state["image"], file=out, flush=True)
        docker.must(*build_command(state["image"], state["go"]))
    if docker.call("network", "inspect", state["network"])[0] != 0:
        create_network(docker, state["network"], args.subnet, state["name"])
    started = []
    try:
        assign_addresses(state, network_subnet(docker, state["network"]))
        for node in state["nodes"]:
            docker.must(*run_command(state, node, directory, os.getuid(), os.getgid(), bootstrap=founders))
            started.append(node)
            print("started %s at %s (dns %s:%d, admin %s:%d)" % (node["container"], node["ip"], state["listen"], node["dns_port"], state["listen"], node["admin_port"]), file=out, flush=True)
    except DeployError:
        for node in started:
            docker.call("rm", "-f", node["container"])
        docker.call("network", "rm", state["network"])
        raise
    save_state(directory, state)
    print("the group is starting; `status` shows it, `demo` tries it", file=out)
    return 0


def node_rows(docker: Docker, directory: str, state: dict) -> list:
    rows = []
    for node in state["nodes"]:
        status, text, _ = docker.call("inspect", "-f", "{{.State.Status}}", node["container"])
        row = {"id": node["id"], "container": node["container"], "docker": text.strip() if status == 0 else "missing"}
        if row["docker"] == "running":
            try:
                answer, error = client(directory, dict(node, host=state["listen"])).status()
            except DeployError as failure:
                answer, error = None, str(failure)
            if answer is not None and answer.status == 200:
                row.update({k: answer.body.get(k) for k in ("role", "regime", "term", "leader", "last_applied", "stopped")})
            else:
                row["error"] = error or "status %d" % answer.status
        rows.append(row)
    return rows


def status(docker: Docker, directory: str, args, out) -> int:
    state = load_state(directory)
    rows = node_rows(docker, directory, state)
    print("%-6s %-10s %-9s %-9s %-6s %-7s %s" % ("node", "docker", "role", "regime", "term", "leader", "applied"), file=out)
    for row in rows:
        if "error" in row:
            print("%-6s %-10s %s" % (row["id"], row["docker"], row["error"]), file=out)
        elif row.get("stopped"):  # the node stopped itself (DS-03 6.5) and the process is up: its data expire, and the reason is here
            print("%-6s %-10s STOPPED, %s: %s" % (row["id"], row["docker"], row.get("regime") or "-", row["stopped"]), file=out)
        else:
            print("%-6s %-10s %-9s %-9s %-6s %-7s %s" % (row["id"], row["docker"], row.get("role") or "-", row.get("regime") or "-", row.get("term", "-"), row.get("leader") or "-", row.get("last_applied", "-")), file=out)
    return 0 if all(r.get("regime") == "fresh" and not r.get("stopped") for r in rows) else 1


def down(docker: Docker, directory: str, args, out) -> int:
    state = load_state(directory)
    for node in state["nodes"]:
        docker.call("rm", "-f", node["container"])
    docker.call("network", "rm", state["network"])
    os.remove(os.path.join(directory, STATE_FILE))
    print("removed %d containers and the network %s" % (len(state["nodes"]), state["network"]), file=out)
    if args.purge:
        shutil.rmtree(os.path.join(directory, "data"), ignore_errors=True)
        shutil.rmtree(os.path.join(directory, "keys"), ignore_errors=True)
        print("removed the data and the keys", file=out)
    else:
        print("the data and the keys are kept in %s; `up` again starts from them" % directory, file=out)
    return 0


def one(state: dict, name: str) -> dict:
    for node in state["nodes"]:
        if name in (node["id"], node["container"]):
            return node
    raise DeployError("there is no node %r (they are %s)" % (name, ", ".join(n["id"] for n in state["nodes"])))


def control(verb: str):
    """``stop``, ``start``, ``kill`` and ``restart`` of one node."""

    def command(docker: Docker, directory: str, args, out) -> int:
        state = load_state(directory)
        node = one(state, args.node)
        if verb in ("start", "restart"):
            # A new container and not ``docker start``, which would keep the arguments of the first ``up``: a founder that lost its disk and was
            # started with ``--bootstrap`` again would vote with an empty log (DS-03 6.5). The files are on the host, so nothing is lost.
            if verb == "restart":
                docker.must("stop", "-t", "10", node["container"])
            docker.must("rm", "-f", node["container"])
            docker.must(*run_command(state, node, directory, os.getuid(), os.getgid()))
        else:
            docker.must(verb, *(["-t", "10"] if verb == "stop" else []), node["container"])
        print("%s %s" % (verb, node["container"]), file=out)
        return 0

    return command


def logs(docker: Docker, directory: str, args, out) -> int:
    node = one(load_state(directory), args.node)
    status_code, text, err = docker.call("logs", "--tail", str(args.tail), node["container"])
    out.write(text + err)
    return status_code


# --- the demonstration ----------------------------------------------------------------------------------------------------


def dig(port: int, name: str, host: str = "127.0.0.1", timeout: float = 1.5):
    wire, _ = encode_message(Message(Header(id=7), (Question(parse_name(name)[0], TYPE_A, CLASS_IN),)))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        sock.sendto(wire, (host, port))
        return decode_message(sock.recvfrom(4096)[0])[0]


def demo(docker: Docker, directory: str, args, out) -> int:
    """Create a zone and two records through the leader, then ask every node for them."""
    state = load_state(directory)
    nodes = [dict(n, host=state["listen"]) for n in state["nodes"]]
    leader = None
    deadline = time.monotonic() + args.wait
    while leader is None and time.monotonic() < deadline:
        for node in nodes:
            try:
                answer, _ = client(directory, node).status()
            except DeployError:
                answer = None
            if answer is not None and answer.status == 200 and answer.body.get("role") == "leader" and answer.body.get("regime") == "fresh":
                leader = node
                break
        if leader is None:
            time.sleep(0.5)
    if leader is None:
        raise DeployError("no node is a fresh leader after %d s: `status` and `logs` say what is wrong" % args.wait)
    print("leader: %s" % leader["id"], file=out)
    soa = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}
    steps = [("demo-zone", {"kind": "create_zone", "zone": ZONE, "ttl": 300, "ns": ["ns1"], "soa": soa}),
             ("demo-www", {"kind": "put_rrset", "zone": ZONE, "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}),
             ("demo-ns1", {"kind": "put_rrset", "zone": ZONE, "name": "ns1", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]})]
    for op_id, op in steps:  # the same ID again is a safe retry: running `demo` twice is allowed
        answer, error = client(directory, leader).submit(op_id, op)
        if answer is None:
            raise DeployError("%s: %s" % (op_id, error))
        print("%-10s -> %s %s" % (op_id, answer.body.get("status"), answer.body.get("code")), file=out)
    failures = 0
    for node in nodes:
        end = time.monotonic() + args.wait
        reply = None
        while time.monotonic() < end:
            try:
                reply = dig(node["dns_port"], "www." + ZONE, state["listen"])
            except OSError:
                reply = None
            if reply is not None and reply.header.rcode == 0 and reply.answers:
                break
            time.sleep(0.3)
        if reply is not None and reply.answers:
            print("%-4s www.%s %s (aa=%s)" % (node["id"], ZONE, ".".join(str(b) for b in reply.answers[0].rdata.address), reply.header.aa), file=out)
        else:
            failures += 1
            print("%-4s no answer for www.%s" % (node["id"], ZONE), file=out)
    return 1 if failures else 0


# --- the command line -----------------------------------------------------------------------------------------------------


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="p18.adapters.deploy", description=__doc__.split("\n\n")[0])
    p.add_argument("--dir", default="./p18-deploy", help="where the keys, the data and deployment.json are (default %(default)s)")
    commands = p.add_subparsers(dest="command", required=True)
    u = commands.add_parser("up", help="make the keys, build the image, and start the nodes")
    u.add_argument("--nodes", type=int, default=5, help="the size of the group: 3, 5, 7 or 9 (default %(default)s: two nodes may fail at once and the group still writes)")
    u.add_argument("--name", default="p18", help="the name of the group, the prefix of the containers and of the network (default %(default)s)")
    u.add_argument("--image", default=None, help="the image to run (default %s, or %s with --python)" % (GO_IMAGE, PYTHON_IMAGE))
    node = u.add_mutually_exclusive_group()
    node.add_argument("--go", action="store_true", help="the Go node (native/), the default")
    node.add_argument("--python", action="store_true", help="the Python node (src/), the reference the Go node was checked against")
    u.add_argument("--no-build", action="store_true", help="use the image as it is if it exists (by default it is built again, which is quick if nothing changed)")
    u.add_argument("--listen", default="127.0.0.1", help="the host address the ports are published on (default %(default)s)")
    u.add_argument("--dns-port", type=int, default=5301, help="the host port of the first node's DNS, and the next ones after it (default %(default)s)")
    u.add_argument("--admin-port", type=int, default=8801, help="the host port of the first node's administration (default %(default)s)")
    u.add_argument("--subnet", help="the IPv4 range of the network of the group, for example 172.30.0.0/24 (default: a free /24 of 172.16.0.0/12, found by trying)")
    commands.add_parser("status", help="the state of each node; exit status 1 unless every node is fresh")
    d = commands.add_parser("down", help="remove the containers and the network")
    d.add_argument("--purge", action="store_true", help="also delete the data and the keys")
    for verb, text in (("stop", "stop a node cleanly (SIGTERM)"), ("start", "start a stopped node again, with its data"), ("kill", "kill a node at once, as a crash would (SIGKILL)"),
                       ("restart", "stop and start a node")):
        commands.add_parser(verb, help=text).add_argument("node")
    lg = commands.add_parser("logs", help="what a node printed: its events, one JSON object per line")
    lg.add_argument("node")
    lg.add_argument("--tail", type=int, default=100)
    b = commands.add_parser("build", help="build the image").add_mutually_exclusive_group()
    b.add_argument("--go", action="store_true", help="the image of the Go node, the default")
    b.add_argument("--python", action="store_true", help="the image of the Python node")
    dm = commands.add_parser("demo", help="create a zone and two records through the leader and ask every node for them")
    dm.add_argument("--wait", type=int, default=30, help="seconds to wait for a leader and for each node to answer (default %(default)s)")
    return p


COMMANDS = {"up": up, "status": status, "down": down, "stop": control("stop"), "start": control("start"), "kill": control("kill"), "restart": control("restart"),
            "logs": logs, "demo": demo}


def build_image(docker: Docker, directory: str, args, out) -> int:
    go = not getattr(args, "python", False)
    image = GO_IMAGE if go else PYTHON_IMAGE
    docker.must(*build_command(image, go))
    print("built %s" % image, file=out)
    return 0


COMMANDS["build"] = build_image


def main(argv=None, docker=None, out=None, err=None) -> int:
    args = parser().parse_args(argv)
    out, err = out or sys.stdout, err or sys.stderr
    try:
        return COMMANDS[args.command](docker or Docker(), os.path.abspath(args.dir), args, out)
    except DeployError as failure:
        print("error: %s" % failure, file=err)
        return 2


if __name__ == "__main__":
    sys.exit(main())
