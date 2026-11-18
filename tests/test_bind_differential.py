"""Differential test against BIND 9.18 (docs/testing/test-plan.md section 4.3).

The same zone is loaded in BIND, running in Docker, and in a node. The query bytes of the golden vectors are sent to
both and the answers are compared field by field: RCODE, flags, and the three sections as sets of records with their
TTLs. A difference is a bug in one of the two, or a choice of ours. The choices are listed in KNOWN_DIFFERENCES with
the reason. The test fails when a difference is not listed, and also when a listed difference has gone away, so the
list cannot rot.

Skipped when Docker or the image is missing. To see every difference without failing, set P18_BIND_REPORT=1.
"""
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from p18.adapters.dns_frontend import DnsFrontend
from p18.core.codec import decode_message
from p18.core.masterfile import load_zone
from p18.core.view import View

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_golden import flag_names, full_rcode, render  # noqa: E402

GOLDEN = pathlib.Path(__file__).resolve().parent / "golden"
IMAGE = "internetsystemsconsortium/bind9:9.18"

NAMED_CONF = """\
options {
    directory "/var/cache/bind";
    pid-file "/tmp/named.pid";
    listen-on { any; };
    listen-on-v6 { none; };
    recursion no;
    allow-query { any; };
    dnssec-validation no;
    version none;
};
zone "example.test" {
    type primary;
    file "/etc/bind/example.test.zone";
    allow-transfer { none; };
};
"""

# Vector id -> why our answer differs from BIND's on purpose or by a known limit.
KNOWN_DIFFERENCES: dict[str, str] = {
    "DNS-10": "Both answer SERVFAIL for two CNAMEs that point to each other. BIND keeps the two CNAMEs it followed and "
              "sets AA; we send an empty answer without AA (DS-02: SERVFAIL, AA 0; the proposal of the test plan).",
    "DNS-16": "ANY at a name with an MX: we add the addresses of the MX target in additional (RFC 1035 additional "
              "processing); BIND sends no additional data for ANY.",
    "DNS-20a": "Opcode UPDATE with an ordinary question: we answer NOTIMP because UPDATE is not implemented (R3.9). "
               "BIND implements UPDATE and answers FORMERR because the question is not of type SOA.",
    "DNS-20b": "Opcode NOTIFY with an ordinary question: NOTIMP for us (R3.9), FORMERR for BIND, which implements NOTIFY "
               "and finds the question is not of type SOA.",
}

# What BIND adds to every positive answer and we do not (not a difference we need to review): the NS records of the
# apex in authority and the addresses of those servers in additional. It is removed from BIND's side before comparing,
# and only when it is not also in our answer.


def docker_ready() -> bool:
    if not shutil.which("docker"):
        return False
    done = subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True)
    return done.returncode == 0


def exchange(address, transport, query: bytes, timeout=3.0):
    if transport == "udp":
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(timeout)
            sock.sendto(query, address)
            try:
                return sock.recvfrom(65535)[0]
            except socket.timeout:
                return None
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.sendall(len(query).to_bytes(2, "big") + query)
        size = int.from_bytes(sock.recv(2), "big")
        data = b""
        while len(data) < size:
            chunk = sock.recv(size - len(data))
            if not chunk:
                break
            data += chunk
        return data


def summarize(wire):
    """What the comparison looks at. Sections are sets, names are lower-cased, OPT records are left out."""
    if wire is None:
        return None
    message, error = decode_message(wire)
    if message is None:
        return {"undecodable": error}

    def records(section):
        return sorted(render(r).lower() for r in section if r.rtype != 41)

    return {
        "rcode": full_rcode(message),
        "flags": flag_names(message.header),
        "rd": message.header.rd,
        "counts_question": len(message.questions),
        "answer": records(message.answers),
        "authority": records(message.authority),
        "additional": records(message.additional),
        "answer_owner_case": sorted(r.name.to_text() for r in message.answers if r.rtype != 41),
    }


def bind_extras(zone):
    """Lower-cased lines of the apex NS set and of the addresses of its servers, as BIND adds them."""
    from p18.core.codec import TYPE_A, TYPE_AAAA, TYPE_NS

    ns_set = zone.rrset(zone.apex, TYPE_NS)
    authority = {render(r).lower() for r in ns_set.records()}
    additional = set()
    for rdata in ns_set.rdata:
        for rtype in (TYPE_A, TYPE_AAAA):
            found = zone.rrset(rdata.name, rtype)
            if found is not None:
                additional |= {render(r).lower() for r in found.records()}
    return {"authority": authority, "additional": additional}


def without_bind_extras(theirs, ours, extras):
    """BIND's summary minus the NS and address records it adds to positive answers and we leave out."""
    if theirs is None or ours is None or theirs.get("rcode") != 0 or not theirs.get("answer"):
        return theirs
    adjusted = dict(theirs)
    for section in ("authority", "additional"):
        missing_in_ours = set(theirs[section]) - set(ours[section])
        adjusted[section] = sorted(set(theirs[section]) - (missing_in_ours & extras[section]))
    return adjusted


def differences(ours, theirs):
    if ours is None or theirs is None:
        return [] if ours == theirs else ["one side did not answer: ours=%s bind=%s" % (ours is not None, theirs is not None)]
    out = []
    for key in ("rcode", "flags", "rd", "counts_question", "answer", "authority", "additional", "answer_owner_case"):
        if ours.get(key) != theirs.get(key):
            out.append("%s: ours=%s bind=%s" % (key, ours.get(key), theirs.get(key)))
    return out


@unittest.skipUnless(docker_ready(), "Docker or the BIND image is not available")
class BindDifferentialTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(GOLDEN / "vectors.json", encoding="utf-8") as handle:
            document = json.load(handle)
        cls.vectors = [v for v in document["vectors"] if v["response"] is not None]
        zone_text = (GOLDEN / document["zone"]).read_text(encoding="utf-8")
        zone, error = load_zone(zone_text)
        assert error is None, error
        view = View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)
        cls.extras = bind_extras(zone)
        cls.frontend = DnsFrontend("127.0.0.1", 0, lambda: view)
        cls.frontend.start()
        cls.tmp = tempfile.mkdtemp(prefix="p18-bind-diff-")
        os.chmod(cls.tmp, 0o755)
        for name, content in (("named.conf", NAMED_CONF), ("example.test.zone", zone_text)):
            path = os.path.join(cls.tmp, name)
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(content)
            os.chmod(path, 0o644)
        cls.container = "p18-bind-diff-%d" % os.getpid()
        try:
            cls.start_bind()
        except BaseException:
            cls.tearDownClass()
            raise

    @classmethod
    def start_bind(cls):
        subprocess.run(["docker", "run", "-d", "--rm", "--name", cls.container, "-v", cls.tmp + ":/etc/bind:ro", IMAGE,
                        "-f", "-g", "-c", "/etc/bind/named.conf"], check=True, capture_output=True)
        address = subprocess.run(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", cls.container],
                                 check=True, capture_output=True, text=True).stdout.strip()
        cls.bind = (address, 53)
        probe = None
        for _ in range(50):
            probe = exchange(cls.bind, "udp", bytes.fromhex(cls.vectors[0]["query"]), timeout=0.3)
            if probe is not None:
                break
            time.sleep(0.2)
        if probe is None:
            logs = subprocess.run(["docker", "logs", cls.container], capture_output=True, text=True)
            raise RuntimeError("BIND did not answer: " + logs.stdout[-800:] + logs.stderr[-800:])

    @classmethod
    def tearDownClass(cls):
        cls.frontend.stop()
        subprocess.run(["docker", "rm", "-f", cls.container], capture_output=True)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def compare_all(self):
        found = {}
        for vector in self.vectors:
            query = bytes.fromhex(vector["query"])
            ours = summarize(exchange(self.frontend.address, vector["transport"], query))
            theirs = summarize(exchange(self.bind, vector["transport"], query))
            diff = differences(ours, without_bind_extras(theirs, ours, self.extras))
            if diff:
                found[vector["id"]] = diff
        return found

    def test_the_same_questions_get_the_same_answers_as_bind(self):
        found = self.compare_all()
        if os.environ.get("P18_BIND_REPORT"):
            for vector_id, diff in sorted(found.items()):
                print("\n%s" % vector_id)
                for line in diff:
                    print("    " + line)
            print("\n%d of %d vectors differ" % (len(found), len(self.vectors)))
            return
        unexpected = {k: v for k, v in found.items() if k not in KNOWN_DIFFERENCES}
        gone = sorted(k for k in KNOWN_DIFFERENCES if k not in found)
        self.assertEqual(unexpected, {}, "differences from BIND that are not listed in KNOWN_DIFFERENCES")
        self.assertEqual(gone, [], "listed differences that no longer exist: remove them from KNOWN_DIFFERENCES")


if __name__ == "__main__":
    unittest.main()
