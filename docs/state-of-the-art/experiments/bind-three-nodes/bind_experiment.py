#!/usr/bin/env python3
"""Reproducible BIND experiment: one primary and two secondaries, with injected failures.

Part of SA-03. Uses only the Python standard library. Needs on the host: docker,
dig and nsupdate. Pulls internetsystemsconsortium/bind9:9.18 if it is missing.

    python3 bind_experiment.py              # run every scenario (about 6 minutes)
    python3 bind_experiment.py --only X1,X2 # run some scenarios
    python3 bind_experiment.py --keep       # leave the containers running afterwards

Layout. Two Docker networks: "client" (172.30.53.0/24) is where dig and nsupdate
reach the servers, and "repl" (172.30.54.0/24) carries NOTIFY and zone transfers.
Disconnecting a secondary from "repl" cuts it off from the primary while clients
can still query it. The SOA timers are shortened (refresh 30, retry 10, expire 60,
minimum 5 seconds) so the scenarios finish quickly; real zones use far larger values.

The script removes its containers, networks and temporary files when it ends.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time

IMAGE = "internetsystemsconsortium/bind9:9.18"
ZONE = "example.test"
CLIENT_NET, CLIENT_SUBNET = "p18-bind-client", "172.30.53.0/24"
REPL_NET, REPL_SUBNET = "p18-bind-repl", "172.30.54.0/24"
HOST_ON_CLIENT_NET = "172.30.53.1"
NODES = {  # name: (client ip, replication ip)
    "primary": ("172.30.53.10", "172.30.54.10"),
    "sec1": ("172.30.53.11", "172.30.54.11"),
    "sec2": ("172.30.53.12", "172.30.54.12"),
}
SECONDARIES = ("sec1", "sec2")
RNDC_KEY = 'key "rndc-key" { algorithm hmac-sha256; secret "cDE4LXJuZGMtZXhwZXJpbWVudA=="; };\n'
T0 = time.monotonic()
RESULTS = {}
LOWER_LIMITS = True


def log(message):
    print("[%6.1fs] %s" % (time.monotonic() - T0, message), flush=True)


def run(cmd, check=True, stdin=None, timeout=180):
    proc = subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError("command failed: %s\n%s%s" % (" ".join(cmd), proc.stdout, proc.stderr))
    return proc


def container(node):
    return "p18-" + node


# ---------------------------------------------------------------- DNS helpers

def dig(node, name, rtype, via="client"):
    ip = NODES[node][0 if via == "client" else 1]
    proc = run(["dig", "@" + ip, name, rtype, "+norecurse", "+time=1", "+tries=1", "+noall", "+comments", "+answer"],
               check=False)
    out = proc.stdout
    status = re.search(r"status: (\w+)", out)
    flags = re.search(r";; flags: ([a-z ]+);", out)
    answers = [l for l in out.splitlines() if l and not l.startswith(";")]
    if proc.returncode != 0 or not status:
        return {"status": "TIMEOUT", "flags": "", "answers": []}
    return {"status": status.group(1), "flags": flags.group(1).strip() if flags else "", "answers": answers}


def serial(node):
    reply = dig(node, ZONE, "SOA")
    for line in reply["answers"]:
        fields = line.split()
        if len(fields) >= 11 and fields[3] == "SOA":
            return int(fields[6])
    return None


def has_record(node, name, address):
    reply = dig(node, name, "A")
    return any(l.split()[-1] == address for l in reply["answers"] if l.split()[3] == "A")


def wait_for(predicate, timeout, interval=0.2):
    """Return the seconds until predicate() is true, or None on timeout."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if predicate():
            return round(time.monotonic() - start, 1)
        time.sleep(interval)
    return None


def nsupdate(commands):
    script = "server %s\nzone %s\n%ssend\n" % (NODES["primary"][0], ZONE, commands)
    proc = run(["nsupdate"], check=False, stdin=script, timeout=30)
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def add_record(name, address):
    return nsupdate("update add %s.%s. 30 A %s\n" % (name, ZONE, address))


def timeline(node, seconds, interval=1.0):
    """Poll one node and return the list of state changes: (second, status, flags, serial)."""
    changes, last = [], None
    start = time.monotonic()
    while time.monotonic() - start < seconds:
        elapsed = round(time.monotonic() - start, 1)
        reply = dig(node, ZONE, "SOA")
        ser = None
        for line in reply["answers"]:
            fields = line.split()
            if len(fields) >= 11 and fields[3] == "SOA":
                ser = int(fields[6])
        state = (reply["status"], reply["flags"], ser)
        if state != last:
            changes.append((elapsed, ) + state)
            last = state
        time.sleep(max(0.0, interval - (time.monotonic() - start - elapsed)))
    return changes


def fmt_timeline(changes):
    return "; ".join("t=%ss %s [%s] serial=%s" % c for c in changes)


# ------------------------------------------------------------- logs and nodes

def zonestatus(node):
    """The lines of `rndc zonestatus` that show the zone type, serial and timers."""
    out = run(["docker", "exec", container(node), "rndc", "zonestatus", ZONE], check=False).stdout
    now = time.strftime("now: %a, %d %b %Y %H:%M:%S GMT", time.gmtime())
    return [now] + [l.strip() for l in out.splitlines() if re.search(r"type|serial|refresh|expires|retry", l)]


def log_mark(node):
    return len(run(["docker", "logs", container(node)], check=False).stderr.splitlines())


def log_since(node, mark, pattern=r"zone %s|notify|transfer|IXFR|AXFR|expired|refresh" % ZONE, limit=8):
    lines = run(["docker", "logs", container(node)], check=False).stderr.splitlines()[mark:]
    keep = [re.sub(r"^\d+-\w+-\d+ ", "", l) for l in lines if re.search(pattern, l)]
    return keep[:limit]


def conf(node, notify="explicit"):
    client_ip, repl_ip = NODES[node]
    common = ('include "/etc/bind/rndc.key";\n'
              'controls { inet 127.0.0.1 port 953 allow { 127.0.0.1; } keys { "rndc-key"; }; };\n')
    secondaries_repl = " ".join("%s;" % NODES[s][1] for s in SECONDARIES)
    if node == "primary":
        return common + (
            'options { directory "/var/cache/bind"; recursion no; dnssec-validation no; listen-on-v6 { none; };\n'
            '  allow-query { any; }; allow-transfer { %s }; notify %s; also-notify { %s }; };\n'
            'zone "%s" { type primary; file "%s.zone"; allow-update { %s; }; };\n'
            % (secondaries_repl, notify, secondaries_repl, ZONE, ZONE, HOST_ON_CLIENT_NET))
    # BIND clamps the SOA refresh time to at least min-refresh-time (default 300 s) and the retry time to at
    # least min-retry-time (default 500 s). The shortened SOA timers of this experiment only take effect if
    # those minimums are lowered. --default-limits keeps the BIND defaults.
    limits = "min-refresh-time 10; min-retry-time 5; " if LOWER_LIMITS else ""
    return common + (
        'options { directory "/var/cache/bind"; recursion no; dnssec-validation no; listen-on-v6 { none; };\n'
        '  allow-query { any; }; allow-notify { %s; }; %s};\n'
        'zone "%s" { type secondary; primaries { %s; }; file "%s.db"; };\n'
        % (NODES["primary"][1], limits, ZONE, NODES["primary"][1], ZONE))


ZONE_FILE = """$TTL 30
@ IN SOA ns1.{z}. hostmaster.{z}. ( 1 30 10 60 5 )
@ IN NS ns1.{z}.
@ IN NS ns2.{z}.
@ IN NS ns3.{z}.
ns1 IN A {a}
ns2 IN A {b}
ns3 IN A {c}
www IN A 10.0.0.1
""".format(z=ZONE, a=NODES["primary"][0], b=NODES["sec1"][0], c=NODES["sec2"][0])


class Lab:
    def __init__(self):
        self.tmp = tempfile.mkdtemp(prefix="p18-bind-")
        os.chmod(self.tmp, 0o755)

    def conf_path(self, node):
        return os.path.join(self.tmp, node, "named.conf")

    def create(self, node):
        directory = os.path.join(self.tmp, node)
        os.makedirs(directory, exist_ok=True)
        os.chmod(directory, 0o755)
        for name, content in (("named.conf", conf(node)), ("rndc.key", RNDC_KEY)):
            path = os.path.join(directory, name)
            with open(path, "w") as handle:
                handle.write(content)
            os.chmod(path, 0o644)
        run(["docker", "create", "--name", container(node), "--network", CLIENT_NET, "--ip", NODES[node][0],
             "-v", directory + ":/etc/bind:ro", IMAGE, "-f", "-g", "-c", "/etc/bind/named.conf"])
        run(["docker", "network", "connect", "--ip", NODES[node][1], REPL_NET, container(node)])
        if node == "primary":
            zone_path = os.path.join(self.tmp, "zone")
            with open(zone_path, "w") as handle:
                handle.write(ZONE_FILE)
            os.chmod(zone_path, 0o644)
            run(["docker", "cp", zone_path, container(node) + ":/var/cache/bind/%s.zone" % ZONE])

    def set_primary_notify(self, notify):
        with open(self.conf_path("primary"), "w") as handle:
            handle.write(conf("primary", notify))
        run(["docker", "exec", container("primary"), "rndc", "reconfig"])

    def cleanup(self):
        for node in NODES:
            run(["docker", "rm", "-f", container(node)], check=False)
        for net in (CLIENT_NET, REPL_NET):
            run(["docker", "network", "rm", net], check=False)
        shutil.rmtree(self.tmp, ignore_errors=True)


def partition(node):
    run(["docker", "network", "disconnect", REPL_NET, container(node)])


def heal(node):
    run(["docker", "network", "connect", "--ip", NODES[node][1], REPL_NET, container(node)])


# ------------------------------------------------------------------ scenarios

def x0_baseline(lab):
    """Start the primary, then both secondaries; measure the first transfer."""
    run(["docker", "start", container("primary")])
    if wait_for(lambda: serial("primary") == 1, 30) is None:
        raise RuntimeError("primary did not come up")
    for node in SECONDARIES:
        run(["docker", "start", container(node)])
    start = time.monotonic()
    first = {}
    for node in SECONDARIES:
        remaining = 90 - (time.monotonic() - start)
        first[node] = wait_for(lambda n=node: serial(n) == 1, max(remaining, 1))
    state = {n: (serial(n), dig(n, "www." + ZONE, "A")["flags"]) for n in NODES}
    time.sleep(6)  # let the NOTIFY timer of the zone (notify-delay, 5 s) run out before the next scenario
    return {"seconds_to_first_copy": first, "serial_and_flags_of_a_www_answer": state,
            "sec1_zonestatus": zonestatus("sec1"), "lower_refresh_and_retry_minimums": LOWER_LIMITS}


def visible_after_update(name, address, timeout=30):
    """Add a record on the primary and return (exit code, seconds until each secondary answers with it)."""
    code, _ = add_record(name, address)
    t0 = time.monotonic()
    seen, pending = {}, set(SECONDARIES)
    while pending and time.monotonic() - t0 < timeout:
        for node in list(pending):
            if has_record(node, name + "." + ZONE, address):
                seen[node] = round(time.monotonic() - t0, 1)
                pending.discard(node)
        time.sleep(0.05)
    return code, seen


def x1_change_with_notify(lab):
    """Change with NOTIFY on: with the zone idle, then a second change right after the first."""
    marks = {n: log_mark(n) for n in NODES}
    before = serial("primary")
    code_idle, idle = visible_after_update("x1a", "10.0.1.1")
    code_burst, burst = visible_after_update("x1b", "10.0.1.2")
    return {"serial_before_after": (before, serial("primary")),
            "update_exit_codes": (code_idle, code_burst),
            "seconds_until_visible_zone_idle": idle,
            "seconds_until_visible_second_change_right_after": burst,
            "primary_log": log_since("primary", marks["primary"], r"notify|zone %s" % ZONE),
            "sec1_log": log_since("sec1", marks["sec1"])}


def x2_change_without_notify(lab):
    """Change with NOTIFY off: secondaries rely on the SOA refresh timer (30 s here)."""
    lab.set_primary_notify("no")
    time.sleep(6)
    marks = {n: log_mark(n) for n in NODES}
    code, seen = visible_after_update("x2", "10.0.2.1", timeout=90)
    lab.set_primary_notify("explicit")
    return {"update_exit_code": code, "seconds_until_visible": seen,
            "sec1_log": log_since("sec1", marks["sec1"])}


def x3_short_partition(lab):
    """Cut sec2 off from the primary for a time shorter than EXPIRE, change the zone, heal."""
    marks = {n: log_mark(n) for n in NODES}
    partition("sec2")
    time.sleep(1)
    add_record("x3", "10.0.3.1")
    sec1 = wait_for(lambda: has_record("sec1", "x3." + ZONE, "10.0.3.1"), 20)
    time.sleep(10)
    during = dig("sec2", "x3." + ZONE, "A")
    during_state = {"status": during["status"], "flags": during["flags"], "has_new_record": bool(during["answers"]),
                    "serial": serial("sec2"), "primary_serial": serial("primary")}
    heal("sec2")
    catch_up = wait_for(lambda: has_record("sec2", "x3." + ZONE, "10.0.3.1"), 60)
    return {"sec1_seconds_to_see_change": sec1, "sec2_while_cut_off": during_state,
            "sec2_seconds_to_catch_up_after_healing": catch_up,
            "sec2_log": log_since("sec2", marks["sec2"])}


def x4_partition_beyond_expire(lab):
    """Cut sec2 off for longer than EXPIRE, restart it while cut off, then heal."""
    marks = {n: log_mark(n) for n in NODES}
    partition("sec2")
    add_record("x4", "10.0.4.1")
    timeline_cut = timeline("sec2", 110, interval=1.0)
    expired_at = next((c[0] for c in timeline_cut if c[1] != "NOERROR"), None)
    run(["docker", "restart", container("sec2")])
    time.sleep(3)
    after_restart = timeline("sec2", 25, interval=1.0)
    www_after_restart = dig("sec2", "www." + ZONE, "A")
    heal("sec2")
    t0 = time.monotonic()
    recovered = wait_for(lambda: has_record("sec2", "x4." + ZONE, "10.0.4.1"), 90)
    return {"timeline_while_cut_off": fmt_timeline(timeline_cut),
            "first_non_noerror_second": expired_at,
            "after_restart_while_cut_off": fmt_timeline(after_restart),
            "www_answer_after_restart": {"status": www_after_restart["status"], "flags": www_after_restart["flags"]},
            "seconds_to_recover_after_healing": recovered,
            "sec2_log": log_since("sec2", marks["sec2"], r"expired|zone %s|transfer|refresh|loaded|NOTIFY|notify" % ZONE, 14)}


def x5_primary_kill_and_restart(lab):
    """kill -9 the primary, check what the secondaries answer, restart it, check its state."""
    before = serial("primary")
    marks = {n: log_mark(n) for n in NODES}
    run(["docker", "kill", container("primary")])
    time.sleep(2)
    down = dig("primary", ZONE, "SOA")["status"]
    sec_during = {n: (dig(n, "www." + ZONE, "A")["status"], serial(n)) for n in SECONDARIES}
    run(["docker", "start", container("primary")])
    back = wait_for(lambda: serial("primary") is not None, 30)
    return {"serial_before_kill": before, "primary_answer_while_down": down,
            "secondaries_while_primary_down": sec_during, "seconds_until_primary_answers": back,
            "serial_after_restart": serial("primary"),
            "records_survived_restart": has_record("primary", "x1a." + ZONE, "10.0.1.1"),
            "primary_log": log_since("primary", marks["primary"], r"journal|zone %s|loaded|notify" % ZONE, 8)}


def x6_repeated_and_concurrent_updates(lab):
    """Send the same update twice, then two different updates at the same time."""
    first = serial("primary")
    code1, _ = add_record("x6", "10.0.6.1")
    second_serial = serial("primary")
    code2, _ = add_record("x6", "10.0.6.1")
    third_serial = serial("primary")
    results = {}

    def concurrent(name, address, key):
        results[key] = add_record(name, address)[0]

    threads = [threading.Thread(target=concurrent, args=("x6a", "10.0.6.2", "a")),
               threading.Thread(target=concurrent, args=("x6b", "10.0.6.3", "b"))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    final = serial("primary")
    return {"serial_before_first_add": first, "serial_after_first_add": second_serial,
            "serial_after_identical_second_add": third_serial,
            "exit_codes_first_second": (code1, code2),
            "concurrent_exit_codes": results,
            "both_concurrent_records_present": (has_record("primary", "x6a." + ZONE, "10.0.6.2"),
                                                has_record("primary", "x6b." + ZONE, "10.0.6.3")),
            "serial_after_two_concurrent_adds": final}


def x7_restart_before_expire(lab):
    """Cut sec2 off, restart it before EXPIRE, and see when it stops answering (does a restart extend staleness?)."""
    wait_for(lambda: serial("sec2") == serial("primary") and serial("sec2") is not None, 60)
    time.sleep(2)
    before = zonestatus("sec2")
    partition("sec2")
    t_cut = time.monotonic()
    time.sleep(20)
    run(["docker", "restart", container("sec2")])
    time.sleep(3)
    after_restart = zonestatus("sec2")
    offset = round(time.monotonic() - t_cut, 1)
    changes = timeline("sec2", 150, interval=1.0)
    first_servfail = next((round(offset + c[0], 1) for c in changes if c[1] != "NOERROR"), None)
    heal("sec2")
    return {"zonestatus_before_cut": before, "zonestatus_after_restart_while_cut": after_restart,
            "seconds_from_cut_to_first_non_noerror": first_servfail,
            "timeline_after_restart": fmt_timeline(changes)}


SCENARIOS = [
    ("X0", x0_baseline), ("X1", x1_change_with_notify), ("X2", x2_change_without_notify),
    ("X3", x3_short_partition), ("X4", x4_partition_beyond_expire), ("X5", x5_primary_kill_and_restart),
    ("X6", x6_repeated_and_concurrent_updates), ("X7", x7_restart_before_expire),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", help="comma-separated scenario ids, e.g. X1,X2 (X0 always runs)")
    parser.add_argument("--keep", action="store_true", help="do not remove containers and networks at the end")
    parser.add_argument("--default-limits", action="store_true",
                        help="keep BIND's default min-refresh-time (300 s) and min-retry-time (500 s) on the secondaries")
    args = parser.parse_args()
    global LOWER_LIMITS
    LOWER_LIMITS = not args.default_limits
    wanted = {"X0"} | (set(args.only.upper().split(",")) if args.only else {s for s, _ in SCENARIOS})

    for tool in ("docker", "dig", "nsupdate"):
        if shutil.which(tool) is None:
            sys.exit("missing tool: " + tool)
    run(["docker", "image", "inspect", IMAGE], check=False)
    if run(["docker", "image", "inspect", IMAGE], check=False).returncode != 0:
        log("pulling " + IMAGE)
        run(["docker", "pull", IMAGE], timeout=600)
    version = run(["docker", "run", "--rm", "--entrypoint", "named", IMAGE, "-V"]).stdout.splitlines()[0]
    log("server: " + version)

    lab = Lab()
    try:
        run(["docker", "network", "create", "--subnet", CLIENT_SUBNET, "--gateway", HOST_ON_CLIENT_NET, CLIENT_NET])
        run(["docker", "network", "create", "--subnet", REPL_SUBNET, REPL_NET])
        for node in NODES:
            lab.create(node)
        for scenario_id, function in SCENARIOS:
            if scenario_id not in wanted:
                continue
            log("running %s: %s" % (scenario_id, function.__doc__ or function.__name__))
            RESULTS[scenario_id] = function(lab)
            log("%s done" % scenario_id)
    finally:
        if not args.keep:
            lab.cleanup()
    RESULTS["server"] = version
    print("\n==== RESULTS ====")
    print(json.dumps(RESULTS, indent=2, default=str))
    with open("bind_experiment_results.json", "w") as handle:
        json.dump(RESULTS, handle, indent=2, default=str)


if __name__ == "__main__":
    main()
