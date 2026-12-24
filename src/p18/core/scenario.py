"""The scenario file (docs/testing/test-plan.md section 5.1; fields fixed in docs/testing/scenarios/README.md).

A scenario is a JSON object that says how many nodes to start, what load to apply, which faults to inject and when, and
what must be true afterwards. A runner executes it on the simulator or on Ray. This module only reads and checks the
file: it returns a ``Scenario`` or a message that says where the file is wrong, and it never raises.

Times are milliseconds from the moment the group is stable (a leader exists and every node is fresh), which is time 0.

Node names are ``n0`` to ``n8``, or a name that means "whoever it is at time 0": ``$leader``, and ``$follower``,
``$follower2``, ``$follower3`` and so on for the nodes that are not the leader, in the order of their names. That lets one
scenario say "kill the leader" without depending on which node a seed elects. Two names are resolved when the action runs: ``$now_leader``
(whoever leads then) and ``$last_killed`` (the node the last ``kill`` stopped), so that one scenario can kill the leader again and again.
"""
from __future__ import annotations

from dataclasses import dataclass, field

RAFT_PARAMS = ("heartbeat_ms", "election_min_ms", "election_max_ms", "lease_ms", "stepdown_ms", "quorum_timeout_ms", "stale_window_ms", "max_batch", "snapshot_chunk")
NODE_PARAMS = ("snapshot_every", "log_keep", "hint_every_ms", "segment_size")  # of the node and its files, not of the log: DS-03 6.3, 6.4
PARAMS = RAFT_PARAMS + NODE_PARAMS
REGIMES = ("fresh", "stale", "expired", "starting", "down")
INVARIANTS = tuple("INV-%d" % i for i in range(1, 9))
MAX_NODES = 9
AFTER_WORDS = ("heal", "restart", "resume", "end")  # a time a check can count from: the first fault of that kind

# command -> (required fields, optional fields)
COMMANDS = {
    "create_zone": ({"zone"}, {"ttl"}),
    "write": ({"zone", "name", "value"}, {"id", "type", "node", "if_version", "ttl", "tries"}),  # type: A (default), CNAME, TXT
    # level 3 only: an administrator's write with the failover client (A13), which asks node first and then the others, until deadline_ms
    "client_write": ({"node", "zone", "name", "value"}, {"id", "type", "ttl", "deadline_ms"}),
    "partition": ({"groups"}, set()),
    "isolate": ({"node"}, set()),
    "heal": (set(), set()),
    "loss": ({"rate"}, set()),
    "duplicate": ({"rate"}, set()),
    "reply_loss": ({"node", "rate"}, set()),  # the answers of that node to the administrator are lost, not the work (SC-03)
    "delay": ({"min", "max"}, set()),
    "kill": ({"node"}, set()),
    "restart": ({"node"}, set()),
    "pause": ({"node"}, set()),
    "resume": ({"node"}, set()),
    "drift": ({"node", "rate"}, set()),
    "corrupt": ({"node", "zone", "name", "value"}, set()),
    "crash_at": ({"node", "point"}, {"nth"}),  # the power goes off the nth time the node reaches a point of what it writes (SC-07)
    "fail_after": ({"node", "writes"}, set()),  # after that many writes every write of the node fails: the node stops and says why
    "slow": ({"node", "ms"}, set()),  # a slow disk: level 3 only, the simulator has no real time to spend
    "damage_disk": ({"node", "how"}, set()),  # damage the files of a node that is stopped (SC-09)
    "flood": ({"node", "kind", "rate", "duration_ms"}, {"probe_after_ms"}),  # level 3 only: a load generator in another process, aimed at one node
}
FLOOD_KINDS = ("dns", "admin")
FILE_POINTS = ("before_log_flush", "after_log_flush", "before_hardstate", "after_hardstate", "before_snapshot", "after_snapshot")
SIM_POINTS = ("after_commit", "after_apply")  # not file writes: they exist only in the node simulator
CRASH_POINTS = FILE_POINTS + SIM_POINTS
DAMAGES = ("cut_last_record", "flip_byte", "delete_hardstate", "damage_snapshot", "damage_all_snapshots", "wipe_all")
LEVELS = (2, 3)
# The scenario library of the course (the page "Fault and Workload Scenario Library"): a scenario names the ones it exercises in ``fault_ids``.
FAULT_IDS = {
    "F0": "baseline", "F1": "single process crash", "F2": "crash and restart", "F3": "slow node", "F4": "packet loss", "F5": "minority partition",
    "F6": "symmetric application partition", "F7": "heal and reconcile", "F8": "lost response after successful effect", "F9": "duplicate request delivery",
    "F10": "stale discovery", "F11": "stale replica read", "F12": "concurrent conflicting writes", "F13": "2PC coordinator failure",
    "F14": "2PC participant failure", "F15": "leader failure", "F16": "overload", "F17": "retry amplification", "F18": "churn",
    "F19": "disconnected CRDT updates", "F20": "unauthorized operation", "F21": "replay of an authenticated mutation",
}
SETUP_COMMANDS = ("create_zone", "write")

# check -> (required fields, optional fields)
CHECKS = {
    "invariants": (set(), {"ids"}),
    "regime": ({"node", "between"}, {"is", "not"}),
    "leader_elected": ({"within_ms"}, {"among", "after"}),
    "stepped_down": ({"node", "within_ms"}, {"after"}),
    "answers": ({"node", "from", "to"}, {"rcode", "aa", "ede", "regime", "min", "name", "qtype"}),
    "converged": ({"within_ms"}, {"after"}),
    "outcome": ({"id"}, {"status", "code", "duplicate", "between", "absent"}),
    "exclusive": ({"ids", "winner", "loser"}, set()),  # of these requests exactly one gets the winner outcome and each of the others the loser outcome: which one wins is a race
    "term_unchanged": ({"node", "from", "to"}, set()),  # Pre-Vote: a node that cannot reach the others does not raise the term
    "replies": ({"from", "to", "only"}, {"min"}),  # every reply to a request in the window has one of these statuses
    "accepted_at_least": ({"count"}, set()),
    "probes": ({"node", "kind", "from", "to"}, {"answered_at_least", "ok_at_least"}),  # level 3: what a client of the flooded node got meanwhile
    "counter": ({"node", "name"}, {"at_least", "at_most"}),  # a counter of the node at the end of the run: snapshots taken or installed, for instance
    "propagation": ({"p99_ms"}, set()),  # from Accepted to visible on every node (SOA polled by the load): p99 at most this
    "stopped": ({"node"}, {"reason"}),  # the node stopped itself while it ran, with a reason that contains this text
    "refused_to_start": ({"node", "code"}, set()),  # the node did not start on its damaged files, with this reason (SC-09)
    # level 3: the node itself refused that many requests of the flood, or left at most that many of the queries it read with no answer
    "flood": ({"node", "kind"}, {"refused_at_least", "silent_at_most"}),
}
LOAD_FIELDS = ({"writes_per_s", "queries_per_s", "names"}, {"zone", "pairs", "node", "watch", "soa_only", "until_ms"})


@dataclass(frozen=True)
class Scenario:
    name: str
    nodes: int
    seed: int
    end: int
    params: dict = field(default_factory=dict)
    levels: tuple = LEVELS  # where it runs: 2 (the simulator) and 3 (Ray)
    setup: tuple = ()
    load: dict | None = None
    faults: tuple = ()
    expect: tuple = ()
    fault_ids: tuple = ()  # the ids of the course's scenario library that it exercises; empty for a scenario of our own that the library has no id for


def _int(value, low=0, high=None) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= low and (high is None or value <= high)


def _rate(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 1


DYNAMIC_NODES = ("$now_leader", "$last_killed")  # resolved when the action runs: whoever leads then, and the node a ``kill`` stopped last


def _node(value, nodes: int) -> bool:
    if value == "$leader" or value in DYNAMIC_NODES:
        return True
    if isinstance(value, str) and value.startswith("$follower"):
        rest = value[len("$follower"):]
        return rest == "" or (rest.isdigit() and rest[0] != "0" and 2 <= int(rest) <= nodes - 1)
    return isinstance(value, str) and value.startswith("n") and value[1:].isdigit() and int(value[1:]) < nodes


def _fields(obj: dict, required: set, optional: set, where: str) -> str | None:
    missing = sorted(required - set(obj))
    if missing:
        return "%s: missing field %r" % (where, missing[0])
    extra = sorted(set(obj) - required - optional - {"at", "do", "check"})
    return "%s: unknown field %r" % (where, extra[0]) if extra else None


def _action(obj, nodes: int, where: str, allowed=None):
    if not isinstance(obj, dict):
        return "%s: an action is an object" % where
    if not _int(obj.get("at")):
        return "%s: at is a time in milliseconds" % where
    command = obj.get("do")
    if not isinstance(command, str) or command not in COMMANDS or (allowed is not None and command not in allowed):
        return "%s: unknown command %r" % (where, command)
    error = _fields(obj, *COMMANDS[command], where)
    if error:
        return error
    for key in ("node",):
        if key in obj and not _node(obj[key], nodes):
            return "%s: node %r is not n0..n%d or %s" % (where, obj[key], nodes - 1, "$leader/$follower...")
    if command == "partition":
        groups = obj["groups"]
        if not (isinstance(groups, list) and len(groups) >= 2 and all(isinstance(g, list) and g and all(_node(n, nodes) for n in g) for g in groups)):
            return "%s: groups is a list of at least two non-empty lists of nodes" % where
    if command in ("loss", "duplicate", "reply_loss") and not _rate(obj["rate"]):
        return "%s: rate is a number from 0 to 1" % where
    if command == "delay" and not (_int(obj["min"]) and _int(obj["max"]) and obj["min"] <= obj["max"]):
        return "%s: delay needs min <= max in milliseconds" % where
    if command == "drift" and not (isinstance(obj["rate"], (int, float)) and not isinstance(obj["rate"], bool) and 0.5 <= obj["rate"] <= 2):
        return "%s: drift rate is between 0.5 and 2" % where
    for key in ("zone", "name", "value"):
        if key in obj and not isinstance(obj[key], str):
            return "%s: %s is a string" % (where, key)
    if command == "crash_at":
        if obj["point"] not in CRASH_POINTS:
            return "%s: point is one of %s" % (where, ", ".join(CRASH_POINTS))
        if "nth" in obj and not _int(obj["nth"], 1, 1000):
            return "%s: nth is a positive number" % where
    if command == "fail_after" and not _int(obj["writes"], 0, 1_000_000):
        return "%s: writes is a number of writes from 0" % where
    if command == "slow" and not _int(obj["ms"], 0, 10_000):
        return "%s: ms is from 0 to 10000" % where
    if command == "damage_disk" and obj["how"] not in DAMAGES:
        return "%s: how is one of %s" % (where, ", ".join(DAMAGES))
    if command == "flood":
        if obj["kind"] not in FLOOD_KINDS:
            return "%s: kind is %s" % (where, " or ".join(FLOOD_KINDS))
        if not _int(obj["rate"], 1, 200_000):
            return "%s: rate is a number of requests per second from 1 to 200000" % where
        if not _int(obj["duration_ms"], 100, 60_000):
            return "%s: duration_ms is from 100 to 60000" % where
        if "probe_after_ms" in obj and not _int(obj["probe_after_ms"], 0, 60_000):
            return "%s: probe_after_ms is from 0 to 60000" % where
    if "id" in obj and not (isinstance(obj["id"], str) and obj["id"]):
        return "%s: id is a non-empty string" % where
    if "type" in obj and obj["type"] not in ("A", "CNAME", "TXT"):
        return "%s: type is A, CNAME or TXT" % where
    if "tries" in obj and not _int(obj["tries"], 1, 10):
        return "%s: tries is a number from 1 to 10" % where
    if "ttl" in obj and not _int(obj["ttl"], 0):
        return "%s: ttl is a number of seconds" % where
    return None


def _check(obj, nodes: int, end: int, where: str):
    if not isinstance(obj, dict):
        return "%s: a check is an object" % where
    kind = obj.get("check")
    if not isinstance(kind, str) or kind not in CHECKS:
        return "%s: unknown check %r" % (where, kind)
    error = _fields(obj, *CHECKS[kind], where)
    if error:
        return error
    if "node" in obj and not _node(obj["node"], nodes):
        return "%s: node %r is not n0..n%d or %s" % (where, obj["node"], nodes - 1, "$leader/$follower...")
    if kind == "invariants" and "ids" in obj and not (isinstance(obj["ids"], list) and all(i in INVARIANTS for i in obj["ids"])):
        return "%s: ids is a list of %s" % (where, ", ".join(INVARIANTS))
    if kind in ("regime", "answers", "probes", "term_unchanged", "replies"):
        window = obj.get("between") if kind == "regime" else [obj.get("from"), obj.get("to")]
        if not (isinstance(window, list) and len(window) == 2 and all(_int(x) for x in window) and window[0] <= window[1] <= end):
            return "%s: the window is two times, in order, no later than the end" % where
    if kind == "regime":
        if ("is" in obj) == ("not" in obj):
            return "%s: give exactly one of is and not" % where
        value = obj.get("is", obj.get("not"))
        if value not in REGIMES:
            return "%s: the regime is one of %s" % (where, ", ".join(REGIMES))
    if kind == "answers":
        if "regime" in obj and obj["regime"] not in REGIMES:
            return "%s: the regime is one of %s" % (where, ", ".join(REGIMES))
        if "aa" in obj and not isinstance(obj["aa"], bool):
            return "%s: aa is a boolean" % where
        if "rcode" in obj and not (_int(obj["rcode"], 0, 15) or obj["rcode"] in ("NOERROR", "SERVFAIL", "NXDOMAIN", "REFUSED")):
            return "%s: rcode is NOERROR, SERVFAIL, NXDOMAIN, REFUSED or a number" % where
        if "ede" in obj and not (obj["ede"] is None or _int(obj["ede"], 0, 65535)):
            return "%s: ede is a code or null" % where
        if "min" in obj and not _int(obj["min"], 0):
            return "%s: min is a count" % where
    if kind in ("leader_elected", "stepped_down", "converged"):
        if not _int(obj["within_ms"]):
            return "%s: within_ms is a time in milliseconds" % where
        if "after" in obj and not (_int(obj["after"]) or obj["after"] in AFTER_WORDS):
            return "%s: after is a time, or %s" % (where, ", ".join(AFTER_WORDS))
    if kind == "leader_elected" and "among" in obj and not (isinstance(obj["among"], list) and obj["among"] and all(_node(n, nodes) for n in obj["among"])):
        return "%s: among is a non-empty list of nodes" % where
    if kind == "outcome":
        if "status" in obj and obj["status"] not in ("accepted", "rejected", "refused", "unknown"):
            return "%s: status is accepted, rejected, refused or unknown" % where
        if "duplicate" in obj and not isinstance(obj["duplicate"], bool):
            return "%s: duplicate is a boolean" % where
        window = obj.get("between")
        if "between" in obj and not (isinstance(window, list) and len(window) == 2 and all(_int(x) for x in window) and window[0] <= window[1]):
            return "%s: between is two times, in order" % where
    if kind == "exclusive":
        if not (isinstance(obj["ids"], list) and len(obj["ids"]) >= 2 and all(isinstance(i, str) for i in obj["ids"]) and len(set(obj["ids"])) == len(obj["ids"])):
            return "%s: ids is a list of two or more different request ids" % where
        for role in ("winner", "loser"):
            spec = obj[role]
            if not (isinstance(spec, dict) and spec and set(spec) <= {"status", "code"}):
                return "%s: %s is an object with status and code" % (where, role)
            if "status" in spec and spec["status"] not in ("accepted", "rejected", "refused", "unknown"):
                return "%s: %s status is accepted, rejected, refused or unknown" % (where, role)
    if kind == "outcome" and "absent" in obj:
        if obj["absent"] is not True:
            return "%s: absent is true" % where
        if any(k in obj for k in ("status", "code", "duplicate")):
            return "%s: absent says there was no reply, so it takes no status, code or duplicate" % where
    if kind == "replies":
        if not (isinstance(obj["only"], list) and obj["only"] and all(x in ("accepted", "rejected", "refused", "unknown") for x in obj["only"])):
            return "%s: only is a list of accepted, rejected, refused or unknown" % where
        if "min" in obj and not _int(obj["min"], 0):
            return "%s: min is a count" % where
    if kind == "accepted_at_least" and not _int(obj["count"], 0):
        return "%s: count is a number" % where
    if kind in ("probes", "flood") and obj["kind"] not in FLOOD_KINDS:
        return "%s: kind is %s" % (where, " or ".join(FLOOD_KINDS))
    if kind == "probes":
        shares = [k for k in ("answered_at_least", "ok_at_least") if k in obj]
        if not shares:
            return "%s: give answered_at_least or ok_at_least" % where
        if not all(isinstance(obj[k], (int, float)) and not isinstance(obj[k], bool) and 0 <= obj[k] <= 1 for k in shares):
            return "%s: a share is a number from 0 to 1" % where
    if kind == "propagation" and not _int(obj["p99_ms"], 1):
        return "%s: p99_ms is a time in milliseconds" % where
    if kind == "stopped" and "reason" in obj and not (isinstance(obj["reason"], str) and obj["reason"]):
        return "%s: reason is a text that the reason of the stop contains" % where
    if kind == "counter":
        if not (isinstance(obj["name"], str) and obj["name"]):
            return "%s: name is the name of a counter" % where
        if not ("at_least" in obj or "at_most" in obj) or not all(_int(obj[k], 0) for k in ("at_least", "at_most") if k in obj):
            return "%s: give at_least or at_most, as counts" % where
    if kind == "refused_to_start" and not (isinstance(obj["code"], str) and obj["code"]):
        return "%s: code is the reason the store gives, such as damaged_log" % where
    if kind == "flood":
        given = [k for k in ("refused_at_least", "silent_at_most") if k in obj]
        if not given:
            return "%s: give refused_at_least or silent_at_most" % where
        if not all(_int(obj[k], 0) for k in given):
            return "%s: refused_at_least and silent_at_most are counts" % where
        if "silent_at_most" in obj and obj["kind"] != "dns":
            return "%s: silent_at_most is for a dns flood: it counts the queries the node read and did not answer" % where
    return None


def parse_scenario(obj) -> tuple[Scenario | None, str | None]:
    """Check a decoded JSON object and build the scenario, or say what is wrong."""
    if not isinstance(obj, dict):
        return None, "a scenario is an object"
    required, optional = {"name", "nodes", "end", "expect"}, {"params", "seed", "setup", "load", "faults", "levels", "fault_ids"}
    missing = sorted(required - set(obj))
    if missing:
        return None, "missing field %r" % missing[0]
    extra = sorted(set(obj) - required - optional)
    if extra:
        return None, "unknown field %r" % extra[0]
    if not (isinstance(obj["name"], str) and obj["name"]):
        return None, "name is a non-empty string"
    if not _int(obj["nodes"], 1, MAX_NODES):
        return None, "nodes is a number from 1 to %d" % MAX_NODES
    nodes, seed = obj["nodes"], obj.get("seed", 0)
    if not _int(seed, 0):
        return None, "seed is a non-negative integer"
    if not _int(obj["end"], 1):
        return None, "end is a time in milliseconds"
    params = obj.get("params", {})
    if not isinstance(params, dict) or any(k not in PARAMS or not _int(v, 1) for k, v in params.items()):
        return None, "params holds only %s, as positive integers" % ", ".join(PARAMS)
    levels = obj.get("levels", list(LEVELS))
    if not (isinstance(levels, list) and levels and len(set(levels)) == len(levels) and all(isinstance(x, int) and not isinstance(x, bool) and x in LEVELS for x in levels)):
        return None, "levels is a list of 2 and 3, each at most once"
    fault_ids = obj.get("fault_ids", [])
    if not (isinstance(fault_ids, list) and all(isinstance(x, str) and x in FAULT_IDS for x in fault_ids) and len(set(fault_ids)) == len(fault_ids)):
        return None, "fault_ids is a list of ids of the course library (F0 to F21), each at most once"
    setup = obj.get("setup", [])
    if not isinstance(setup, list):
        return None, "setup is a list"
    for i, action in enumerate(setup):
        error = _action(action, nodes, "setup[%d]" % i, SETUP_COMMANDS)
        if error:
            return None, error
    faults = obj.get("faults", [])
    if not isinstance(faults, list):
        return None, "faults is a list"
    for i, action in enumerate(faults):
        error = _action(action, nodes, "faults[%d]" % i)
        if error:
            return None, error
        if action["at"] > obj["end"]:
            return None, "faults[%d]: at is after the end of the scenario" % i
        if action["do"] == "slow" and 2 in levels:
            return None, "faults[%d]: a slow disk takes real time and runs only on Ray: set levels to [3]" % i
        if action["do"] == "crash_at" and action["point"] in SIM_POINTS and 3 in levels:
            return None, "faults[%d]: %s is a point of the node simulator only: set levels to [2]" % (i, action["point"])
        if action["do"] == "client_write":
            if 2 in levels:
                return None, "faults[%d]: client_write uses the failover client over HTTP, which only level 3 has: set levels to [3]" % i
            if "deadline_ms" in action and not _int(action["deadline_ms"], 1000, 60_000):
                return None, "faults[%d]: deadline_ms is from 1000 to 60000" % i
        if action["do"] == "flood":
            if 2 in levels:
                return None, "faults[%d]: a flood runs only on Ray: set levels to [3]" % i
            if action["at"] + action["duration_ms"] + action.get("probe_after_ms", 0) > obj["end"]:
                return None, "faults[%d]: the flood and its probes go on after the end of the scenario" % i
    load = obj.get("load")
    if load is not None:
        if not isinstance(load, dict):
            return None, "load is an object"
        error = _fields(load, *LOAD_FIELDS, "load")
        if error:
            return None, error
        if not (isinstance(load["writes_per_s"], (int, float)) and 0 <= load["writes_per_s"] <= 100 and isinstance(load["queries_per_s"], (int, float)) and 0 <= load["queries_per_s"] <= 1000):
            return None, "load: writes_per_s is 0 to 100 and queries_per_s 0 to 1000"
        if not (isinstance(load["names"], list) and load["names"] and all(isinstance(x, str) for x in load["names"])):
            return None, "load: names is a non-empty list of names"
        if "node" in load and not _node(load["node"], nodes):
            return None, "load: node is not a node of the scenario"
        if "watch" in load and not (isinstance(load["watch"], list) and all(isinstance(x, str) for x in load["watch"])):
            return None, "load: watch is a list of names that are only asked about"
        if "soa_only" in load and not isinstance(load["soa_only"], bool):
            return None, "load: soa_only is a boolean"
        if "until_ms" in load and not _int(load["until_ms"], 1):
            return None, "load: until_ms is the time at which the writes stop"
    expect = obj["expect"]
    if not isinstance(expect, list) or not expect:
        return None, "expect is a non-empty list of checks"
    for i, check in enumerate(expect):
        error = _check(check, nodes, obj["end"], "expect[%d]" % i)
        if error:
            return None, error
        if isinstance(check, dict) and check.get("check") in ("probes", "flood") and 2 in levels:
            return None, "expect[%d]: %s needs a flood, which runs only on Ray: set levels to [3]" % (i, check["check"])
    return Scenario(obj["name"], nodes, seed, obj["end"], dict(params), tuple(levels), tuple(setup), load, tuple(sorted(faults, key=lambda a: a["at"])), tuple(expect), tuple(fault_ids)), None
