"""The state of the group of nodes, as the console sees it.

Two sources feed it. What the command that started the group prints (``ray_demo``): the table with the ports of each node, which is how the nodes
come to exist on the diagram, and the line that says they are up. And a poll of every node, once a second, through its administrative endpoint (the
same ``GET /v1/status`` that ``admin_client status`` reads): the role, the term, the regime, the index applied. Nothing is invented: a node that
does not answer is *down* on the screen.

An index that grows on a follower is a replication event: the console records it so that the page can draw the entry going from the leader to it.
"""
from __future__ import annotations

import re
import threading
import time
from collections import deque

STOPPED, STARTING, UP, STOPPING, FAILED = "stopped", "starting", "up", "stopping", "failed"

_NODE_LINE = re.compile(r"^(n\d+)\s+(\S+):(\d+)\s+(\S+):(\d+)\s*$")
_UP_LINE = "The nodes are up"
MAX_EVENTS = 60
MAX_RECORDS = 200


_NAMES_AN_ERROR = re.compile(r"\b[\w.]*(?:Error|Exception)\b")


def failure_reason(lines) -> str:
    """The line of the output of a command that says why it failed: the last one that names an error or an exception (the end of the output of a
    program that fails is often the frames of a traceback, which say nothing), or else the last that is not empty."""
    shown = [str(line).strip() for line in lines]
    for text in reversed(shown):
        if text and (_NAMES_AN_ERROR.search(text) or text.lower().startswith("error")):
            return text[:200]
    for text in reversed(shown):
        if text:
            return text[:200]
    return ""


def node_order(node_id: str) -> int:
    digits = re.sub(r"\D", "", node_id)
    return int(digits) if digits else 0


class Group:
    def __init__(self, fetch_status=None, fetch_zones=None, fetch_zone=None, clock=time.time):
        """``fetch_status(admin_port)`` returns the status of a node as a dict, or None; ``fetch_zones(admin_port)`` the list of zones of the node
        (``[{"zone", "version", "hash"}]``) or None, and ``fetch_zone(admin_port, name)`` the body of a zone or None."""
        self._fetch_status = fetch_status or (lambda port: None)
        self._fetch_zones = fetch_zones or (lambda port: None)
        self._fetch_zone = fetch_zone or (lambda port, name: None)
        self._clock = clock
        self._lock = threading.Lock()
        self.state = STOPPED
        self.expected = 0
        self.nodes: dict = {}
        self.events: deque = deque(maxlen=MAX_EVENTS)
        self._seq = 0
        self.zones: dict = {}  # name -> {"version", "hash", "records"}
        self.note = ""
        self.note_key = ""  # "failed" or "ended": the page says it in its language and appends ``note`` (what the command printed)

    # --- what the command prints ---------------------------------------------------------------------------------------------------------------

    def begin(self, expected: int) -> None:
        with self._lock:
            self.state, self.expected, self.note, self.note_key = STARTING, expected, "", ""
            self.nodes, self.zones = {}, {}
            self.events.clear()

    def feed(self, line: str) -> None:
        found = _NODE_LINE.match(line.strip())
        with self._lock:
            if found and self.state in (STARTING, UP):
                node_id = found.group(1)
                self.nodes.setdefault(node_id, {"id": node_id, "dns": int(found.group(3)), "admin": int(found.group(5)), "up": False, "status": None,
                                                "seen": None, "applied": None})
            elif line.startswith(_UP_LINE) and self.state == STARTING:
                self.state = UP

    def stopping(self) -> None:
        with self._lock:
            if self.state in (STARTING, UP):
                self.state = STOPPING

    def ended(self, ok: bool, interrupted: bool, last_line: str = "") -> None:
        with self._lock:
            if interrupted or self.state == STOPPING:
                self.state, self.note, self.note_key = STOPPED, "", ""
            elif ok:
                self.state, self.note, self.note_key = STOPPED, "the command ended", "ended"
            else:
                self.state, self.note, self.note_key = FAILED, last_line[:200], "failed"
            self.nodes, self.zones = {}, {}
            self.events.clear()

    # --- the poll ------------------------------------------------------------------------------------------------------------------------------

    def poll_once(self) -> None:
        with self._lock:
            targets = [(n["id"], n["admin"]) for n in self.nodes.values()]
            polling = self.state in (STARTING, UP)
        if not polling:
            return
        answers = {}
        threads = []

        def ask(node_id, port):
            answers[node_id] = self._fetch_status(port)

        for node_id, port in targets:
            thread = threading.Thread(target=ask, args=(node_id, port), daemon=True)
            thread.start()
            threads.append(thread)
        for thread in threads:
            thread.join(5)
        now = self._clock()
        with self._lock:
            leader = next((i for i, s in answers.items() if s and s.get("role") == "leader"), None)
            for node_id, status in answers.items():
                node = self.nodes.get(node_id)
                if node is None:
                    continue
                node["up"] = status is not None
                node["status"] = status
                if status is None:
                    continue
                node["seen"] = now
                applied = status.get("last_applied")
                before = node["applied"]
                node["applied"] = applied
                if before is not None and isinstance(applied, int) and applied > before and leader and node_id != leader:
                    self._seq += 1
                    self.events.append({"seq": self._seq, "t": now, "kind": "applied", "from": leader, "to": node_id, "index": applied})
        self._poll_zones(leader)

    def _poll_zones(self, leader) -> None:
        with self._lock:
            node = self.nodes.get(leader) if leader else None
            port = node["admin"] if node else None
        if port is None:
            return
        listed = self._fetch_zones(port)
        if listed is None:
            return
        names = {z["zone"] for z in listed}
        for entry in listed:
            with self._lock:
                known = self.zones.get(entry["zone"])
            if known is None or known["version"] != entry["version"]:
                body = self._fetch_zone(port, entry["zone"])
                if body is not None:
                    records = body.get("records") or []
                    with self._lock:
                        self.zones[entry["zone"]] = {"version": entry["version"], "hash": entry["hash"], "records": records[:MAX_RECORDS],
                                                     "total": len(records)}
        with self._lock:
            for gone in [z for z in self.zones if z not in names]:
                del self.zones[gone]

    # --- what the page gets --------------------------------------------------------------------------------------------------------------------

    def leader(self):
        with self._lock:
            return next((n["id"] for n in sorted(self.nodes.values(), key=lambda n: node_order(n["id"]))
                         if n["up"] and n["status"] and n["status"].get("role") == "leader"), None)

    def ports(self, node_ids=None) -> list:
        with self._lock:
            chosen = [n for n in self.nodes.values() if node_ids is None or n["id"] in node_ids]
            return [(n["id"], n["dns"], n["admin"]) for n in sorted(chosen, key=lambda n: node_order(n["id"]))]

    def snapshot(self) -> dict:
        with self._lock:
            nodes = []
            leader = None
            for node in sorted(self.nodes.values(), key=lambda n: node_order(n["id"])):
                s = node["status"] or {}
                if node["up"] and s.get("role") == "leader" and leader is None:
                    leader = node["id"]
                nodes.append({"id": node["id"], "dns": node["dns"], "admin": node["admin"], "up": node["up"], "seen": node["seen"] is not None, "role": s.get("role"),
                              "term": s.get("term"), "leader": s.get("leader"), "regime": s.get("regime"), "joining": s.get("joining"),
                              "commit_index": s.get("commit_index"), "last_applied": s.get("last_applied"), "last_index": s.get("last_index"),
                              "replication": s.get("replication") or {}, "recovery_ms": s.get("recovery_ms"), "divergent": s.get("divergent") or []})
            zones = [{"zone": name, "version": z["version"], "hash": z["hash"], "records": z["records"], "total": z["total"]}
                     for name, z in sorted(self.zones.items())]
            return {"state": self.state, "expected": self.expected, "note": self.note, "note_key": self.note_key, "leader": leader, "nodes": nodes, "zones": zones,
                    "events": list(self.events)}


class Observer(threading.Thread):
    """Polls the group once a second until it is told to stop."""

    def __init__(self, group: Group, period: float = 1.0):
        super().__init__(name="observer", daemon=True)
        self._group, self._period, self._halt = group, period, threading.Event()

    def run(self) -> None:
        while not self._halt.wait(self._period):
            try:
                self._group.poll_once()
            except Exception:  # a poll that fails is one poll lost
                pass

    def stop(self) -> None:
        self._halt.set()
