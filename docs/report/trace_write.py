"""The run behind section 4 of the report: one signed ``put_rrset`` traced through five Go nodes, from the client to a ``dig`` on a follower.

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 docs/report/trace_write.py [DIRECTORY]

It starts five ``p18-node`` processes on 127.0.0.1 with the live harness (``adapters/livecluster.py``), the same signed keys and flags as a
deployment, creates ``example.test.``, then:

1. sends the write to a follower, which answers 421 and names the leader;
2. sends it again, with the same operation ID, to the leader, which answers 200 accepted;
3. asks the follower over DNS until it answers the new record;
4. sends the same write once more (a retry): the answer is the recorded outcome, marked duplicate;
5. asks the follower for the state of the operation (``GET /v1/ops/{id}``).

It prints one table, in milliseconds from the first request: what the client saw, every ``op`` event of the five nodes for that operation
(``appended``, ``applied``, ``replied``), and the audit records of the two nodes it spoke to. DIRECTORY (default: a temporary one) keeps the
data, the events and the audit files of the run.
"""
import json
import os
import sys
import tempfile
import time

from p18.adapters import deploy
from p18.adapters.livecluster import ProcessCluster

OP_ID = "trace-www"
OP = {"kind": "put_rrset", "zone": "example.test.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}
SOA = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}


def main(directory: str) -> int:
    data, events = os.path.join(directory, "data"), os.path.join(directory, "events")
    cluster = ProcessCluster(size=5, cluster="p18", data_dir=data, events_dir=events, node_command="native/bin/p18-node").start()
    rows = []

    def client(what, node, answer):
        rows.append((time.time() * 1000, "client", node, "%s: %d %s" % (what, answer.status, json.dumps(answer.body, sort_keys=True))))

    try:
        leader = cluster.wait_for_leader(20)
        if leader is None or not cluster.wait_until(cluster.all_fresh, 15):
            print("the group did not settle", file=sys.stderr)
            return 1
        answer, error = cluster.client(leader).submit("trace-zone", {"kind": "create_zone", "zone": "example.test.", "ttl": 300, "ns": ["ns1"], "soa": SOA})
        if answer is None or answer.status != 200:
            print("the zone was not created: %s" % (error or answer.body), file=sys.stderr)
            return 1
        time.sleep(1.0)  # every node applies the zone before the write is traced
        follower = sorted(node for node in cluster.ids if node != leader)[0]
        start = time.time() * 1000
        rows.append((start, "client", follower, "POST /v1/ops %s, signed" % OP_ID))
        client("answer", follower, cluster.client(follower).submit(OP_ID, OP)[0])
        rows.append((time.time() * 1000, "client", leader, "POST /v1/ops %s again, same ID" % OP_ID))
        client("answer", leader, cluster.client(leader).submit(OP_ID, OP)[0])
        for _ in range(500):
            reply = deploy.dig(cluster.dns_port(follower), "www.example.test.", timeout=1)
            if reply.header.rcode == 0 and reply.answers:
                address = ".".join(str(b) for b in reply.answers[0].rdata.address)
                rows.append((time.time() * 1000, "client", follower, "dig www.example.test. A: NOERROR aa=%s %s" % (reply.header.aa, address)))
                break
            time.sleep(0.002)
        client("retry", leader, cluster.client(leader).submit(OP_ID, OP)[0])
        client("GET /v1/ops/%s" % OP_ID, follower, cluster.client(follower).call("GET", "/v1/ops/" + OP_ID)[0])
    finally:
        cluster.shutdown()
    for name in sorted(os.listdir(events)):
        with open(os.path.join(events, name), encoding="utf-8") as handle:
            for line in handle:
                event = json.loads(line)
                if event.get("event") == "op" and event.get("op_id") == OP_ID:
                    rest = {k: v for k, v in event.items() if k not in ("event", "node", "op_id", "stage", "t")}
                    rows.append((event["t"], "event", event["node"], "%s %s" % (event["stage"], json.dumps(rest, sort_keys=True))))
    for node in (follower, leader):
        with open(os.path.join(data, node, "store", "audit.log"), encoding="utf-8") as handle:
            for line in handle:
                record = json.loads(line)
                if (record["request"] or {}).get("id") == OP_ID or record["request"]["path"].endswith(OP_ID):
                    rows.append((record["time_ms"], "audit", node, "seq %d %s %s -> %d %s %s" % (record["seq"], record["request"]["method"],
                                 record["request"]["path"], record["status"], record["outcome"], record["code"])))
    print("leader %s, follower %s, directory %s" % (leader, follower, directory))
    print("| ms | source | node | what |\n|---:|--------|------|------|")
    for at, source, node, what in sorted(rows, key=lambda row: row[0]):
        print("| %.1f | %s | %s | %s |" % (at - start, source, node, what.replace("|", "\\|")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(prefix="p18-trace-")))
