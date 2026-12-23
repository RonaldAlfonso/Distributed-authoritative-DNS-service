"""Builds tests/golden/core-cases.jsonl.gz: what the Python core does with many seeded inputs, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_core_cases.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_core_cases.py --check  # fail if it is out of date

It covers the modules the replicated state machine is made of: names.py, codec.py, dnscanon.py, zone.py, zonehash.py, ops.py, dedup.py
and state.py. The inputs are seeded: random values of every kind, most of them then damaged on purpose, so that the refusals are
compared as well as the values. Each line is one case:

- ``name``: a text; what ``parse_name`` gives (the name written back and its labels) or its error.
- ``wire``: a DNS message as hexadecimal (the golden queries and answers, random messages, and damaged copies of them); what
  ``decode_message`` gives, and the message encoded again with and without compression ("same" when that gives the input bytes).
- ``rdata``: a type and bytes; what ``decode_rdata`` gives and the canonical form of the value.
- ``op``: a JSON object; what ``ops.from_json`` gives (the normalized operation and its digest) or its error.
- ``state``: a run of log entries, as the bytes Raft carries (as text; null for a no-op), applied one by one to a new state. The outcome of each, the zone digests
  after each, and the snapshot body at the end (its SHA-256 and length).
- ``snapshot``: a snapshot body (``text``, or ``hex`` when it is not UTF-8), often damaged; whether ``ReplicatedState.from_snapshot`` takes it, and what it says when it does not.

An implementation must give the same result for every case. The Go test is native/internal/state/cases_test.go.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import pathlib
import random
import sys

from p18.core import canonical, ops, state
from p18.core.codec import (AAAA, MX, SOA, TXT, A, Header, Message, NameData, Question, Raw, ResourceRecord, TYPE_A, TYPE_AAAA,
                            TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_PTR, TYPE_SOA, TYPE_TXT, decode_message, decode_rdata, encode_message,
                            encode_rdata)
from p18.core.dnscanon import canonical_rdata
from p18.core.names import make_name, parse_name

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "core-cases.jsonl.gz"


# --- how values are written down ------------------------------------------------------------------


def name_json(name):
    return [label.hex() for label in name.labels]


def rdata_json(rd):
    kind = type(rd).__name__
    if isinstance(rd, (A, AAAA)):
        return [kind, rd.address.hex()]
    if isinstance(rd, NameData):
        return [kind, name_json(rd.name)]
    if isinstance(rd, MX):
        return [kind, rd.preference, name_json(rd.exchange)]
    if isinstance(rd, SOA):
        return [kind, name_json(rd.mname), name_json(rd.rname), rd.serial, rd.refresh, rd.retry, rd.expire, rd.minimum]
    if isinstance(rd, TXT):
        return [kind, [s.hex() for s in rd.strings]]
    return [kind, rd.data.hex()]


def message_json(m):
    h = m.header
    records = lambda section: [[name_json(r.name), r.rtype, r.rclass, r.ttl, rdata_json(r.rdata)] for r in section]
    return {"h": [h.id, h.qr, h.opcode, h.aa, h.tc, h.rd, h.ra, h.z, h.rcode], "q": [[name_json(q.name), q.qtype, q.qclass] for q in m.questions],
            "an": records(m.answers), "ns": records(m.authority), "ar": records(m.additional)}


def result(value, error):
    return {"error": error} if error is not None else {"ok": value}


# --- random values --------------------------------------------------------------------------------

LETTERS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"


def random_label(rng):
    roll = rng.random()
    if roll < 0.6:
        return "".join(rng.choice(LETTERS) for _ in range(rng.randint(1, 10))).encode()
    if roll < 0.75:
        return bytes(rng.randrange(256) for _ in range(rng.randint(1, 12)))
    if roll < 0.85:
        return b"*"
    return bytes(rng.choice(b"aZ.\\;()\"@$ ") for _ in range(rng.randint(1, 63 if rng.random() < 0.3 else 8)))


def random_name(rng, under=None, depth=None):
    labels = [random_label(rng) for _ in range(rng.randint(0, 3) if depth is None else depth)]
    if under is not None:
        labels += list(under.labels)
    while sum(len(label) + 1 for label in labels) + 1 > 255:
        labels.pop(0)
    return make_name(labels)[0]


def random_rdata(rng, rtype, zone=None):
    pick = lambda: random_name(rng, zone if zone is not None and rng.random() < 0.5 else None)
    if rtype == TYPE_A:
        return A(bytes(rng.randrange(256) for _ in range(4)))
    if rtype == TYPE_AAAA:
        return AAAA(bytes(rng.randrange(256) for _ in range(16)))
    if rtype in (TYPE_NS, TYPE_CNAME, TYPE_PTR):
        return NameData(pick())
    if rtype == TYPE_MX:
        return MX(rng.randrange(65536), pick())
    if rtype == TYPE_SOA:
        return SOA(pick(), pick(), *(rng.randrange(1 << 32) for _ in range(5)))
    if rtype == TYPE_TXT:
        big = rng.random() < 0.05
        return TXT(tuple(bytes(rng.randrange(256) for _ in range(255 if big else rng.randint(0, 20))) for _ in range(rng.randint(1, 3))))
    return Raw(bytes(rng.randrange(256) for _ in range(rng.randint(0, 10))))


TYPES = [TYPE_A, TYPE_NS, TYPE_CNAME, TYPE_SOA, TYPE_PTR, TYPE_MX, TYPE_TXT, TYPE_AAAA, 99, 255]


def random_message(rng):
    def record():
        rtype = rng.choice(TYPES)
        rdata = random_rdata(rng, rtype)
        if isinstance(rdata, TXT):
            rdata = TXT(tuple(text[:12] for text in rdata.strings))  # short: random octets do not compress
        return ResourceRecord(random_name(rng), rtype, rng.choice((1, 1, 3, 255)), rng.randrange(1 << 32), rdata)
    header = Header(rng.randrange(65536), rng.random() < 0.5, rng.randrange(16), rng.random() < 0.5, rng.random() < 0.2, rng.random() < 0.5,
                    rng.random() < 0.5, rng.randrange(8), rng.randrange(16))
    questions = tuple(Question(random_name(rng), rng.choice(TYPES), 1) for _ in range(rng.randint(0, 2)))
    return Message(header, questions, *(tuple(record() for _ in range(rng.randint(0, 3))) for _ in range(3)))


def damage(rng, data: bytes) -> bytes:
    data = bytearray(data)
    roll = rng.random()
    if roll < 0.3 and data:
        del data[rng.randrange(len(data)):]
    elif roll < 0.6 and data:
        for _ in range(rng.randint(1, 3)):
            data[rng.randrange(len(data))] = rng.randrange(256)
    elif roll < 0.8 and len(data) > 13:
        at = rng.randrange(12, len(data) - 1)
        data[at:at + 2] = bytes([0xC0 | rng.randrange(64), rng.randrange(256)])
    else:
        data += bytes(rng.randrange(256) for _ in range(rng.randint(1, 8)))
    return bytes(data)


# --- the cases ------------------------------------------------------------------------------------

NAME_TEXTS = [".", "", "a", "a.", "A.b.C.", "..", "a..b", "\\", "a\\", "\\.", "\\065", "\\256", "\\25", "\\2a", "x\\\\y.", "é.test.",
              "a" * 63 + ".b", "a" * 64 + ".b", ".".join(["abcdefg"] * 31), ".".join(["abcdefg"] * 32), "\\000.\\255.", "@.$.;", "\\(\\)."]


def name_cases(rng):
    texts = list(NAME_TEXTS)
    alphabet = "aB.\\0123456789é*-"
    for _ in range(1500):
        texts.append("".join(rng.choice(alphabet) for _ in range(rng.randint(0, 20))))
    for _ in range(300):
        name = random_name(rng)
        if name is not None:
            texts.append(name.to_text())
    for text in texts:
        name, error = parse_name(text)
        yield {"op": "name", "text": text, **result(None if error else [name.to_text(), name_json(name)], error)}


def golden_wire():
    with open(HERE / "vectors.json", encoding="utf-8") as handle:
        for vector in json.load(handle)["vectors"]:
            yield bytes.fromhex(vector["query"])
            if vector["response"] is not None:
                yield bytes.fromhex(vector["response"])


def wire_case(data: bytes):
    message, error = decode_message(data)
    case = {"op": "wire", "hex": data.hex()}
    if error is not None:
        return {**case, "error": error}
    compressed, cerr = encode_message(message, True)
    plain, perr = encode_message(message, False)
    again = lambda out, error: result("same" if out == data else out and out.hex(), error)  # "same": the input bytes
    return {**case, "ok": message_json(message), "compressed": again(compressed, cerr), "plain": again(plain, perr)}


def wire_cases(rng):
    sources = list(golden_wire())
    for _ in range(700):
        data, error = encode_message(random_message(rng), rng.random() < 0.8)
        if error is None:
            sources.append(data)
    for data in list(sources):
        yield wire_case(data)
    for _ in range(3000):
        yield wire_case(damage(rng, rng.choice(sources)))
    for _ in range(300):
        yield wire_case(bytes(rng.randrange(256) for _ in range(rng.randint(0, 40))))


def rdata_cases(rng):
    for _ in range(3000):
        rtype = rng.choice(TYPES)
        data, error = encode_rdata(rtype, random_rdata(rng, rtype))
        if error is not None:
            continue
        if rng.random() < 0.5:
            data = damage(rng, b"\0" * 12 + data)[12:]
        value, error = decode_rdata(rtype, data)
        out = {"op": "rdata", "type": rtype, "hex": data.hex()}
        if error is not None:
            yield {**out, "error": error}
        else:
            canon = canonical_rdata(rtype, value).hex() if rtype in (TYPE_A, TYPE_NS, TYPE_CNAME, TYPE_SOA, TYPE_MX, TYPE_TXT, TYPE_AAAA) else None
            yield {**out, "ok": rdata_json(value), "canonical": canon}


ZONES = ["example.test.", "Example.TEST.", "other.test.", "sub.example.test.", "big.test."]
SUPPORTED = [TYPE_A, TYPE_NS, TYPE_CNAME, TYPE_SOA, TYPE_MX, TYPE_TXT, TYPE_AAAA]


def random_item(rng, apex):
    owner = apex if rng.random() < 0.3 else random_name(rng, apex, rng.randint(1, 2)) or apex
    if rng.random() < 0.05:
        owner = random_name(rng) or apex  # outside the zone
    rtype = rng.choice(SUPPORTED + [TYPE_PTR] if rng.random() < 0.05 else SUPPORTED)
    if rng.random() < 0.3:
        return {"kind": "delete_rrset", "name": owner.to_text(), "type": rtype}
    count = 1 if rtype in (TYPE_CNAME, TYPE_SOA) and rng.random() < 0.9 else rng.randint(1, 4)
    if rng.random() < 0.02:
        count = 64
    values = [random_rdata(rng, rtype, apex) for _ in range(count)]
    if rng.random() < 0.2 and values:
        values.append(values[0])  # a repeated value
    texts = []
    for value in values:
        data, error = encode_rdata(rtype, value)
        texts.append(data.hex() if error is None else "00")
    ttl = rng.choice([0, 60, 300, 3600, 2**31 - 1, 2**31, -1]) if rng.random() < 0.2 else rng.randint(0, 86400)
    return {"kind": "put_rrset", "name": owner.to_text(), "type": rtype, "ttl": ttl, "rdata": texts}


def random_op(rng):
    apex_text = rng.choice(ZONES)
    apex = parse_name(apex_text)[0]
    roll = rng.random()
    if roll < 0.15:
        soa = SOA(random_name(rng, apex, 1), random_name(rng, apex, 1), *(rng.randrange(1 << 32) for _ in range(5)))
        ns = [random_name(rng, apex if rng.random() < 0.5 else None, 1).to_text() for _ in range(rng.randint(0 if rng.random() < 0.05 else 1, 3))]
        return {"kind": "create_zone", "zone": apex_text, "soa": encode_rdata(TYPE_SOA, soa)[0].hex(), "soa_ttl": rng.randint(0, 86400),
                "ns": ns + ns[:1] if rng.random() < 0.2 else ns, "ns_ttl": rng.randint(0, 86400)}
    if roll < 0.2:
        out = {"kind": "delete_zone", "zone": apex_text}
    elif roll < 0.55:
        out = {**random_item(rng, apex), "zone": apex_text}
    else:
        items = [random_item(rng, apex) for _ in range(rng.randint(0 if rng.random() < 0.03 else 1, 5))]
        if rng.random() < 0.01:
            items = items * 30
        out = {"kind": "batch", "zone": apex_text, "items": items}
    if rng.random() < 0.3:
        out["if_version"] = rng.choice([0, 1, 2, 3, rng.randint(0, 40)])
    return out


def mutate_json(rng, value):
    """Damage a JSON value: drop or add a key, change a type, a case or a number."""
    if isinstance(value, dict) and value:
        roll = rng.random()
        key = rng.choice(sorted(value))
        out = dict(value)
        if roll < 0.25:
            del out[key]
        elif roll < 0.4:
            out[rng.choice(["extra", "zone", "if_version", "kind", "ttl", "rdata"])] = rng.choice([None, True, 1, "x", [], {}])
        else:
            out[key] = mutate_json(rng, value[key])
        return out
    if isinstance(value, list) and value:
        out = list(value)
        roll = rng.random()
        if roll < 0.3:
            del out[rng.randrange(len(out))]
        else:
            at = rng.randrange(len(out))
            out[at] = mutate_json(rng, out[at])
        return out
    if isinstance(value, str):
        roll = rng.random()
        if roll < 0.3:
            return value.upper()
        if roll < 0.5:
            return value[:-1]
        if roll < 0.6:
            return value + "é"
        return rng.choice([None, 7, True, [value], {"k": value}, "", "put_rrset", "batch", "\\999."])
    if isinstance(value, bool) or value is None:
        return rng.choice([1, "true", None, False])
    if isinstance(value, int):
        return rng.choice([value + 1, -value - 1, 0, 2**63 - 1, str(value), None, True, 70000])
    return value


def op_case(obj):
    op, error = ops.from_json(obj)
    case = {"op": "op", "json": canonical.encode_json(obj)[0].decode("utf-8")}
    if error is not None:
        return {**case, "error": error}
    return {**case, "ok": ops.encode(op).decode("utf-8"), "digest": ops.digest(op)}


def op_cases(rng):
    for _ in range(3000):
        obj = random_op(rng)
        for _ in range(rng.choice([0, 0, 1, 2, 3])):
            obj = mutate_json(rng, obj)
        if canonical.encode_json(obj)[1] is None:
            yield op_case(obj)


def outcome_json(outcome):
    if outcome is None:
        return None
    return [outcome.accepted, outcome.code, outcome.version, outcome.index, outcome.detail, outcome.duplicate]


class Run:
    """The inputs of one run of the state machine: operations on zones that mostly exist, on a few owner names each, so that
    replacements, conflicts, retries, changes that change nothing and the right and wrong versions all happen."""

    def __init__(self, rng, st):
        self.rng, self.st, self.ids, self.puts = rng, st, [], []
        self.owners = {apex: [random_name(rng, parse_name(apex)[0], rng.randint(1, 2)) or parse_name(apex)[0] for _ in range(4)] for apex in ZONES}

    def item(self, apex_text):
        rng, apex = self.rng, parse_name(apex_text)[0]
        if rng.random() < 0.15 and self.puts:
            return dict(rng.choice(self.puts))  # the same values again: no change, unless something moved since
        item = random_item(rng, apex)
        if rng.random() < 0.7:
            owners = self.owners.setdefault(apex_text, [random_name(rng, apex, 1) or apex for _ in range(4)])  # a zone a damaged operation created
            item["name"] = (apex if rng.random() < 0.25 else rng.choice(owners)).to_text()
        if item["kind"] == "put_rrset" and rng.random() < 0.5:
            item["ttl"] = rng.randint(0, 86400)
        if item["kind"] == "put_rrset":
            self.puts.append(item)
        return item

    def op(self):
        rng = self.rng
        held = [apex.to_text() for apex in self.st.zones()]
        if not held or rng.random() < 0.12:
            return random_op(rng)  # create zones, or ask for one that is not there
        apex_text = rng.choice(held)
        roll = rng.random()
        if roll < 0.04:
            out = {"kind": "delete_zone", "zone": apex_text}
        elif roll < 0.6:
            out = {**self.item(apex_text), "zone": apex_text}
        else:
            out = {"kind": "batch", "zone": apex_text, "items": [self.item(apex_text) for _ in range(rng.randint(1, 4))]}
        if rng.random() < 0.3:
            current = self.st.zones()[parse_name(apex_text)[0]].version
            out["if_version"] = current if rng.random() < 0.6 else rng.randint(0, current + 2)
        return out

    def command(self):
        rng = self.rng
        roll = rng.random()
        if roll < 0.04:
            return None  # a no-op
        if roll < 0.07:
            return rng.choice([b"", b"{}", b"not json", b'{"at":1,"id":"a","op":{},"p":"x"}', b'{"at":-1,"id":"a","op":{"kind":"delete_zone","zone":"a."},"p":"x"}'])
        if self.ids and rng.random() < 0.15:
            op_id, principal, obj = rng.choice(self.ids)  # a retry, or the same ID with other content
            if rng.random() < 0.3:
                obj = self.op()
            if rng.random() < 0.15:
                principal = "someone-else"
        else:
            op_id, principal, obj = "op-%d" % rng.randrange(10**6), rng.choice(["admin", "ops", "\u00e9" * 3]), self.op()
            if rng.random() < 0.05:
                obj = mutate_json(rng, obj)
            self.ids.append((op_id, principal, obj))
        data, error = canonical.encode_json({"id": op_id, "p": principal, "at": rng.randrange(10**13), "op": obj})
        return data if error is None else b"{}"


def state_cases(rng, snapshots):
    for run in range(40):
        cap = rng.choice([5, 50, 100_000])
        st = state.ReplicatedState(cap=cap, max_zones=rng.choice([2, 64]))
        inputs = Run(rng, st)
        entries, outcomes, digests = [], [], []
        for index in range(1, rng.randint(40, 160)):
            data = inputs.command()
            entries.append(None if data is None else data.decode("utf-8"))
            outcomes.append(outcome_json(st.apply(index, 0, state.command_from_bytes(data))))
            digests.append(st.digests())
        body = st.snapshot_body()
        snapshots.append(body)
        yield {"op": "state", "cap": cap, "max_zones": st._max_zones, "entries": entries, "outcomes": outcomes, "digests": digests,
               "dedup": st.dedup_size(), "snapshot_sha256": hashlib.sha256(body).hexdigest(), "snapshot_length": len(body)}


def as_text(data: bytes) -> dict:
    """Bytes that are UTF-8 as text, which is smaller and compresses better; any other as hexadecimal."""
    try:
        return {"text": data.decode("utf-8")}
    except UnicodeDecodeError:
        return {"hex": data.hex()}


def snapshot_cases(rng, bodies):
    for body in bodies:
        yield {"op": "snapshot", **as_text(body), "ok": hashlib.sha256(body).hexdigest()}
        for _ in range(12):
            obj = canonical.decode_json(body)[0]
            for _ in range(rng.randint(1, 3)):
                obj = mutate_json(rng, obj)
            data, error = canonical.encode_json(obj)
            if error is not None:
                continue
            if rng.random() < 0.1:
                data = damage(rng, data)
            restored, error = state.ReplicatedState.from_snapshot(data, cap=100_000, max_zones=64)
            case = {"op": "snapshot", **as_text(data)}
            yield {**case, "error": error} if error is not None else {**case, "ok": hashlib.sha256(restored.snapshot_body()).hexdigest()}


def targeted_snapshots(bodies):
    """One damaged copy for each rule of ``from_snapshot``, made on purpose: random damage rarely hits a single field."""
    body = next(b for b in bodies if len(canonical.decode_json(b)[0]["zones"]) >= 2 and canonical.decode_json(b)[0]["dedup"])
    base = canonical.decode_json(body)[0]
    last = base["last_applied"]

    def changed(edit):
        obj = json.loads(json.dumps(base))
        edit(obj)
        return obj

    def zone0(obj):
        return obj["zones"][0]

    def first_set(obj):
        return zone0(obj)["rrsets"][0]

    edits = [
        lambda o: zone0(o).__setitem__("version", 0),
        lambda o: zone0(o).__setitem__("version", last + 1),
        lambda o: zone0(o).__setitem__("version", True),
        lambda o: zone0(o).__setitem__("hash", "00" * 32),
        lambda o: zone0(o).__setitem__("zone", "not.the.apex."),
        lambda o: o["zones"].append(o["zones"][0]),
        lambda o: o.__setitem__("last_applied", -1),
        lambda o: o.__setitem__("last_applied", 0),
        lambda o: o.__setitem__("version", 1),
        lambda o: o["dedup"][0].__setitem__("index", 0),
        lambda o: o["dedup"][0].__setitem__("index", last + 1),
        lambda o: o["dedup"][0].__setitem__("digest", "AB" * 32),
        lambda o: o["dedup"][0].__setitem__("digest", "ab" * 31),
        lambda o: o["dedup"][0].__setitem__("version", -1),
        lambda o: o["dedup"][0].__setitem__("version", None),
        lambda o: o["dedup"][0].__setitem__("p", ""),
        lambda o: o["dedup"][0].__setitem__("p", "x" * 257),
        lambda o: o["dedup"][0].__setitem__("p", "\u00e9" * 256),
        lambda o: o["dedup"][0].__setitem__("id", "a b"),
        lambda o: o["dedup"][0].__setitem__("accepted", 1),
        lambda o: o["dedup"].append(o["dedup"][0]),
        lambda o: first_set(o).__setitem__("rdata", first_set(o)["rdata"] * 2),
        lambda o: first_set(o).__setitem__("rdata", []),
        lambda o: first_set(o).__setitem__("ttl", 2**31),
        lambda o: first_set(o).__setitem__("ttl", True),
        lambda o: first_set(o).__setitem__("type", 99),
        lambda o: first_set(o).__setitem__("type", 70000),
        lambda o: zone0(o)["rrsets"].append({"name": zone0(o)["zone"], "type": 16, "ttl": 1,
                                             "rdata": ["01%02x" % i for i in range(65)]}),
        lambda o: zone0(o)["rrsets"].append(zone0(o)["rrsets"][0]),
    ]
    for edit in edits:
        data = canonical.encode_json(changed(edit))[0]
        restored, error = state.ReplicatedState.from_snapshot(data, cap=100_000, max_zones=64)
        case = {"op": "snapshot", **as_text(data)}
        yield {**case, "error": error} if error is not None else {**case, "ok": hashlib.sha256(restored.snapshot_body()).hexdigest()}


def build() -> str:
    rng = random.Random(18)
    lines, bodies = [], []
    for producer in (name_cases(rng), wire_cases(rng), rdata_cases(rng), op_cases(rng), state_cases(rng, bodies)):
        lines.extend(json.dumps(case, sort_keys=True, ensure_ascii=False) for case in producer)
    lines.extend(json.dumps(case, sort_keys=True, ensure_ascii=False) for case in snapshot_cases(rng, bodies))
    lines.extend(json.dumps(case, sort_keys=True, ensure_ascii=False) for case in targeted_snapshots(bodies))
    return "\n".join(lines) + "\n"


def main(argv) -> int:
    text = build()
    if "--check" in argv:
        # The text is compared, not the compressed bytes: zlib of another version compresses the same text to other bytes.
        held = gzip.decompress(TARGET.read_bytes()).decode("utf-8") if TARGET.exists() else ""
        if held != text:
            mine, theirs = held.splitlines(), text.splitlines()
            line = next((i for i, (a, b) in enumerate(zip(mine, theirs)) if a != b), min(len(mine), len(theirs)))
            print("%s is out of date at line %d: run tests/golden/build_core_cases.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d cases" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
