"""Asking a node a DNS question and reading the answer the way a test needs it, on the simulator and on Ray alike."""
from __future__ import annotations

from p18.core.codec import CLASS_IN, ROOT, Header, Message, Question, Raw, ResourceRecord, TYPE_SOA, decode_message, encode_message
from p18.core.names import parse_name

OPT = 41
EDE_OPTION = 15


def question_wire(name: str, qtype: int, edns: bool = True) -> bytes:
    """The bytes of a query for ``name``, with an OPT record so that the answer may carry an extended error."""
    qname, error = parse_name(name)
    assert error is None, error
    extra = (ResourceRecord(ROOT, OPT, 1232, 0, Raw(b"")),) if edns else ()
    wire, error = encode_message(Message(Header(id=1), (Question(qname, qtype, CLASS_IN),), additional=extra))
    assert error is None, error
    return wire


def read_answer(reply: bytes) -> dict:
    """``rcode``, ``aa``, the extended error code (or None), the answer records and the serial of an SOA answer (or None)."""
    message, _ = decode_message(reply)
    ede = None
    for record in message.additional:
        if record.rtype == OPT:
            data, pos = record.rdata.data, 0
            while pos + 4 <= len(data):
                code, size = int.from_bytes(data[pos:pos + 2], "big"), int.from_bytes(data[pos + 2:pos + 4], "big")
                if code == EDE_OPTION:
                    ede = int.from_bytes(data[pos + 4:pos + 6], "big")
                pos += 4 + size
    serial = next((r.rdata.serial for r in message.answers if r.rtype == TYPE_SOA), None)
    return {"rcode": message.header.rcode, "aa": message.header.aa, "ede": ede, "answers": message.answers, "serial": serial}
