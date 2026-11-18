"""Canonical JSON (DS-03 section 5.1): one value, one sequence of bytes.

Every JSON document that is stored, hashed or compared goes through this module, so that a
record CRC, a snapshot hash or an operation digest computed on two nodes, or in Python and
in Go, agrees. The form is specified byte by byte in DS-03 5.1 and fixed by the golden
vectors of tests/test_canonical.py.

`json.dumps` with these options already writes the form; what this module adds is the
refusal of everything the form does not allow (floating-point numbers, integers outside 64
bits, binary values, unpaired surrogates, keys that are not strings), and a reader that
refuses valid JSON written in any other form.
"""
import json
import re
from typing import Optional, Tuple

INT_MIN = -2 ** 63
INT_MAX = 2 ** 63 - 1
MAX_DEPTH = 64  # nesting deeper than this is refused, so that no input can exhaust the stack

_SURROGATE = re.compile("[\ud800-\udfff]")


def encode_json(value: object) -> Tuple[Optional[bytes], Optional[str]]:
    error = _check(value, "$")
    if error is not None:
        return None, error
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), None


def decode_json(data: bytes) -> Tuple[Optional[object], Optional[str]]:
    """Read canonical JSON. Valid JSON in any other form is an error too."""
    try:
        value = json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError) as exc:  # what decoding and parsing raise, turned into a value (P7)
        return None, "not JSON: %s" % exc
    encoded, error = encode_json(value)
    if error is not None:
        return None, error
    if encoded != data:
        return None, "not in canonical form"
    return value, None


def _check(value: object, path: str, depth: int = 0) -> Optional[str]:
    if depth > MAX_DEPTH:
        return "%s: nesting deeper than %d" % (path, MAX_DEPTH)
    if value is None or isinstance(value, bool):  # before int: True is an int in Python
        return None
    if isinstance(value, int):
        return None if INT_MIN <= value <= INT_MAX else "%s: integer outside the signed 64-bit range" % path
    if isinstance(value, str):
        return "%s: unpaired surrogate in a string" % path if _SURROGATE.search(value) else None
    if isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            error = _check(item, "%s[%d]" % (path, index), depth + 1)
            if error is not None:
                return error
        return None
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                return "%s: key %r is not a string" % (path, key)
            if _SURROGATE.search(key):
                return "%s: unpaired surrogate in a key" % path
            error = _check(item, "%s.%s" % (path, key), depth + 1)
            if error is not None:
                return error
        return None
    if isinstance(value, float):
        return "%s: floating-point number, only integers are allowed" % path
    if isinstance(value, (bytes, bytearray)):
        return "%s: binary value, write it as a lowercase hexadecimal string" % path
    return "%s: %s is not a JSON type" % (path, type(value).__name__)
