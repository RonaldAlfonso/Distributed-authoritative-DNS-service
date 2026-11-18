import unittest

from p18.core.canonical import INT_MAX, INT_MIN, decode_json, encode_json

# Golden vectors: the exact bytes of DS-03 5.1. The Go version must produce the same.
GOLDEN = [
    ({"t": 1, "i": 5, "op": {"zone": "example.test.", "ttl": 300, "rdata": ["0a000001"]}, "ok": True, "x": None},
     b'{"i":5,"ok":true,"op":{"rdata":["0a000001"],"ttl":300,"zone":"example.test."},"t":1,"x":null}'),
    # Escaped: quote, backslash, the five short forms, other controls as \u00xx. Not escaped: / DEL < > &.
    ("q\"b\\s/\n\t\b\f\r\x00\x01\x1f\x7f<>&",
     b'"q\\"b\\\\s/\\n\\t\\b\\f\\r\\u0000\\u0001\\u001f\x7f<>&"'),
    # Non-ASCII, U+2028 and characters above U+FFFF are written as their UTF-8 bytes.
    ("\u00f1\u2028\U0001F600", bytes.fromhex("22c3b1e280a8f09f988022")),
    # Keys sorted by code point: U+FFFF before U+1F600, unlike a sort by UTF-16 code units.
    ({"b": 1, "a": 2, "B": 3, "aa": 4, "\u00e9": 5, "\uffff": 6, "\U0001F600": 7},
     b'{"B":3,"a":2,"aa":4,"b":1,"\xc3\xa9":5,"\xef\xbf\xbf":6,"\xf0\x9f\x98\x80":7}'),
    ([INT_MAX, INT_MIN, 0, -1], b"[9223372036854775807,-9223372036854775808,0,-1]"),
    ([], b"[]"),
    ({}, b"{}"),
    ("", b'""'),
    (False, b"false"),
]


def error_of(result):
    value, error = result
    assert value is None and isinstance(error, str), result
    return error


class EncodeJsonTest(unittest.TestCase):
    def test_golden_vectors(self):
        for value, expected in GOLDEN:
            with self.subTest(expected=expected):
                self.assertEqual(encode_json(value), (expected, None))

    def test_equal_values_give_equal_bytes(self):
        first = {"zone": "example.test.", "op": {"kind": "put_rrset", "ttl": 60}}
        second = {"op": {"ttl": 60, "kind": "put_rrset"}, "zone": "example.test."}
        self.assertEqual(encode_json(first), encode_json(second))
        self.assertEqual(encode_json((1, 2)), encode_json([1, 2]))

    def test_values_outside_the_form_are_refused(self):
        cases = {
            "float": (1.0, "$: floating-point"),
            "nan": (float("nan"), "$: floating-point"),
            "infinity": (float("inf"), "$: floating-point"),
            "bytes": (b"\x0a\x00", "$: binary value"),
            "set": ({1}, "$: set is not"),
            "key not a string": ({1: "x"}, "$: key 1"),
            "integer above 64 bits": (INT_MAX + 1, "$: integer outside"),
            "integer below 64 bits": (INT_MIN - 1, "$: integer outside"),
            "unpaired surrogate": ("a\ud800", "$: unpaired surrogate in a string"),
            "unpaired surrogate in a key": ({"\udc00": 1}, "$: unpaired surrogate in a key"),
            "nested, with its path": ({"op": {"ttl": 1.5}}, "$.op.ttl: floating-point"),
            "in a list, with its path": ({"rdata": ["0a", b"\x0b"]}, "$.rdata[1]: binary value"),
        }
        for name, (value, prefix) in cases.items():
            with self.subTest(name):
                self.assertTrue(error_of(encode_json(value)).startswith(prefix))


class DecodeJsonTest(unittest.TestCase):
    def test_golden_vectors_decode_to_their_values(self):
        for value, data in GOLDEN:
            with self.subTest(data=data):
                self.assertEqual(decode_json(data), (value, None))

    def test_the_same_value_in_another_form_is_refused(self):
        # Valid JSON, but not the one canonical encoding of its value.
        for data in (b'{"t":1,"i":5}', b'{"i": 5}', b' {"i":5}', b'{"i":5}\n', b'{"i":1,"i":1}',
                     b"-0", b'"\\u00e9"', b'"\\/"', b'"\\u007f"'):
            with self.subTest(data=data):
                self.assertEqual(error_of(decode_json(data)), "not in canonical form")

    def test_json_outside_the_form_is_refused(self):
        for data in (b"1.0", b"1e2", b"NaN", b"9223372036854775808", b'"\\ud800"'):
            with self.subTest(data=data):
                error_of(decode_json(data))

    def test_bad_data_is_an_error_value_not_an_exception(self):
        for data in (b"", b"{", b"[01]", b"\xff", '"\u00e9"'.encode("utf-16"), b'\xef\xbb\xbf{}',
                     b"[" * 100000 + b"]" * 100000):
            with self.subTest(data=data[:12]):
                self.assertTrue(error_of(decode_json(data)).startswith("not JSON"))


if __name__ == "__main__":
    unittest.main()
