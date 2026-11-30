"""Edge cases of canonical JSON that matter once the bytes come from the network or from other nodes."""
import random
import unittest

from p18.core.canonical import INT_MAX, INT_MIN, MAX_DEPTH, decode_json, encode_json


def enc(value):
    data, error = encode_json(value)
    assert error is None, error
    return data


class EdgeTest(unittest.TestCase):
    def test_the_path_of_a_problem_is_the_same_for_every_kind_of_leaf(self):
        """The path is built on the way out of the check, and the common leaves are checked in the loop of their container: both ways must say where."""
        cases = {
            "an integer in a list": ([1, 2 ** 63], "$[1]: integer outside"),
            "an integer in an object": ({"a": {"n": -2 ** 63 - 1}}, "$.a.n: integer outside"),
            "a string in a list": (["ok", "\ud800"], "$[1]: unpaired surrogate in a string"),
            "a string in an object": ({"k": [{"s": "\udfff"}]}, "$.k[0].s: unpaired surrogate in a string"),
            "a key": ({"a": [{"\ud800": 1}]}, "$.a[0]: unpaired surrogate in a key"),
            "a key that is not a string": ({"a": {1: 2}}, "$.a: key 1 is not a string"),
            "a float after fine leaves": ({"a": [1, "x", None, True, 1.5]}, "$.a[4]: floating-point"),
        }
        for name, (value, start) in cases.items():
            with self.subTest(name):
                data, error = encode_json(value)
                self.assertIsNone(data)
                self.assertTrue(error.startswith(start), error)

    def test_keys_sort_by_code_point_not_by_utf16(self):
        # U+FF5E is one UTF-16 unit above the surrogates, U+1F600 is two units that start with 0xD83D. By code
        # point U+FF5E comes first; by UTF-16 order it would come second, and Go sorts by UTF-8 bytes.
        self.assertEqual(enc({"\U0001F600": 1, "～": 2}), '{"～":2,"\U0001F600":1}'.encode("utf-8"))

    def test_nesting_is_bounded_in_both_directions_and_never_raises(self):
        ok = []
        for _ in range(MAX_DEPTH - 1):
            ok = [ok]
        self.assertIsNone(encode_json(ok)[1])
        deep = []
        for _ in range(100000):
            deep = [deep]
        self.assertIsNotNone(encode_json(deep)[1])
        self.assertIsNotNone(decode_json(b"[" * 100000 + b"]" * 100000)[1])

    def test_integers_at_the_edges(self):
        self.assertEqual(enc([INT_MAX, INT_MIN]), b"[9223372036854775807,-9223372036854775808]")
        for data in (b"[9223372036854775808]", b"[-9223372036854775809]"):
            self.assertIsNotNone(decode_json(data)[1])

    def test_bad_input_of_every_kind_is_an_error_value(self):
        for data in (b'{"a":1,"a":2}', b"[1.0]", b"[1e3]", b"[NaN]", b"[Infinity]", b"\xef\xbb\xbf{}", b'"\xff"', b"{} x", b"", b'{"a":', b'"\\/"', b'"\\u00e9"', b'{"b":1,"a":2}', b'{"a": 1}'):
            with self.subTest(data):
                value, error = decode_json(data)
                self.assertIsNotNone(error)

    def test_random_values_round_trip_and_the_bytes_are_stable(self):
        rng = random.Random(18)

        def build(depth=0):
            kind = rng.randrange(8 if depth < 4 else 5)
            if kind == 0:
                return None
            if kind == 1:
                return rng.random() < 0.5
            if kind == 2:
                return rng.randrange(INT_MIN, INT_MAX + 1)
            if kind in (3, 4):
                return "".join(rng.choice("ab\"\\\n\t\x00é <>&\U0001F600 ") for _ in range(rng.randrange(6)))
            if kind in (5, 6):
                return [build(depth + 1) for _ in range(rng.randrange(4))]
            keys = ["".join(rng.choice("abé\U0001F600～") for _ in range(rng.randrange(1, 4))) for _ in range(rng.randrange(4))]
            return {key: build(depth + 1) for key in keys}

        for _ in range(2000):
            value = build()
            data = enc(value)
            self.assertEqual(decode_json(data), (value, None))
            self.assertEqual(enc(decode_json(data)[0]), data)


if __name__ == "__main__":
    unittest.main()
