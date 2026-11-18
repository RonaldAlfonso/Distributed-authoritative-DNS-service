import unittest

from p18.core import canonical, ops
from p18.core.codec import A, TYPE_A
from p18.core.names import parse_name
from p18.core.state import NOOP_COMMAND, ReplicatedState, command_from_bytes, command_to_bytes, encode_entry, make_operation_command


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


def command(op_id="req-1", octet=1):
    put = ok(ops.make_put(n("www.example.com."), TYPE_A, 300, [A(bytes([10, 0, 0, octet]))]))
    return ok(make_operation_command(op_id, "admin", 1_700_000_000_000, ok(ops.make_put_rrset(n("example.com."), put, if_version=3))))


class CommandBytesTest(unittest.TestCase):
    def test_round_trip(self):
        for cmd in (command(), command("x" * 64, 200)):
            data = command_to_bytes(cmd)
            self.assertEqual(command_from_bytes(data), cmd)
            self.assertEqual(canonical.decode_json(data)[1], None)

    def test_the_noop_has_no_bytes(self):
        self.assertIs(command_from_bytes(None), NOOP_COMMAND)
        with self.assertRaises(ValueError):
            command_to_bytes(NOOP_COMMAND)

    def test_the_bytes_are_the_log_record_without_the_fields_the_store_adds(self):
        """The store writes ``{"i","t","k"}`` plus the fields of the command (DS-03 4.4), so the command bytes are the record
        of an entry minus those three fields."""
        cmd = command()
        record = canonical.decode_json(encode_entry(7, 3, cmd))[0]
        fields = {k: v for k, v in record.items() if k not in ("i", "t", "k")}
        self.assertEqual(command_to_bytes(cmd), canonical.encode_json(fields)[0])
        self.assertEqual(set(fields), {"id", "p", "at", "op"})

    def test_bytes_that_cannot_be_read_are_malformed_and_never_raise(self):
        good = canonical.decode_json(command_to_bytes(command()))[0]
        cases = {
            "not json": b"garbage",
            "not canonical": b'{"p": "admin"}',
            "a list": canonical.encode_json([])[0],
            "a field is missing": canonical.encode_json({k: v for k, v in good.items() if k != "at"})[0],
            "a field too many": canonical.encode_json({**good, "i": 1})[0],
            "the entry fields": canonical.encode_json({**good, "k": "op"})[0],
            "an operation nobody can read": canonical.encode_json({**good, "op": {"kind": "put_rrset"}})[0],
            "a bad id": canonical.encode_json({**good, "id": "a b"})[0],
            "not bytes": "a string",
            "a number": 5,
        }
        for label, data in cases.items():
            with self.subTest(label):
                cmd = command_from_bytes(data)
                self.assertTrue(cmd.malformed)
        outcome = ReplicatedState().apply(1, 1, command_from_bytes(b"garbage"))
        self.assertEqual((outcome.accepted, outcome.code), (False, "malformed"))


if __name__ == "__main__":
    unittest.main()
