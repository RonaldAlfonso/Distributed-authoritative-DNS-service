import struct
import unittest
import zlib

from p18.core.canonical import encode_json
from p18.core.raft import Entry
from p18.core.store import (HEADER_SIZE, MAX_PAYLOAD, Record, Scan, Tail, decode_entry, encode_entry, encode_record,
                            read_records)


def record(payload):
    data, error = encode_record(payload)
    assert error is None, error
    return data


PAYLOADS = [b'{"i":1,"t":1}', b'{"i":2,"t":1}', b"", b'{"i":3,"t":2,"op":"' + b"x" * 300 + b'"}']


def log_bytes(payloads=PAYLOADS):
    return b"".join(record(p) for p in payloads)


def offsets(payloads=PAYLOADS):
    result, at = [], 0
    for p in payloads:
        result.append(at)
        at += HEADER_SIZE + len(p)
    return result


def flip(data, index):
    return data[:index] + bytes([data[index] ^ 0x01]) + data[index + 1:]


class EncodeRecordTest(unittest.TestCase):
    def test_golden_vectors(self):
        # Fixed bytes so that the Go version can check it writes the same records.
        self.assertEqual(record(b"").hex(), "000000002144df1c")
        self.assertEqual(record(b'{"i":1,"t":1}').hex(), "0000000dc06ed9437b2269223a312c2274223a317d")

    def test_layout(self):
        payload = b'{"zone":"example.test."}'
        data = record(payload)
        length, crc = struct.unpack(">II", data[:HEADER_SIZE])
        self.assertEqual(length, len(payload))
        self.assertEqual(crc, zlib.crc32(data[:4] + payload))
        self.assertEqual(data[HEADER_SIZE:], payload)

    def test_the_limit(self):
        self.assertEqual(len(record(b"x" * MAX_PAYLOAD)), HEADER_SIZE + MAX_PAYLOAD)
        data, error = encode_record(b"x" * (MAX_PAYLOAD + 1))
        self.assertIsNone(data)
        self.assertEqual(error.code, "too_large")


class ReadRecordsTest(unittest.TestCase):
    def test_empty_data(self):
        self.assertEqual(read_records(b""), Scan((), 0, Tail.CLEAN))

    def test_round_trip(self):
        data = log_bytes()
        scan = read_records(data)
        self.assertEqual(scan.records, tuple(Record(o, p) for o, p in zip(offsets(), PAYLOADS)))
        self.assertEqual(scan.end, len(data))
        self.assertEqual(scan.tail, Tail.CLEAN)

    def test_a_write_cut_at_any_byte_is_a_torn_tail(self):
        whole = log_bytes(PAYLOADS[:3])
        last = record(PAYLOADS[3])
        for cut in range(1, len(last)):
            with self.subTest(cut=cut):
                scan = read_records(whole + last[:cut])
                self.assertEqual(len(scan.records), 3)
                self.assertEqual(scan.end, len(whole))
                self.assertEqual(scan.tail, Tail.TORN)

    def test_a_bad_crc_in_the_last_record_is_a_torn_tail(self):
        data = log_bytes()
        last = offsets()[-1]
        for index in (last + 4, last + HEADER_SIZE + 10, len(data) - 1):
            with self.subTest(index=index):
                scan = read_records(flip(data, index))
                self.assertEqual(scan.end, last)
                self.assertEqual(scan.tail, Tail.TORN)

    def test_zeros_after_the_last_record_are_a_torn_tail(self):
        # After a kernel crash a file can be longer than what was written, filled with zeros.
        data = log_bytes()
        for zeros in (1, 7, 8, 4096, 1024 * 1024):
            with self.subTest(zeros=zeros):
                scan = read_records(data + b"\x00" * zeros)
                self.assertEqual((len(scan.records), scan.end, scan.tail), (4, len(data), Tail.TORN))

    def test_garbage_after_the_last_record_is_a_torn_tail(self):
        data = log_bytes()
        for garbage in (b"\xff" * 8, b"\x7f" * 3, b"\x00\x00\x00\x05abc", b"\x00\x20\x00\x00" + b"\x00" * 20):
            with self.subTest(garbage=garbage):
                scan = read_records(data + garbage)
                self.assertEqual((scan.end, scan.tail), (len(data), Tail.TORN))

    def test_a_flipped_byte_in_the_middle_is_damage(self):
        data = log_bytes()
        second = offsets()[1]
        for index in (second, second + 3, second + 5, second + HEADER_SIZE + 2):
            with self.subTest(index=index):
                scan = read_records(flip(data, index))
                self.assertEqual(len(scan.records), 1)
                self.assertEqual(scan.end, second)
                self.assertEqual(scan.tail, Tail.DAMAGED)

    def test_a_damaged_length_pointing_past_the_end_is_damage_not_a_torn_tail(self):
        # Without the search for later records this would truncate three good records.
        data = bytearray(log_bytes())
        struct.pack_into(">I", data, offsets()[1], MAX_PAYLOAD)
        scan = read_records(bytes(data))
        self.assertEqual((len(scan.records), scan.end, scan.tail), (1, offsets()[1], Tail.DAMAGED))

    def test_a_length_above_the_limit_is_damage_in_the_middle(self):
        data = bytearray(log_bytes())
        struct.pack_into(">I", data, offsets()[1], 0xFFFFFFFF)
        scan = read_records(bytes(data))
        self.assertEqual((scan.end, scan.tail), (offsets()[1], Tail.DAMAGED))

    def test_zeros_in_the_middle_are_damage(self):
        # The record after the zeros starts with zero bytes itself: the search must not skip it.
        head, rest = log_bytes(PAYLOADS[:1]), log_bytes(PAYLOADS[1:])
        for zeros in (1, 8, 9, 4096):
            with self.subTest(zeros=zeros):
                scan = read_records(head + b"\x00" * zeros + rest)
                self.assertEqual((len(scan.records), scan.end, scan.tail), (1, len(head), Tail.DAMAGED))

    def test_damage_is_found_in_a_large_file(self):
        payloads = [b'{"i":%d,"t":1,"op":"%s"}' % (i, b"y" * 200) for i in range(1, 2001)]
        data = log_bytes(payloads)
        middle = offsets(payloads)[1000]
        scan = read_records(flip(data, middle + HEADER_SIZE + 1))
        self.assertEqual((len(scan.records), scan.end, scan.tail), (1000, middle, Tail.DAMAGED))


def payload_of(index, entry):
    payload, error = encode_entry(index, entry)
    assert error is None, error
    return payload


class EntryTest(unittest.TestCase):
    def test_golden_vectors(self):
        # The store adds i, t and k to the fields of the command, in canonical key order.
        self.assertEqual(payload_of(5, Entry(2, None)), b'{"i":5,"k":"noop","t":2}')
        command = b'{"at":1,"id":"x","op":{},"p":"admin"}'
        self.assertEqual(payload_of(7, Entry(2, command)), b'{"at":1,"i":7,"id":"x","k":"op","op":{},"p":"admin","t":2}')

    def test_round_trip(self):
        unicode_command, _ = encode_json({"zone": "caf" + chr(0xE9) + ".test.", "ttl": 300})
        for index, entry in [(1, Entry(1, None)), (2, Entry(1, b'{"c":1}')), (3, Entry(4, b"{}")),
                             (2 ** 40, Entry(9, unicode_command))]:
            with self.subTest(index=index):
                self.assertEqual(decode_entry(payload_of(index, entry)), ((index, entry), None))

    def test_a_command_that_is_not_a_canonical_json_object_is_refused(self):
        for command in (b"c1", b'{ "c": 1 }', b'{"b":1,"a":2}', b"[1]", b'"text"', b"null", b'{"i":3}',
                        b'{"k":"noop","t":1}'):
            with self.subTest(command=command):
                payload, error = encode_entry(1, Entry(1, command))
                self.assertIsNone(payload)
                self.assertEqual(error.code, "bad_command")

    def test_a_payload_that_is_not_a_log_entry_is_refused(self):
        for payload in (b"", b"not json", b'{"t":1, "i":1,"k":"noop"}', b"[]", b'{"k":"noop","t":1}',
                        b'{"i":1,"k":"noop"}', b'{"i":0,"k":"noop","t":1}', b'{"i":1,"k":"noop","t":0}',
                        b'{"i":true,"k":"noop","t":1}', b'{"i":"1","k":"noop","t":1}', b'{"i":1,"t":1}',
                        b'{"i":1,"k":"other","t":1}', b'{"c":1,"i":1,"k":"noop","t":1}'):
            with self.subTest(payload=payload):
                entry, error = decode_entry(payload)
                self.assertIsNone(entry)
                self.assertEqual(error.code, "bad_entry")


if __name__ == "__main__":
    unittest.main()
