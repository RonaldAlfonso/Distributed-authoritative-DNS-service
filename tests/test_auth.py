"""Identities, keys and grants of the administrative interface (C7; DS-03 section 8.3; test plan SEC-06, SEC-07)."""
import copy
import json
import unittest

from p18.core.admin import parse_operation
from p18.core.auth import READ, WRITE, ZONE_ADMIN, Grant, Identity, read_keys, required
from p18.core.names import parse_name

ALICE_1, ALICE_2, BOB = "11" * 32, "22" * 32, "33" * 32

DOCUMENT = {
    "format": 1,
    "identities": [
        {"principal": "alice", "keys": {"alice-1": ALICE_1, "alice-2": ALICE_2},
         "grants": [{"zone": "example.com.", "allow": ["read", "write"]}, {"zone": "*", "allow": ["read"]}]},
        {"principal": "bob", "keys": {"bob-1": BOB}, "grants": [{"zone": "example.org.", "allow": ["zone_admin"]}]},
    ],
}


def n(text):
    name, error = parse_name(text)
    assert error is None, error
    return name


def encode(document):
    return json.dumps(document).encode()


def identity(*grants):
    """An identity with grants written as ``(zone text or "*", permissions)``."""
    return Identity("someone", tuple(Grant(None if zone == "*" else n(zone), frozenset(allow))
                                     for zone, allow in grants))


class ReadKeysTest(unittest.TestCase):
    def test_each_key_id_gives_its_secret_and_its_identity(self):
        keys, error = read_keys(encode(DOCUMENT))
        self.assertIsNone(error)
        self.assertEqual(keys.key_ids(), ("alice-1", "alice-2", "bob-1"))
        secret, alice = keys.lookup("alice-1")
        self.assertEqual((secret, alice.principal), (bytes.fromhex(ALICE_1), "alice"))
        self.assertEqual(keys.lookup("alice-2"), (bytes.fromhex(ALICE_2), alice))  # two keys, one identity
        self.assertEqual(keys.lookup("bob-1")[1].grants, (Grant(n("example.org."), frozenset({ZONE_ADMIN})),))
        self.assertIsNone(keys.lookup("carol-1"))

    def test_a_file_written_by_hand_is_read(self):
        keys, error = read_keys(json.dumps(DOCUMENT, indent=2).encode() + b"\n")
        self.assertIsNone(error)
        self.assertEqual(len(keys.key_ids()), 3)

    def test_a_file_with_no_identities_lets_nobody_in(self):
        keys, error = read_keys(b'{"format": 1, "identities": []}')
        self.assertIsNone(error)
        self.assertEqual(keys.key_ids(), ())

    def test_its_text_shows_no_secret(self):
        keys, _ = read_keys(encode(DOCUMENT))
        text = repr(keys)
        self.assertIn("alice-1=alice", text)
        for secret in (ALICE_1, ALICE_2, BOB, repr(bytes.fromhex(ALICE_1))):
            self.assertNotIn(secret, text)

    def test_any_fault_refuses_the_whole_file_and_says_where(self):
        def changed(change):
            document = copy.deepcopy(DOCUMENT)
            change(document)
            return encode(document)

        def key(key_id, value, who=0):
            return changed(lambda d: d["identities"][who]["keys"].update({key_id: value}))

        def grant(number, **fields):
            return changed(lambda d: d["identities"][0]["grants"][number].update(fields))

        alice = lambda d: d["identities"][0]  # noqa: E731
        bob = lambda d: d["identities"][1]  # noqa: E731
        cases = [
            ("not JSON", b'{"format": 1,'),
            ("not JSON", b'\xff'),
            ("'format' appears twice", b'{"format": 1, "format": 1, "identities": []}'),
            ("numbers are integers", b'{"format": 1.0, "identities": []}'),
            ("numbers are integers", b'{"format": NaN, "identities": []}'),
            ("the file: not an object", b'[]'),
            ("format: unknown version 2", changed(lambda d: d.update(format=2))),
            ("format: unknown version True", changed(lambda d: d.update(format=True))),
            ("the file: missing identities", changed(lambda d: d.pop("identities"))),
            ("the file: unknown note", changed(lambda d: d.update(note="x"))),
            ("identities: not a list", changed(lambda d: d.update(identities={}))),
            ("identities[0]: unknown note", changed(lambda d: alice(d).update(note="x"))),
            ("identities[0]: missing grants", changed(lambda d: alice(d).pop("grants"))),
            ("identities[0].principal: 1 to 64", changed(lambda d: alice(d).update(principal="al ice"))),
            ("identities[0].principal: 1 to 64", changed(lambda d: alice(d).update(principal="a" * 65))),
            ("identities[1].principal: 'alice' appears twice", changed(lambda d: bob(d).update(principal="alice"))),
            ("identities[0].keys: an object with at least one", changed(lambda d: alice(d).update(keys={}))),
            ("identities[0].keys: an object with at least one", changed(lambda d: alice(d).update(keys=[ALICE_1]))),
            ("the key ID 'a b' is not", key("a b", "44" * 32)),
            ("keys.alice-1: 64 lowercase", key("alice-1", ALICE_1 + "4")),
            ("keys.alice-1: 64 lowercase", key("alice-1", "ab" * 31)),
            ("keys.alice-1: 64 lowercase", key("alice-1", "AB" * 32)),
            ("keys.alice-1: 64 lowercase", key("alice-1", 7)),
            ("identities[1].keys: the key ID 'alice-1' appears twice", key("alice-1", "44" * 32, who=1)),
            ("keys.bob-1: the same secret is used by another key", key("bob-1", ALICE_2, who=1)),
            ("identities[0].grants: not a list", changed(lambda d: alice(d).update(grants={}))),
            ("grants[0]: unknown note", grant(0, note="x")),
            ("grants[0].zone: a name with a final dot", grant(0, zone="example.com")),
            ("grants[0].zone: a name with a final dot", grant(0, zone=None)),
            ("grants[0].zone: empty label", grant(0, zone="a..b.")),
            ("grants[1].allow: unknown permission 'admin'", grant(1, allow=["admin"])),
            ("grants[1].allow: a list with at least one", grant(1, allow=[])),
            ("grants[1].allow: a list with at least one", grant(1, allow="read")),
            ("grants[1].allow: a permission appears twice", grant(1, allow=["read", "read"])),
        ]
        for words, data in cases:
            with self.subTest(words, data=data[:60]):
                keys, error = read_keys(data)
                self.assertIsNone(keys)
                self.assertIn(words, error)


class GrantTest(unittest.TestCase):
    def test_a_grant_covers_its_own_zone_only(self):
        # SEC-06: a valid identity writing to a zone it has no grant for.
        someone = identity(("example.com.", {WRITE}))
        self.assertTrue(someone.may(WRITE, n("example.com.")))
        self.assertFalse(someone.may(WRITE, n("example.org.")))
        self.assertFalse(someone.may(WRITE, n("sub.example.com.")))

    def test_read_does_not_allow_a_write(self):
        # SEC-07: an identity with read only, trying a write.
        reader = identity(("example.com.", {READ}))
        self.assertTrue(reader.may(READ, n("example.com.")))
        self.assertFalse(reader.may(WRITE, n("example.com.")))
        self.assertFalse(reader.may(ZONE_ADMIN, n("example.com.")))

    def test_the_permissions_do_not_imply_each_other(self):
        self.assertFalse(identity(("example.com.", {ZONE_ADMIN})).may(WRITE, n("example.com.")))
        self.assertFalse(identity(("example.com.", {WRITE})).may(ZONE_ADMIN, n("example.com.")))
        self.assertFalse(identity(("example.com.", {WRITE, ZONE_ADMIN})).may(READ, n("example.com.")))

    def test_a_grant_on_every_zone(self):
        everywhere = identity(("*", {READ}))
        self.assertTrue(everywhere.may(READ, n("example.com.")))
        self.assertTrue(everywhere.may(READ, n("any.other.zone.")))
        self.assertFalse(everywhere.may(WRITE, n("example.com.")))

    def test_zone_names_are_compared_without_case(self):
        self.assertTrue(identity(("Example.COM.", {WRITE})).may(WRITE, n("example.com.")))

    def test_the_status_needs_read_on_some_zone(self):
        self.assertTrue(identity(("example.com.", {READ})).may(READ))
        self.assertTrue(identity(("*", {READ})).may(READ))
        self.assertFalse(identity(("example.com.", {WRITE, ZONE_ADMIN})).may(READ))
        self.assertFalse(identity().may(READ))


class RequiredTest(unittest.TestCase):
    SOA = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 300}
    DELETE = {"name": "www", "type": "A"}
    OPS = [
        ({"kind": "create_zone", "ttl": 300, "ns": ["ns1"], "soa": SOA}, ZONE_ADMIN),
        ({"kind": "delete_zone"}, ZONE_ADMIN),
        ({"kind": "put_rrset", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]}, WRITE),
        ({"kind": "delete_rrset", **DELETE}, WRITE),
        ({"kind": "batch", "items": [{"kind": "delete_rrset", **DELETE}]}, WRITE),
    ]

    def test_each_kind_of_operation_needs_its_permission_on_its_zone(self):
        for raw, permission in self.OPS:
            with self.subTest(raw["kind"]):
                op, error = parse_operation({**raw, "zone": "example.com."})
                self.assertIsNone(error)
                self.assertEqual(required(op), (permission, n("example.com.")))


if __name__ == "__main__":
    unittest.main()
