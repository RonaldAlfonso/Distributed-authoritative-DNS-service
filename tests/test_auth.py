"""Signed requests, identities, keys and grants of the administrative interface (C7; DS-03 sections 8.2 to 8.4).

The security cases of the test plan (section 5.3) that need no running node are here: SEC-01 to SEC-04, SEC-06 to
SEC-08. The signature format itself is fixed by tests/golden/auth.json (test_auth_golden.py).
"""
import copy
import json
import unittest

from p18.core.admin import MAX_REQUEST_BYTES, parse_operation
from p18.core.auth import (BAD_TIME, READ, TIME_WINDOW_S, TOO_LARGE, UNAUTHENTICATED, WRITE, ZONE_ADMIN, Grant,
                           Identity, authenticate, read_keys, request_signature, required, response_signature)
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


NOW = 1_700_000_000
BODY = b'{"id":"r1","op":{"kind":"delete_zone","zone":"example.com."}}'


def sent(request, **fields):
    """The request as it arrives, with ``fields`` changed after it was signed."""
    return {**request, **fields}


class AuthenticateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.keys, _ = read_keys(encode(DOCUMENT))

    def request(self, secret=ALICE_1, key_id="alice-1", time=NOW, method="POST", target="/v1/ops", body=BODY):
        """The arguments of ``authenticate`` for a request signed with ``secret``."""
        signature = request_signature(bytes.fromhex(secret), method, target, str(time), key_id, body)
        return dict(method=method, target=target, key_id=key_id, time_text=str(time), signature=signature, body=body)

    def check(self, request, now=NOW):
        return authenticate(self.keys, now_s=now, **request)

    def assertRefused(self, verdict, code, reason):
        self.assertEqual((verdict.code, verdict.identity), (code, None))
        self.assertIn(reason, verdict.reason)

    def test_a_signed_request_in_time_is_let_in(self):
        request = self.request()
        verdict = self.check(request)
        self.assertEqual((verdict.code, verdict.key_id, verdict.identity.principal), (None, "alice-1", "alice"))
        self.assertEqual(verdict.signature, request["signature"])
        self.assertEqual(self.check(self.request(ALICE_2, "alice-2")).identity.principal, "alice")

    def test_a_request_with_no_signature_headers_is_unauthenticated(self):
        # SEC-01
        for field, header in (("key_id", "X-P18-Key"), ("time_text", "X-P18-Time"), ("signature", "X-P18-Signature")):
            with self.subTest(header):
                self.assertRefused(self.check(sent(self.request(), **{field: None})), UNAUTHENTICATED, header)
        none = sent(self.request(), key_id=None, time_text=None, signature=None)
        self.assertRefused(self.check(none), UNAUTHENTICATED, "no X-P18-Key")

    def test_a_wrong_signature_or_an_unknown_key_is_unauthenticated(self):
        # SEC-02
        signed_with_another_key = sent(self.request(ALICE_2), key_id="alice-1")
        self.assertRefused(self.check(signed_with_another_key), UNAUTHENTICATED, "wrong signature")
        self.assertRefused(self.check(sent(self.request(), key_id="bob-1")), UNAUTHENTICATED, "wrong signature")
        unknown = self.check(self.request(key_id="carol-1"))
        self.assertRefused(unknown, UNAUTHENTICATED, "unknown key ID")
        self.assertEqual(unknown.key_id, "carol-1")  # what was claimed, for the audit

    def test_any_field_changed_after_signing_is_unauthenticated(self):
        # SEC-03 for the body, and the same for every other signed field.
        changes = {"body": b'{"id":"r1","op":{"kind":"delete_zone","zone":"example.org."}}', "method": "PUT",
                   "target": "/v1/ops/r1", "time_text": str(NOW + 1), "key_id": "alice-2"}
        for field, value in changes.items():
            with self.subTest(field):
                self.assertRefused(self.check(sent(self.request(), **{field: value})), UNAUTHENTICATED,
                                   "wrong signature")

    def test_a_time_ten_minutes_off_is_bad_time(self):
        # SEC-04. The signature was right, so the identity is known and the answer can be signed.
        for time in (NOW - 600, NOW + 600):
            with self.subTest(time - NOW):
                verdict = self.check(self.request(time=time))
                self.assertEqual((verdict.code, verdict.identity.principal), (BAD_TIME, "alice"))
                self.assertIsNotNone(verdict.signature)

    def test_the_window_is_three_hundred_seconds_each_way(self):
        for skew in (-TIME_WINDOW_S, TIME_WINDOW_S):
            self.assertIsNone(self.check(self.request(time=NOW + skew)).code)
        for skew in (-TIME_WINDOW_S - 1, TIME_WINDOW_S + 1):
            self.assertEqual(self.check(self.request(time=NOW + skew)).code, BAD_TIME)
        self.assertIsNone(self.check(self.request(), now=NOW + 300.9).code)  # the node's clock has fractions

    def test_only_a_right_signature_learns_that_the_time_is_off(self):
        self.assertRefused(self.check(sent(self.request(time=NOW - 600), key_id="bob-1")), UNAUTHENTICATED,
                           "wrong signature")

    def test_a_body_over_the_limit_is_too_large_before_anything_else(self):
        # SEC-08
        big = b"x" * (MAX_REQUEST_BYTES + 1)
        self.assertRefused(self.check(dict(method="POST", target="/v1/ops", key_id=None, time_text=None,
                                           signature=None, body=big)), TOO_LARGE, "more than")
        self.assertIsNone(self.check(self.request(body=b"x" * MAX_REQUEST_BYTES)).code)

    def test_a_field_of_another_form_is_unauthenticated(self):
        signature = self.request()["signature"]
        cases = {
            "the signature is not": [signature.upper(), signature[:-1], signature + "0", ""],
            "the time is not": ["-5", "1.5", "0%d" % NOW, " %d" % NOW, "%d\n" % NOW, "", "1" * 13],
            "the key ID is not": ["alice-1\nPOST", "", "a" * 65, "alice 1"],
            "the path is not": ["v1/ops", "/v1/ops x", "/v1/ops\n", "", "/v1/" + chr(0xF1)],
            "the method is not": ["post", "", "POST\n", "P" * 17],
        }
        fields = {"the signature is not": "signature", "the time is not": "time_text",
                  "the key ID is not": "key_id", "the path is not": "target", "the method is not": "method"}
        for reason, values in cases.items():
            for value in values:
                with self.subTest(reason, value=value):
                    verdict = self.check(sent(self.request(), **{fields[reason]: value}))
                    self.assertRefused(verdict, UNAUTHENTICATED, reason)

    def test_a_client_cannot_sign_a_field_of_another_form(self):
        # A line feed in a field could make two requests sign the same text.
        secret = bytes.fromhex(ALICE_1)
        for args in [("POST", "/v1/ops", str(NOW), "alice-1\nx", BODY),
                     ("POST", "/v1/ops\nx", str(NOW), "alice-1", BODY),
                     ("post", "/v1/ops", str(NOW), "alice-1", BODY),
                     ("POST", "/v1/ops", "-1", "alice-1", BODY)]:
            with self.subTest(args=args[:4]):
                with self.assertRaises(ValueError):
                    request_signature(secret, *args)


class ResponseSignatureTest(unittest.TestCase):
    def test_the_answer_signature_covers_the_request_the_status_and_the_body(self):
        secret = bytes.fromhex(ALICE_1)
        first = request_signature(secret, "POST", "/v1/ops", str(NOW), "alice-1", BODY)
        second = request_signature(secret, "POST", "/v1/ops", str(NOW + 1), "alice-1", BODY)
        signed = response_signature(secret, first, 200, b'{"status":"accepted"}')
        self.assertEqual(signed, response_signature(secret, first, 200, b'{"status":"accepted"}'))
        others = [response_signature(secret, second, 200, b'{"status":"accepted"}'),
                  response_signature(secret, first, 409, b'{"status":"accepted"}'),
                  response_signature(secret, first, 200, b'{"status":"rejected"}'),
                  response_signature(bytes.fromhex(ALICE_2), first, 200, b'{"status":"accepted"}')]
        self.assertNotIn(signed, others)
        self.assertEqual(len(set(others)), 4)


if __name__ == "__main__":
    unittest.main()
