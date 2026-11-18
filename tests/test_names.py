import unittest

from p18.core.names import ROOT, Name, make_name, parse_name


def n(text):
    name, err = parse_name(text)
    assert err is None, err
    return name


class NameTest(unittest.TestCase):
    def test_parse_and_text_round_trip(self):
        name = n("www.Example.COM.")
        self.assertEqual(name.labels, (b"www", b"Example", b"COM"))
        self.assertEqual(name.to_text(), "www.Example.COM.")

    def test_trailing_dot_is_optional(self):
        self.assertEqual(n("example.com"), n("example.com."))

    def test_root(self):
        self.assertEqual(n("."), ROOT)
        self.assertEqual(ROOT.labels, ())
        self.assertEqual(ROOT.to_text(), ".")
        self.assertEqual(ROOT.wire_length, 1)

    def test_comparison_ignores_ascii_case_only(self):
        self.assertEqual(n("EXAMPLE.com"), n("example.COM"))
        self.assertEqual(hash(n("EXAMPLE.com")), hash(n("example.COM")))
        a, _ = make_name([b"\xc4"])
        b, _ = make_name([b"\xe4"])
        self.assertNotEqual(a, b)  # not ASCII letters, so no folding

    def test_original_case_is_kept(self):
        self.assertEqual(n("WwW.Example.com").labels[0], b"WwW")

    def test_escapes(self):
        name = n("a\\.b.example")
        self.assertEqual(name.labels, (b"a.b", b"example"))
        self.assertEqual(name.to_text(), "a\\.b.example.")
        self.assertEqual(n("sp\\032ace.example").labels[0], b"sp ace")
        self.assertEqual(n("\\000x.example").labels[0], b"\x00x")
        self.assertEqual(n("\\000x.example").to_text(), "\\000x.example.")

    def test_any_octet_is_allowed_in_a_label(self):
        name, err = make_name([bytes(range(1, 40))])
        self.assertIsNone(err)
        self.assertEqual(len(name.labels[0]), 39)

    def test_limits(self):
        self.assertIsNone(make_name([b"a" * 63])[1])
        self.assertIsNotNone(make_name([b"a" * 64])[1])
        self.assertIsNotNone(make_name([b""])[1])
        # 3 labels of 63 plus one of 61: wire length 3*64 + 62 + 1 = 255
        self.assertIsNone(make_name([b"a" * 63] * 3 + [b"b" * 61])[1])
        self.assertIsNotNone(make_name([b"a" * 63] * 3 + [b"b" * 62])[1])

    def test_bad_text(self):
        for text in ("", "a..b", ".a", "a\\", "a\\12", "a\\256"):
            name, err = parse_name(text)
            self.assertIsNone(name, text)
            self.assertIsNotNone(err, text)

    def test_subdomain_and_parent(self):
        self.assertTrue(n("www.example.com").is_subdomain_of(n("EXAMPLE.com")))
        self.assertTrue(n("example.com").is_subdomain_of(n("example.com")))
        self.assertTrue(n("example.com").is_subdomain_of(ROOT))
        self.assertFalse(n("example.com").is_subdomain_of(n("www.example.com")))
        self.assertFalse(n("badexample.com").is_subdomain_of(n("example.com")))
        self.assertEqual(n("www.example.com").parent(), n("example.com"))
        self.assertEqual(ROOT.parent(), ROOT)

    def test_usable_as_dict_key(self):
        table = {n("Example.com"): 1}
        self.assertEqual(table[n("EXAMPLE.COM")], 1)


if __name__ == "__main__":
    unittest.main()
