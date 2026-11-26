"""The HTTP/1.0 subset of the administrative interface (``core/httpwire.py``): plain bytes in, values out, and every refusal with its status."""
import random
import unittest

from p18.core import httpwire as w


def head(*lines, end=b"\r\n\r\n"):
    return "\r\n".join(lines).encode("latin-1") + end


def ok(*lines):
    value, problem = w.parse_request_head(head(*lines))
    assert problem is None, problem
    return value


def refused(*lines, raw=None):
    value, problem = w.parse_request_head(raw if raw is not None else head(*lines))
    assert value is None, value
    return problem


class RequestHeadTest(unittest.TestCase):
    def test_a_get_and_a_post_are_read_with_their_headers_in_any_case(self):
        get = ok("GET /v1/status HTTP/1.0", "Host: x", "X-P18-Key: root-1")
        self.assertEqual((get.method, get.target, get.version, get.content_length), ("GET", "/v1/status", "HTTP/1.0", None))
        self.assertEqual(get.headers.get("x-p18-key"), "root-1")
        self.assertEqual(get.headers.get("X-P18-KEY"), "root-1")
        post = ok("POST /v1/ops HTTP/1.1", "content-length: 42", "Content-Type: application/json")
        self.assertEqual((post.method, post.version, post.content_length), ("POST", "HTTP/1.1", 42))

    def test_the_query_and_the_percent_encoding_of_the_target_are_kept_as_sent(self):
        self.assertEqual(ok("GET /v1/zones/example.com.?a=b%20c HTTP/1.0").target, "/v1/zones/example.com.?a=b%20c")

    def test_a_value_loses_the_spaces_around_it_and_keeps_the_ones_inside(self):
        self.assertEqual(ok("GET / HTTP/1.0", "X-A:   one  two \t").headers.get("x-a"), "one  two")

    def test_a_header_with_an_empty_value_is_allowed(self):
        self.assertEqual(ok("GET / HTTP/1.0", "X-Empty:").headers.get("x-empty"), "")

    def test_the_order_of_the_headers_is_kept(self):
        self.assertEqual([n for n, _ in ok("GET / HTTP/1.0", "B: 1", "A: 2", "C: 3").headers.items()], ["B", "A", "C"])

    def test_a_request_line_that_is_not_three_parts_is_400(self):
        for line in ("GET /", "GET / HTTP/1.0 extra", "GET  / HTTP/1.0", " GET / HTTP/1.0", "GET / HTTP/1.0 ", "", "GET", "/ HTTP/1.0"):
            self.assertEqual(refused(line).status, 400, repr(line))

    def test_a_method_that_is_not_a_token_or_is_too_long_is_400(self):
        for method in ("G@T:", "GE T", "A" * 17, "GET\x01"):
            self.assertEqual(refused("%s / HTTP/1.0" % method).status, 400, repr(method))

    def test_a_target_that_is_not_a_path_is_400_and_one_too_long_is_414(self):
        for target in ("v1/status", "*", "http://example.com/", ""):
            self.assertEqual(refused("GET %s HTTP/1.0" % target).status, 400, repr(target))
        self.assertEqual(refused("GET /%s HTTP/1.0" % ("a" * w.MAX_TARGET)).status, 414)
        self.assertIsNone(w.parse_request_head(head("GET /%s HTTP/1.0" % ("a" * (w.MAX_TARGET - 1))))[1])

    def test_a_version_other_than_1_0_and_1_1_is_505_and_one_that_is_not_http_is_400(self):
        for version in ("HTTP/2", "HTTP/0.9", "HTTP/1.2", "HTTP/3.0"):
            self.assertEqual(refused("GET / %s" % version).status, 505, version)
        for version in ("http/1.0", "HTTP", "FTP/1.0", "1.0"):
            self.assertEqual(refused("GET / %s" % version).status, 400, version)

    def test_a_header_that_is_not_name_colon_value_is_400(self):
        for line in ("no colon", "Name With Space: x", "Name : x", ":x", "Bad@Name: x", "\tcontinued: x", " continued: x"):
            self.assertEqual(refused("GET / HTTP/1.0", line).status, 400, repr(line))

    def test_a_header_line_that_is_empty_inside_the_head_ends_nothing_and_is_400(self):
        self.assertEqual(refused("GET / HTTP/1.0", "A: 1", "", "B: 2").status, 400)

    def test_a_repeated_header_is_refused_whatever_its_case_because_a_signature_is_made_of_some_of_them(self):
        for second in ("X-P18-Key: b", "x-p18-key: b", "X-P18-KEY: a"):
            self.assertEqual(refused("GET / HTTP/1.0", "X-P18-Key: a", second).status, 400, second)

    def test_a_bare_line_feed_a_bare_carriage_return_and_control_characters_are_400(self):
        self.assertEqual(refused(raw=b"GET / HTTP/1.0\nHost: x\r\n\r\n").status, 400)
        self.assertEqual(refused(raw=b"GET / HTTP/1.0\r\nHost: x\r\n\n").status, 400)
        self.assertEqual(refused(raw=b"GET / HTTP/1.0\rHost: x\r\n\r\n").status, 400)
        for bad in ("\x00", "\x01", "\x7f", "\x1b"):
            self.assertEqual(refused("GET / HTTP/1.0", "X-A: a%sb" % bad).status, 400, repr(bad))
        self.assertIsNone(w.parse_request_head(head("GET / HTTP/1.0", "X-A: a\tb"))[1], "a tab is allowed inside a value")

    def test_a_head_that_does_not_end_with_a_blank_line_is_400(self):
        self.assertEqual(refused(raw=b"GET / HTTP/1.0\r\nHost: x\r\n").status, 400)
        self.assertEqual(refused(raw=b"").status, 400)

    def test_a_head_over_the_limit_and_too_many_headers_are_431(self):
        self.assertEqual(refused(raw=head("GET / HTTP/1.0", "X-A: " + "a" * w.MAX_HEAD)).status, 431)
        many = ["X-H%d: v" % i for i in range(w.MAX_HEADERS + 1)]
        self.assertEqual(refused("GET / HTTP/1.0", *many).status, 431)
        self.assertEqual(len(ok("GET / HTTP/1.0", *many[:-1]).headers), w.MAX_HEADERS)

    def test_transfer_encoding_is_501_because_a_body_in_chunks_is_not_supported(self):
        for value in ("chunked", "gzip, chunked", "identity"):
            self.assertEqual(refused("POST / HTTP/1.1", "Transfer-Encoding: " + value).status, 501, value)

    def test_content_length_is_digits_and_only_digits(self):
        for value in ("-1", "+5", "1.5", "0x10", " ", "1 2", "abc", "²", "9" * (w.MAX_CONTENT_LENGTH_DIGITS + 1), ""):
            self.assertEqual(refused("POST / HTTP/1.0", "Content-Length: " + value).status, 400, repr(value))
        for value in ("0", "7", "0007", "9" * w.MAX_CONTENT_LENGTH_DIGITS):
            self.assertEqual(ok("POST / HTTP/1.0", "Content-Length: " + value).content_length, int(value))

    def test_expect_is_accepted_only_as_100_continue(self):
        self.assertIsNotNone(ok("POST / HTTP/1.1", "Expect: 100-continue", "Content-Length: 5"))
        self.assertIsNotNone(ok("POST / HTTP/1.1", "Expect: 100-Continue"))
        self.assertEqual(refused("POST / HTTP/1.1", "Expect: something-else").status, 417)

    def test_a_problem_holds_a_reason_that_does_not_repeat_what_the_sender_wrote(self):
        problem = refused("GET /secret-path HTTP/9.9")
        self.assertNotIn("secret", problem.reason)
        self.assertNotIn("9.9", problem.reason)


class HelpersTest(unittest.TestCase):
    def test_the_end_of_a_head_is_found_or_is_minus_one(self):
        self.assertEqual(w.find_head_end(b"GET / HTTP/1.0\r\n\r\nbody"), 18)
        self.assertEqual(w.find_head_end(b"GET / HTTP/1.0\r\n"), -1)
        self.assertEqual(w.find_head_end(b""), -1)
        self.assertEqual(w.find_head_end(b"\r\n\r\n"), 4)

    def test_headers_compare_names_without_case_and_know_what_they_hold(self):
        h = w.Headers([("Content-Length", "5"), ("X-A", "b")])
        self.assertIn("content-length", h)
        self.assertNotIn("x-missing", h)
        self.assertEqual((h.get("X-a"), h.get("nope"), h.get("nope", "d"), len(h)), ("b", None, "d", 2))

    def test_reasons_of_the_statuses_the_interface_uses_and_one_it_does_not(self):
        for status, text in ((200, "OK"), (401, "Unauthorized"), (429, "Too Many Requests"), (504, "Gateway Timeout"), (421, "Misdirected Request")):
            self.assertEqual(w.reason(status), text)
        self.assertEqual(w.reason(299), "Status 299")


class ResponseTest(unittest.TestCase):
    def test_a_response_has_a_status_line_the_headers_its_length_and_closes_the_connection(self):
        data = w.encode_response(200, [("Content-Type", "application/json")], b'{"a":1}')
        self.assertEqual(data, b'HTTP/1.0 200 OK\r\nContent-Type: application/json\r\nContent-Length: 7\r\nConnection: close\r\n\r\n{"a":1}')

    def test_a_content_length_that_was_given_is_not_added_twice(self):
        data = w.encode_response(204, [("content-length", "0")])
        self.assertEqual(data.count(b"ontent-"), 1)
        self.assertEqual(data.lower().count(b"content-length"), 1)

    def test_a_line_feed_in_a_header_value_cannot_split_the_response(self):
        data = w.encode_response(200, [("X-A", "one\r\nSet-Cookie: stolen=1")], b"x")
        head_end = w.find_head_end(data)
        self.assertEqual(data[:head_end].count(b"\r\n"), 5, "status, X-A, Content-Length, Connection and the blank line")
        parsed, problem = w.parse_response_head(data[:head_end])
        self.assertIsNone(problem)
        self.assertNotIn("Set-Cookie", parsed.headers)
        self.assertEqual(data[head_end:], b"x")

    def test_a_line_feed_in_a_header_name_cannot_add_a_header_either(self):
        data = w.encode_response(200, [("X\r\nSet-Cookie", "v")], b"x")
        self.assertEqual(data.count(b"\r\n"), 5)
        self.assertEqual(w.parse_response_head(data[:w.find_head_end(data)])[0], None)

    def test_what_is_encoded_is_parsed_back(self):
        data = w.encode_response(409, [("X-P18-Response-Signature", "abc")], b"{}")
        parsed, problem = w.parse_response_head(data[:w.find_head_end(data)])
        self.assertIsNone(problem)
        self.assertEqual((parsed.status, parsed.reason, parsed.content_length, parsed.headers.get("x-p18-response-signature")), (409, "Conflict", 2, "abc"))

    def test_a_response_head_that_is_not_http_is_502_and_never_raises(self):
        for text in ("garbage", "HTTP/1.0", "HTTP/1.0 20 OK", "HTTP/1.0 abc OK", "HTTP/2 200 OK", "HTTP/1.0 600 No", "SSH-2.0-OpenSSH"):
            value, problem = w.parse_response_head(head(text))
            self.assertIsNone(value, text)
            self.assertEqual(problem.status, 502, text)

    def test_a_status_line_with_no_reason_is_read(self):
        parsed, problem = w.parse_response_head(head("HTTP/1.1 200"))
        self.assertIsNone(problem)
        self.assertEqual((parsed.status, parsed.reason), (200, ""))

    def test_a_content_length_that_is_not_a_number_in_a_response_is_none(self):
        parsed, _ = w.parse_response_head(head("HTTP/1.0 200 OK", "Content-Length: many"))
        self.assertIsNone(parsed.content_length)


class RequestTest(unittest.TestCase):
    def test_a_request_has_a_host_the_headers_a_length_for_a_body_and_closes_the_connection(self):
        data = w.encode_request("POST", "/v1/ops", "127.0.0.1:8800", [("X-P18-Key", "root-1")], b"{}")
        self.assertEqual(data, b"POST /v1/ops HTTP/1.0\r\nHost: 127.0.0.1:8800\r\nX-P18-Key: root-1\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
        self.assertNotIn(b"Content-Length", w.encode_request("GET", "/v1/status", "h:1"))

    def test_a_request_that_was_encoded_is_parsed_back_to_what_it_was(self):
        data = w.encode_request("POST", "/v1/ops?x=1", "h:1", [("X-A", "b c")], b"12345")
        parsed, problem = w.parse_request_head(data[:w.find_head_end(data)])
        self.assertIsNone(problem)
        self.assertEqual((parsed.method, parsed.target, parsed.content_length, parsed.headers.get("x-a"), parsed.headers.get("host")), ("POST", "/v1/ops?x=1", 5, "b c", "h:1"))
        self.assertEqual(data[w.find_head_end(data):], b"12345")

    def test_a_line_feed_in_a_header_cannot_add_a_header(self):
        data = w.encode_request("GET", "/a", "h", [("X-A", "v\r\nX-B: 1")])
        parsed, problem = w.parse_request_head(data[:w.find_head_end(data)])
        self.assertIsNone(problem)
        self.assertNotIn("X-B", parsed.headers)

    def test_a_line_feed_in_the_target_cannot_make_a_second_request(self):
        data = w.encode_request("GET", "/a\r\nGET /b", "h")
        self.assertEqual(data.count(b"\r\n\r\n"), 1)
        self.assertEqual(data.count(b"\r\n"), 4, "request line, Host, Connection and the blank line")


class NeverRaisesTest(unittest.TestCase):
    """What arrives from a network is anything: the parser answers with a value or a problem, and never with an exception."""

    VALID = b"POST /v1/ops HTTP/1.0\r\nHost: x\r\nContent-Length: 12\r\nX-P18-Key: root-1\r\nX-P18-Time: 1700000000\r\n\r\n"

    def test_random_bytes(self):
        rng = random.Random(1)
        for _ in range(2000):
            data = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 300)))
            for parse in (w.parse_request_head, w.parse_response_head):
                value, problem = parse(data)
                self.assertTrue((value is None) != (problem is None))

    def test_random_changes_to_a_valid_head(self):
        rng = random.Random(2)
        for _ in range(3000):
            data = bytearray(self.VALID)
            for _ in range(rng.randrange(1, 6)):
                kind = rng.randrange(3)
                at = rng.randrange(len(data))
                if kind == 0:
                    data[at] = rng.randrange(256)
                elif kind == 1:
                    del data[at]
                else:
                    data.insert(at, rng.choice(b"\r\n :\t"))
            value, problem = w.parse_request_head(bytes(data))
            self.assertTrue((value is None) != (problem is None))
            if problem is not None:
                self.assertIn(problem.status, (400, 414, 417, 431, 501, 505))

    def test_every_prefix_of_a_valid_head_is_incomplete_or_a_problem_and_only_the_whole_is_a_request(self):
        for cut in range(len(self.VALID)):
            value, problem = w.parse_request_head(self.VALID[:cut])
            self.assertIsNone(value, cut)
        self.assertIsNotNone(w.parse_request_head(self.VALID)[0])


if __name__ == "__main__":
    unittest.main()
