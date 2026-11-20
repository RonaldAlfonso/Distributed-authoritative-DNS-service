# Golden signed requests (administrative interface)

`auth.json` has signed administrative requests and their signed answers, as `docs/design/data-persistence-security.md` section 8.2 defines them. They are shared by the Python and the Go versions.

The file has `secret`, the HMAC key in hexadecimal (public and only for tests), and a list of vectors. Each vector has:

- `id`, `description`.
- The request: `method`, `target` (the path and query as sent), `time` (the `X-P18-Time` header), `key_id` (the `X-P18-Key` header) and `body` (ASCII text).
- `string_to_sign`: the exact text that is signed, five lines joined by a line feed.
- `signature`: the `X-P18-Signature` header, lowercase hexadecimal HMAC-SHA256 of `string_to_sign` under the key.
- `answer`: `status`, `body` and `signature`, the `X-P18-Response-Signature` header: HMAC-SHA256 under the same key of the request signature, the status and the SHA-256 of the answer body, joined by line feeds.

A signer must produce exactly `string_to_sign` and `signature` from the request, and a node must accept each request at the time `time`.

`build_auth.py` writes the file, and `--check` fails if it is out of date. The signatures come from `p18.core.auth`. `tests/test_auth_golden.py` also checks every signature with `openssl dgst -sha256 -mac HMAC`, so they do not rest on our own code alone.
