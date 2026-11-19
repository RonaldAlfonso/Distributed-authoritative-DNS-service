# Golden frames (inter-node messages)

`frames.json` has one frame for each of the 8 message types of the inter-node protocol (`docs/architecture/architecture.md` section 4), and two signed ones. They are shared by the Python and the Go versions.

Each vector has:

- `id`, `description`, `type` (the type octet of the frame).
- `key`: the HMAC key in hexadecimal, or `null` for an unsigned frame. The key is public and only for tests.
- `frame`: the whole frame as hexadecimal: 12 octets of header, the canonical JSON body, and the 32-octet MAC if signed.
- `body`: the decoded body. A receiver must read exactly these fields from `frame`, and a sender that encodes these fields must produce exactly `frame`.

The cluster is `p18-test`. `build_frames.py` writes the file, and `--check` fails if it is out of date. The bytes come from the Python encoder. The MAC of the signed vectors was also checked with `openssl dgst -sha256 -mac HMAC -macopt hexkey:...`, so that part does not rest on our own code.
