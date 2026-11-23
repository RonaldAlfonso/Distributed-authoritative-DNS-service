"""Make and remove the keys of the administrative interface (DS-03 8.3).

    PYTHONPATH=src python3 -m p18.adapters.admin_keys add --file admin-keys.json --principal alice \
        --key-id alice-1 --grant example.com.=read,write --grant '*=read' --credentials alice-1.json
    PYTHONPATH=src python3 -m p18.adapters.admin_keys add --file admin-keys.json --principal alice \
        --key-id alice-2 --credentials alice-2.json
    PYTHONPATH=src python3 -m p18.adapters.admin_keys remove --file admin-keys.json --key-id alice-1

``add`` makes a secret of 32 random bytes with ``secrets`` (which the core may not use) and puts it in the key file.
A new identity needs at least one grant. A known identity gets one more key and keeps its grants, which is the first
step of replacing a key: give the identity a second key, move the client to it, then ``remove`` the old one. The
grants of a known identity are changed by editing the file. ``add`` also writes the credentials file that the
administrator gives to ``p18.adapters.admin_client``. The secret is never printed.

Both files are written with permission 0600 (owner only) through a temporary file and a rename, so a crash never
leaves half a file, and an existing credentials file is never overwritten. The key file is read back with
``p18.core.auth.read_keys`` before it is written, so the tool never writes a file that a node would refuse. The file
must then be copied to every node.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import secrets
import sys

from p18.core import auth

EMPTY = {"format": auth.FORMAT_VERSION, "identities": []}


def parse_grant(text: str) -> tuple[dict | None, str | None]:
    """A grant from ``ZONE=PERMISSION,PERMISSION``, for example ``example.com.=read,write`` or ``*=read``."""
    zone, sign, allow = text.rpartition("=")
    if not sign or not zone or not allow:
        return None, "a grant is ZONE=PERMISSION,PERMISSION, for example example.com.=read,write"
    return {"zone": zone, "allow": allow.split(",")}, None


def add_key(document: dict, principal: str, key_id: str, secret_hex: str,
            grants: list) -> tuple[dict | None, str | None]:
    """The document with one more key: for a new identity with ``grants``, or for a known one, whose grants stay."""
    document = copy.deepcopy(document)
    identities = document.get("identities")
    if not isinstance(identities, list):
        return None, "the key file has no list of identities"
    for identity in identities:
        if isinstance(identity, dict) and key_id in identity.get("keys", {}):
            return None, "the key ID %r is already in the file" % key_id
    known = next((i for i in identities if isinstance(i, dict) and i.get("principal") == principal), None)
    if known is None:
        if not grants:
            return None, "%s is a new identity: give it at least one --grant" % principal
        identities.append({"principal": principal, "keys": {key_id: secret_hex}, "grants": grants})
    else:
        if grants:
            return None, "%s exists: add does not change its grants; edit the file for that" % principal
        known["keys"][key_id] = secret_hex
    return _checked(document)


def remove_key(document: dict, key_id: str) -> tuple[dict | None, str | None]:
    """The document without a key. The last key of an identity is not removed: remove the identity by hand."""
    document = copy.deepcopy(document)
    for identity in document.get("identities", []):
        keys = identity.get("keys", {}) if isinstance(identity, dict) else {}
        if key_id in keys:
            if len(keys) == 1:
                return None, "%r is the last key of %s; remove the identity by hand" % (key_id, identity["principal"])
            del keys[key_id]
            return _checked(document)
    return None, "no key %r in the file" % key_id


def _checked(document: dict) -> tuple[dict | None, str | None]:
    _, error = auth.read_keys(encode(document))
    return (document, None) if error is None else (None, error)


def encode(document: dict) -> bytes:
    return (json.dumps(document, indent=2) + "\n").encode("utf-8")


def write_private(path: str, data: bytes, overwrite: bool) -> str | None:
    """Write ``data`` to ``path`` for its owner only (0600). Returns why it failed, or None.

    The data goes to a temporary file, which is made private before a byte of the secret is in it, synced, then moved
    into place, so a crash never leaves half a file. With ``overwrite`` False an existing file is kept: the move is a
    hard link, which fails if the name exists, so the check and the move are one step and nothing can slip in between.
    """
    temporary = path + ".tmp"
    try:
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.fchmod(fd, 0o600)  # a temporary file left by a crash keeps its old permissions otherwise
            view = memoryview(data)
            while view:
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        if overwrite:
            os.replace(temporary, path)
            return None
        try:
            os.link(temporary, path)
        except FileExistsError:
            return "%s exists; it is never overwritten" % path
        finally:
            os.unlink(temporary)
    except OSError as error:
        return str(error)
    return None


def main(argv=None, out=sys.stdout, err=sys.stderr) -> int:
    parser = argparse.ArgumentParser(prog="p18.adapters.admin_keys", description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("add", help="make a key for a new or a known identity")
    add.add_argument("--file", required=True, help="the key file of the nodes, admin-keys.json")
    add.add_argument("--principal", required=True)
    add.add_argument("--key-id", required=True)
    add.add_argument("--grant", action="append", default=[], help="ZONE=PERMISSION,... (a new identity needs one)")
    add.add_argument("--credentials", required=True, help="where to write the credentials of the new key")
    remove = commands.add_parser("remove", help="remove a key that is no longer used")
    remove.add_argument("--file", required=True)
    remove.add_argument("--key-id", required=True)
    args = parser.parse_args(argv)

    if os.path.exists(args.file):
        with open(args.file, "rb") as handle:
            data = handle.read()
        _, error = auth.read_keys(data)
        if error is not None:
            print("%s: %s" % (args.file, error), file=err)
            return 1
        document = json.loads(data.decode("utf-8"))
    elif args.command == "add":
        document = copy.deepcopy(EMPTY)
    else:
        print("%s does not exist" % args.file, file=err)
        return 1

    if args.command == "remove":
        document, error = remove_key(document, args.key_id)
        if error is None:
            error = write_private(args.file, encode(document), overwrite=True)
        if error is not None:
            print(error, file=err)
            return 1
        print("removed key %s from %s; copy it to every node" % (args.key_id, args.file), file=out)
        return 0

    grants = []
    for text in args.grant:
        grant, error = parse_grant(text)
        if error is not None:
            print(error, file=err)
            return 1
        grants.append(grant)
    secret = secrets.token_bytes(auth.SECRET_BYTES).hex()
    document, error = add_key(document, args.principal, args.key_id, secret, grants)
    if error is not None:
        print(error, file=err)
        return 1
    # The credentials first: if they cannot be written, the key file is left as it was.
    credentials = json.dumps({"key_id": args.key_id, "secret": secret}).encode("utf-8") + b"\n"
    error = write_private(args.credentials, credentials, overwrite=False) or \
        write_private(args.file, encode(document), overwrite=True)
    if error is not None:
        print(error, file=err)
        return 1
    print("added key %s for %s to %s; credentials in %s; copy %s to every node"
          % (args.key_id, args.principal, args.file, args.credentials, args.file), file=out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
