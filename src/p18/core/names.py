"""Domain names as sequences of binary labels.

A name is a sequence of labels of 1 to 63 octets whose wire form fits in 255
octets (RFC 1035 section 2.3.4, RFC 2181 section 11). Any octet is allowed in
a label. Comparison is ASCII case-insensitive and the original case is kept
(RFC 1035 section 2.3.3). The root name has no labels.

Constructors return ``(value, error)``; ``error`` is ``None`` on success.
"""
from __future__ import annotations

MAX_LABEL_LENGTH = 63
MAX_WIRE_LENGTH = 255


def fold(label: bytes) -> bytes:
    """Lower-case the ASCII letters of a label; every other octet is unchanged."""
    return bytes(b + 32 if 65 <= b <= 90 else b for b in label)


_ESCAPED = frozenset(b'.\\;()"@$')


class Name:
    """An immutable domain name. Build it with make_name or parse_name."""

    __slots__ = ("labels", "key")

    def __init__(self, labels: tuple[bytes, ...]) -> None:
        self.labels = labels
        self.key = tuple(fold(label) for label in labels)

    @property
    def wire_length(self) -> int:
        """Octets of the uncompressed wire form: length octets, labels and the root octet."""
        return sum(len(label) + 1 for label in self.labels) + 1

    def is_subdomain_of(self, other: Name) -> bool:
        """True if this name equals other or lies below it."""
        n = len(other.key)
        return n <= len(self.key) and self.key[len(self.key) - n:] == other.key

    def parent(self) -> Name:
        """The name without its first label. The parent of the root is the root."""
        return Name(self.labels[1:])

    def to_text(self) -> str:
        """Master-file form, always ending in a dot. Unprintable octets become \\DDD."""
        if not self.labels:
            return "."
        parts = []
        for label in self.labels:
            out = []
            for b in label:
                if b in _ESCAPED:  # the characters that mean something in a master file: a label, a comment, a group, a string, the origin, a directive
                    out.append("\\" + chr(b))
                elif 0x21 <= b <= 0x7E:
                    out.append(chr(b))
                else:
                    out.append("\\%03d" % b)
            parts.append("".join(out))
        return ".".join(parts) + "."

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Name) and self.key == other.key

    def __hash__(self) -> int:
        return hash(self.key)

    def __repr__(self) -> str:
        return "Name(%r)" % self.to_text()


ROOT = Name(())


def make_name(labels) -> tuple[Name | None, str | None]:
    """Validate a sequence of labels and build a name."""
    checked = []
    for label in labels:
        if not isinstance(label, (bytes, bytearray)):
            return None, "label is not bytes"
        if len(label) == 0:
            return None, "empty label"
        if len(label) > MAX_LABEL_LENGTH:
            return None, "label longer than %d octets" % MAX_LABEL_LENGTH
        checked.append(bytes(label))
    name = Name(tuple(checked))
    if name.wire_length > MAX_WIRE_LENGTH:
        return None, "name longer than %d octets" % MAX_WIRE_LENGTH
    return name, None


def _is_digit(ch: str) -> bool:
    return "0" <= ch <= "9"


def parse_name(text: str) -> tuple[Name | None, str | None]:
    """Parse the master-file form. Supports \\. \\\\ and \\DDD escapes.

    A trailing dot is accepted and optional: names are always absolute here.
    "." is the root. Non-ASCII characters are encoded as UTF-8.
    """
    if text == ".":
        return ROOT, None
    if text == "":
        return None, "empty name"
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:  # a lone surrogate, which JSON allows in a string and UTF-8 does not
        return None, "a character that cannot be encoded as UTF-8"
    labels = []
    current = bytearray()
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "\\":
            if i + 1 >= n:
                return None, "dangling backslash"
            if _is_digit(text[i + 1]):
                digits = text[i + 1:i + 4]
                if len(digits) < 3 or not all(_is_digit(d) for d in digits):
                    return None, "\\DDD escape needs three digits"
                value = int(digits)
                if value > 255:
                    return None, "\\DDD escape above 255"
                current.append(value)
                i += 4
            else:
                current.extend(text[i + 1].encode("utf-8"))
                i += 2
        elif ch == ".":
            if not current:
                return None, "empty label"
            labels.append(bytes(current))
            current = bytearray()
            i += 1
        else:
            current.extend(ch.encode("utf-8"))
            i += 1
    if current:
        labels.append(bytes(current))
    return make_name(labels)
