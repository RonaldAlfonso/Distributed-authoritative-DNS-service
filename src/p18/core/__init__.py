"""Portable core (components C1 to C8 of docs/architecture/component-map.md).

Rules from docs/adr/0002-language-and-tooling.md:
- no Ray, no sockets, no threads, no clock and no randomness (P1, P9);
- errors are returned values, not exceptions (P7);
- plain typed records instead of dynamic dictionaries (P8).
"""
