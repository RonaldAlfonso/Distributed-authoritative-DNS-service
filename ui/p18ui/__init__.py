"""The console of the P18 DNS service: a page that starts the nodes, writes to them and simulates clients with the commands of the README.

It is a tool next to the project and not a part of it: it lives in ``ui/``, nothing in ``src/`` or ``tests/`` knows about it, and it uses the project
only by running its commands and, to read the state of the nodes, through ``p18.adapters.admin_client``.
"""
