"""The messages that the console gives to a person, each with a stable key.

The server always gives the English text, and with it the key and the parameters, so that the page can show the same message in another language from
its own catalog (``static/i18n.js``, entries ``err.<key>``). A test checks that every key here has its translation there. The parameters that name a
field of a form (``field``) are codes (``ttl``, ``clients``...), not words, for the same reason.
"""
from __future__ import annotations

FIELDS = {"ttl": "the TTL", "clients": "the number of clients", "seconds": "the seconds", "qps": "the rate", "nodes": "the number of nodes",
          "wait": "the wait", "data": "the data", "expected": "the expected data", "address": "the address"}

MESSAGES = {
    # what a form can get wrong
    "zone_empty": "the zone needs a name",
    "zone_bad": "%(name)r is not a zone name: labels of letters, digits, - and _, separated by dots",
    "rname_empty": "the record needs a name (@ for the zone itself)",
    "rname_bad": "%(name)r is not a record name",
    "int_nan": "%(what)s must be a whole number",
    "int_range": "%(what)s must be from %(low)d to %(high)d",
    "values_none": "%(what)s needs at least one value",
    "values_many": "%(what)s: at most %(max)d values",
    "values_bad": "%(what)s: a value is longer than 255 characters or has characters that are not printable ASCII",
    "op_id_bad": "an operation ID is 1 to 64 characters from A-Z a-z 0-9 - _",
    "op_kind": "the operation is one of %(options)s",
    "ns_at": "the name server of a new zone is a name such as ns1",
    "rtype": "the type is one of %(options)s",
    "nodes_size": "the group has %(options)s nodes",
    "clients_no_nodes": "there is no node to ask: start the group first",
    "clients_no_name": "ask for at least one name",
    "clients_names_max": "at most %(max)d names",
    "expect_one_name": "to check the data, ask for exactly one name",
    "one_address": "write one address",
    # what cannot be done now
    "group_state": "the group is %(state)s",
    "group_not_running": "the group is not running",
    "no_leader": "no node is the leader yet: start the group and wait for a leader",
    "no_node": "there is no node %(node)r",
    "no_nodes_named": "there is no node %(nodes)s",
    "nodes_list": "the nodes are a list of node names",
    "dig_missing": "dig is not installed on this machine: use the clients instead",
    "job_not_running": "that job is not running",
    "no_action": "there is no action %(action)r",
    # who asks
    "host": "this address is not the console's",
    "token": "the token is missing or wrong: open the address that the console printed",
    "origin": "the request comes from another origin",
    "too_big": "the request is too big",
    "need_json": "send JSON",
    "not_json": "that is not JSON",
    "not_object": "send a JSON object",
    "not_found": "not found",
    "job_none": "there is no such job",
    "bad_request": "bad request",
}


def render(key: str, params: dict | None = None) -> str:
    shown = dict(params or {})
    if "field" in shown:
        shown["what"] = FIELDS[shown["field"]]
    return MESSAGES[key] % shown


class Problem(Exception):
    """Something to tell the person, with the key that the page translates."""

    def __init__(self, key: str, **params):
        if key not in MESSAGES:
            raise KeyError(key)
        self.key, self.params = key, params
        super().__init__(render(key, params))

    @property
    def payload(self) -> dict:
        return {"error": str(self), "key": self.key, "params": self.params}


class Invalid(Problem, ValueError):
    """A parameter that cannot be used."""


class Conflict(Problem):
    """The action cannot be done now: the message says what to do first."""
