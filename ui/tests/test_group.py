"""The state of the group: what ray_demo prints, and the poll of the nodes."""
import unittest

from p18ui.group import FAILED, STARTING, STOPPED, STOPPING, UP, Group, failure_reason, node_order

TABLE = ["starting 3 nodes as Ray actors (files in /tmp/p18) ...",
         "node  DNS (UDP and TCP)      administration (HTTP)",
         "n0    127.0.0.1:38496        127.0.0.1:42010",
         "n1    127.0.0.1:59527        127.0.0.1:42621",
         "n2    127.0.0.1:58406        127.0.0.1:53278",
         "",
         "The nodes are up. From another terminal, with PYTHONPATH=src:"]


def status(role="follower", leader="n0", applied=1, regime="fresh", term=1):
    return {"role": role, "leader": leader, "last_applied": applied, "commit_index": applied, "last_index": applied, "regime": regime, "term": term,
            "replication": {"n1": {"match_index": applied, "lag_entries": 0}} if role == "leader" else {}}


class Fake:
    """Answers of the nodes by admin port, which a test changes between polls."""

    def __init__(self):
        self.status, self.zones, self.bodies, self.zone_calls = {}, [], {}, 0

    def fetch_status(self, port):
        return self.status.get(port)

    def fetch_zones(self, port):
        return self.zones

    def fetch_zone(self, port, name):
        self.zone_calls += 1
        return self.bodies.get(name)


def started(fake=None):
    fake = fake or Fake()
    group = Group(fake.fetch_status, fake.fetch_zones, fake.fetch_zone)
    group.begin(3)
    for line in TABLE:
        group.feed(line)
    return group, fake


class FeedTest(unittest.TestCase):
    def test_the_nodes_appear_as_their_lines_are_printed(self):
        group = Group()
        group.begin(3)
        self.assertEqual((group.state, group.snapshot()["nodes"]), (STARTING, []))
        group.feed(TABLE[2])
        group.feed(TABLE[3])
        nodes = group.snapshot()["nodes"]
        self.assertEqual([(n["id"], n["dns"], n["admin"], n["up"]) for n in nodes], [("n0", 38496, 42010, False), ("n1", 59527, 42621, False)])
        self.assertEqual(group.state, STARTING)

    def test_the_line_that_says_they_are_up_makes_the_group_up(self):
        group, _ = started()
        self.assertEqual(group.state, UP)
        self.assertEqual(len(group.snapshot()["nodes"]), 3)

    def test_other_lines_are_ignored(self):
        group = Group()
        group.begin(3)
        for line in ["node  DNS (UDP and TCP)      administration (HTTP)", "n0 garbage", "n0    127.0.0.1:x        127.0.0.1:1", "(raylet) n1    a:1  b:2"]:
            group.feed(line)
        self.assertEqual(group.snapshot()["nodes"], [])

    def test_lines_are_ignored_when_the_group_is_not_starting(self):
        group = Group()
        group.feed(TABLE[2])
        self.assertEqual(group.snapshot()["nodes"], [])

    def test_ports_are_in_node_order(self):
        group = Group()
        group.begin(11)
        for i in (10, 2, 1):
            group.feed("n%d    127.0.0.1:%d        127.0.0.1:%d" % (i, 5000 + i, 6000 + i))
        self.assertEqual([p[0] for p in group.ports()], ["n1", "n2", "n10"])
        self.assertEqual(group.ports({"n2"}), [("n2", 5002, 6002)])
        self.assertEqual(node_order("n12"), 12)


class PollTest(unittest.TestCase):
    def test_a_node_that_answers_is_up_with_its_role_and_one_that_does_not_is_down(self):
        group, fake = started()
        fake.status = {42010: status("leader", "n0", 3), 42621: status("follower", "n0", 3)}
        group.poll_once()
        by = {n["id"]: n for n in group.snapshot()["nodes"]}
        self.assertEqual((by["n0"]["up"], by["n0"]["role"], by["n0"]["term"], by["n0"]["regime"]), (True, "leader", 1, "fresh"))
        self.assertEqual((by["n1"]["up"], by["n1"]["role"], by["n1"]["leader"]), (True, "follower", "n0"))
        self.assertEqual((by["n2"]["up"], by["n2"]["role"]), (False, None))
        self.assertEqual((by["n0"]["seen"], by["n1"]["seen"], by["n2"]["seen"]), (True, True, False))  # n2 has not answered yet: starting, not down
        self.assertEqual((group.leader(), group.snapshot()["leader"]), ("n0", "n0"))

    def test_there_is_no_leader_until_a_node_says_it_is_one(self):
        group, fake = started()
        fake.status = {42010: status("follower", None), 42621: status("candidate", None)}
        group.poll_once()
        self.assertIsNone(group.leader())

    def test_a_node_that_stops_answering_goes_down(self):
        group, fake = started()
        fake.status = {42010: status("leader"), 42621: status(), 53278: status()}
        group.poll_once()
        del fake.status[42621]
        group.poll_once()
        by = {n["id"]: n for n in group.snapshot()["nodes"]}
        self.assertFalse(by["n1"]["up"])
        self.assertTrue(by["n1"]["seen"])  # it answered before: it is down, not starting
        self.assertTrue(by["n2"]["up"])

    def test_an_index_that_grows_on_a_follower_is_a_replication_event_from_the_leader(self):
        group, fake = started()
        fake.status = {42010: status("leader", applied=3), 42621: status(applied=3), 53278: status(applied=3)}
        group.poll_once()
        self.assertEqual(group.snapshot()["events"], [])  # the first look is not an event
        fake.status = {42010: status("leader", applied=4), 42621: status(applied=4), 53278: status(applied=3)}
        group.poll_once()
        events = group.snapshot()["events"]
        self.assertEqual([(e["from"], e["to"], e["index"]) for e in events], [("n0", "n1", 4)])
        fake.status = {42010: status("leader", applied=5), 42621: status(applied=5), 53278: status(applied=5)}
        group.poll_once()
        events = group.snapshot()["events"]
        self.assertEqual([(e["to"], e["index"]) for e in events], [("n1", 4), ("n1", 5), ("n2", 5)])
        self.assertEqual([e["seq"] for e in events], sorted({e["seq"] for e in events}))

    def test_the_zones_are_read_from_the_leader_and_the_body_only_when_the_version_changes(self):
        group, fake = started()
        fake.status = {42010: status("leader")}
        fake.zones = [{"zone": "example.test.", "version": 5, "hash": "abc"}]
        fake.bodies = {"example.test.": {"records": [{"name": "www.example.test.", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}]}}
        group.poll_once()
        group.poll_once()
        self.assertEqual(fake.zone_calls, 1)
        zone = group.snapshot()["zones"][0]
        self.assertEqual((zone["zone"], zone["version"], zone["total"]), ("example.test.", 5, 1))
        fake.zones = [{"zone": "example.test.", "version": 6, "hash": "def"}]
        group.poll_once()
        self.assertEqual(fake.zone_calls, 2)
        fake.zones = []
        group.poll_once()
        self.assertEqual(group.snapshot()["zones"], [])

    def test_with_no_leader_the_zones_are_not_asked(self):
        group, fake = started()
        fake.status = {42010: status("follower", None)}
        fake.zones = [{"zone": "z.", "version": 1, "hash": "h"}]
        group.poll_once()
        self.assertEqual(fake.zone_calls, 0)

    def test_a_stopped_group_is_not_polled(self):
        called = []
        group = Group(lambda port: called.append(port))
        group.poll_once()
        self.assertEqual(called, [])


class FailureReasonTest(unittest.TestCase):
    def test_the_line_that_names_the_error_wins_over_the_frames_of_the_traceback_after_it(self):
        lines = ["starting 3 nodes ...", "ray.exceptions.GetTimeoutError: Get timed out: some object(s) not ready.",
                 "(raylet) Traceback (most recent call last):", '(raylet)   File "/usr/local/lib/python3.10/site-packages/ray/_private/state.py", line 971, in get_node',
                 "(raylet)     node_info = ray._private.services.get_node("]
        self.assertEqual(failure_reason(lines), "ray.exceptions.GetTimeoutError: Get timed out: some object(s) not ready.")

    def test_the_last_error_is_the_one_that_counts(self):
        self.assertEqual(failure_reason(["ValueError: first", "KeyError: 'second'", "  File x"]), "KeyError: 'second'")

    def test_a_message_that_starts_with_error_counts_even_if_it_has_no_exception_name(self):
        self.assertEqual(failure_reason(["error: this prototype runs on Ray, which is not installed", "  "]), "error: this prototype runs on Ray, which is not installed")

    def test_with_no_error_named_it_is_the_last_line_that_is_not_empty(self):
        self.assertEqual(failure_reason(["one", "two", "", "   "]), "two")
        self.assertEqual(failure_reason([]), "")

    def test_a_file_name_that_has_error_in_it_is_not_an_error_line(self):
        self.assertEqual(failure_reason(["boom", "  File 'errorhook.py', line 3, in handler"]), "File 'errorhook.py', line 3, in handler")

    def test_it_is_cut_to_a_line_that_fits(self):
        self.assertEqual(len(failure_reason(["Error: " + "x" * 500])), 200)


class EndTest(unittest.TestCase):
    def test_stopping_on_purpose_ends_stopped_with_nothing_left_on_the_diagram(self):
        group, fake = started()
        group.stopping()
        self.assertEqual(group.state, STOPPING)
        group.ended(True, False)
        self.assertEqual((group.state, group.snapshot()["nodes"], group.snapshot()["note"]), (STOPPED, [], ""))

    def test_a_command_that_fails_leaves_the_group_failed_with_its_last_line(self):
        group, _ = started()
        group.ended(False, False, "ray is not installed")
        snap = group.snapshot()
        self.assertEqual((snap["state"], snap["note"], snap["nodes"]), (FAILED, "ray is not installed", []))
        self.assertEqual(snap["note_key"], "failed")  # the page says "failed" in its language and adds what the command printed

    def test_a_command_that_ends_by_itself_is_stopped_with_a_note(self):
        group, _ = started()
        group.ended(True, False)
        self.assertEqual((group.state, group.snapshot()["note"], group.snapshot()["note_key"]), (STOPPED, "the command ended", "ended"))

    def test_begin_forgets_the_previous_group(self):
        group, fake = started()
        fake.status = {42010: status("leader", applied=2)}
        group.poll_once()
        group.begin(5)
        snap = group.snapshot()
        self.assertEqual((snap["state"], snap["expected"], snap["nodes"], snap["events"], snap["zones"]), (STARTING, 5, [], [], []))


if __name__ == "__main__":
    unittest.main()
