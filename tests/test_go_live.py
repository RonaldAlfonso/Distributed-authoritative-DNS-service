"""The live harness (``adapters/livecluster.py``) driving a group of Go nodes: the same harness that judges the Python node, through the same
command line, ready line and control channel (docs/architecture/node-process.md).

It runs only when ``P18_NODE_COMMAND`` names the Go node (the CI job of the Go module sets it to ``native/bin/p18-node`` after it builds it):
the suite on Python has no Go toolchain. It checks elections, partitions, a pause, the crash and restart of the leader, and DNS answered in
each regime, on five nodes. The same job runs ``tests/test_livecluster.py`` on Go nodes too: signed writes through the administrative endpoint,
retries, a follower that names the leader, disk faults and restarts.
"""
import os
import shutil
import tempfile
import unittest

from p18.adapters.livecluster import ProcessCluster
from p18.core.codec import CLASS_IN, TYPE_A, Header, Message, Question, encode_message
from p18.core.names import parse_name

QUERY, _ = encode_message(Message(Header(id=1), (Question(parse_name("x.example.")[0], TYPE_A, CLASS_IN),)))


@unittest.skipUnless(os.environ.get("P18_NODE_COMMAND"), "set P18_NODE_COMMAND to the Go node (native/bin/p18-node)")
class GoNodesUnderTheHarnessTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="p18-go-live-")
        cls.c = ProcessCluster(size=5, faults=True, data_dir=cls.dir).start()

    @classmethod
    def tearDownClass(cls):
        cls.c.shutdown()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def agreed_leader(self, ids):
        names = {s.get("leader") for s in (self.c.status(i) for i in ids) if s}
        return names.pop() if len(names) == 1 else None

    def test_elections_partitions_a_pause_and_a_crash(self):
        c = self.c
        leader = c.wait_for_leader(20)
        self.assertIsNotNone(leader, "five Go processes elect a leader")
        self.assertTrue(c.wait_until(c.all_fresh, 15), "and every node is fresh")
        term = c.status(leader)["term"]

        majority = [i for i in c.ids if i != leader]
        c.partition([[leader], majority])
        self.assertTrue(c.wait_until(lambda: self.agreed_leader(majority) not in (None, leader), 20), "the majority elects another leader")
        self.assertTrue(c.wait_until(lambda: c.status(leader)["regime"] != "fresh", 10), "the leader that was cut off is not fresh")
        c.heal()
        self.assertTrue(c.wait_until(c.all_fresh, 20), "after the heal every node is fresh")
        new = self.agreed_leader(c.ids)
        self.assertGreater(c.status(new)["term"], term)

        follower = next(i for i in c.ids if i != new)
        c.fault(follower, {"do": "pause"})
        self.assertIsNone(c.observe(follower, QUERY), "a paused node answers no query")
        c.fault(follower, {"do": "resume"})
        self.assertTrue(c.wait_until(c.all_fresh, 20))

        c.stop_node(new)
        rest = [i for i in c.ids if i != new]
        self.assertTrue(c.wait_until(lambda: self.agreed_leader(rest) not in (None, new), 20), "the other four elect another leader")
        c.start_node(new)
        self.assertTrue(c.wait_until(c.all_fresh, 30), "the killed node restarts on its files and every node is fresh")
        seen = c.observe(c.ids[0], QUERY)
        self.assertEqual(seen["regime"], "fresh")


if __name__ == "__main__":
    unittest.main()
