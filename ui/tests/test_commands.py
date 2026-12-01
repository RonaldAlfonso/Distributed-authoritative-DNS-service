"""The fixed commands of the console and the checks on what goes into them."""
import json
import shlex
import unittest

from p18ui import commands
from p18ui.commands import Invalid, Settings

S = Settings(root="/repo", group_dir="/tmp/p18", python="/usr/bin/python3", ray_python="/venv/bin/python")


class ZoneAndRecordNamesTest(unittest.TestCase):
    def test_a_zone_name_gets_its_trailing_dot(self):
        self.assertEqual(commands.zone_name("example.test"), "example.test.")
        self.assertEqual(commands.zone_name(" Example.Test. "), "Example.Test.")

    def test_what_is_not_a_zone_name_is_refused(self):
        for bad in ("", "  ", "a b.test.", "a..test.", "x;y.test.", "a/b.test.", "$(id).test.", "x" * 64 + ".test.", "*.test.", "é.test.", "a" * 300):
            with self.assertRaises(Invalid, msg=bad[:30]):
                commands.zone_name(bad)

    def test_a_record_name_is_at_a_relative_name_or_an_absolute_one(self):
        self.assertEqual(commands.record_name("@"), "@")
        self.assertEqual(commands.record_name("www"), "www")
        self.assertEqual(commands.record_name("*.dev"), "*.dev")
        self.assertEqual(commands.record_name("www.example.test."), "www.example.test.")
        for bad in ("", "a b", "a;b", "a..b", "$x"):
            with self.assertRaises(Invalid, msg=bad):
                commands.record_name(bad)


class OperationTest(unittest.TestCase):
    def test_put_rrset(self):
        form = {"kind": "put_rrset", "zone": "example.test", "name": "www", "type": "a", "ttl": "60", "rdata": "192.0.2.10"}
        self.assertEqual(commands.build_operation(form), {"kind": "put_rrset", "zone": "example.test.", "name": "www", "type": "A", "ttl": 60,
                                                          "rdata": ["192.0.2.10"]})

    def test_rdata_is_a_list_or_lines_or_commas_without_the_empty_ones(self):
        base = {"kind": "put_rrset", "zone": "z.test.", "name": "x", "type": "A", "ttl": 5}
        self.assertEqual(commands.build_operation({**base, "rdata": "1.1.1.1, 2.2.2.2\n3.3.3.3,,"})["rdata"], ["1.1.1.1", "2.2.2.2", "3.3.3.3"])
        self.assertEqual(commands.build_operation({**base, "rdata": ["1.1.1.1", " "]})["rdata"], ["1.1.1.1"])

    def test_delete_rrset_and_delete_zone(self):
        self.assertEqual(commands.build_operation({"kind": "delete_rrset", "zone": "z.test.", "name": "www", "type": "A"}),
                         {"kind": "delete_rrset", "zone": "z.test.", "name": "www", "type": "A"})
        self.assertEqual(commands.build_operation({"kind": "delete_zone", "zone": "z.test"}), {"kind": "delete_zone", "zone": "z.test."})

    def test_create_zone_takes_the_soa_of_the_readme(self):
        op = commands.build_operation({"kind": "create_zone", "zone": "example.test", "ns": "ns1", "ttl": 300})
        self.assertEqual(op, {"kind": "create_zone", "zone": "example.test.", "ttl": 300, "ns": ["ns1"],
                              "soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}})

    def test_what_cannot_be_sent_is_refused_before_it_is_sent(self):
        good = {"kind": "put_rrset", "zone": "z.test.", "name": "www", "type": "A", "ttl": 60, "rdata": "1.2.3.4"}
        cases = [{"kind": "batch"}, {"kind": "drop"}, {**good, "type": "SOA"}, {**good, "ttl": 0}, {**good, "ttl": "x"}, {**good, "ttl": 2**31},
                 {**good, "rdata": ""}, {**good, "rdata": "x" * 256}, {**good, "rdata": "tab\there"}, {**good, "rdata": "é"},
                 {**good, "rdata": ",".join(str(i) for i in range(17))}, {**good, "zone": "bad zone"}, {"kind": "create_zone", "zone": "z.test.", "ns": "@"}]
        for form in cases:
            with self.assertRaises(Invalid, msg=str(form)[:60]):
                commands.build_operation(form)

    def test_an_operation_id_is_checked(self):
        self.assertEqual(commands.operation_id("ui-zone_1"), "ui-zone_1")
        for bad in ("", "a b", "x" * 65, "a;b", "../x"):
            with self.assertRaises(Invalid):
                commands.operation_id(bad)


class CommandLinesTest(unittest.TestCase):
    def test_start_group_is_the_command_of_the_readme(self):
        c = commands.start_group(S, 3)
        self.assertEqual(c.argv, ("/venv/bin/python", "-m", "p18.adapters.ray_demo", "--nodes", "3", "--no-demo", "--dir", "/tmp/p18"))
        self.assertTrue(c.display.startswith("PYTHONPATH=src "))
        self.assertIn("-m p18.adapters.ray_demo --nodes 3 --no-demo --dir /tmp/p18", c.display)
        self.assertEqual(dict(c.env), {"PYTHONPATH": "/repo/src"})

    def test_only_the_sizes_that_ray_demo_accepts(self):
        for n in (3, 5, 7, 9, "5"):
            commands.start_group(S, n)
        for n in (0, 1, 2, 4, 10, "x", None):
            with self.assertRaises(Invalid, msg=str(n)):
                commands.start_group(S, n)

    def test_submit_is_the_admin_client_command(self):
        op = {"kind": "put_rrset", "zone": "z.test.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.99"]}
        c = commands.submit(S, 41000, "r1", op)
        self.assertEqual(c.argv[:8], ("/usr/bin/python3", "-m", "p18.adapters.admin_client", "--node", "127.0.0.1:41000", "--credentials",
                                      "/tmp/p18/keys/root.json", "submit"))
        self.assertEqual(c.argv[8], "r1")
        self.assertEqual(json.loads(c.argv[9]), op)
        self.assertEqual(len(c.argv), 10)

    def test_what_a_person_types_is_one_argument_and_never_a_second_command(self):
        nasty = '"; touch /tmp/pwned; echo "'
        op = commands.build_operation({"kind": "put_rrset", "zone": "z.test.", "name": "x", "type": "TXT", "ttl": 5, "rdata": [nasty, "$(id)", "`id`"]})
        c = commands.submit(S, 41000, "r1", op)
        self.assertEqual(len(c.argv), 10)  # still: python -m module --node N --credentials F submit ID JSON
        self.assertEqual(json.loads(c.argv[9])["rdata"], [nasty, "$(id)", "`id`"])
        # the display is what a terminal would take: it must read back as the same arguments, with no loose word
        words = shlex.split(c.display.replace("PYTHONPATH=src ", "", 1))
        self.assertEqual(words[1:], list(c.argv[1:]))

    def test_the_display_reads_back_as_the_arguments_for_every_command(self):
        made = [commands.start_group(S, 5), commands.show_zone(S, 41000, "z.test"), commands.sleep(1), commands.dig(S, 5300, "www.z.test", "A"),
                commands.clients(S, [5301, 5302], {"name": "www.z.test.", "clients": 2, "seconds": 3, "expect": ["1.1.1.1", "it's"]})]
        for c in made:
            words = shlex.split(c.display.replace("PYTHONPATH=src ", "", 1))
            self.assertEqual(words[1:], list(c.argv[1:]), c.display)

    def test_dig_and_sleep(self):
        self.assertEqual(commands.dig(S, 5300, "www.z.test", "aaaa").argv, ("dig", "@127.0.0.1", "-p", "5300", "www.z.test.", "AAAA", "+norecurse", "+short",
                                                                        "+time=2", "+tries=1"))
        with self.assertRaises(Invalid):
            commands.dig(S, 5300, "www.z.test", "ANY")
        self.assertEqual(commands.sleep(1).argv, ("sleep", "1"))
        with self.assertRaises(Invalid):
            commands.sleep(99)


class ClientsCommandTest(unittest.TestCase):
    def test_the_clients_command(self):
        c = commands.clients(S, [5301, 5302], {"name": "www.z.test.", "clients": "8", "seconds": "10"})
        self.assertEqual(c.argv, ("/usr/bin/python3", "-m", "p18.adapters.clients", "--node", "127.0.0.1:5301", "--node", "127.0.0.1:5302", "--name",
                                  "www.z.test.", "--type", "A", "--clients", "8", "--seconds", "10", "--json"))

    def test_a_rate_and_the_data_to_expect(self):
        c = commands.clients(S, [5301], {"names": ["a.z.test"], "type": "mx", "clients": 4, "seconds": 3, "qps": 200, "expect": "10 mail.z.test."})
        self.assertIn("--qps", c.argv)
        self.assertEqual(c.argv[c.argv.index("--qps") + 1], "200")
        self.assertEqual(c.argv[c.argv.index("--expect") + 1], "10 mail.z.test.")
        self.assertEqual(c.argv[-1], "--json")

    def test_expect_needs_one_name(self):
        with self.assertRaises(Invalid):
            commands.clients(S, [5301], {"names": ["a.z.test", "b.z.test"], "expect": "1.2.3.4"})

    def test_the_limits(self):
        base = {"name": "www.z.test.", "clients": 8, "seconds": 10}
        for key, bad in (("clients", 0), ("clients", 65), ("seconds", 0), ("seconds", 61), ("qps", -1), ("qps", 20001), ("type", "ANY"), ("clients", "x")):
            with self.assertRaises(Invalid, msg="%s=%r" % (key, bad)):
                commands.clients(S, [5301], {**base, key: bad})
        with self.assertRaises(Invalid):
            commands.clients(S, [], base)
        with self.assertRaises(Invalid):
            commands.clients(S, [5301], {"names": ["a%d.z.test" % i for i in range(9)]})
        with self.assertRaises(Invalid):
            commands.clients(S, [5301], {"names": []})


if __name__ == "__main__":
    unittest.main()
