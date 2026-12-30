"""Los comandos fijos: lo que se revisa, y la lista de argumentos que sale de cada modelo."""
import json
import unittest

from p18ui import commands
from p18ui.commands import Invalid, Settings

S = Settings(root="/repo", group_dir="/tmp/p18", python="/usr/bin/python3", name="p18t", dns_port=5401, admin_port=8901)
NODE = {"id": "n2", "container": "p18t-n2", "ip": "10.77.0.12", "dns_port": 5402, "admin_port": 8902}


def key(call, *args, **kwargs):
    """La clave del mensaje con el que se rechaza la llamada."""
    try:
        call(*args, **kwargs)
    except Invalid as error:
        return error.key
    raise AssertionError("no se rechazó")


class ChecksTest(unittest.TestCase):
    def test_a_zone_name_ends_with_a_dot(self):
        self.assertEqual(commands.zone_name("example.test"), "example.test.")
        self.assertEqual(commands.zone_name(" example.test. "), "example.test.")

    def test_a_bad_zone_name_is_refused(self):
        self.assertEqual(key(commands.zone_name, ""), "zone_empty")
        for bad in ("a..b", "a b", "*.example", "x;rm", "a" * 64 + ".test"):
            self.assertEqual(key(commands.zone_name, bad), "zone_bad", bad)

    def test_a_record_name(self):
        self.assertEqual(commands.record_name("@"), "@")
        self.assertEqual(commands.record_name("www"), "www")
        self.assertEqual(key(commands.record_name, ""), "rname_empty")
        self.assertEqual(key(commands.record_name, "a b"), "rname_bad")

    def test_numbers_and_their_range(self):
        self.assertEqual(commands.integer(" 7 ", "ttl", 1, 10), 7)
        self.assertEqual(key(commands.integer, "x", "ttl", 1, 10), "int_nan")
        self.assertEqual(key(commands.integer, 11, "ttl", 1, 10), "int_range")

    def test_values(self):
        self.assertEqual(commands.values("192.0.2.1, 192.0.2.2\n192.0.2.3", "data"), ["192.0.2.1", "192.0.2.2", "192.0.2.3"])
        self.assertEqual(key(commands.values, " , ", "data"), "values_none")
        self.assertEqual(key(commands.values, ["x"] * 17, "data"), "values_many")
        self.assertEqual(key(commands.values, ["ñ"], "data"), "values_bad")

    def test_the_group_sizes(self):
        for n in (3, 5, 7, 9):
            self.assertEqual(commands.node_count(str(n)), n)
        self.assertEqual(key(commands.node_count, 4), "nodes_size")
        self.assertEqual(key(commands.node_count, 11), "int_range")

    def test_a_node_name(self):
        self.assertEqual(commands.node_id("n3"), "n3")
        for bad in ("", "n", "node1", "n123", "n1;x", "../n1"):
            self.assertEqual(key(commands.node_id, bad), "no_node", bad)

    def test_an_operation_id(self):
        self.assertEqual(commands.operation_id("ui-put-1"), "ui-put-1")
        self.assertEqual(key(commands.operation_id, "a b"), "op_id_bad")
        self.assertEqual(key(commands.operation_id, "x" * 65), "op_id_bad")


class OperationTest(unittest.TestCase):
    def test_create_zone(self):
        op = commands.build_operation({"kind": "create_zone", "zone": "example.test", "ttl": "300"})
        self.assertEqual(op["kind"], "create_zone")
        self.assertEqual(op["zone"], "example.test.")
        self.assertEqual(op["ttl"], 300)
        self.assertEqual(op["ns"], ["ns1"])
        self.assertEqual(op["soa"]["minimum"], 120)

    def test_put_and_delete_rrset(self):
        op = commands.build_operation({"kind": "put_rrset", "zone": "example.test", "name": "www", "type": "a", "rdata": "192.0.2.1"})
        self.assertEqual(op, {"kind": "put_rrset", "zone": "example.test.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.1"]})
        op = commands.build_operation({"kind": "delete_rrset", "zone": "example.test", "name": "www", "type": "A"})
        self.assertEqual(op, {"kind": "delete_rrset", "zone": "example.test.", "name": "www", "type": "A"})
        self.assertEqual(commands.build_operation({"kind": "delete_zone", "zone": "x.test"}), {"kind": "delete_zone", "zone": "x.test."})

    def test_a_bad_operation(self):
        self.assertEqual(key(commands.build_operation, {"kind": "drop"}), "op_kind")
        self.assertEqual(key(commands.build_operation, {"kind": "put_rrset", "zone": "x.test", "name": "a", "type": "SRV", "rdata": "1"}), "rtype")


class CommandsTest(unittest.TestCase):
    def test_deploy_runs_in_the_repository_with_src_in_the_path(self):
        command = commands.status(S)
        self.assertEqual(command.argv, ("/usr/bin/python3", "-m", "p18.adapters.deploy", "--dir", "/tmp/p18", "status"))
        self.assertEqual(dict(command.env), {"PYTHONPATH": "/repo/src"})
        self.assertTrue(command.display.startswith("PYTHONPATH=src "))
        self.assertTrue(command.display.endswith("-m p18.adapters.deploy --dir /tmp/p18 status"))

    def test_up_names_the_group_and_its_ports(self):
        argv = commands.up(S, "5").argv
        self.assertEqual(argv[-9:], ("up", "--nodes", "5", "--name", "p18t", "--dns-port", "5401", "--admin-port", "8901"))

    def test_down_and_purge(self):
        self.assertEqual(commands.down(S, False).argv[-1], "down")
        self.assertEqual(commands.down(S, True).argv[-2:], ("down", "--purge"))

    def test_node_actions(self):
        self.assertEqual(commands.node_action(S, "kill", "n2").argv[-2:], ("kill", "n2"))
        self.assertEqual(key(commands.node_action, S, "rm", "n2"), "no_action")
        self.assertEqual(key(commands.node_action, S, "kill", "n2; x"), "no_node")

    def test_docker_faults(self):
        self.assertEqual(commands.docker_action(S, "pause", NODE, "p18t-net").argv, ("docker", "pause", "p18t-n2"))
        self.assertEqual(commands.docker_action(S, "unpause", NODE, "p18t-net").argv, ("docker", "unpause", "p18t-n2"))
        self.assertEqual(commands.docker_action(S, "isolate", NODE, "p18t-net").argv, ("docker", "network", "disconnect", "p18t-net", "p18t-n2"))
        self.assertEqual(commands.docker_action(S, "heal", NODE, "p18t-net").argv,
                         ("docker", "network", "connect", "--ip", "10.77.0.12", "p18t-net", "p18t-n2"))
        self.assertEqual(key(commands.docker_action, S, "rm", NODE, "p18t-net"), "no_action")

    def test_a_signed_write_follows_the_leader(self):
        op = {"kind": "delete_zone", "zone": "x.test."}
        argv = commands.submit(S, [("n1", 8901), ("n2", 8902)], "ui-1", op).argv
        self.assertEqual(argv[1:3], ("-m", "p18.adapters.admin_client"))
        self.assertEqual(argv[3:7], ("--node", "n1=127.0.0.1:8901", "--node", "n2=127.0.0.1:8902"))
        self.assertIn("/tmp/p18/keys/root.json", argv)
        self.assertEqual(argv[-3:-1], ("submit", "ui-1"))
        self.assertEqual(json.loads(argv[-1]), op)

    def test_op_state(self):
        argv = commands.op_state(S, [("n1", 8901)], "ui-1").argv
        self.assertEqual(argv[-2:], ("op", "ui-1"))

    def test_dig(self):
        argv = commands.dig(S, 5402, "www.example.test", "a").argv
        self.assertEqual(argv, ("dig", "@127.0.0.1", "-p", "5402", "www.example.test.", "A", "+norecurse", "+time=2", "+tries=1"))
        self.assertEqual(key(commands.dig, S, 5402, "x.test", "ANY"), "rtype")

    def test_clients(self):
        argv = commands.clients(S, [5401, 5402], "www.example.test", 4, 5).argv
        self.assertEqual(argv[3:7], ("--node", "127.0.0.1:5401", "--node", "127.0.0.1:5402"))
        self.assertEqual(argv[-7:], ("--name", "www.example.test.", "--clients", "4", "--seconds", "5", "--json"))
        self.assertEqual(key(commands.clients, S, [5401], "x.test", 33, 5), "int_range")

    def test_what_a_person_writes_never_becomes_a_second_command(self):
        op = commands.build_operation({"kind": "put_rrset", "zone": "x.test", "name": "www", "type": "TXT", "rdata": "a; rm -rf / $(x)"})
        command = commands.submit(S, [("n1", 8901)], "ui-1", op)
        self.assertIn("'", command.display)  # citado para el shell en lo que se muestra
        self.assertEqual(json.loads(command.argv[-1])["rdata"], ['"a; rm -rf / $(x)"'])  # y un solo argumento en lo que se corre

    def test_a_txt_typed_in_the_form_is_one_string(self):
        rdata = lambda text: commands.build_operation({"kind": "put_rrset", "zone": "x.test", "name": "t", "type": "TXT", "rdata": text})["rdata"]
        self.assertEqual(rdata("hola mundo"), ['"hola mundo"'])  # en un archivo de zona serían dos textos
        self.assertEqual(rdata('"ya" "citado"'), ['"ya" "citado"'])  # quien cita sabe lo que escribe
        self.assertEqual(rdata('a"b\\c'), ['"a\\"b\\\\c"'])
        self.assertEqual(commands.build_operation({"kind": "put_rrset", "zone": "x.test", "name": "t", "type": "A", "rdata": "192.0.2.1"})["rdata"],
                         ["192.0.2.1"])

    def test_sleep(self):
        self.assertEqual(commands.sleep(2).argv, ("sleep", "2"))
        self.assertEqual(key(commands.sleep, 60), "int_range")


if __name__ == "__main__":
    unittest.main()
