"""The Docker deployment (``adapters/deploy.py``, ``Dockerfile``): the command lines it builds and the files it makes, with a fake ``docker``.

No container is started here. The real thing, with Docker, is ``DockerDeploymentTest`` at the end, which runs only with ``P18_DOCKER=1``.
"""
import ast
import contextlib
import io
import json
import os
import pathlib
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from p18.adapters import deploy
from p18.adapters.deploy import DeployError, Docker, main

ROOT = pathlib.Path(__file__).resolve().parents[1]


class FakeDocker:
    """Records every ``docker`` command line and answers as a Docker would, from a few switches."""

    def __init__(self, image=False, network=False, fail_on=None, states=None, subnet=None, overlaps=(), used=()):
        self.calls, self.image, self.network, self.fail_on, self.states = [], image, network, fail_on, states or {}
        self.subnet, self.overlaps, self.created = subnet, set(overlaps), None  # ``overlaps``: ranges Docker refuses at create
        self.used = list(used)  # the ranges of the networks Docker already has, as ``network ls`` and ``network inspect`` show them

    def __call__(self, argv):
        self.calls.append(argv[1:])
        verb = argv[1:3]
        if self.fail_on and argv[1:2] == [self.fail_on[0]] and self.fail_on[1](argv):
            return 1, "", "boom"
        if verb == ["image", "inspect"]:
            return (0 if self.image else 1), "", ""
        if verb == ["network", "ls"]:
            return 0, "".join("net%d\n" % i for i in range(len(self.used))), ""
        if verb == ["network", "inspect"] and "-f" in argv and argv[-1].startswith("net"):
            return 0, "".join(u + " \n" for u in self.used), ""
        if verb == ["network", "create"]:
            if "--subnet" in argv:
                wanted = argv[argv.index("--subnet") + 1]
                if wanted in self.overlaps:
                    return 1, "", "Error response from daemon: invalid pool request: Pool overlaps with other one on this address space"
                self.created = wanted
            return 0, "", ""
        if verb == ["network", "inspect"]:
            if "-f" in argv:  # the subnet of the network
                return 0, (self.subnet if self.subnet is not None else (self.created or "172.18.0.0/16") + " "), ""
            return (0 if self.network else 1), "", ""
        if argv[1] == "inspect":
            name = argv[-1]
            return (0, self.states.get(name, "running") + "\n", "") if name not in self.states or self.states[name] != "missing" else (1, "", "no such")
        return 0, "", ""

    def verbs(self):
        return [" ".join(c[:2]) if c[0] in ("image", "network") else c[0] for c in self.calls]


def args(**overrides):
    base = dict(name="p18", image=None, nodes=3, listen="127.0.0.1", dns_port=5301, admin_port=8801, subnet=None, no_build=False, go=False, python=False)
    base.update(overrides)
    return type("Args", (), base)()


def read(path, mode="r"):
    with open(path, mode) as handle:
        return handle.read()


class Case(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="p18-deploy-")
        self.addCleanup(lambda: shutil.rmtree(self.dir, ignore_errors=True))
        self.out = io.StringIO()

    def up(self, docker, **overrides):
        return deploy.up(Docker(docker), self.dir, args(**overrides), self.out)


class PlanTest(unittest.TestCase):
    def test_a_group_has_an_odd_number_of_nodes_from_3_to_9(self):
        for bad in (1, 2, 4, 10, 0, -3):
            with self.assertRaises(DeployError, msg=bad):
                deploy.make_state("p18", "img", bad, "127.0.0.1", 5301, 8801)
        for good in (3, 5, 7, 9):
            self.assertEqual(len(deploy.make_state("p18", "img", good, "127.0.0.1", 5301, 8801)["nodes"]), good)

    def test_the_name_and_the_ports_are_checked(self):
        for name in ("", "a b", "a/b", "x;rm"):
            with self.assertRaises(DeployError, msg=name):
                deploy.make_state(name, "img", 3, "127.0.0.1", 5301, 8801)
        for dns, admin in ((80, 8801), (5301, 70000), (65534, 8801)):
            with self.assertRaises(DeployError):
                deploy.make_state("p18", "img", 3, "127.0.0.1", dns, admin)

    def test_each_node_gets_its_own_ports_and_container_and_a_network_of_the_group(self):
        state = deploy.make_state("grp", "img", 5, "127.0.0.1", 5301, 8801)
        self.assertEqual(state["network"], "grp-net")
        self.assertEqual([n["container"] for n in state["nodes"]], ["grp-n%d" % i for i in range(1, 6)])
        self.assertEqual([n["dns_port"] for n in state["nodes"]], [5301 + i for i in range(5)])
        self.assertEqual([n["admin_port"] for n in state["nodes"]], [8801 + i for i in range(5)])

    def test_the_run_command_is_a_plain_docker_run_with_a_fixed_address_and_the_peers_by_address(self):
        state = deploy.make_state("p18", "img:1", 3, "127.0.0.1", 5301, 8801)
        deploy.assign_addresses(state, "172.18.0.0/16")
        cmd = deploy.run_command(state, state["nodes"][1], "/srv/d", 1000, 1001)
        self.assertEqual(cmd[:3], ["run", "-d", "--name"])
        self.assertEqual(cmd[3], "p18-n2")
        for pair in (["--network", "p18-net"], ["--user", "1000:1001"], ["--ip", "172.18.0.11"], ["--hostname", "n2"],
                     ["-v", "/srv/d/data/n2:/data"], ["-v", "/srv/d/keys:/keys:ro"]):
            self.assertIn(pair, [cmd[i:i + 2] for i in range(len(cmd) - 1)], pair)
        self.assertIn("127.0.0.1:5302:5353/udp", cmd)
        self.assertIn("127.0.0.1:5302:5353/tcp", cmd)
        self.assertIn("127.0.0.1:8802:8800/tcp", cmd)
        self.assertEqual(cmd[cmd.index("img:1") + 1], "--id", "the image is followed by the arguments of the server")
        peers = [cmd[i + 1] for i, a in enumerate(cmd) if a == "--peer"]
        self.assertEqual(sorted(peers), ["n1=172.18.0.10:7000", "n3=172.18.0.12:7000"], "the peers are addresses: no name is resolved by Docker")
        self.assertNotIn("--restart", cmd, "a restart policy would be failover done by Docker")
        self.assertNotIn("--health-cmd", cmd)
        self.assertNotIn("--privileged", cmd)
        self.assertFalse(any("compose" in a for a in cmd))

    def test_the_peer_port_is_not_published_and_the_other_ports_only_on_the_address_asked_for(self):
        state = deploy.make_state("p18", "img", 3, "10.1.2.3", 5301, 8801)
        deploy.assign_addresses(state, "172.18.0.0/16")
        cmd = deploy.run_command(state, state["nodes"][0], "/d", 1, 1)
        published = [cmd[i + 1] for i, a in enumerate(cmd) if a == "-p"]
        self.assertEqual(len(published), 3)
        self.assertTrue(all(p.startswith("10.1.2.3:") for p in published))
        self.assertFalse(any(p.endswith(":7000") or "7000" in p.split(":")[1:2] for p in published))


class CandidateRangesTest(unittest.TestCase):
    def test_the_candidates_are_distinct_24s_of_172_16_0_0_12_and_depend_on_the_name_of_the_group(self):
        a, b = deploy.candidate_subnets("alpha"), deploy.candidate_subnets("beta")
        self.assertEqual(len(a), deploy.CANDIDATE_SUBNETS)
        self.assertEqual(len(set(a)), len(a))
        self.assertNotEqual(a[0], b[0])
        import ipaddress

        block = ipaddress.ip_network("172.16.0.0/12")
        for subnet in a + b:
            network = ipaddress.ip_network(subnet)
            self.assertEqual(network.prefixlen, 24)
            self.assertTrue(network.subnet_of(block), subnet)
        self.assertEqual(deploy.candidate_subnets("alpha"), a, "the same name gives the same candidates")


class UsedRangesTest(unittest.TestCase):
    def test_the_ranges_docker_already_uses_are_read_and_ipv6_and_junk_are_left_out(self):
        docker = Docker(FakeDocker(used=["172.17.0.0/16", "fd00::/64", "172.20.0.0/16"]))
        self.assertEqual(deploy.used_subnets(docker), ["172.17.0.0/16", "172.20.0.0/16"])

    def test_no_networks_or_an_answer_that_cannot_be_read_is_no_ranges(self):
        self.assertEqual(deploy.used_subnets(Docker(FakeDocker())), [])
        self.assertEqual(deploy.used_subnets(Docker(FakeDocker(used=["172.17.0.0/16"], fail_on=("network", lambda argv: argv[2] == "ls")))), [])

    def test_a_candidate_never_overlaps_a_range_in_use(self):
        import ipaddress

        used = ["172.17.0.0/16", "172.18.0.0/16", "172.19.0.0/16", "172.20.0.0/14", "172.24.0.0/13"]
        taken = [ipaddress.ip_network(u) for u in used]
        for name in ("p18", "alpha", "beta"):
            for candidate in deploy.candidate_subnets(name, used):
                self.assertFalse(any(ipaddress.ip_network(candidate).overlaps(t) for t in taken), (name, candidate))

    def test_when_the_whole_172_16_block_is_in_use_the_candidates_come_from_192_168(self):
        candidates = deploy.candidate_subnets("p18", ["172.16.0.0/12"])
        self.assertTrue(candidates and all(c.startswith("192.168.") for c in candidates))
        self.assertEqual(deploy.candidate_subnets("p18", ["172.16.0.0/12", "192.168.0.0/16"]), [])

    def test_up_chooses_a_range_that_docker_does_not_already_use(self):
        first = deploy.candidate_subnets("p18")[0]
        used = [first.rsplit(".", 1)[0] + ".0/24"]
        docker = FakeDocker(used=used)
        tmp = tempfile.mkdtemp(prefix="p18-deploy-")
        self.addCleanup(lambda: shutil.rmtree(tmp, ignore_errors=True))
        deploy.up(Docker(docker), tmp, args(), io.StringIO())
        created = next(c[3] for c in docker.calls if c[:2] == ["network", "create"])
        self.assertNotEqual(created, first)


class AddressesTest(unittest.TestCase):
    def state(self, count=3):
        return deploy.make_state("p18", "img", count, "127.0.0.1", 5301, 8801)

    def test_the_nodes_take_consecutive_addresses_from_the_tenth_of_the_network(self):
        state = self.state(5)
        deploy.assign_addresses(state, "192.168.50.0/24")
        self.assertEqual([n["ip"] for n in state["nodes"]], ["192.168.50.%d" % (10 + k) for k in range(5)])
        self.assertEqual(state["subnet"], "192.168.50.0/24")

    def test_a_range_given_with_host_bits_is_the_network_it_belongs_to(self):
        state = self.state()
        deploy.assign_addresses(state, "172.18.7.3/24")
        self.assertEqual((state["subnet"], state["nodes"][0]["ip"]), ("172.18.7.0/24", "172.18.7.10"))

    def test_a_network_with_no_room_an_ipv6_range_and_a_range_that_is_not_one_are_refused_with_the_reason(self):
        for subnet, why in (("172.18.0.0/29", "no room"), ("fd00::/64", "no room"), ("not-a-range", "not an address range")):
            with self.assertRaises(DeployError) as caught:
                deploy.assign_addresses(self.state(), subnet)
            self.assertIn(why, str(caught.exception), subnet)
        deploy.assign_addresses(self.state(9), "172.18.0.0/27")  # nine nodes fit in 32 addresses

    def test_the_subnet_is_read_from_docker_and_the_first_ipv4_range_is_taken(self):
        for text, want in (("172.18.0.0/16 ", "172.18.0.0/16"), ("fd12::/64 172.19.0.0/24 ", "172.19.0.0/24"), ("  10.0.0.0/8  \n", "10.0.0.0/8")):
            self.assertEqual(deploy.network_subnet(Docker(FakeDocker(subnet=text)), "p18-net"), want, text)
        with self.assertRaises(DeployError):
            deploy.network_subnet(Docker(FakeDocker(subnet="fd12::/64 ")), "p18-net")
        with self.assertRaises(DeployError):
            deploy.network_subnet(Docker(FakeDocker(subnet="")), "p18-net")

    def test_a_network_that_cannot_hold_the_group_stops_up_and_removes_what_it_started(self):
        docker = FakeDocker(subnet="172.18.0.0/29 ")
        with self.assertRaises(DeployError):
            Case.up(SimpleNamespace(dir=tempfile.mkdtemp(prefix="p18-deploy-"), out=io.StringIO()), docker)
        self.assertEqual([c for c in docker.calls if c[0] == "run"], [])
        self.assertIn(["network", "rm", "p18-net"], docker.calls)


class UpTest(Case):
    def test_up_makes_the_keys_the_data_directories_and_the_state_and_starts_one_container_per_node(self):
        docker = FakeDocker()
        self.assertEqual(self.up(docker), 0)
        self.assertEqual(docker.verbs(), ["info", "build", "network inspect", "network ls", "network create", "network inspect", "run", "run", "run"])
        for name in ("cluster.key", "admin-keys.json", "root.json"):
            mode = stat.S_IMODE(os.stat(os.path.join(self.dir, "keys", name)).st_mode)
            self.assertEqual(mode, 0o600, name)
        for node in ("n1", "n2", "n3"):
            self.assertTrue(os.path.isdir(os.path.join(self.dir, "data", node)))
        state = deploy.load_state(self.dir)
        self.assertEqual([n["id"] for n in state["nodes"]], ["n1", "n2", "n3"])
        key = read(os.path.join(self.dir, "keys", "cluster.key")).strip()
        self.assertEqual(len(bytes.fromhex(key)), 32)

    def test_by_default_it_builds_the_go_node_from_native_and_runs_it_with_the_same_command_line(self):
        docker = FakeDocker()
        self.assertEqual(self.up(docker), 0)
        build = next(call for call in docker.calls if call[0] == "build")
        self.assertEqual(build[:2], ["build", "-t"])
        self.assertEqual(build[2], deploy.GO_IMAGE)
        self.assertTrue(build[4].endswith(os.path.join("native", "Dockerfile")) and build[5].endswith("native"), build)
        runs = [call for call in docker.calls if call[0] == "run"]
        state = deploy.load_state(self.dir)
        self.assertEqual((state["image"], state["go"]), (deploy.GO_IMAGE, True))
        for call in runs:  # the image of the Go node, and after it the flags of server.py, as for the Python node
            at = call.index(deploy.GO_IMAGE)
            self.assertEqual(call[at + 1:at + 3], ["--id", call[call.index("--hostname") + 1]])
            self.assertIn("--cluster-key-file", call)

    def test_the_go_node_is_the_default_and_an_image_given_by_name_is_kept(self):
        self.assertEqual(deploy.image_of(args()), deploy.GO_IMAGE)
        self.assertEqual(deploy.image_of(args(go=True)), deploy.GO_IMAGE)
        self.assertEqual(deploy.image_of(args(python=True)), deploy.PYTHON_IMAGE)
        self.assertEqual(deploy.image_of(args(image="mine:1")), "mine:1")
        self.assertEqual(deploy.image_of(args(python=True, image="mine:1")), "mine:1")
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):  # one node or the other, not both
            deploy.parser().parse_args(["up", "--go", "--python"])

    def test_only_the_up_of_a_new_group_starts_founders(self):
        docker = FakeDocker()
        self.assertEqual(self.up(docker), 0)
        runs = [call for call in docker.calls if call[0] == "run"]
        self.assertTrue(runs and all("--bootstrap" in call for call in runs), "every node of a new group is a founder")
        os.remove(os.path.join(self.dir, deploy.STATE_FILE))  # as after ``down``, which keeps the keys and the data
        with open(os.path.join(self.dir, "data", "n1", "meta"), "w") as handle:
            handle.write("{}")
        docker = FakeDocker()
        self.assertEqual(self.up(docker), 0)
        runs = [call for call in docker.calls if call[0] == "run"]
        self.assertTrue(runs and not any("--bootstrap" in call for call in runs), "a group that has files is not new: a node without them joins")

    def test_each_node_is_started_at_a_fixed_address_of_the_subnet_docker_allocated_and_told_the_addresses_of_the_others(self):
        docker = FakeDocker(subnet="10.77.0.0/24 ")
        self.up(docker)
        runs = [c for c in docker.calls if c[0] == "run"]
        self.assertEqual([c[c.index("--ip") + 1] for c in runs], ["10.77.0.10", "10.77.0.11", "10.77.0.12"])
        for index, run in enumerate(runs):
            peers = sorted(run[i + 1] for i, a in enumerate(run) if a == "--peer")
            self.assertEqual(peers, sorted("n%d=10.77.0.%d:7000" % (k + 1, 10 + k) for k in range(3) if k != index))
        state = deploy.load_state(self.dir)
        self.assertEqual((state["subnet"], [n["ip"] for n in state["nodes"]]), ("10.77.0.0/24", ["10.77.0.10", "10.77.0.11", "10.77.0.12"]))
        self.assertFalse(any("restart" in part or "health" in part for call in docker.calls for part in call if part.startswith("--")), "no restart policy and no health check")

    def test_the_network_is_always_made_with_a_range_of_our_own_because_docker_takes_ip_only_on_such_a_network(self):
        docker = FakeDocker()
        self.up(docker, subnet="172.30.0.0/24")
        creates = [c for c in docker.calls if c[:2] == ["network", "create"]]
        self.assertEqual(creates, [["network", "create", "--subnet", "172.30.0.0/24", "p18-net"]])
        self.assertEqual(deploy.load_state(self.dir)["nodes"][0]["ip"], "172.30.0.10")
        shutil.rmtree(self.dir)
        os.makedirs(self.dir)
        docker = FakeDocker()
        self.up(docker)
        create = next(c for c in docker.calls if c[:2] == ["network", "create"])
        self.assertEqual((create[:3], create[4]), (["network", "create", "--subnet"], "p18-net"))
        self.assertIn(create[3], deploy.candidate_subnets("p18"), "a range of our own even when none was asked for")
        self.assertEqual(deploy.load_state(self.dir)["subnet"], create[3])

    def test_a_range_that_overlaps_another_network_is_skipped_for_the_next_one(self):
        first, second = deploy.candidate_subnets("p18")[:2]
        docker = FakeDocker(overlaps={first})
        self.up(docker)
        creates = [c[3] for c in docker.calls if c[:2] == ["network", "create"]]
        self.assertEqual(creates, [first, second])
        self.assertEqual(deploy.load_state(self.dir)["subnet"], second)

    def test_when_every_range_overlaps_up_stops_and_says_to_pass_a_subnet(self):
        docker = FakeDocker(overlaps=set(deploy.candidate_subnets("p18")))
        with self.assertRaises(DeployError) as caught:
            self.up(docker)
        self.assertIn("pass --subnet", str(caught.exception))
        self.assertEqual(len([c for c in docker.calls if c[:2] == ["network", "create"]]), deploy.CANDIDATE_SUBNETS)
        self.assertEqual([c for c in docker.calls if c[0] == "run"], [])

    def test_an_error_that_is_not_a_collision_of_ranges_is_not_tried_again_with_another_range(self):
        docker = FakeDocker(fail_on=("network", lambda argv: argv[2] == "create"))
        with self.assertRaises(DeployError):
            self.up(docker)
        self.assertEqual(len([c for c in docker.calls if c[:2] == ["network", "create"]]), 1)

    def test_a_range_asked_for_that_docker_refuses_is_an_error_and_not_replaced_by_another(self):
        docker = FakeDocker(overlaps={"172.30.0.0/24"})
        with self.assertRaises(DeployError):
            self.up(docker, subnet="172.30.0.0/24")
        self.assertEqual(len([c for c in docker.calls if c[:2] == ["network", "create"]]), 1)

    def test_the_image_is_built_every_time_so_that_it_is_never_older_than_the_source_unless_no_build_is_asked(self):
        docker = FakeDocker(image=True, network=True)
        self.up(docker)
        self.assertEqual(docker.verbs(), ["info", "build", "network inspect", "network inspect", "run", "run", "run"])
        shutil.rmtree(self.dir)
        os.makedirs(self.dir)
        docker = FakeDocker(image=True, network=True)
        self.up(docker, no_build=True)
        self.assertNotIn("build", docker.verbs())
        shutil.rmtree(self.dir)
        os.makedirs(self.dir)
        docker = FakeDocker(image=False, network=True)
        self.up(docker, no_build=True)
        self.assertIn("build", docker.verbs(), "no image to use: it is built")

    def test_with_python_the_build_uses_the_dockerfile_of_the_repository_and_the_repository_as_context(self):
        docker = FakeDocker()
        self.up(docker, python=True)
        build = next(c for c in docker.calls if c[0] == "build")
        self.assertEqual(build, ["build", "-t", "p18-node:latest", "-f", str(ROOT / "Dockerfile"), str(ROOT)])

    def test_a_second_up_in_the_same_directory_is_refused_and_starts_nothing(self):
        self.up(FakeDocker())
        docker = FakeDocker()
        with self.assertRaises(DeployError) as caught:
            self.up(docker)
        self.assertIn("already has a deployment", str(caught.exception))
        self.assertEqual(docker.calls, [])

    def test_the_keys_of_a_first_up_are_kept_by_the_next_one(self):
        self.up(FakeDocker())
        before = {n: read(os.path.join(self.dir, "keys", n), "rb") for n in ("cluster.key", "admin-keys.json", "root.json")}
        os.remove(os.path.join(self.dir, deploy.STATE_FILE))
        self.up(FakeDocker())
        after = {n: read(os.path.join(self.dir, "keys", n), "rb") for n in before}
        self.assertEqual(before, after)

    def test_a_node_that_cannot_start_removes_the_ones_already_started_and_the_network(self):
        docker = FakeDocker(fail_on=("run", lambda argv: "p18-n3" in argv))
        with self.assertRaises(DeployError):
            self.up(docker)
        removed = [c[-1] for c in docker.calls if c[:2] == ["rm", "-f"]]
        self.assertEqual(removed, ["p18-n1", "p18-n2"])
        self.assertIn(["network", "rm", "p18-net"], docker.calls)
        self.assertFalse(os.path.exists(os.path.join(self.dir, deploy.STATE_FILE)))

    def test_docker_that_is_not_installed_or_not_running_is_a_clear_error_before_anything_is_made(self):
        with self.assertRaises(DeployError) as caught:
            self.up(FakeDocker(fail_on=("info", lambda argv: True)))
        self.assertIn("docker info failed", str(caught.exception))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "keys")))
        with mock.patch("subprocess.run", side_effect=FileNotFoundError):
            with self.assertRaises(DeployError) as caught:
                Docker().call("info")
        self.assertIn("install Docker", str(caught.exception))

    def test_the_keys_are_never_passed_on_a_command_line(self):
        docker = FakeDocker()
        self.up(docker)
        secret = json.loads(read(os.path.join(self.dir, "keys", "root.json")))["secret"]
        cluster = read(os.path.join(self.dir, "keys", "cluster.key")).strip()
        for call in docker.calls:
            for part in call:
                self.assertNotIn(secret, part)
                self.assertNotIn(cluster, part)


class ControlTest(Case):
    def setUp(self):
        super().setUp()
        self.up(FakeDocker())

    def command(self, *argv, docker=None):
        docker = docker or FakeDocker()
        err = io.StringIO()
        code = main(["--dir", self.dir, *argv], docker=Docker(docker), out=self.out, err=err)
        return code, docker, err.getvalue()

    def test_stop_waits_ten_seconds_and_kill_does_not(self):
        self.assertEqual(self.command("stop", "n2")[1].calls[-1], ["stop", "-t", "10", "p18-n2"])
        self.assertEqual(self.command("kill", "n2")[1].calls[-1], ["kill", "p18-n2"])

    def test_start_and_restart_make_a_new_container_that_is_not_a_founder(self):
        calls = self.command("start", "n2")[1].calls
        self.assertEqual(calls[-2], ["rm", "-f", "p18-n2"])
        self.assertEqual(calls[-1][:4], ["run", "-d", "--name", "p18-n2"])
        self.assertNotIn("--bootstrap", calls[-1], "a node started again is not a founder: without its files it joins (DS-03 6.5)")
        calls = self.command("restart", "p18-n3")[1].calls
        self.assertEqual(calls[-3:-1], [["stop", "-t", "10", "p18-n3"], ["rm", "-f", "p18-n3"]])
        self.assertNotIn("--bootstrap", calls[-1])

    def test_a_node_that_does_not_exist_is_exit_status_2_and_runs_nothing(self):
        code, docker, err = self.command("kill", "n9")
        self.assertEqual(code, 2)
        self.assertIn("there is no node 'n9'", err)
        self.assertEqual(docker.calls, [])

    def test_down_removes_the_containers_and_the_network_and_keeps_the_data_and_the_keys(self):
        code, docker, _ = self.command("down")
        self.assertEqual(code, 0)
        self.assertEqual([c[-1] for c in docker.calls if c[:2] == ["rm", "-f"]], ["p18-n1", "p18-n2", "p18-n3"])
        self.assertIn(["network", "rm", "p18-net"], docker.calls)
        self.assertTrue(os.path.isdir(os.path.join(self.dir, "keys")) and os.path.isdir(os.path.join(self.dir, "data")))
        self.assertFalse(os.path.exists(os.path.join(self.dir, deploy.STATE_FILE)))

    def test_down_purge_also_deletes_the_data_and_the_keys(self):
        self.command("down", "--purge")
        self.assertFalse(os.path.exists(os.path.join(self.dir, "keys")))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "data")))

    def test_without_a_deployment_every_command_says_so(self):
        empty = tempfile.mkdtemp(prefix="p18-none-")
        self.addCleanup(lambda: shutil.rmtree(empty, ignore_errors=True))
        for verb in (["status"], ["down"], ["kill", "n1"], ["logs", "n1"], ["demo"]):
            err = io.StringIO()
            self.assertEqual(main(["--dir", empty, *verb], docker=Docker(FakeDocker()), out=io.StringIO(), err=err), 2, verb)
            self.assertIn("there is no deployment", err.getvalue())

    def test_status_says_missing_and_exited_nodes_without_asking_them_and_is_exit_status_1(self):
        docker = FakeDocker(states={"p18-n1": "exited", "p18-n2": "missing", "p18-n3": "exited"})
        code, _, _ = self.command("status", docker=docker)
        text = self.out.getvalue()
        self.assertEqual(code, 1)
        self.assertIn("exited", text)
        self.assertIn("missing", text)

    def test_status_of_a_container_that_runs_but_does_not_answer_says_why(self):
        deployment = deploy.load_state(self.dir)
        for node in deployment["nodes"]:
            node["admin_port"] = 9  # nothing listens there
        deploy.save_state(self.dir, deployment)
        code, _, _ = self.command("status")
        self.assertEqual(code, 1)
        self.assertIn("no answer", self.out.getvalue())

    def test_status_shows_a_node_that_stopped_itself_with_its_reason_and_is_exit_status_1(self):
        from p18.adapters.admin_client import Answer

        class Fake:
            def __init__(self, body):
                self.body = body

            def status(self):
                return Answer(200, self.body), None

        bodies = {"n1": {"role": "leader", "regime": "fresh", "term": 1, "leader": "n1", "last_applied": 3},
                  "n2": {"role": None, "regime": "stale", "stopped": "OSError: [Errno 5] injected disk failure"},
                  "n3": {"role": "follower", "regime": "fresh", "term": 1, "leader": "n1", "last_applied": 3}}
        with mock.patch.object(deploy, "client", lambda directory, node, timeout=4.0: Fake(bodies[node["id"]])):
            code, _, _ = self.command("status")
        text = self.out.getvalue()
        self.assertEqual(code, 1)
        self.assertIn("STOPPED, stale: OSError: [Errno 5] injected disk failure", text)
        self.assertEqual(text.count("fresh"), 2)

    def test_logs_prints_what_docker_printed(self):
        docker = FakeDocker()
        docker.__class__ = type("Logs", (FakeDocker,), {"__call__": lambda self, argv: (self.calls.append(argv[1:]) or (0, "line one\n", "")) if argv[1] == "logs" else FakeDocker.__call__(self, argv)})
        code, docker, _ = self.command("logs", "n1", "--tail", "5", docker=docker)
        self.assertEqual(code, 0)
        self.assertEqual(docker.calls[-1], ["logs", "--tail", "5", "p18-n1"])
        self.assertIn("line one", self.out.getvalue())


class NoThirdPartyTest(unittest.TestCase):
    """The service uses the Python standard library and nothing else: no pip, no Compose, no library of anyone else."""

    ENTRY = ("p18.adapters.server", "p18.adapters.deploy", "p18.adapters.admin_keys", "p18.adapters.admin_client", "p18.adapters.observability",
             "p18.adapters.control", "p18.adapters.livecluster", "p18.adapters.scenario_process")

    def module_file(self, name):
        parts = name.split(".")
        base = ROOT / "src" / pathlib.Path(*parts)
        return base.with_suffix(".py") if base.with_suffix(".py").exists() else base / "__init__.py"

    def imports(self, path, package):
        found = set()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                found.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    base = package.split(".")[: len(package.split(".")) - node.level + 1]
                    found.add(".".join(base + ([node.module] if node.module else [])))
                    found.update(".".join(base + ([node.module] if node.module else []) + [a.name]) for a in node.names)
                else:
                    found.add(node.module)
                    found.update("%s.%s" % (node.module, a.name) for a in node.names)
        return found

    def closure(self):
        seen, todo = set(), list(self.ENTRY)
        while todo:
            name = todo.pop()
            if name in seen:
                continue
            path = self.module_file(name)
            if not path.exists():
                continue  # a name from ``from x import y`` where y is not a module
            seen.add(name)
            package = name if path.name == "__init__.py" else name.rsplit(".", 1)[0]
            todo += [m for m in self.imports(path, package) if m.split(".")[0] == "p18"]
        return seen

    def test_every_module_the_service_and_its_tools_load_imports_only_the_standard_library_and_this_package(self):
        modules = self.closure()
        self.assertIn("p18.core.node", modules)
        self.assertIn("p18.adapters.tcptransport", modules)
        outside = {}
        for name in modules:
            path = self.module_file(name)
            package = name if path.name == "__init__.py" else name.rsplit(".", 1)[0]
            for imported in self.imports(path, package):
                root = imported.split(".")[0]
                if root not in sys.stdlib_module_names and root != "p18":
                    outside.setdefault(root, []).append(name)
        self.assertEqual(outside, {})

    def test_the_service_and_the_failure_tests_on_its_processes_do_not_load_ray(self):
        modules = self.closure()
        self.assertIn("p18.adapters.scenario_live", modules, "the runner of the scenarios is in what is checked")
        self.assertNotIn("p18.adapters.ray_node", modules)
        self.assertNotIn("p18.adapters.cluster", modules)
        self.assertNotIn("p18.adapters.scenario_ray", modules)

    def test_the_package_declares_no_dependency_for_the_service(self):
        text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
        self.assertIn("dependencies = []", text)

    def test_docker_is_used_to_run_the_processes_and_give_them_a_network_and_for_nothing_else(self):
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8").upper()
        self.assertNotIn("HEALTHCHECK", dockerfile, "an image that says whether it is healthy is Docker deciding what a failure is")
        state = deploy.make_state("p18", "img:1", 3, "127.0.0.1", 5301, 8801)
        deploy.assign_addresses(state, "172.18.0.0/16")
        command = deploy.run_command(state, state["nodes"][0], "/d", 1, 1)
        options = command[: command.index("img:1")]  # what is said to Docker, before the image and its arguments
        flags = {part for part in options if part.startswith("-")}
        self.assertEqual(flags, {"-d", "--name", "--hostname", "--network", "--ip", "--user", "-v", "-p"})
        source = pathlib.Path(deploy.__file__).read_text(encoding="utf-8")
        for word in ('"--restart"', "--health", "restart=", "--link", "--add-host"):
            self.assertNotIn(word, source, word)
        self.assertNotIn('other["container"]', source, "a peer is never reached by its container name")

    def test_the_dockerfile_installs_nothing_and_there_is_no_compose_file(self):
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8").lower()
        for banned in ("pip ", "pip3", "apt-get", "apk add", "requirements", "poetry", "npm "):
            self.assertNotIn(banned, dockerfile, banned)
        self.assertTrue(dockerfile.splitlines()[2].startswith("from python:3.10"), "one base image, the Python runtime")
        names = {p.name.lower() for p in ROOT.iterdir()}
        self.assertFalse(names & {"docker-compose.yml", "docker-compose.yaml", "compose.yml", "compose.yaml"})
        source = pathlib.Path(deploy.__file__).read_text(encoding="utf-8").lower()
        self.assertNotIn("docker compose", source)
        self.assertNotIn("docker-compose", source)

    def test_the_image_holds_the_source_and_not_the_tests_or_the_docs(self):
        ignore = (ROOT / ".dockerignore").read_text(encoding="utf-8")
        for name in ("tests", "docs", ".git"):
            self.assertIn(name, ignore.split())


@unittest.skipUnless(os.environ.get("P18_DOCKER") == "1" and shutil.which("docker"), "set P18_DOCKER=1 with Docker running to start real containers")
class DockerDeploymentTest(unittest.TestCase):
    """A group of three real containers: up, a write through the leader, dig on every node, a crash, a restart, down."""

    def test_up_demo_kill_start_down(self):
        directory = tempfile.mkdtemp(prefix="p18-docker-")
        self.addCleanup(lambda: shutil.rmtree(directory, ignore_errors=True))
        base = ["--dir", directory]
        out = io.StringIO()
        self.addCleanup(lambda: main(base + ["down", "--purge"], out=io.StringIO(), err=io.StringIO()))
        self.assertEqual(main(base + ["up", "--python", "--nodes", "3", "--name", "p18t", "--dns-port", "25301", "--admin-port", "28801"], out=out, err=out), 0,
                         out.getvalue())
        out = io.StringIO()
        self.assertEqual(main(base + ["demo", "--wait", "40"], out=out, err=out), 0, out.getvalue())
        self.assertEqual(out.getvalue().count("192.0.2.10"), 3)
        for node in ("n1", "n2", "n3"):  # what Docker was told: no restart policy, no health check, peers by address
            done = subprocess.run(["docker", "inspect", "p18t-" + node, "--format", "{{.HostConfig.RestartPolicy.Name}}|{{.Config.Healthcheck}}|{{join .Config.Cmd \" \"}}"],
                                  capture_output=True, text=True)
            restart, health, command = done.stdout.strip().split("|", 2)
            self.assertEqual((restart, health), ("no", "<nil>"), node)
            peers = re.findall(r"--peer (n\d)=([\d.]+):7000", command)
            self.assertEqual(len(peers), 2, command)
        out = io.StringIO()
        self.assertEqual(main(base + ["kill", "n1"], out=out, err=out), 0)
        time.sleep(6)
        self.assertEqual(main(base + ["start", "n1"], out=io.StringIO(), err=io.StringIO()), 0)
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            out = io.StringIO()
            if main(base + ["status"], out=out, err=out) == 0:
                break
            time.sleep(1)
        self.assertEqual(out.getvalue().count("fresh"), 3, out.getvalue())



def roles(container):
    """The leader and the term of the last role event of a container (the events of the node on its standard output)."""
    done = subprocess.run(["docker", "logs", container], capture_output=True, text=True)
    leader, term = None, 0
    for line in (done.stdout + done.stderr).splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("event") == "role":
            leader, term = event.get("leader"), event.get("term", 0)
    return leader, term


@unittest.skipUnless(os.environ.get("P18_DOCKER") == "1" and shutil.which("docker"), "set P18_DOCKER=1 with Docker running to start real containers")
class GoDockerDeploymentTest(unittest.TestCase):
    """Five containers of the Go node, driven as the Python ones are: ``demo`` writes a zone and two records through the leader's administrative
    endpoint and every node answers them over DNS; two containers are killed at once, the leader among them; the other three elect another leader,
    still answer, and take a new write; the two come back on their files and answer that write too. The leader is read from the events of each
    container, so the test does not lean on the endpoint it checks."""

    def agreed(self, ids):
        seen = {roles("p18g-" + node) for node in ids}
        return seen.pop() if len(seen) == 1 else (None, 0)

    def wait_agreed(self, ids, not_leader=None, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leader, term = self.agreed(ids)
            if leader is not None and leader != not_leader:
                return leader, term
            time.sleep(0.5)
        self.fail("%s did not agree on a leader" % ", ".join(ids))

    def wait_answer(self, port, name, address, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                reply = deploy.dig(port, name, timeout=2)
            except OSError:
                reply = None
            if reply is not None and reply.header.rcode == 0 and reply.answers:
                return ".".join(str(b) for b in reply.answers[0].rdata.address) == address and reply.header.aa
            time.sleep(0.3)
        return False

    def test_five_go_containers_take_writes_and_survive_two_failures_at_once(self):
        directory = tempfile.mkdtemp(prefix="p18-docker-go-")
        self.addCleanup(lambda: shutil.rmtree(directory, ignore_errors=True))
        base = ["--dir", directory]
        out = io.StringIO()
        self.addCleanup(lambda: main(base + ["down", "--purge"], out=io.StringIO(), err=io.StringIO()))
        self.assertEqual(main(base + ["up", "--go", "--nodes", "5", "--name", "p18g", "--dns-port", "26301", "--admin-port", "29801"], out=out, err=out), 0,
                         out.getvalue())
        ids = ["n1", "n2", "n3", "n4", "n5"]
        leader, term = self.wait_agreed(ids)
        out = io.StringIO()
        self.assertEqual(main(base + ["demo", "--wait", "40"], out=out, err=out), 0, out.getvalue())
        for index, node in enumerate(ids):  # demo asked every node; ask again here, so the test says what it saw
            self.assertTrue(self.wait_answer(26301 + index, "www." + deploy.ZONE, "192.0.2.10"), node)
        other = next(node for node in ids if node != leader)
        for victim in (leader, other):
            self.assertEqual(main(base + ["kill", victim], out=io.StringIO(), err=io.StringIO()), 0)
        rest = [node for node in ids if node not in (leader, other)]
        new, new_term = self.wait_agreed(rest, not_leader=leader)
        self.assertGreater(new_term, term)
        for node in rest:
            self.assertTrue(self.wait_answer(26301 + ids.index(node), "www." + deploy.ZONE, "192.0.2.10"), node)
        nodes = {n["id"]: dict(n, host="127.0.0.1") for n in deploy.load_state(directory)["nodes"]}
        op = {"kind": "put_rrset", "zone": deploy.ZONE, "name": "after", "type": "A", "ttl": 60, "rdata": ["192.0.2.20"]}
        answer, error = deploy.client(directory, nodes[new], timeout=10).submit("after-two-failures", op)
        self.assertIsNotNone(answer, error)
        self.assertEqual((answer.status, answer.body.get("status")), (200, "accepted"), answer.body)
        for victim in (leader, other):
            self.assertEqual(main(base + ["start", victim], out=io.StringIO(), err=io.StringIO()), 0)
        self.assertEqual(self.wait_agreed(ids)[0], new, "the two come back on their files and follow the new leader")
        for victim in (leader, other):
            self.assertTrue(self.wait_answer(26301 + ids.index(victim), "after." + deploy.ZONE, "192.0.2.20"), "%s has the write made while it was down" % victim)


if __name__ == "__main__":
    unittest.main()
