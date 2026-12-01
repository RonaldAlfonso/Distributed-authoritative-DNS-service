"""The Dockerfile of the console: it stays in step with the project, and it is safe to run."""
import os
import re
import unittest

UI = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROOT = os.path.dirname(UI)


def read(*parts):
    with open(os.path.join(*parts), encoding="utf-8") as handle:
        return handle.read()


class DockerfileTest(unittest.TestCase):
    def setUp(self):
        self.text = read(UI, "Dockerfile")

    def test_the_image_has_the_version_of_ray_that_the_project_pins(self):
        pinned = re.search(r"ray==([\d.]+)", read(ROOT, "pyproject.toml"))
        built = re.search(r"pip install[^\n]*ray==([\d.]+)", self.text)
        self.assertIsNotNone(pinned, "pyproject.toml has no pin of ray")
        self.assertIsNotNone(built)
        self.assertEqual(built.group(1), pinned.group(1))

    def test_the_base_image_is_pinned_by_its_digest(self):
        self.assertRegex(self.text, r"(?m)^FROM python:3\.10-slim@sha256:[0-9a-f]{64}$")

    def test_every_package_of_the_image_is_pinned_and_ray_is_the_version_of_the_project(self):
        pins = [line for line in read(UI, "constraints.txt").splitlines() if line.strip() and not line.startswith("#")]
        self.assertGreater(len(pins), 10)
        for line in pins:
            self.assertRegex(line, r"^[A-Za-z0-9_.-]+==[0-9][A-Za-z0-9.+!_-]*$", line)
        self.assertEqual(len({line.split("==")[0].lower() for line in pins}), len(pins), "a package is pinned twice")
        pinned = re.search(r"ray==([\d.]+)", read(ROOT, "pyproject.toml")).group(1)
        self.assertIn("ray==" + pinned, pins)
        self.assertRegex(self.text, r"pip install[^\n]*-c /tmp/constraints\.txt")
        self.assertIn("COPY ui/constraints.txt", self.text)

    def test_it_does_not_run_as_root_and_keeps_its_data_in_a_volume(self):
        self.assertRegex(self.text, r"(?m)^USER p18$")
        self.assertRegex(self.text, r"(?m)^VOLUME /data$")

    def test_the_console_listens_inside_the_container_and_the_run_line_publishes_on_the_loopback_only(self):
        self.assertIn('"--bind", "0.0.0.0"', self.text)
        runs = [line for line in self.text.splitlines() if line.startswith("#     docker run")]  # the example lines, indented
        self.assertTrue(runs)
        for line in runs:
            self.assertIn("-p 127.0.0.1:", line)
            self.assertNotRegex(line, r"-p \d+:")  # a port with no address would be open to the network

    def test_only_what_the_image_needs_goes_into_the_context(self):
        ignore = read(UI, "Dockerfile.dockerignore")
        self.assertIn("**", ignore.splitlines())
        self.assertIn("!src", ignore)
        self.assertIn("!ui", ignore)
        self.assertIn("ui/tests", ignore)

    def test_the_readme_gives_the_same_run_flags_as_the_dockerfile(self):
        readme = read(UI, "README.md")
        for flag in ("--init", "--stop-timeout 60", "-p 127.0.0.1:8080:8080"):
            self.assertIn(flag, self.text)
            self.assertIn(flag, readme)

    def test_the_run_examples_do_not_ask_for_a_shared_memory_that_was_measured_not_to_matter(self):
        examples = [line for line in self.text.splitlines() if line.startswith("#     docker run")]
        examples += [line for line in read(UI, "README.md").splitlines() if line.startswith("    docker run --rm --init")]
        self.assertTrue(examples)
        for line in examples:
            self.assertNotIn("--shm-size", line)


if __name__ == "__main__":
    unittest.main()
