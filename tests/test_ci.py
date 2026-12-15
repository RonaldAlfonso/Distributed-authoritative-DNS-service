"""The CI workflow (``.github/workflows/ci.yml``) says what it must: it runs the suite and the Docker test, on Python 3.10, and uses nothing third-party.

The workflow itself runs on GitHub; this reads it as text, since the standard library has no YAML reader.
"""
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"


def lines():
    """The lines of the workflow that are not comments."""
    return [line for line in WORKFLOW.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("#")]


class WorkflowTest(unittest.TestCase):
    def test_it_exists_and_runs_on_every_pull_request_and_on_main(self):
        text = "\n".join(lines())
        self.assertRegex(text, r"(?m)^on:\n  pull_request:\n")
        self.assertRegex(text, r"(?m)^  push:\n    branches: \[main\]")

    def test_it_uses_no_action_and_installs_no_package_of_python(self):
        text = "\n".join(lines())
        self.assertNotRegex(text, r"(?m)^\s*-?\s*uses:", "an action is third-party code")
        for banned in ("pip ", "pip3", "setup-python", "actions/", "requirements", "docker compose", "docker-compose"):
            self.assertNotIn(banned, text, banned)

    def test_it_runs_the_whole_suite_on_python_3_10_with_the_source_on_the_path(self):
        text = "\n".join(lines())
        self.assertIn("runs-on: ubuntu-22.04", text)
        self.assertIn("sys.version_info[:2] == (3, 10)", text)
        self.assertRegex(text, r"(?m)^  PYTHONPATH: src$")
        self.assertIn("python3 -m unittest discover -s tests", text)

    def test_it_runs_the_test_that_starts_real_containers(self):
        text = "\n".join(lines())
        self.assertIn('P18_DOCKER: "1"', text)
        self.assertIn("tests.test_deploy.DockerDeploymentTest", text)

    def test_it_reads_the_repository_and_nothing_more(self):
        text = "\n".join(lines())
        self.assertRegex(text, r"(?m)^permissions:\n  contents: read$")
        self.assertEqual(len(re.findall(r"timeout-minutes:", text)), 2, "each job has a time limit")

    def test_the_commands_it_names_exist(self):
        deploy = (ROOT / "tests" / "test_deploy.py").read_text(encoding="utf-8")
        self.assertIn("class DockerDeploymentTest", deploy)
        self.assertTrue((ROOT / "tests").is_dir())


if __name__ == "__main__":
    unittest.main()
