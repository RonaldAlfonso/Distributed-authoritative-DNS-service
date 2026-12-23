"""The CI workflow (``.github/workflows/ci.yml``) says what it must: it runs the suite and the Docker test, on Python 3.10, checks the Go module, and uses
nothing third-party.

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
        self.assertIn("tests.test_deploy.GoDockerDeploymentTest", text)  # and the same with the Go node

    def test_it_reads_the_repository_and_nothing_more(self):
        text = "\n".join(lines())
        self.assertRegex(text, r"(?m)^permissions:\n  contents: read$")
        jobs = re.findall(r"(?m)^    runs-on:", text)
        self.assertEqual(len(jobs), 3)
        self.assertEqual(len(re.findall(r"timeout-minutes:", text)), len(jobs), "each job has a time limit")

    def test_it_checks_the_go_module_with_the_official_toolchain_checked_against_its_checksum(self):
        text = "\n".join(lines())
        self.assertRegex(text, r'GO_VERSION: "1\.\d+\.\d+"')
        self.assertRegex(text, r'GO_SHA256: "[0-9a-f]{64}"')
        self.assertIn('https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz', text)
        self.assertIn('sha256sum -c -', text)
        for command in ("gofmt -l .", "go vet ./...", "go test -race -count=1 ./...", "go build -o bin/p18-node ./cmd/p18-node",
                        "P18_NODE_COMMAND: native/bin/p18-node", "python3 -m unittest -v tests.test_go_live tests.test_livecluster"):
            self.assertIn(command, text)
        self.assertEqual(text.count("working-directory: native"), 3)
        self.assertNotIn("require", (ROOT / "native" / "go.mod").read_text(encoding="utf-8"), "the Go module uses the standard library only")

    def test_the_commands_it_names_exist(self):
        deploy = (ROOT / "tests" / "test_deploy.py").read_text(encoding="utf-8")
        self.assertIn("class DockerDeploymentTest", deploy)
        self.assertTrue((ROOT / "tests").is_dir())


if __name__ == "__main__":
    unittest.main()
