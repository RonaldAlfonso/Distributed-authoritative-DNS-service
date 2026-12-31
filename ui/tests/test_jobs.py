"""The job runner: real subprocesses, their output and their states."""
import sys
import time
import unittest

from p18ui.commands import Command
from p18ui.jobs import ANSWERED, CANCELLED, FAILED, OK, QUEUED, RUNNING, SKIPPED, JobRunner, Step


def py(code, shown="python3 -c ..."):
    return Command((sys.executable, "-c", code), shown)


def wait(condition, seconds=15.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.02)
    return False


def finished(job):
    return job.state not in (QUEUED, RUNNING)


class JobRunnerTest(unittest.TestCase):
    def setUp(self):
        self.runner = JobRunner("/tmp")
        self.addCleanup(self.runner.shutdown, 5)

    def run_job(self, steps, kind="other"):
        job = self.runner.submit("a job", kind, steps)
        self.assertTrue(wait(lambda: finished(job)), "the job did not end")
        return job

    def test_a_command_that_ends_well(self):
        job = self.run_job([Step(py("print('hello'); print('world')"), "say")])
        self.assertEqual(job.state, OK)
        step = job.steps[0]
        self.assertEqual((step.state, step.returncode, list(step.lines)), (OK, 0, ["hello", "world"]))
        self.assertIsNotNone(step.started)
        self.assertGreaterEqual(step.finished, step.started)

    def test_a_command_that_fails_stops_the_job_and_the_rest_is_skipped(self):
        job = self.run_job([Step(py("print('one')"), "a"), Step(py("import sys; print('bad'); sys.exit(3)"), "b"), Step(py("print('never')"), "c")])
        self.assertEqual([s.state for s in job.steps], [OK, FAILED, SKIPPED])
        self.assertEqual(job.steps[1].returncode, 3)
        self.assertEqual(job.state, FAILED)
        self.assertEqual(list(job.steps[2].lines), [])

    def test_an_exit_code_the_step_expects_is_an_answer_and_not_a_failure(self):
        # admin_client exits 1 for a verified answer that says no: the page shows it as such, not as ok, and the next steps run
        job = self.run_job([Step(py("import sys; sys.exit(1)"), "refused", ok_codes=(0, 1)), Step(py("print('next')"), "after")])
        self.assertEqual([s.state for s in job.steps], [ANSWERED, OK])
        self.assertEqual((job.steps[0].returncode, job.state), (1, ANSWERED))

    def test_the_error_output_is_kept_with_the_output(self):
        job = self.run_job([Step(py("import sys; print('out'); sys.stderr.write('err\\n')"), "mix")])
        self.assertEqual(sorted(job.steps[0].lines), ["err", "out"])

    def test_the_colour_codes_of_ray_are_taken_out(self):
        job = self.run_job([Step(py("print('\\x1b[36m(NodeActor pid=1)\\x1b[0m hello')"), "ansi")])
        self.assertEqual(list(job.steps[0].lines), ["(NodeActor pid=1) hello"])

    def test_the_json_that_a_command_prints_is_parsed_when_asked(self):
        job = self.run_job([Step(py("import json; print(json.dumps({'status': 'accepted', 'a': [1, 2]}, indent=1))"), "j", parse_json=True),
                            Step(py("print('not json')"), "n", parse_json=True)])
        self.assertEqual(job.steps[0].result, {"status": "accepted", "a": [1, 2]})
        self.assertIsNone(job.steps[1].result)

    def test_a_long_output_keeps_the_last_lines_and_says_how_many_it_dropped(self):
        job = self.run_job([Step(py("for i in range(1000): print('line', i)"), "long")])
        step = job.steps[0]
        self.assertEqual(len(step.lines), 300)
        self.assertEqual(step.dropped, 700)
        self.assertEqual(step.lines[-1], "line 999")

    def test_a_very_long_line_is_cut(self):
        job = self.run_job([Step(py("print('x' * 5000)"), "wide")])
        self.assertEqual(len(job.steps[0].lines[0]), 400)

    def test_a_command_that_cannot_start_fails_with_the_reason(self):
        job = self.run_job([Step(Command(("/no/such/program",), "x"), "ghost")])
        self.assertEqual(job.state, FAILED)
        self.assertIn("cannot start", job.steps[0].lines[0])

    def test_the_listeners_see_every_line_and_the_end(self):
        seen, ended = [], []
        step = Step(py("print('a'); print('b')"), "listen", on_line=seen.append, on_end=ended.append)
        self.run_job([step])
        self.assertTrue(wait(lambda: ended))
        self.assertEqual(seen, ["a", "b"])
        self.assertIs(ended[0], step)

    def test_a_listener_that_fails_does_not_stop_the_output(self):
        def broken(line):
            raise RuntimeError("boom")

        job = self.run_job([Step(py("print('a'); print('b')"), "x", on_line=broken)])
        self.assertEqual(job.state, OK)
        self.assertIn("b", job.steps[0].lines)

    def test_ctrl_c_to_a_service_ends_it_as_ok_and_the_job_as_cancelled(self):
        code = "import time\nprint('up', flush=True)\ntry:\n    time.sleep(60)\nexcept KeyboardInterrupt:\n    print('bye', flush=True)\n"
        step = Step(py(code), "service", service=True)
        job = self.runner.submit("group", "group", [step])
        self.assertTrue(wait(lambda: "up" in step.lines))
        self.assertTrue(self.runner.interrupt(job.id))
        self.assertTrue(wait(lambda: finished(job)))
        self.assertEqual((step.state, job.state), (OK, CANCELLED))
        self.assertIn("bye", step.lines)

    def test_a_command_that_ignores_ctrl_c_is_ended_in_the_end(self):
        code = "import signal, time\nsignal.signal(signal.SIGINT, signal.SIG_IGN)\nprint('up', flush=True)\ntime.sleep(60)\n"
        step = Step(py(code), "stubborn", service=True)
        job = self.runner.submit("stubborn", "group", [step])
        self.assertTrue(wait(lambda: "up" in step.lines))
        self.runner.interrupt(job.id, grace=0.3)
        self.assertTrue(wait(lambda: finished(job), 10))
        self.assertEqual(job.state, CANCELLED)

    def test_cancelling_a_job_that_has_ended_or_does_not_exist_says_no(self):
        job = self.run_job([Step(py("pass"), "x")])
        self.assertFalse(self.runner.interrupt(job.id))
        self.assertFalse(self.runner.interrupt(999))

    def test_cancelling_between_steps_skips_the_rest(self):
        long_step = Step(py("import time; print('go', flush=True); time.sleep(60)"), "long")
        job = self.runner.submit("two", "other", [long_step, Step(py("print('never')"), "after")])
        self.assertTrue(wait(lambda: "go" in long_step.lines))
        self.runner.interrupt(job.id)
        self.assertTrue(wait(lambda: finished(job)))
        self.assertEqual(job.state, CANCELLED)
        self.assertEqual(job.steps[1].state, CANCELLED)

    def test_snapshots_show_the_newest_job_first_with_a_tail_and_the_command(self):
        first = self.run_job([Step(py("print('1')", "cmd one"), "one")])
        second = self.run_job([Step(py("print('2')", "cmd two"), "two")])
        snap = self.runner.snapshot()
        self.assertEqual([j["id"] for j in snap], [second.id, first.id])
        self.assertEqual(snap[0]["steps"][0]["command"], "cmd two")
        self.assertEqual(snap[0]["steps"][0]["tail"], ["2"])
        self.assertNotIn("lines", snap[0]["steps"][0])
        detail = self.runner.detail(first.id)
        self.assertEqual(detail["steps"][0]["lines"], ["1"])
        self.assertIsNone(self.runner.detail(12345))

    def test_the_version_grows_with_every_change(self):
        before = self.runner.version
        self.run_job([Step(py("print('x')"), "x")])
        self.assertGreater(self.runner.version, before)

    def test_only_the_last_jobs_are_kept(self):
        for _ in range(45):
            self.run_job([Step(py("pass"), "x")])
        self.assertLessEqual(len(self.runner.snapshot()), 41)

    def test_shutdown_ends_what_runs(self):
        step = Step(py("import time; print('up', flush=True); time.sleep(60)"), "service", service=True)
        job = self.runner.submit("g", "group", [step])
        self.assertTrue(wait(lambda: "up" in step.lines))
        self.runner.shutdown(grace=5)
        self.assertTrue(finished(job))


if __name__ == "__main__":
    unittest.main()
