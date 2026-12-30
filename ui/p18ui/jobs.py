"""Jobs: one or more commands that run one after the other, with their output and their state.

A job is what a button starts. It has steps (the commands), and the runner keeps for each the state, the exit status and the last lines of its
output, so that the page can show what is running and what it said. A step that fails stops the job and the steps after it are skipped. The runner
starts every command in a session of its own, so that a Ctrl-C of the console does not reach it by itself, and it can be interrupted on purpose.
"""
from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import threading
import time
from collections import deque

MAX_LINE = 400  # characters kept of a line
MAX_LINES = 300  # lines kept of the output of a step
KEEP_JOBS = 40
_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")

QUEUED, RUNNING, OK, FAILED, SKIPPED, CANCELLED = "queued", "running", "ok", "failed", "skipped", "cancelled"
ANSWERED = "answered"  # an exit status in ok_codes other than 0: the service answered, and the answer was no (refused, rejected, not found)


class Step:
    def __init__(self, command, label: str = "", service: bool = False, on_line=None, on_end=None, parse_json: bool = False, i18n=None,
                 ok_codes: tuple = (0,)):
        self.command = command
        self.label = label
        self.i18n = i18n  # {"k": key, "p": params}: the page writes the label in its language; ``label`` is the English one
        self.service = service  # a command that is meant to keep running (the group)
        self.ok_codes = ok_codes  # the exit statuses that are a result and not a failure (admin_client: 1 is a verified answer that is not 2xx)
        self.on_line, self.on_end, self.parse_json = on_line, on_end, parse_json
        self.state = QUEUED
        self.returncode = None
        self.started = self.finished = None
        self.lines: deque = deque(maxlen=MAX_LINES)
        self.dropped = 0
        self.result = None  # the JSON that the command printed, when parse_json is set and it did
        self.pid = None

    def add(self, line: str) -> None:
        if len(self.lines) == self.lines.maxlen:
            self.dropped += 1
        self.lines.append(line[:MAX_LINE])

    def snapshot(self, lines: bool = False) -> dict:
        shown = list(self.lines)
        out = {"label": self.label, "command": self.command.display, "state": self.state, "returncode": self.returncode,
               "started": self.started, "finished": self.finished, "service": self.service, "result": self.result, "i18n": self.i18n,
               "tail": shown[-4:], "dropped": self.dropped}
        if lines:
            out["lines"] = shown
        return out


class Job:
    def __init__(self, job_id: int, label: str, kind: str, steps: list, meta: dict):
        self.id, self.label, self.kind, self.steps, self.meta = job_id, label, kind, steps, meta
        self.state = QUEUED
        self.created = time.time()
        self.cancel_requested = False

    @property
    def finished(self):
        return None if self.state in (QUEUED, RUNNING) else max([s.finished or 0 for s in self.steps] + [self.created])

    def snapshot(self, lines: bool = False) -> dict:
        return {"id": self.id, "label": self.label, "kind": self.kind, "state": self.state, "created": self.created, "finished": self.finished,
                "meta": self.meta, "steps": [s.snapshot(lines) for s in self.steps]}


class JobRunner:
    def __init__(self, cwd: str, clock=time.time):
        self._cwd = cwd
        self._clock = clock
        self._lock = threading.Lock()
        self._jobs: list = []
        self._next = 1
        self.version = 0
        self._threads: list = []

    # --- reading -----------------------------------------------------------------------------------------------------------------------------

    def snapshot(self) -> list:
        with self._lock:
            return [j.snapshot() for j in reversed(self._jobs)]

    def detail(self, job_id: int):
        with self._lock:
            for job in self._jobs:
                if job.id == job_id:
                    return job.snapshot(lines=True)
        return None

    def running(self) -> list:
        with self._lock:
            return [j for j in self._jobs if j.state in (QUEUED, RUNNING)]

    def get(self, job_id: int):
        with self._lock:
            return next((j for j in self._jobs if j.id == job_id), None)

    def _touch(self) -> None:
        self.version += 1

    # --- running -----------------------------------------------------------------------------------------------------------------------------

    def submit(self, label: str, kind: str, steps: list, meta: dict | None = None) -> Job:
        with self._lock:
            job = Job(self._next, label, kind, steps, dict(meta or {}))
            self._next += 1
            self._jobs.append(job)
            done = [j for j in self._jobs if j.state not in (QUEUED, RUNNING)]
            for old in done[:max(0, len(self._jobs) - KEEP_JOBS)]:
                self._jobs.remove(old)
            self._touch()
        thread = threading.Thread(target=self._run, args=(job,), name="job-%d" % job.id, daemon=True)
        self._threads.append(thread)
        thread.start()
        return job

    def _run(self, job: Job) -> None:
        job.state = RUNNING
        self._touch()
        failed = False
        for step in job.steps:
            if failed or job.cancel_requested:
                step.state = CANCELLED if job.cancel_requested else SKIPPED
                self._touch()
                continue
            self._run_step(job, step)
            failed = step.state not in (OK, ANSWERED)  # a "no" from the service is an answer: the next steps still run
        answered = any(step.state == ANSWERED for step in job.steps)
        job.state = CANCELLED if job.cancel_requested else (FAILED if failed else ANSWERED if answered else OK)
        self._touch()

    def _run_step(self, job: Job, step: Step) -> None:
        step.state, step.started = RUNNING, self._clock()
        self._touch()
        try:
            proc = subprocess.Popen(list(step.command.argv), cwd=self._cwd, env=step.command.environment(), stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, text=True, errors="replace", bufsize=1,
                                    start_new_session=True)
        except OSError as error:
            step.add("cannot start the command: %s" % error)
            step.state, step.finished, step.returncode = FAILED, self._clock(), None
            self._touch()
            self._ended(step)
            return
        step.pid = proc.pid
        for raw in proc.stdout:
            line = _ANSI.sub("", raw.rstrip("\n"))
            step.add(line)
            if step.on_line is not None:
                try:
                    step.on_line(line)
                except Exception as error:  # a listener must not stop the capture of the output
                    step.add("(the console failed to read this line: %s)" % error)
            self._touch()
        proc.wait()
        proc.stdout.close()
        step.returncode, step.finished = proc.returncode, self._clock()
        if step.parse_json:
            try:
                step.result = json.loads("\n".join(step.lines))
            except ValueError:
                step.result = None
        interrupted = job.cancel_requested and step.service
        if interrupted or proc.returncode == 0:
            step.state = OK
        else:
            step.state = ANSWERED if proc.returncode in step.ok_codes else FAILED
        self._touch()
        self._ended(step)

    @staticmethod
    def _ended(step: Step) -> None:
        if step.on_end is not None:
            try:
                step.on_end(step)
            except Exception:
                pass

    # --- stopping ----------------------------------------------------------------------------------------------------------------------------

    def interrupt(self, job_id: int, grace: float = 30.0) -> bool:
        """Ctrl-C to the command of a job that runs, as a person would press it. Escalates to SIGTERM and SIGKILL if it does not end."""
        job = self.get(job_id)
        if job is None or job.state not in (QUEUED, RUNNING):
            return False
        job.cancel_requested = True
        step = next((s for s in job.steps if s.state == RUNNING), None)
        if step is None or step.pid is None:
            return True
        self._signal(step.pid, signal.SIGINT)
        threading.Thread(target=self._escalate, args=(step, grace), daemon=True).start()
        return True

    def _escalate(self, step: Step, grace: float) -> None:
        for sig, wait in ((None, grace), (signal.SIGTERM, 5.0), (signal.SIGKILL, 5.0)):
            if sig is not None:
                self._signal(step.pid, sig, group=True)
            end = time.monotonic() + wait
            while time.monotonic() < end:
                if step.state != RUNNING:
                    return
                time.sleep(0.1)

    @staticmethod
    def _signal(pid: int, sig, group: bool = False) -> None:
        try:
            os.killpg(pid, sig) if group else os.kill(pid, sig)
        except (ProcessLookupError, PermissionError):
            pass

    def shutdown(self, grace: float = 30.0) -> None:
        """Interrupt every job that runs and wait for them: the console never leaves a group of Ray nodes behind."""
        for job in self.running():
            self.interrupt(job.id, grace)
        for thread in list(self._threads):
            thread.join(grace + 15)
