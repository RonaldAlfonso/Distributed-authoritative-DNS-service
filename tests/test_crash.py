"""Crash tests of the store (WP2.3): what recovery reads back after a crash at any moment.

A writer process (tests/crash_writer.py) writes through the real store on real files and
is killed with SIGKILL in three ways: at random moments, which mostly land inside a slow
fsync; just before each of its file writes in turn, which covers the short gaps between
two writes; and inside `FsFileStore.replace`, before the rename.

A kill -9 loses nothing the kernel already has, so it cannot show a missing flush. The
power cut sweep makes the same calls on a `MemFileStore` and cuts the power just before
each write, losing what was not flushed (crash_at of TS-01 SC-07).

The damaged disk test edits the files of a stopped node directly, as the `corrupt` command
of TS-01 does, and checks the four cases of SC-09.

Set P18_KILLS to kill the writer more times at random, for example `P18_KILLS=200`.
"""
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from typing import List, Optional, Tuple

from p18.adapters.storage_fs import FsFileStore
from p18.adapters.storage_mem import MemFileStore
from p18.core.raft import Entry
from p18.core.store import HEADER_SIZE, Hint, Meta, Snapshot, recover, segment_path, snapshot_path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from crash_writer import StopAt, run  # noqa: E402  (a helper next to this file)

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(os.path.dirname(HERE), "src")
WRITER = os.path.join(HERE, "crash_writer.py")
META = Meta("n1", "g1")  # the same as in the writer
KILLS = int(os.environ.get("P18_KILLS", "10"))

# The run the sweeps stop at each write: 20 calls of seed 35, with segments of about four
# entries. It has every kind of call, a cut that removes three segments and two cuts that
# add no entry, in 54 file writes.
SWEEP_SEED, SWEEP_CALLS, SWEEP_SEGMENT_SIZE = 35, 20, 128


@dataclass(frozen=True)
class State:
    """What the files of a node hold, as recovery reads it back."""

    term: int = 0
    vote: Optional[str] = None
    log: Tuple[Entry, ...] = ()
    snapshot: Optional[Snapshot] = None
    last_current_ms: Optional[int] = None

    def summary(self) -> str:
        snapshot = self.snapshot.index if self.snapshot is not None else None
        return "term %d, vote %s, %d entries, snapshot %s, hint %s" % (
            self.term, self.vote, len(self.log), snapshot, self.last_current_ms)


def state_of(recovered) -> State:
    restored = recovered.restored
    return State(restored.term, restored.voted_for, restored.log, recovered.snapshot, recovered.last_current_ms)


def outcomes(state: State, line: str) -> List[State]:
    """Every state a crash in the middle of the call of a journal line may leave.

    The first is the state before the call and the last the state after it. A hardstate,
    a snapshot or a hint is replaced atomically, so it is the old value or the new one. A
    cut of the log removes from the end and then appends, so the log is the old one cut
    anywhere from its end down to the cut, or the cut followed by part of the new entries.
    Never anything else: the entries before the cut always stay.
    """
    kind, *args = line.split()
    if kind == "hard":
        return [state, replace(state, term=int(args[0]), vote=None if args[1] == "-" else args[1])]
    if kind == "snap":
        index = int(args[0])
        return [state, replace(state, snapshot=Snapshot(index, int(args[1]), b'{"n":%d}' % index))]
    if kind == "hint":
        return [state, replace(state, last_current_ms=int(args[0]))]
    assert kind == "log", line
    start, term = int(args[0]), int(args[1])
    new = tuple(Entry(term, b'{"c":%s}' % n.encode()) for n in args[2].split(",")) if args[2] != "-" else ()
    old = state.log
    cut = [old[:k] for k in range(len(old), start - 2, -1)]
    added = [old[:start - 1] + new[:j] for j in range(1, len(new) + 1)]
    return [replace(state, log=log) for log in cut + added]


def replay(state: State, lines: List[str]) -> Tuple[State, Optional[str]]:
    """The state after every call that returned, and the call in progress at the kill, if any."""
    pending = None
    for line in lines:
        if line == "ok":
            state, pending = outcomes(state, pending)[-1], None
        else:
            pending = line
    return state, pending


def journal_lines(path: str) -> List[str]:
    if not os.path.exists(path):
        return []  # killed before it opened the journal
    with open(path) as f:
        return f.read().split("\n")[:-1]  # only whole lines


@unittest.skipUnless(hasattr(signal, "SIGKILL"), "needs POSIX signals")
class KillTest(unittest.TestCase):
    """The exit criterion of layer L2 (component map): after kill -9 in the middle of a
    write, restart recovers a consistent version, and no damage is reported."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        self.directory = os.path.join(tmp.name, "node-n1")

    def recover(self):
        recovered, error = recover(FsFileStore(self.directory), META)
        self.assertIsNone(error)
        self.assertEqual([note for note in recovered.notes if note.startswith(("skipped", "ignored"))], [],
                         "a file written with an atomic replace was found damaged")
        return recovered

    def run_and_kill(self, journal: str, seed: int, after: float) -> None:
        writer = subprocess.Popen([sys.executable, WRITER, self.directory, journal, str(seed)],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                  env=dict(os.environ, PYTHONPATH=SRC))
        time.sleep(after)
        writer.kill()  # SIGKILL: no handler, no cleanup, no flush of Python buffers
        _, errors = writer.communicate()
        self.assertEqual(writer.returncode, -signal.SIGKILL,
                         "the writer stopped by itself:\n" + errors.decode(errors="replace")[-2000:])

    def test_a_writer_killed_at_any_moment_keeps_every_call_that_returned(self):
        rng = random.Random(7)
        state = state_of(self.recover())  # a new node
        in_the_middle = 0
        for kill in range(1, KILLS + 1):
            journal = os.path.join(self.tmp, "journal-%d" % kill)
            self.run_and_kill(journal, seed=kill, after=rng.uniform(0.15, 0.4))
            acknowledged, pending = replay(state, journal_lines(journal))
            found = state_of(self.recover())
            allowed = outcomes(acknowledged, pending) if pending is not None else [acknowledged]
            if found not in allowed:
                self.fail("kill %d during %r: recovered %s; allowed: %s"
                          % (kill, pending, found.summary(), "; ".join(s.summary() for s in allowed)))
            in_the_middle += pending is not None
            state = found
        if KILLS >= 5:
            self.assertGreater(in_the_middle, 0, "no kill landed in the middle of a call")


def run_writer(directory: str, journal: str, kill_at: int = 0) -> subprocess.CompletedProcess:
    arguments = [SWEEP_SEED, SWEEP_CALLS, kill_at, SWEEP_SEGMENT_SIZE]
    return subprocess.run([sys.executable, WRITER, directory, journal] + [str(a) for a in arguments],
                          capture_output=True, text=True, env=dict(os.environ, PYTHONPATH=SRC))


@unittest.skipUnless(hasattr(signal, "SIGKILL"), "needs POSIX signals")
class KillSweepTest(unittest.TestCase):
    """A kill just before each file write of one run, so that every gap between two writes
    is hit: between two removes of a cut, between the records of a batch, before a flush."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name

    def recover(self, directory):
        recovered, error = recover(FsFileStore(directory), META)
        self.assertIsNone(error)
        return recovered

    def test_a_kill_before_each_file_write_keeps_every_call_that_returned(self):
        whole = run_writer(os.path.join(self.tmp, "whole"), os.path.join(self.tmp, "whole.journal"))
        self.assertEqual(whole.returncode, 0, whole.stderr)
        kinds = {line.split()[0] for line in journal_lines(os.path.join(self.tmp, "whole.journal"))}
        self.assertEqual(kinds, {"hard", "log", "snap", "hint", "ok"}, "the run must have every kind of call")
        writes = int(whole.stdout.split()[1])
        directories = [os.path.join(self.tmp, "node-%d" % kill_at) for kill_at in range(1, writes + 1)]
        with ThreadPoolExecutor(max_workers=8) as pool:  # each run has its own directory
            runs = list(pool.map(lambda kill_at: run_writer(directories[kill_at - 1],
                                                            directories[kill_at - 1] + ".journal", kill_at),
                                 range(1, writes + 1)))
        for kill_at, directory, killed in zip(range(1, writes + 1), directories, runs):
            journal = directory + ".journal"
            self.assertEqual(killed.returncode, -signal.SIGKILL, killed.stderr)
            acknowledged, pending = replay(State(), journal_lines(journal))
            recovered = self.recover(directory)
            found = state_of(recovered)
            allowed = outcomes(acknowledged, pending) if pending is not None else [acknowledged]
            if found not in allowed:
                self.fail("kill before write %d, during %r: recovered %s; allowed: %s"
                          % (kill_at, pending, found.summary(), "; ".join(s.summary() for s in allowed)))
            # Write once more and read back: a repair that recovery left undone shows here.
            entry = Entry(found.term + 1, b'{"c":0}')
            recovered.store.save_hard_state(found.term + 1, None)
            recovered.store.replace_log_suffix(len(found.log) + 1, [entry])
            again = state_of(self.recover(directory))
            self.assertEqual(again, replace(found, term=found.term + 1, vote=None, log=found.log + (entry,)),
                             "after the kill before write %d" % kill_at)


class PowerCut(Exception):
    """The power went off: nothing runs after this point."""


def cut_the_power() -> None:
    raise PowerCut()


# How many of the bytes appended since the last flush a power cut keeps, in each file.
# MemFileStore bounds the value by what was appended, so "everything" is any large number.
KEEPS = (
    ("nothing", None),
    ("everything", lambda path, pending: pending),
    ("one byte", lambda path, pending: 1),
    ("a header but one byte", lambda path, pending: HEADER_SIZE - 1),
    ("a header and one byte", lambda path, pending: HEADER_SIZE + 1),
    ("half", lambda path, pending: pending // 2),
    ("all but one byte", lambda path, pending: pending - 1),
)


class PowerCutSweepTest(unittest.TestCase):
    """A power cut just before each file write of the sweep run, keeping none, some or all
    of the bytes not yet flushed. Everything a call that returned wrote must stay."""

    def recover(self, files):
        recovered, error = recover(files, META, segment_size=SWEEP_SEGMENT_SIZE)
        self.assertIsNone(error)
        self.assertEqual([note for note in recovered.notes if note.startswith(("skipped", "ignored"))], [])
        return recovered

    def test_a_power_cut_before_each_write_keeps_every_call_that_returned(self):
        counter = StopAt(MemFileStore(), 0, cut_the_power)
        run(self.recover(counter), SWEEP_SEED, lambda line: None, SWEEP_CALLS)
        for cut_at in range(1, counter.writes + 2):  # the last one: after every write
            for name, keep in KEEPS:
                disk = MemFileStore()
                lines: List[str] = []
                try:
                    run(self.recover(StopAt(disk, cut_at, cut_the_power)), SWEEP_SEED, lines.append, SWEEP_CALLS)
                except PowerCut:
                    pass
                disk.crash(keep=keep)
                acknowledged, pending = replay(State(), lines)
                recovered = self.recover(disk)
                found = state_of(recovered)
                allowed = outcomes(acknowledged, pending) if pending is not None else [acknowledged]
                if found not in allowed:
                    self.fail("power cut before write %d keeping %s, during %r: recovered %s; allowed: %s"
                              % (cut_at, name, pending, found.summary(), "; ".join(s.summary() for s in allowed)))
                # Write once more and read back: a repair that recovery left undone shows here.
                entry = Entry(found.term + 1, b'{"c":0}')
                recovered.store.save_hard_state(found.term + 1, None)
                recovered.store.replace_log_suffix(len(found.log) + 1, [entry])
                again = state_of(self.recover(disk))
                self.assertEqual(again, replace(found, term=found.term + 1, vote=None, log=found.log + (entry,)),
                                 "after the power cut before write %d keeping %s" % (cut_at, name))


def op(number: int) -> Entry:
    return Entry(1, b'{"c":%d}' % number)


class DamagedDiskTest(unittest.TestCase):
    """SC-09 of TS-01 on real files: no node ever answers from damaged data."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = os.path.join(tmp.name, "node-n1")
        store = self.recover().store
        store.save_hard_state(2, "n1")
        store.replace_log_suffix(1, [op(n) for n in range(1, 13)])  # segments 1, 5 and 9, of four entries
        store.save_snapshot(Snapshot(4, 1, b'{"n":4}'))
        store.save_snapshot(Snapshot(8, 1, b'{"n":8}'))
        store.save_hint(Hint(1000, 8))

    def recover(self):
        recovered, error = recover(FsFileStore(self.directory), META, segment_size=SWEEP_SEGMENT_SIZE)
        self.assertIsNone(error)
        return recovered

    def stopped_with(self, code):
        """The node must not start, and its files must stay as they are for an operator."""
        before = self.files()
        recovered, error = recover(FsFileStore(self.directory), META)
        self.assertIsNone(recovered)
        self.assertEqual(error.code, code)
        self.assertEqual(self.files(), before)

    def path(self, name):
        return os.path.join(self.directory, *name.split("/"))

    def files(self):
        found = {}
        for directory, _, names in os.walk(self.directory):
            for name in names:
                with open(os.path.join(directory, name), "rb") as f:
                    found[os.path.relpath(os.path.join(directory, name), self.directory)] = f.read()
        return found

    def flip(self, name, offset):
        with open(self.path(name), "r+b") as f:
            f.seek(offset)
            byte = f.read(1)[0]
            f.seek(offset)
            f.write(bytes([byte ^ 0x01]))

    def test_the_undamaged_files_are_read_back(self):
        recovered = self.recover()
        self.assertEqual((recovered.restored.term, recovered.restored.voted_for), (2, "n1"))
        self.assertEqual(list(recovered.restored.log), [op(n) for n in range(1, 13)])
        self.assertEqual((recovered.snapshot, recovered.restored.applied, recovered.notes),
                         (Snapshot(8, 1, b'{"n":8}'), 8, ()))
        self.assertEqual(sorted(self.files()), ["hardstate", "hint", os.path.join("log", "00000000000000000001.seg"),
                                                os.path.join("log", "00000000000000000005.seg"),
                                                os.path.join("log", "00000000000000000009.seg"), "meta",
                                                os.path.join("snapshots", "00000000000000000004.snap"),
                                                os.path.join("snapshots", "00000000000000000008.snap")])

    def test_a_cut_last_record_is_truncated_and_the_node_starts(self):
        # (a) The write of entry 12 was cut short. It was never acknowledged, so dropping it is safe.
        last = self.path(segment_path(9))
        whole = os.path.getsize(last)
        os.truncate(last, whole - 5)
        recovered = self.recover()
        self.assertEqual(list(recovered.restored.log), [op(n) for n in range(1, 12)])
        start_of_12 = whole - len(b'{"c":12,"i":12,"k":"op","t":1}') - HEADER_SIZE
        self.assertEqual(recovered.notes, ("cut a torn tail off %s at offset %d" % (segment_path(9), start_of_12),))
        self.assertEqual(os.path.getsize(last), start_of_12)
        recovered.store.replace_log_suffix(12, [op(12)])
        self.assertEqual(list(self.recover().restored.log), [op(n) for n in range(1, 13)])

    def test_a_flipped_byte_in_the_middle_of_the_log_stops_the_node(self):
        # (b) Entries after the damage may be committed: dropping them is not safe.
        for name, offset in ((segment_path(5), 36 + HEADER_SIZE + 3),  # entry 6, inside a segment
                             (segment_path(9), HEADER_SIZE + 3),  # entry 9, the first of the last segment
                             (segment_path(1), 2)):  # the length of entry 1
            with self.subTest(name=name, offset=offset):
                self.flip(name, offset)
                self.stopped_with("damaged_log")
                self.flip(name, offset)
                self.recover()

    def test_a_damaged_newest_snapshot_falls_back_to_the_older_one(self):
        # (c) And with both damaged, the log is replayed from entry 1, which it still holds.
        self.flip(snapshot_path(8), 40)
        recovered = self.recover()
        self.assertEqual(recovered.snapshot, Snapshot(4, 1, b'{"n":4}'))
        self.assertTrue(recovered.notes[0].startswith("skipped %s: bad_snapshot" % snapshot_path(8)))
        self.flip(snapshot_path(4), 20)
        recovered = self.recover()
        self.assertIsNone(recovered.snapshot)
        self.assertEqual((len(recovered.restored.log), recovered.restored.applied), (12, 8))

    def test_a_deleted_hardstate_stops_the_node(self):
        # (d) A node that cannot prove its vote must not vote.
        os.remove(self.path("hardstate"))
        self.stopped_with("damaged_hardstate")


KILL_IN_REPLACE = """
import os, signal, sys
from p18.adapters import storage_fs
files = storage_fs.FsFileStore(sys.argv[1])
files.replace("hardstate", b"old")
storage_fs.os.replace = lambda source, target: os.kill(os.getpid(), signal.SIGKILL)
files.replace("hardstate", b"new")
"""


@unittest.skipUnless(hasattr(signal, "SIGKILL"), "needs POSIX signals")
class KillInReplaceTest(unittest.TestCase):
    def test_a_kill_before_the_rename_leaves_the_old_content(self):
        # The new content is complete and synced under the .tmp name, but the name still
        # points to the old one: replace is atomic (DS-03 6.3). Recovery deletes the .tmp.
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        directory = os.path.join(tmp.name, "node-n1")
        killed = subprocess.run([sys.executable, "-c", KILL_IN_REPLACE, directory], capture_output=True, text=True,
                                env=dict(os.environ, PYTHONPATH=SRC))
        self.assertEqual(killed.returncode, -signal.SIGKILL, killed.stderr)
        files = FsFileStore(directory)
        self.assertEqual((files.read("hardstate"), files.read("hardstate.tmp")), (b"old", b"new"))


if __name__ == "__main__":
    unittest.main()
