"""A process that writes like a Raft node, for the crash tests in tests/test_crash.py (WP2.3).

Usage: python crash_writer.py <data directory> <journal file> <seed> [<calls> [<kill at> [<segment size>]]]

It recovers the directory and then writes, as Raft and the node do: batches of entries,
cuts of the log suffix, new terms and votes, snapshots and hints. Before each call it
writes a line to the journal saying what it is about to do, and after the call returns it
writes "ok". The journal is line buffered, so each line reaches the kernel as soon as it is
written and survives a kill -9 of this process. The test kills the process and checks
what recovery reads back against the journal.

Without <calls> it writes until it is killed. With <calls> it stops after that many calls
and prints how many file writes (append, flush, replace, remove, truncate) it made. With
<kill at> k it sends itself SIGKILL just before its k-th file write, so that a test can
kill it in each of the short gaps between two writes, which a kill at a random moment
almost never hits. <segment size> defaults to 1024 bytes, which is small already so that
segments close often and cuts cross them.

The power cut test imports `run` and `StopAt` to make the same calls in its own process.

Journal lines:
    hard <term> <vote or ->               save_hard_state
    log <from> <term> <numbers or ->      replace_log_suffix; entry k has command {"c":<number k>}
    snap <index> <term>                   save_snapshot with the state {"n":<index>}
    hint <last_current_ms> <commit>       save_hint
    ok                                    the call above returned
"""
import os
import random
import signal
import sys

from p18.adapters.storage_fs import FsFileStore
from p18.core.raft import Entry
from p18.core.store import Hint, Meta, Snapshot, recover

META = Meta("n1", "g1")
WRITES = ("append", "flush", "replace", "remove", "truncate")


class StopAt:
    """A FileStore that counts its writes and calls `stop` just before the k-th one."""

    def __init__(self, files, at: int, stop):
        self._files = files
        self._at = at
        self._stop = stop
        self.writes = 0

    def __getattr__(self, name):
        method = getattr(self._files, name)
        if name not in WRITES:
            return method

        def write(*args):
            self.writes += 1
            if self.writes == self._at:
                self._stop()
            return method(*args)
        return write


def run(recovered, seed: int, note, calls: int = 0) -> None:
    """Write like Raft and the node through the store that `recovered` holds.

    `note(line)` gets each call before it starts and "ok" when it returns. The run stops
    after `calls` calls, or never if `calls` is 0. One seed and one starting state give
    the same calls every time.
    """
    store = recovered.store
    term = recovered.restored.term
    log = list(recovered.restored.log)
    committed = recovered.restored.applied  # entries up to here are never cut, as in Raft
    rng = random.Random(seed)
    number = seed * 1000000  # command numbers and hint times, distinct across runs
    made = 0

    def call(line, action):
        nonlocal made
        note(line)
        action()
        note("ok")
        made += 1

    def write(start, count):
        nonlocal number
        numbers = list(range(number + 1, number + 1 + count))
        number += count
        new = [Entry(term, b'{"c":%d}' % n) for n in numbers]
        listed = ",".join(str(n) for n in numbers) or "-"
        call("log %d %d %s" % (start, term, listed), lambda: store.replace_log_suffix(start, new))
        log[start - 1:] = new

    if term == 0:  # a term is saved before any entry
        term = 1
        call("hard 1 -", lambda: store.save_hard_state(1, None))
    while calls == 0 or made < calls:
        choice = rng.random()
        if choice < 0.1:
            term += 1
            vote = rng.choice([None, "n1", "n2"])
            call("hard %d %s" % (term, vote or "-"), lambda: store.save_hard_state(term, vote))
        elif choice < 0.25 and len(log) > committed:
            write(rng.randint(committed + 1, len(log)), rng.randint(0, 3))
        elif choice < 0.32 and len(log) > committed:
            committed = len(log)
            snapshot = Snapshot(committed, log[-1].term, b'{"n":%d}' % committed)
            call("snap %d %d" % (snapshot.index, snapshot.term), lambda: store.save_snapshot(snapshot))
        elif choice < 0.38:
            number += 1
            hint = Hint(number, committed)
            call("hint %d %d" % (hint.last_current_ms, hint.commit), lambda: store.save_hint(hint))
        else:
            write(len(log) + 1, rng.randint(1, 5))


def kill_this_process() -> None:
    os.kill(os.getpid(), signal.SIGKILL)


def main(directory: str, journal_path: str, seed: int, calls: int = 0, kill_at: int = 0,
         segment_size: int = 1024) -> None:
    files = StopAt(FsFileStore(directory), kill_at, kill_this_process)
    recovered, error = recover(files, META, segment_size=segment_size)
    if error is not None:
        sys.exit("cannot recover: %s" % error)
    with open(journal_path, "a", buffering=1) as journal:  # line buffered
        run(recovered, seed, lambda line: journal.write(line + "\n"), calls)
    print("writes %d" % files.writes)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], *(int(argument) for argument in sys.argv[3:]))
