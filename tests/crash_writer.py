"""A process that writes like a Raft node, for the kill -9 tests in tests/test_crash.py (WP2.3).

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


class KillAt:
    """A FileStore that counts its writes and kills this process just before the k-th one."""

    def __init__(self, files, kill_at: int):
        self._files = files
        self._kill_at = kill_at
        self.writes = 0

    def __getattr__(self, name):
        method = getattr(self._files, name)
        if name not in WRITES:
            return method

        def write(*args):
            self.writes += 1
            if self.writes == self._kill_at:
                os.kill(os.getpid(), signal.SIGKILL)
            return method(*args)
        return write


def main(directory: str, journal_path: str, seed: int, calls: int = 0, kill_at: int = 0,
         segment_size: int = 1024) -> None:
    files = KillAt(FsFileStore(directory), kill_at)
    recovered, error = recover(files, META, segment_size=segment_size)
    if error is not None:
        sys.exit("cannot recover: %s" % error)
    store = recovered.store
    term = recovered.restored.term
    log = list(recovered.restored.log)
    committed = recovered.restored.applied  # entries up to here are never cut, as in Raft
    rng = random.Random(seed)
    number = seed * 1000000  # command numbers and hint times, distinct across runs

    made = 0

    with open(journal_path, "a", buffering=1) as journal:  # line buffered

        def call(line, action):
            nonlocal made
            journal.write(line + "\n")
            action()
            journal.write("ok\n")
            made += 1
            if made == calls:
                print("writes %d" % files.writes)
                sys.exit(0)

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
        while True:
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


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], *(int(argument) for argument in sys.argv[3:]))
