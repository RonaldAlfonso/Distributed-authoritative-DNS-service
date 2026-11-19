"""An in-process network for runtimes that live in one Python process (tests, demos, a first local cluster).

``transport(node_id)`` gives a node the ``Transport`` port; a frame sent through it goes straight to the
inbox of the destination runtime, unless the link is cut or the frame is dropped. It is the same shape as the
Ray transport (a call that returns at once and may lose the frame), so what works here works there.
"""
from __future__ import annotations

import random
import threading


class _Link:
    def __init__(self, net: "LocalNet", src: str) -> None:
        self.net, self.src = net, src

    def send(self, dst: str, frame: bytes) -> None:
        self.net._send(self.src, dst, frame)


class LocalNet:
    def __init__(self, seed: int = 0) -> None:
        self.runtimes: dict = {}
        self.drop = 0.0
        self.sent = 0
        self._groups = None
        self._lock = threading.Lock()
        self._rng = random.Random(seed)

    def transport(self, node_id: str) -> _Link:
        return _Link(self, node_id)

    def add(self, node_id: str, runtime) -> None:
        self.runtimes[node_id] = runtime

    def partition(self, groups) -> None:
        """Only nodes in the same group can talk. ``None`` or an empty list heals the network."""
        self._groups = [set(g) for g in groups] if groups else None

    def isolate(self, node_id: str) -> None:
        self.partition([[node_id], [n for n in self.runtimes if n != node_id]])

    def heal(self) -> None:
        self._groups = None

    def connected(self, a: str, b: str) -> bool:
        groups = self._groups
        return groups is None or any(a in g and b in g for g in groups)

    def _send(self, src: str, dst: str, frame: bytes) -> None:
        self.sent += 1
        if not self.connected(src, dst):
            return
        if self.drop:
            with self._lock:
                if self._rng.random() < self.drop:
                    return
        target = self.runtimes.get(dst)
        if target is not None:
            target.deliver(frame)
