"""The port through which a node sends a frame to a peer (docs/architecture/architecture.md section 3.1).

``send`` is best effort: the frame may be dropped, delayed, duplicated or reordered, and the call never blocks.
There is no reply and no retry at this level, because the protocol resends its state every heartbeat. Frames
arrive at a node as events, not as the result of a call.
"""
from typing import Protocol


class Transport(Protocol):
    def send(self, dst: str, frame: bytes) -> None:
        """Hand the frame for ``dst`` to the network. Must not block and must not raise."""
