"""Bounded queue between the acquisition thread and the publisher thread."""

import logging
import threading
import time
from collections import deque

from .model import SampleBlock

log = logging.getLogger(__name__)

WARNING_INTERVAL_S = 1.0


class BlockBuffer:
    """Drops the oldest block when full, so acquisition never waits for the network."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        self._capacity = capacity
        self._blocks: deque[SampleBlock] = deque()
        self._condition = threading.Condition()
        self._closed = False
        self._dropped = 0
        self._last_warning = float("-inf")

    def put(self, block: SampleBlock) -> None:
        with self._condition:
            if self._closed:
                self._dropped += 1
                log.warning("block %d arrived after shutdown and was dropped", block.sequence)
                return
            if len(self._blocks) >= self._capacity:
                self._blocks.popleft()
                self._dropped += 1
                self._warn_dropped()
            self._blocks.append(block)
            self._condition.notify()

    def get(self, timeout: float) -> SampleBlock | None:
        """Return the oldest block, or None on timeout or when closed and empty."""
        with self._condition:
            self._condition.wait_for(lambda: self._blocks or self._closed, timeout)
            return self._blocks.popleft() if self._blocks else None

    def close(self) -> None:
        """Stop accepting blocks. Blocks already queued can still be read."""
        with self._condition:
            self._closed = True
            self._condition.notify_all()

    @property
    def finished(self) -> bool:
        with self._condition:
            return self._closed and not self._blocks

    @property
    def dropped(self) -> int:
        with self._condition:
            return self._dropped

    def __len__(self) -> int:
        with self._condition:
            return len(self._blocks)

    def _warn_dropped(self) -> None:
        now = time.monotonic()
        if now - self._last_warning >= WARNING_INTERVAL_S:
            self._last_warning = now
            log.warning("buffer full, dropping oldest blocks; total dropped: %d", self._dropped)
