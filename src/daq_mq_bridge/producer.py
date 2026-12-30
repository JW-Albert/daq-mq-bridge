"""Runs acquisition and publishing in separate threads and shuts both down in order."""

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from uuid import uuid4

from .amqp import OpenChannel
from .buffer import BlockBuffer
from .config import Config
from .model import SampleBlock
from .publisher import Publisher
from .sources import Source, SourceError

log = logging.getLogger(__name__)

MAX_CONSECUTIVE_READ_ERRORS = 5
SOURCE_RESTART_DELAY_S = 1.0


@dataclass(frozen=True)
class ProducerReport:
    session_id: str
    acquired_blocks: int
    acquired_samples: int
    read_errors: int
    dropped_blocks: int
    confirmed_blocks: int
    confirmed_samples: int
    unsent_blocks: int
    failed: bool


class Producer:
    def __init__(self, config: Config, source: Source, open_channel: OpenChannel) -> None:
        self._source = source
        self._shutdown_timeout_s = config.shutdown_timeout_s
        self._buffer = BlockBuffer(config.buffer_capacity)
        self._publisher = Publisher(self._buffer, open_channel, config.rabbitmq)
        self._stop = threading.Event()
        self._failed = False
        self.session_id = str(uuid4())
        self._acquired_blocks = 0
        self._acquired_samples = 0
        self._read_errors = 0

    def run(self, should_stop: Callable[[], bool]) -> ProducerReport:
        """Run until the source ends or should_stop() is true, then drain the buffer."""
        # Daemon threads: a call stuck in a driver or socket must not block process exit.
        acquisition = threading.Thread(target=self._acquire, name="acquisition", daemon=True)
        publishing = threading.Thread(target=self._publish, name="publisher", daemon=True)
        log.info("session %s started", self.session_id)
        publishing.start()
        acquisition.start()
        while acquisition.is_alive() and publishing.is_alive() and not should_stop():
            time.sleep(0.05)

        deadline = time.monotonic() + self._shutdown_timeout_s
        self._stop.set()
        acquisition.join(max(0.0, deadline - time.monotonic()))
        if acquisition.is_alive():
            log.error("acquisition did not stop within the shutdown timeout")
            self._failed = True
        self._buffer.close()
        self._publisher.begin_shutdown(deadline)
        publishing.join(max(0.0, deadline - time.monotonic()))

        report = ProducerReport(
            session_id=self.session_id,
            acquired_blocks=self._acquired_blocks,
            acquired_samples=self._acquired_samples,
            read_errors=self._read_errors,
            dropped_blocks=self._buffer.dropped,
            confirmed_blocks=self._publisher.confirmed_blocks,
            confirmed_samples=self._publisher.confirmed_samples,
            unsent_blocks=len(self._buffer) + self._publisher.in_flight,
            failed=self._failed,
        )
        if report.unsent_blocks:
            log.error("%d blocks were not confirmed before shutdown", report.unsent_blocks)
        log.info("producer finished: %s", report)
        return report

    def _publish(self) -> None:
        try:
            self._publisher.run()
        except Exception:
            self._failed = True
            log.exception("publisher failed")

    def _acquire(self) -> None:
        try:
            with self._source:
                self._acquire_blocks()
        except Exception as exc:
            self._failed = True
            log.error("acquisition failed: %s", exc, exc_info=not isinstance(exc, SourceError))

    def _acquire_blocks(self) -> None:
        source = self._source
        sequence = 0
        errors_in_a_row = 0
        # Timestamps count samples from an anchor. Reading the clock for every block
        # would add scheduling jitter to them.
        anchor_ns: int | None = None
        samples_since_anchor = 0

        while not self._stop.is_set():
            try:
                if errors_in_a_row:
                    source.start()
                data = source.read()
            except SourceError as exc:
                self._read_errors += 1
                errors_in_a_row += 1
                # Samples are lost here. Skipping a number shows the consumer a gap.
                sequence += 1
                anchor_ns = None
                log.error("read error %d: %s", self._read_errors, exc)
                if errors_in_a_row >= MAX_CONSECUTIVE_READ_ERRORS:
                    raise
                source.stop()
                self._stop.wait(SOURCE_RESTART_DELAY_S)
                continue
            if data is None:
                return
            errors_in_a_row = 0

            count = int(data.shape[0])
            if anchor_ns is None:
                anchor_ns = time.time_ns() - round(count * 1e9 / source.sample_rate)
                samples_since_anchor = 0
            block = SampleBlock(
                session_id=self.session_id,
                sequence=sequence,
                timestamp_ns=anchor_ns + round(samples_since_anchor * 1e9 / source.sample_rate),
                sample_rate=source.sample_rate,
                channels=source.channels,
                units=source.units,
                data=data,
            )
            self._acquired_blocks += 1
            self._acquired_samples += count
            samples_since_anchor += count
            sequence += 1
            self._buffer.put(block)
