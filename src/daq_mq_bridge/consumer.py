"""Consumer: RabbitMQ -> validated, deduplicated Parquet files."""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pika.exceptions import AMQPError

from .amqp import OpenChannel, backoff_delay, close_quietly
from .codec import CodecError, decode
from .config import ConsumerConfig, RabbitMQConfig
from .model import SampleBlock
from .storage import SequenceTracker, load_tracker, write_blocks

log = logging.getLogger(__name__)

POLL_INTERVAL_S = 0.5


@dataclass
class ConsumerReport:
    blocks: int = 0
    samples: int = 0  # per channel, written to disk
    duplicates: int = 0
    missing: int = 0
    rejected: int = 0


class Consumer:
    def __init__(
        self, config: ConsumerConfig, rabbitmq: RabbitMQConfig, open_channel: OpenChannel
    ) -> None:
        self._config = config
        self._rabbitmq = rabbitmq
        self._open_channel = open_channel
        self._trackers: dict[str, SequenceTracker] = {}
        self._pending: list[SampleBlock] = []
        self._pending_since = 0.0
        self._last_tag = 0
        self.report = ConsumerReport()

    def run(self, should_stop: Callable[[], bool]) -> ConsumerReport:
        """Consume until should_stop() is true, reconnecting when the broker goes away."""
        attempt = 0
        while not should_stop():
            connection = None
            try:
                connection, channel = self._open_channel()
                attempt = 0
                log.info("consuming from %s", self._rabbitmq.queue)
                self._consume(channel, should_stop)
            except (AMQPError, OSError) as exc:  # OSError includes a full disk
                delay = backoff_delay(attempt, self._rabbitmq)
                attempt += 1
                log.warning("%s: %s; retrying in %.1f s", type(exc).__name__, exc, delay)
                self._forget_unwritten()
                resume_at = time.monotonic() + delay
                while time.monotonic() < resume_at and not should_stop():
                    time.sleep(0.05)
            finally:
                close_quietly(connection)
        log.info("consumer finished: %s", self.report)
        return self.report

    def _consume(self, channel: Any, should_stop: Callable[[], bool]) -> None:
        # Twice the file size, so deliveries continue while a file is being written.
        channel.basic_qos(prefetch_count=2 * self._config.blocks_per_file)
        for method, properties, body in channel.consume(
            self._rabbitmq.queue, inactivity_timeout=POLL_INTERVAL_S
        ):
            if method is not None:
                self._handle(channel, method.delivery_tag, properties.headers, body)
            if self._pending and (
                len(self._pending) >= self._config.blocks_per_file
                or time.monotonic() - self._pending_since >= self._config.flush_interval_s
            ):
                self._flush(channel)
            if should_stop():
                self._flush(channel)
                channel.cancel()
                return
        raise AMQPError("the broker cancelled the consumer")

    def _handle(self, channel: Any, tag: int, headers: dict[str, Any] | None, body: bytes) -> None:
        try:
            block = decode(headers, body)
        except CodecError as exc:
            self.report.rejected += 1
            log.warning("message sent to the dead-letter queue: %s", exc)
            channel.basic_reject(tag, requeue=False)
            return

        tracker = self._trackers.get(block.session_id)
        if tracker is None:
            tracker = load_tracker(self._config.output_dir, block.session_id)
            self._trackers[block.session_id] = tracker
        if not tracker.add(block.sequence):
            self.report.duplicates += 1
            log.info("duplicate block %d ignored", block.sequence)
            # The first copy is on disk, or unacked and will be delivered again.
            channel.basic_ack(tag)
            return

        if not self._pending:
            self._pending_since = time.monotonic()
        self._pending.append(block)
        self._last_tag = tag

    def _flush(self, channel: Any) -> None:
        if not self._pending:
            return
        groups: dict[tuple[Any, ...], list[SampleBlock]] = {}
        for block in self._pending:
            key = (block.session_id, block.channels, block.units, block.sample_rate)
            groups.setdefault(key, []).append(block)
        for blocks in groups.values():
            write_blocks(self._config.output_dir, blocks)
            self.report.blocks += len(blocks)
            self.report.samples += sum(block.samples for block in blocks)
        self._pending = []
        self.report.missing = sum(tracker.missing for tracker in self._trackers.values())
        # Every tag up to this one is settled: written above, or already acked or rejected.
        channel.basic_ack(self._last_tag, multiple=True)
        log.info("progress: %s", self.report)

    def _forget_unwritten(self) -> None:
        """Unacked blocks will be delivered again, so remember only what is on disk."""
        self._pending = []
        self._trackers = {
            session_id: load_tracker(self._config.output_dir, session_id)
            for session_id in self._trackers
        }
