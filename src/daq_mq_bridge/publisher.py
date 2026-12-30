"""Publisher thread: buffer -> RabbitMQ with confirms, retry and reconnect."""

import logging
import threading
import time
from typing import Any

import pika
from pika.exceptions import AMQPError

from .amqp import OpenChannel, backoff_delay, close_quietly
from .buffer import BlockBuffer
from .codec import encode
from .config import RabbitMQConfig
from .model import SampleBlock

log = logging.getLogger(__name__)

POLL_INTERVAL_S = 0.5  # also bounds how long heartbeats wait while idle


class Publisher:
    """Holds each block until the broker confirms it, so delivery is at-least-once."""

    def __init__(
        self, buffer: BlockBuffer, open_channel: OpenChannel, config: RabbitMQConfig
    ) -> None:
        self._buffer = buffer
        self._open_channel = open_channel
        self._config = config
        self._connection: Any = None
        self._channel: Any = None
        self._pending: SampleBlock | None = None
        self._stopping = threading.Event()
        self._deadline = float("inf")
        self.confirmed_blocks = 0
        self.confirmed_samples = 0
        self.failures = 0

    @property
    def in_flight(self) -> int:
        return 0 if self._pending is None else 1

    def begin_shutdown(self, deadline: float) -> None:
        """Keep draining the buffer, but give up at this time.monotonic() value."""
        self._deadline = deadline
        self._stopping.set()

    def run(self) -> None:
        attempt = 0
        try:
            while time.monotonic() < self._deadline:
                if self._pending is None:
                    self._pending = self._buffer.get(POLL_INTERVAL_S)
                if self._pending is None:
                    if self._buffer.finished:
                        return
                    self._service_heartbeat()
                    continue
                try:
                    self._publish(self._pending)
                except (AMQPError, OSError) as exc:
                    self._disconnect()
                    self.failures += 1
                    delay = backoff_delay(attempt, self._config)
                    attempt += 1
                    log.warning(
                        "block %d not confirmed (%s: %s), retrying in %.1f s",
                        self._pending.sequence,
                        type(exc).__name__,
                        exc,
                        delay,
                    )
                    self._wait(delay)
                    continue
                attempt = 0
                self.confirmed_blocks += 1
                self.confirmed_samples += self._pending.samples
                self._pending = None
        finally:
            self._disconnect()

    # ponytail: one unconfirmed block at a time, so throughput is one block per round trip.
    # Use an async pika adapter with a window of confirms if that becomes the limit.
    def _publish(self, block: SampleBlock) -> None:
        if self._channel is None:
            self._connection, self._channel = self._open_channel()
            self._channel.confirm_delivery()
            log.info("connected to RabbitMQ at %s:%d", self._config.host, self._config.port)
        headers, body = encode(block)
        # With confirms on, this returns only after the broker acks. It raises
        # NackError on nack and UnroutableError when no queue received the message.
        self._channel.basic_publish(
            exchange=self._config.exchange,
            routing_key=self._config.routing_key,
            body=body,
            properties=pika.BasicProperties(
                content_type="application/octet-stream",
                delivery_mode=2,  # persistent
                message_id=f"{block.session_id}-{block.sequence}",
                headers=headers,
            ),
            mandatory=True,
        )

    def _service_heartbeat(self) -> None:
        if self._connection is None:
            return
        try:
            self._connection.process_data_events(time_limit=0)
        except (AMQPError, OSError) as exc:
            log.warning("connection lost while idle (%s)", type(exc).__name__)
            self._disconnect()

    def _disconnect(self) -> None:
        connection, self._connection, self._channel = self._connection, None, None
        close_quietly(connection)

    def _wait(self, delay: float) -> None:
        if not self._stopping.is_set():
            self._stopping.wait(delay)  # shutdown cuts the wait short
        else:
            time.sleep(max(0.0, min(delay, self._deadline - time.monotonic())))
