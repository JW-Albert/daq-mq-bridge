"""RabbitMQ connection and topology shared by the publisher and the consumer."""

import random
from collections.abc import Callable
from typing import Any

import pika
import pika.exceptions

from .config import Credentials, RabbitMQConfig

# Returns a new (connection, channel) pair with the topology declared.
OpenChannel = Callable[[], tuple[Any, Any]]


def channel_opener(config: RabbitMQConfig, credentials: Credentials) -> OpenChannel:
    parameters = pika.ConnectionParameters(
        host=config.host,
        port=config.port,
        virtual_host=config.virtual_host,
        credentials=pika.PlainCredentials(credentials.username, credentials.password),
        heartbeat=config.heartbeat_s,
        blocked_connection_timeout=config.heartbeat_s,
        connection_attempts=1,  # retries belong to the caller
        socket_timeout=5,
        stack_timeout=10,
    )

    def open_channel() -> tuple[Any, Any]:
        connection = pika.BlockingConnection(parameters)
        try:
            channel = connection.channel()
            declare_topology(channel, config)
        except BaseException:
            close_quietly(connection)
            raise
        return connection, channel

    return open_channel


def declare_topology(channel: Any, config: RabbitMQConfig) -> None:
    dead_exchange = dead_letter_name(config.exchange)
    dead_queue = dead_letter_name(config.queue)
    channel.exchange_declare(dead_exchange, exchange_type="fanout", durable=True)
    channel.queue_declare(dead_queue, durable=True, arguments={"x-queue-type": "classic"})
    channel.queue_bind(dead_queue, dead_exchange)

    channel.exchange_declare(config.exchange, exchange_type="direct", durable=True)
    channel.queue_declare(
        config.queue,
        durable=True,
        arguments={"x-queue-type": "classic", "x-dead-letter-exchange": dead_exchange},
    )
    channel.queue_bind(config.queue, config.exchange, routing_key=config.routing_key)


def dead_letter_name(name: str) -> str:
    return f"{name}.dead"


def backoff_delay(attempt: int, config: RabbitMQConfig) -> float:
    """Exponential backoff with jitter: 50 to 100 percent of the capped delay."""
    delay = min(config.reconnect_max_s, config.reconnect_initial_s * 2.0 ** min(attempt, 30))
    return delay * random.uniform(0.5, 1.0)


def close_quietly(connection: Any) -> None:
    """Close a connection that may already be broken."""
    try:
        if connection is not None and connection.is_open:
            connection.close()
    except (pika.exceptions.AMQPError, OSError):
        pass
