"""Command line entry point."""

import argparse
import logging
import signal
import sys
from pathlib import Path
from types import FrameType

from .amqp import channel_opener
from .config import ConfigError, Credentials, load_config
from .consumer import Consumer
from .producer import Producer
from .sources import SourceError, create_source


class StopFlag:
    """Set by SIGINT and SIGTERM.

    The main thread polls it. A threading.Event could deadlock here, because the handler
    runs in the main thread and might interrupt that thread while it holds the event's lock.
    """

    def __init__(self) -> None:
        self._requested = False

    def __call__(self) -> bool:
        return self._requested

    def install(self) -> None:
        signal.signal(signal.SIGINT, self._handle)
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, signum: int, frame: FrameType | None) -> None:
        self._requested = True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="daq-mq-bridge")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, description in (
        ("produce", "acquire samples and publish them to RabbitMQ"),
        ("consume", "store samples from RabbitMQ as Parquet"),
    ):
        command = commands.add_parser(name, help=description, description=description)
        command.add_argument("--config", type=Path, required=True, help="TOML configuration file")
    arguments = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("pika").setLevel(logging.CRITICAL)  # failures are logged by our own code

    stop = StopFlag()
    stop.install()
    try:
        config = load_config(arguments.config)
        open_channel = channel_opener(config.rabbitmq, Credentials.from_env())
        if arguments.command == "consume":
            Consumer(config.consumer, config.rabbitmq, open_channel).run(stop)
            return 0
        report = Producer(config, create_source(config.source), open_channel).run(stop)
    except (ConfigError, SourceError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 1 if report.failed or report.unsent_blocks else 0
