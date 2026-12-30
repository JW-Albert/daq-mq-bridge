"""TOML configuration with validation. Errors always name the offending field."""

import math
import os
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .model import RESERVED_COLUMNS

# RabbitMQ rejects larger messages by default (max_message_size).
MAX_BODY_BYTES = 16 * 1024 * 1024
NI_CHANNEL_TYPES = ("voltage", "current", "accelerometer")


class ConfigError(ValueError):
    """The configuration is invalid."""


@dataclass(frozen=True)
class SimulatedConfig:
    frequencies_hz: tuple[float, ...]
    amplitude: float
    noise_std: float
    seed: int
    duration_s: float
    realtime: bool


@dataclass(frozen=True)
class NiChannelConfig:
    name: str
    physical_channel: str
    type: str
    min: float
    max: float
    sensitivity_mv_per_g: float | None = None
    excitation_a: float | None = None


@dataclass(frozen=True)
class NiConfig:
    channels: tuple[NiChannelConfig, ...]
    read_timeout_s: float


@dataclass(frozen=True)
class SourceConfig:
    sample_rate: float
    samples_per_block: int
    settings: SimulatedConfig | NiConfig


@dataclass(frozen=True)
class RabbitMQConfig:
    host: str
    port: int
    virtual_host: str
    exchange: str
    queue: str
    routing_key: str
    heartbeat_s: int
    reconnect_initial_s: float
    reconnect_max_s: float


@dataclass(frozen=True)
class ConsumerConfig:
    output_dir: Path
    blocks_per_file: int
    flush_interval_s: float


@dataclass(frozen=True)
class Config:
    source: SourceConfig
    buffer_capacity: int
    rabbitmq: RabbitMQConfig
    shutdown_timeout_s: float
    consumer: ConsumerConfig


@dataclass(frozen=True)
class Credentials:
    username: str
    password: str = field(repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Credentials":
        for name in ("RABBITMQ_USERNAME", "RABBITMQ_PASSWORD"):
            if not env.get(name):
                raise ConfigError(f"environment variable {name} is not set")
        return cls(env["RABBITMQ_USERNAME"], env["RABBITMQ_PASSWORD"])


def load_config(path: Path) -> Config:
    try:
        with path.open("rb") as file:
            return parse_config(tomllib.load(file))
    except OSError as exc:
        raise ConfigError(f"cannot read {path}: {exc.strerror}") from exc
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        raise ConfigError(f"{path} is not valid TOML: {exc}") from exc


def parse_config(data: dict[str, Any]) -> Config:
    root = _Table(data, "")
    source = _parse_source(root.table("source"))

    buffer = root.table("buffer", optional=True)
    capacity = buffer.integer("capacity_blocks", 600, minimum=1)
    buffer.finish()

    producer = root.table("producer", optional=True)
    shutdown_timeout_s = producer.number("shutdown_timeout_s", 10.0, above=0)
    producer.finish()

    config = Config(
        source=source,
        buffer_capacity=capacity,
        rabbitmq=_parse_rabbitmq(root.table("rabbitmq")),
        shutdown_timeout_s=shutdown_timeout_s,
        consumer=_parse_consumer(root.table("consumer", optional=True)),
    )
    root.finish()
    return config


def _parse_source(table: "_Table") -> SourceConfig:
    kind = table.string("type")
    sample_rate = table.number("sample_rate", above=0)
    samples_per_block = table.integer("samples_per_block", minimum=1)
    settings: SimulatedConfig | NiConfig
    if kind == "simulated":
        settings = _parse_simulated(table.table("simulated", optional=True), sample_rate)
        channel_count = len(settings.frequencies_hz)
    elif kind == "ni":
        settings = _parse_ni(table.table("ni"))
        channel_count = len(settings.channels)
    else:
        raise ConfigError('source.type: must be "simulated" or "ni"')
    table.finish()

    if samples_per_block * channel_count * 4 > MAX_BODY_BYTES:
        raise ConfigError(
            f"source.samples_per_block: a block of {channel_count} channels "
            f"exceeds the {MAX_BODY_BYTES} byte message limit"
        )
    return SourceConfig(sample_rate, samples_per_block, settings)


def _parse_simulated(table: "_Table", sample_rate: float) -> SimulatedConfig:
    frequencies = table.take("frequencies_hz", [50.0, 120.0, 440.0, 1000.0])
    if not isinstance(frequencies, list) or not frequencies:
        raise ConfigError(f"{table.name('frequencies_hz')}: must be a non-empty list of numbers")
    for index, value in enumerate(frequencies):
        name = f"{table.name('frequencies_hz')}[{index}]"
        if _number(value, name) < 0 or value >= sample_rate / 2:
            raise ConfigError(f"{name}: must be at least 0 and below half of source.sample_rate")
    config = SimulatedConfig(
        frequencies_hz=tuple(float(value) for value in frequencies),
        amplitude=table.number("amplitude", 1.0, minimum=0),
        noise_std=table.number("noise_std", 0.0, minimum=0),
        seed=table.integer("seed", 0, minimum=0),
        duration_s=table.number("duration_s", 0.0, minimum=0),
        realtime=table.boolean("realtime", True),
    )
    table.finish()
    return config


def _parse_ni(table: "_Table") -> NiConfig:
    raw_channels = table.take("channels")
    if not isinstance(raw_channels, list) or not raw_channels:
        raise ConfigError(f"{table.name('channels')}: must contain at least one channel")
    channels: list[NiChannelConfig] = []
    for index, raw in enumerate(raw_channels):
        channel = _parse_ni_channel(_Table(raw, f"{table.name('channels')}[{index}]"))
        if channel.name in RESERVED_COLUMNS or channel.name in {c.name for c in channels}:
            raise ConfigError(f"{table.name('channels')}[{index}].name: reserved or duplicated")
        channels.append(channel)
    config = NiConfig(tuple(channels), table.number("read_timeout_s", 5.0, above=0))
    table.finish()
    return config


def _parse_ni_channel(table: "_Table") -> NiChannelConfig:
    physical = table.string("physical_channel")
    # DAQmx expands "ai0:3" or "ai0,ai1" to several channels, which would break the shape.
    if ":" in physical or "," in physical:
        raise ConfigError(f"{table.name('physical_channel')}: list each channel separately")
    kind = table.string("type")
    if kind not in NI_CHANNEL_TYPES:
        raise ConfigError(f"{table.name('type')}: must be one of {', '.join(NI_CHANNEL_TYPES)}")
    minimum = table.number("min")
    maximum = table.number("max")
    if minimum >= maximum:
        raise ConfigError(f"{table.name('min')}: must be below max")
    accelerometer = kind == "accelerometer"
    channel = NiChannelConfig(
        name=table.string("name", physical),
        physical_channel=physical,
        type=kind,
        min=minimum,
        max=maximum,
        sensitivity_mv_per_g=(
            table.number("sensitivity_mv_per_g", above=0) if accelerometer else None
        ),
        excitation_a=table.number("excitation_a", minimum=0) if accelerometer else None,
    )
    table.finish()
    return channel


def _parse_rabbitmq(table: "_Table") -> RabbitMQConfig:
    initial = table.number("reconnect_initial_s", 0.5, above=0)
    config = RabbitMQConfig(
        host=table.string("host"),
        port=table.integer("port", 5672, minimum=1, maximum=65535),
        virtual_host=table.string("virtual_host", "/"),
        exchange=table.string("exchange", "daq"),
        queue=table.string("queue", "daq.samples"),
        routing_key=table.string("routing_key", "samples"),
        heartbeat_s=table.integer("heartbeat_s", 30, minimum=5, maximum=3600),
        reconnect_initial_s=initial,
        reconnect_max_s=table.number("reconnect_max_s", max(30.0, initial), minimum=initial),
    )
    table.finish()
    return config


def _parse_consumer(table: "_Table") -> ConsumerConfig:
    config = ConsumerConfig(
        output_dir=Path(table.string("output_dir", "data")),
        # The prefetch count is twice this value and AMQP stores it in 16 bits.
        blocks_per_file=table.integer("blocks_per_file", 100, minimum=1, maximum=30000),
        flush_interval_s=table.number("flush_interval_s", 5.0, above=0),
    )
    table.finish()
    return config


_REQUIRED: Any = object()


def _number(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        raise ConfigError(f"{name}: must be a finite number")
    return float(value)


class _Table:
    """A TOML table that knows its path and which keys have been read."""

    def __init__(self, data: Any, path: str) -> None:
        if not isinstance(data, dict):
            raise ConfigError(f"{path}: must be a table")
        self._data = dict(data)
        self._path = path

    def name(self, key: str) -> str:
        return f"{self._path}.{key}" if self._path else key

    def take(self, key: str, default: Any = _REQUIRED) -> Any:
        value = self._data.pop(key, default)
        if value is _REQUIRED:
            raise ConfigError(f"{self.name(key)}: is required")
        return value

    def table(self, key: str, optional: bool = False) -> "_Table":
        return _Table(self.take(key, {} if optional else _REQUIRED), self.name(key))

    def string(self, key: str, default: Any = _REQUIRED) -> str:
        value = self.take(key, default)
        if not isinstance(value, str) or not value:
            raise ConfigError(f"{self.name(key)}: must be a non-empty string")
        return value

    def boolean(self, key: str, default: Any = _REQUIRED) -> bool:
        value = self.take(key, default)
        if not isinstance(value, bool):
            raise ConfigError(f"{self.name(key)}: must be true or false")
        return value

    def integer(
        self,
        key: str,
        default: Any = _REQUIRED,
        *,
        minimum: int,
        maximum: int | None = None,
    ) -> int:
        value = self.take(key, default)
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigError(f"{self.name(key)}: must be an integer")
        if value < minimum or (maximum is not None and value > maximum):
            limit = f"at least {minimum}" if maximum is None else f"{minimum} to {maximum}"
            raise ConfigError(f"{self.name(key)}: must be {limit}")
        return value

    def number(
        self,
        key: str,
        default: Any = _REQUIRED,
        *,
        above: float | None = None,
        minimum: float | None = None,
    ) -> float:
        value = _number(self.take(key, default), self.name(key))
        if above is not None and value <= above:
            raise ConfigError(f"{self.name(key)}: must be greater than {above}")
        if minimum is not None and value < minimum:
            raise ConfigError(f"{self.name(key)}: must be at least {minimum}")
        return value

    def finish(self) -> None:
        """Reject leftovers. Values are not echoed: someone may have put a password here."""
        for key in self._data:
            raise ConfigError(f"{self.name(key)}: unknown field")
