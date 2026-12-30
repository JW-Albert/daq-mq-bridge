"""Message format: metadata in AMQP headers, samples as little-endian row-major float32.

See docs/message-format.md.
"""

from collections.abc import Mapping
from typing import Any

import numpy as np

from .model import SampleBlock

FORMAT_VERSION = 1
DTYPE = "<f4"


class CodecError(ValueError):
    """The message is not a valid sample block."""


def encode(block: SampleBlock) -> tuple[dict[str, Any], bytes]:
    headers = {
        "format_version": FORMAT_VERSION,
        "session_id": block.session_id,
        "sequence": block.sequence,
        "timestamp_ns": block.timestamp_ns,
        "sample_rate": float(block.sample_rate),
        "channels": list(block.channels),
        "units": list(block.units),
        "shape": [int(size) for size in block.data.shape],
        "dtype": DTYPE,
    }
    return headers, block.data.astype(DTYPE, copy=False).tobytes(order="C")


def decode(headers: Mapping[str, Any] | None, body: bytes) -> SampleBlock:
    headers = headers or {}
    version = _field(headers, "format_version", int)
    if version != FORMAT_VERSION:
        raise CodecError(f"unsupported format_version {version}")
    if _field(headers, "dtype", str) != DTYPE:
        raise CodecError("unsupported dtype")

    shape = _list(headers, "shape", int)
    if len(shape) != 2 or min(shape) < 1:
        raise CodecError("shape must be two positive integers")
    expected = shape[0] * shape[1] * np.dtype(DTYPE).itemsize
    if len(body) != expected:
        raise CodecError(f"body is {len(body)} bytes, shape requires {expected}")

    data = np.frombuffer(body, dtype=DTYPE).reshape(shape).astype(np.float32, copy=False)
    try:
        return SampleBlock(
            session_id=_field(headers, "session_id", str),
            sequence=_field(headers, "sequence", int),
            timestamp_ns=_field(headers, "timestamp_ns", int),
            sample_rate=_field(headers, "sample_rate", float),
            channels=tuple(_list(headers, "channels", str)),
            units=tuple(_list(headers, "units", str)),
            data=data,
        )
    except CodecError:
        raise
    except ValueError as exc:
        raise CodecError(str(exc)) from exc


def _field(headers: Mapping[str, Any], name: str, kind: type) -> Any:
    if name not in headers or not _is(headers[name], kind):
        raise CodecError(f"header {name} is missing or not {kind.__name__}")
    value = headers[name]
    # pika decodes 64-bit integers to its own int subclass; keep it out of our data.
    return int(value) if kind is int else value


def _list(headers: Mapping[str, Any], name: str, kind: type) -> list[Any]:
    values: list[Any] = _field(headers, name, list)
    if not all(_is(value, kind) for value in values):
        raise CodecError(f"header {name} must contain only {kind.__name__}")
    return values


def _is(value: Any, kind: type) -> bool:
    # bool is an int subclass and must not pass as one.
    return isinstance(value, kind) and not isinstance(value, bool)
