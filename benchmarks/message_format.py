"""Compare message formats by size and by encode/decode throughput, without a broker.

Usage: python benchmarks/message_format.py
"""

import json
import os
import platform
import time
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import numpy as np

from daq_mq_bridge.codec import decode, encode
from daq_mq_bridge.model import SampleBlock

CHANNELS = 4
SAMPLES = 1280
MIN_DURATION_S = 2.0


def make_block() -> SampleBlock:
    data = np.random.default_rng(0).normal(size=(SAMPLES, CHANNELS)).astype(np.float32)
    names = tuple(f"ch{index}" for index in range(CHANNELS))
    return SampleBlock(str(uuid4()), 0, time.time_ns(), 12800.0, names, ("V",) * CHANNELS, data)


def binary_encode(block: SampleBlock) -> tuple[bytes, bytes]:
    # Headers are measured as JSON text, which approximates their size in AMQP.
    headers, body = encode(block)
    return json.dumps(headers).encode(), body


def binary_decode(message: tuple[bytes, bytes]) -> Any:
    return decode(json.loads(message[0]), message[1]).data


def objects_encode(block: SampleBlock) -> tuple[bytes, bytes]:
    """One JSON object per value."""
    return b"", json.dumps([{"value": value} for value in block.data.ravel().tolist()]).encode()


def objects_decode(message: tuple[bytes, bytes]) -> Any:
    values = [item["value"] for item in json.loads(message[1])]
    return np.array(values, dtype=np.float32).reshape(-1, CHANNELS)


def arrays_encode(block: SampleBlock) -> tuple[bytes, bytes]:
    return b"", json.dumps(block.data.tolist()).encode()


def arrays_decode(message: tuple[bytes, bytes]) -> Any:
    return np.array(json.loads(message[1]), dtype=np.float32)


def rate(function: Callable[[], Any]) -> float:
    """Calls per second."""
    calls = 0
    started = time.perf_counter()
    while (elapsed := time.perf_counter() - started) < MIN_DURATION_S:
        function()
        calls += 1
    return calls / elapsed


def main() -> None:
    block = make_block()
    values = SAMPLES * CHANNELS
    print(f"Python {platform.python_version()}, numpy {np.__version__}")
    print(f"{platform.platform()}, {platform.machine()}, {os.cpu_count()} logical CPUs")
    print(f"Block: {SAMPLES} samples x {CHANNELS} channels\n")
    print("| Format | Bytes per value | Encode (M values/s) | Decode (M values/s) |")
    print("|---|---:|---:|---:|")
    for name, encoder, decoder in (
        ("JSON object per value", objects_encode, objects_decode),
        ("JSON arrays", arrays_encode, arrays_decode),
        ("Binary float32", binary_encode, binary_decode),
    ):
        message = encoder(block)
        np.testing.assert_array_equal(decoder(message), block.data)
        size = sum(map(len, message)) / values
        encoded = rate(lambda encoder=encoder: encoder(block)) * values / 1e6
        decoded = rate(lambda d=decoder, m=message: d(m)) * values / 1e6
        print(f"| {name} | {size:.2f} | {encoded:.1f} | {decoded:.1f} |")


if __name__ == "__main__":
    main()
