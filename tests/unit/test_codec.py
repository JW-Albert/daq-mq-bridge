import struct

import numpy as np
import pytest
from helpers import make_block

from daq_mq_bridge.codec import CodecError, decode, encode


def test_round_trip():
    block = make_block(sequence=7)
    result = decode(*encode(block))
    np.testing.assert_array_equal(result.data, block.data)
    for field in ("session_id", "sequence", "timestamp_ns", "sample_rate", "channels", "units"):
        assert getattr(result, field) == getattr(block, field)


def test_body_is_little_endian_row_major():
    _, body = encode(make_block(samples=2))
    assert body == struct.pack("<4f", 0, 1, 2, 3)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("format_version", 2),
        ("format_version", True),
        ("dtype", ">f4"),
        ("shape", [4]),
        ("shape", [-4, -2]),
        ("shape", [5, 2]),
        ("session_id", "../../etc"),
        ("sequence", -1),
        ("sequence", "1"),
        ("sample_rate", float("nan")),
        ("channels", ["a"]),
        ("channels", ["a", "a"]),
        ("channels", ["a", "sequence"]),
    ],
)
def test_invalid_header(name, value):
    headers, body = encode(make_block())
    headers[name] = value
    with pytest.raises(CodecError):
        decode(headers, body)


def test_missing_headers_and_truncated_body():
    headers, body = encode(make_block())
    with pytest.raises(CodecError):
        decode(None, body)
    with pytest.raises(CodecError):
        decode(headers, body[:-1])
