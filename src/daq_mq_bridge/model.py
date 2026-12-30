"""The unit of data that travels from a source to a Parquet file."""

import math
from dataclasses import dataclass
from uuid import UUID

import numpy as np
from numpy.typing import NDArray

Samples = NDArray[np.float32]

# Column names the consumer adds next to the channel columns.
RESERVED_COLUMNS = frozenset({"sequence", "timestamp_ns"})


@dataclass(frozen=True, eq=False)
class SampleBlock:
    session_id: str
    sequence: int
    timestamp_ns: int  # estimated UTC time of the first sample
    sample_rate: float  # Hz, per channel
    channels: tuple[str, ...]
    units: tuple[str, ...]
    data: Samples  # shape (samples, channels)

    def __post_init__(self) -> None:
        # The session ID becomes a directory name, so only canonical UUIDs are accepted.
        try:
            canonical = str(UUID(self.session_id)) == self.session_id
        except ValueError:
            canonical = False
        if not canonical:
            raise ValueError("session_id must be a canonical UUID")
        if not 0 <= self.sequence < 2**63:
            raise ValueError("sequence is out of range")
        if not 0 <= self.timestamp_ns < 2**63:
            raise ValueError("timestamp_ns is out of range")
        if not math.isfinite(self.sample_rate) or self.sample_rate <= 0:
            raise ValueError("sample_rate must be positive and finite")
        if self.data.ndim != 2 or 0 in self.data.shape:
            raise ValueError("data must have a non-empty (samples, channels) shape")
        if self.data.dtype != np.float32:
            raise ValueError("data must be float32")
        if len(self.channels) != self.data.shape[1] or len(self.units) != self.data.shape[1]:
            raise ValueError("channels and units must match the number of data columns")
        if "" in self.channels or len(set(self.channels)) != len(self.channels):
            raise ValueError("channel names must be non-empty and unique")
        if RESERVED_COLUMNS & set(self.channels):
            raise ValueError(f"channel names must not be any of {sorted(RESERVED_COLUMNS)}")

    @property
    def samples(self) -> int:
        """Number of samples per channel."""
        return int(self.data.shape[0])
