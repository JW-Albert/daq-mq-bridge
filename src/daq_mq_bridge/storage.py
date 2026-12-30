"""Parquet files and the record of which sequences they already contain."""

import json
import os
from bisect import bisect_right
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.typing import NDArray

from .model import SampleBlock


class SequenceTracker:
    """Set of sequence numbers stored as sorted, disjoint, inclusive ranges."""

    def __init__(self) -> None:
        self.ranges: list[list[int]] = []

    def add(self, sequence: int) -> bool:
        """Return False if the sequence was already present."""
        ranges = self.ranges
        index = bisect_right(ranges, sequence, key=lambda item: item[0])
        if index and sequence <= ranges[index - 1][1]:
            return False
        joins_left = index > 0 and ranges[index - 1][1] + 1 == sequence
        joins_right = index < len(ranges) and ranges[index][0] - 1 == sequence
        if joins_left and joins_right:
            ranges[index - 1][1] = ranges.pop(index)[1]
        elif joins_left:
            ranges[index - 1][1] = sequence
        elif joins_right:
            ranges[index][0] = sequence
        else:
            ranges.insert(index, [sequence, sequence])
        return True

    @property
    def missing(self) -> int:
        """Sequences absent between 0 and the highest one seen."""
        if not self.ranges:
            return 0
        present = sum(last - first + 1 for first, last in self.ranges)
        return self.ranges[-1][1] + 1 - present


def load_tracker(output_dir: Path, session_id: str) -> SequenceTracker:
    """Rebuild the tracker of a session from the files already on disk."""
    tracker = SequenceTracker()
    for path in sorted((output_dir / session_id).glob("*.parquet")):
        metadata = pq.read_schema(path).metadata
        for first, last in json.loads(metadata[b"sequences"]):
            for sequence in range(first, last + 1):
                tracker.add(sequence)
    return tracker


def write_blocks(output_dir: Path, blocks: list[SampleBlock]) -> Path:
    """Write blocks of one session with identical channels to one file, atomically."""
    blocks = sorted(blocks, key=lambda block: block.sequence)
    head = blocks[0]
    sequences = SequenceTracker()
    for block in blocks:
        sequences.add(block.sequence)

    data = np.concatenate([block.data for block in blocks])
    columns = {
        "sequence": pa.array(
            np.repeat(
                np.array([block.sequence for block in blocks], dtype=np.int64),
                [block.samples for block in blocks],
            )
        ),
        "timestamp_ns": pa.array(np.concatenate([_sample_times(block) for block in blocks])),
    }
    for index, name in enumerate(head.channels):
        columns[name] = pa.array(np.ascontiguousarray(data[:, index]))
    table = pa.table(columns).replace_schema_metadata(
        {
            "session_id": head.session_id,
            "sample_rate": repr(head.sample_rate),
            "units": json.dumps(dict(zip(head.channels, head.units, strict=True))),
            "sequences": json.dumps(sequences.ranges),
        }
    )

    directory = output_dir / head.session_id
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{head.sequence:012d}-{blocks[-1].sequence:012d}.parquet"
    temporary = path.with_suffix(".tmp")
    # The messages are acked after this returns, so the data must be on disk by then.
    with temporary.open("wb") as file:
        pq.write_table(table, file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)
    if os.name == "posix":
        for folder in (directory, output_dir):
            _sync_directory(folder)
    return path


def _sample_times(block: SampleBlock) -> NDArray[np.int64]:
    offsets = np.rint(np.arange(block.samples) * (1e9 / block.sample_rate)).astype(np.int64)
    return offsets + np.int64(block.timestamp_ns)


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
