import json
import random

import numpy as np
import pyarrow.parquet as pq
from helpers import SESSION, make_block

from daq_mq_bridge.storage import SequenceTracker, load_tracker, write_blocks


def test_tracker_matches_a_set():
    rng = random.Random(0)
    tracker, reference = SequenceTracker(), set()
    for _ in range(2000):
        value = rng.randrange(500)
        assert tracker.add(value) == (value not in reference)
        reference.add(value)
        assert tracker.missing == max(reference) + 1 - len(reference)
    assert all(a[1] + 1 < b[0] for a, b in zip(tracker.ranges, tracker.ranges[1:], strict=False))


def test_leading_gap_is_counted():
    tracker = SequenceTracker()
    tracker.add(3)
    assert tracker.missing == 3


def test_write_and_reload(tmp_path):
    path = write_blocks(tmp_path, [make_block(3), make_block(0), make_block(1)])
    table = pq.ParquetFile(path).read()
    assert table.column_names == ["sequence", "timestamp_ns", "a", "b"]
    assert table["sequence"].to_pylist() == [0] * 4 + [1] * 4 + [3] * 4
    assert np.diff(table["timestamp_ns"].to_numpy())[:7].tolist() == [1_000_000] * 7
    np.testing.assert_array_equal(table["a"].to_numpy()[:4], make_block(0).data[:, 0])
    assert json.loads(table.schema.metadata[b"units"]) == {"a": "V", "b": "g"}
    assert load_tracker(tmp_path, SESSION).ranges == [[0, 1], [3, 3]]
    assert not list(tmp_path.rglob("*.tmp"))
