import numpy as np

from daq_mq_bridge.config import SimulatedConfig
from daq_mq_bridge.sources.simulated import SimulatedSource


def read_all(samples_per_block=300, **changes):
    settings = {
        "frequencies_hz": (50.0, 120.0),
        "amplitude": 1.0,
        "noise_std": 0.1,
        "seed": 1,
        "duration_s": 1.0,
        "realtime": False,
    } | changes
    blocks = []
    with SimulatedSource(1000.0, samples_per_block, SimulatedConfig(**settings)) as source:
        while (data := source.read()) is not None:
            blocks.append(data)
    return blocks


def test_shape_and_total():
    assert [block.shape for block in read_all()] == [(300, 2), (300, 2), (300, 2), (100, 2)]
    assert read_all(frequencies_hz=(50.0,))[0].shape == (300, 1)
    assert read_all()[0].dtype == np.float32


def test_seed_controls_the_data():
    first = np.concatenate(read_all())
    np.testing.assert_array_equal(first, np.concatenate(read_all()))
    assert not np.array_equal(first, np.concatenate(read_all(seed=2)))


def test_phase_is_continuous_across_blocks():
    data = np.concatenate(read_all(noise_std=0.0))
    seconds = np.arange(1000) / 1000.0
    np.testing.assert_allclose(data[:, 0], np.sin(2 * np.pi * 50.0 * seconds), atol=1e-6)
