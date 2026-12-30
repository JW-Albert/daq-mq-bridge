"""Sine waves with Gaussian noise. The same seed always produces the same samples."""

import time

import numpy as np

from ..config import SimulatedConfig
from ..model import Samples
from .base import Source


class SimulatedSource(Source):
    def __init__(self, sample_rate: float, samples_per_block: int, config: SimulatedConfig) -> None:
        self.sample_rate = sample_rate
        self.channels = tuple(f"sim{index}" for index in range(len(config.frequencies_hz)))
        self.units = ("V",) * len(self.channels)
        self._samples_per_block = samples_per_block
        self._config = config
        self._frequencies = np.array(config.frequencies_hz, dtype=np.float64)
        self._total = round(config.duration_s * sample_rate) if config.duration_s else None
        self._rng = np.random.default_rng(config.seed)
        self._position = 0
        self._started_at = 0.0

    def start(self) -> None:
        self._rng = np.random.default_rng(self._config.seed)
        self._position = 0
        self._started_at = time.monotonic()

    def read(self) -> Samples | None:
        count = self._samples_per_block
        if self._total is not None:
            count = min(count, self._total - self._position)
            if count <= 0:
                return None

        # Time comes from the sample index, so the phase is continuous across blocks.
        seconds = np.arange(self._position, self._position + count) / self.sample_rate
        signal = self._config.amplitude * np.sin(2 * np.pi * np.outer(seconds, self._frequencies))
        signal += self._rng.normal(0.0, self._config.noise_std, signal.shape)
        self._position += count

        if self._config.realtime:
            due = self._started_at + self._position / self.sample_rate
            time.sleep(max(0.0, due - time.monotonic()))
        return signal.astype(np.float32)

    def stop(self) -> None:
        pass
