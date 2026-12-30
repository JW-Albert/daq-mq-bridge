"""NI-DAQmx analog input. Tested only against mocks, not yet verified on real hardware."""

import importlib
import logging
from typing import Any

import numpy as np

from ..config import NiChannelConfig, NiConfig
from ..model import Samples
from .base import Source, SourceError

log = logging.getLogger(__name__)

UNITS = {"voltage": "V", "current": "A", "accelerometer": "g"}
DRIVER_BUFFER_BLOCKS = 10

INSTALL_HELP = (
    "the NI source needs the optional nidaqmx package: run pip install '.[ni]' "
    "in the repository, and install the NI-DAQmx driver from ni.com"
)


class NiSource(Source):
    def __init__(self, sample_rate: float, samples_per_block: int, config: NiConfig) -> None:
        try:
            self._nidaqmx = importlib.import_module("nidaqmx")
            self._constants = importlib.import_module("nidaqmx.constants")
            self._readers = importlib.import_module("nidaqmx.stream_readers")
            self._driver_error: type[Exception] = importlib.import_module("nidaqmx.errors").Error
        except ImportError as exc:
            raise SourceError(INSTALL_HELP) from exc
        self.sample_rate = sample_rate
        self.channels = tuple(channel.name for channel in config.channels)
        self.units = tuple(UNITS[channel.type] for channel in config.channels)
        self._requested_rate = sample_rate
        self._samples_per_block = samples_per_block
        self._config = config
        self._task: Any = None
        self._reader: Any = None

    def start(self) -> None:
        self.stop()
        try:
            self._task = self._nidaqmx.Task()
            for channel in self._config.channels:
                self._add_channel(channel)
            self._task.timing.cfg_samp_clk_timing(
                rate=self._requested_rate,
                sample_mode=self._constants.AcquisitionType.CONTINUOUS,
                # In continuous mode this sets the size of the driver's buffer.
                samps_per_chan=self._samples_per_block * DRIVER_BUFFER_BLOCKS,
            )
            # Devices support discrete rates only; record the one actually in use.
            self.sample_rate = float(self._task.timing.samp_clk_rate)
            self._reader = self._readers.AnalogMultiChannelReader(self._task.in_stream)
            self._task.start()
        except self._driver_error as exc:
            self.stop()
            raise SourceError(f"cannot start NI task: {exc}") from exc
        if self.sample_rate != self._requested_rate:
            log.warning(
                "requested %g Hz, the device uses %g Hz", self._requested_rate, self.sample_rate
            )

    def read(self) -> Samples | None:
        if self._reader is None:
            raise SourceError("NI task is not running")
        # The reader takes (channels, samples) for one channel as well as for many.
        data = np.empty((len(self.channels), self._samples_per_block), dtype=np.float64)
        try:
            count = self._reader.read_many_sample(
                data,
                number_of_samples_per_channel=self._samples_per_block,
                timeout=self._samples_per_block / self.sample_rate + self._config.read_timeout_s,
            )
        except self._driver_error as exc:  # includes driver buffer overflow
            raise SourceError(f"NI read failed: {exc}") from exc
        if count != self._samples_per_block:
            raise SourceError(f"NI returned {count} of {self._samples_per_block} samples")
        return np.ascontiguousarray(data.T, dtype=np.float32)

    def stop(self) -> None:
        task, self._task, self._reader = self._task, None, None
        if task is None:
            return
        try:
            task.close()  # aborts the acquisition and releases the device
        except self._driver_error as exc:
            log.warning("NI task did not close cleanly: %s", exc)

    def _add_channel(self, channel: NiChannelConfig) -> None:
        add = self._task.ai_channels
        limits = {"min_val": channel.min, "max_val": channel.max}
        if channel.type == "voltage":
            add.add_ai_voltage_chan(channel.physical_channel, **limits)
        elif channel.type == "current":
            add.add_ai_current_chan(channel.physical_channel, **limits)
        else:
            add.add_ai_accel_chan(
                channel.physical_channel,
                **limits,
                units=self._constants.AccelUnits.G,
                sensitivity=channel.sensitivity_mv_per_g,
                sensitivity_units=self._constants.AccelSensitivityUnits.MILLIVOLTS_PER_G,
                current_excit_source=self._constants.ExcitationSource.INTERNAL,
                current_excit_val=channel.excitation_a,
            )
