"""NI source against a fake nidaqmx. This does not replace a test on real hardware."""

import sys
from types import ModuleType
from unittest.mock import MagicMock

import numpy as np
import pytest

from daq_mq_bridge.config import NiChannelConfig, NiConfig
from daq_mq_bridge.sources import SourceError
from daq_mq_bridge.sources.ni import NiSource

VOLTAGE = NiChannelConfig("v", "Dev1/ai0", "voltage", -10.0, 10.0)
CURRENT = NiChannelConfig("i", "Dev1/ai1", "current", 0.0, 0.02)
ACCELEROMETER = NiChannelConfig("x", "Dev1/ai2", "accelerometer", -5.0, 5.0, 100.0, 0.002)


class DriverError(Exception):
    pass


@pytest.fixture
def driver(monkeypatch):
    modules = {
        name: ModuleType(name)
        for name in (
            "nidaqmx",
            "nidaqmx.constants",
            "nidaqmx.errors",
            "nidaqmx.stream_readers",
        )
    }
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)

    task = MagicMock()
    task.timing.samp_clk_rate = 1000.0

    def read_many_sample(data, number_of_samples_per_channel, timeout):
        # Channel k holds 100 * k + sample index.
        for channel, row in enumerate(data):
            row[:] = 100 * channel + np.arange(number_of_samples_per_channel)
        return number_of_samples_per_channel

    reader = MagicMock()
    reader.read_many_sample.side_effect = read_many_sample
    modules["nidaqmx"].Task = MagicMock(return_value=task)
    modules["nidaqmx.errors"].Error = DriverError
    modules["nidaqmx.stream_readers"].AnalogMultiChannelReader = MagicMock(return_value=reader)
    constants = modules["nidaqmx.constants"]
    for name in ("AcquisitionType", "AccelUnits", "AccelSensitivityUnits", "ExcitationSource"):
        setattr(constants, name, MagicMock())
    return MagicMock(task=task, reader=reader, constants=constants)


def make_source(*channels):
    return NiSource(1000.0, 10, NiConfig(channels, read_timeout_s=2.0))


def test_channel_and_timing_parameters(driver):
    with make_source(VOLTAGE, CURRENT, ACCELEROMETER) as source:
        assert source.channels == ("v", "i", "x")
        assert source.units == ("V", "A", "g")
    add = driver.task.ai_channels
    add.add_ai_voltage_chan.assert_called_once_with("Dev1/ai0", min_val=-10.0, max_val=10.0)
    add.add_ai_current_chan.assert_called_once_with("Dev1/ai1", min_val=0.0, max_val=0.02)
    accelerometer = add.add_ai_accel_chan.call_args
    assert accelerometer.args == ("Dev1/ai2",)
    assert accelerometer.kwargs["sensitivity"] == 100.0
    assert accelerometer.kwargs["current_excit_val"] == 0.002
    timing = driver.task.timing.cfg_samp_clk_timing.call_args.kwargs
    assert timing["rate"] == 1000.0
    assert timing["sample_mode"] is driver.constants.AcquisitionType.CONTINUOUS


@pytest.mark.parametrize("channels", [(VOLTAGE,), (VOLTAGE, CURRENT)])
def test_shape_is_samples_by_channels(driver, channels):
    with make_source(*channels) as source:
        data = source.read()
    assert data.shape == (10, len(channels))
    assert data.dtype == np.float32
    np.testing.assert_array_equal(data[3], [100 * index + 3 for index in range(len(channels))])


def test_uses_the_rate_reported_by_the_device(driver, caplog):
    driver.task.timing.samp_clk_rate = 1024.0
    with make_source(VOLTAGE) as source:
        assert source.sample_rate == 1024.0
    assert "1024" in caplog.text


def test_driver_errors_are_reported_and_the_task_is_released(driver):
    driver.reader.read_many_sample.side_effect = DriverError("overflow")
    with pytest.raises(SourceError, match="overflow"), make_source(VOLTAGE) as source:
        source.read()
    driver.task.close.assert_called_once_with()


def test_failed_start_releases_the_task(driver):
    driver.task.start.side_effect = DriverError("no device")
    with pytest.raises(SourceError, match="no device"):
        make_source(VOLTAGE).start()
    driver.task.close.assert_called_once_with()


def test_missing_package_explains_the_installation(monkeypatch):
    monkeypatch.setitem(sys.modules, "nidaqmx", None)
    with pytest.raises(SourceError, match="pip install"):
        make_source(VOLTAGE)
