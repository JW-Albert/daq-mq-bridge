import numpy as np
from helpers import RABBITMQ

from daq_mq_bridge import producer as producer_module
from daq_mq_bridge.codec import decode
from daq_mq_bridge.config import Config, ConsumerConfig
from daq_mq_bridge.producer import Producer
from daq_mq_bridge.sources import Source, SourceError


class ScriptedSource(Source):
    """Each step is a number of samples or an exception."""

    channels = ("a",)
    units = ("V",)
    sample_rate = 1000.0

    def __init__(self, *steps):
        self.steps = list(steps)
        self.starts = 0
        self.stops = 0

    def start(self):
        self.starts += 1

    def read(self):
        if not self.steps:
            return None
        step = self.steps.pop(0)
        if isinstance(step, Exception):
            raise step
        return np.zeros((step, 1), dtype=np.float32)

    def stop(self):
        self.stops += 1


class Recorder:
    is_open = True

    def __init__(self):
        self.blocks = []

    def open_channel(self):
        return self, self

    def confirm_delivery(self):
        pass

    def basic_publish(self, *, body, properties, **_):
        self.blocks.append(decode(properties.headers, body))

    def process_data_events(self, time_limit):
        pass

    def close(self):
        pass


def run(source, tmp_path, monkeypatch):
    monkeypatch.setattr(producer_module, "SOURCE_RESTART_DELAY_S", 0)
    config = Config(
        source=None,
        buffer_capacity=100,
        rabbitmq=RABBITMQ,
        shutdown_timeout_s=5.0,
        consumer=ConsumerConfig(tmp_path, 10, 1.0),
    )
    recorder = Recorder()
    report = Producer(config, source, recorder.open_channel).run(lambda: False)
    return report, recorder.blocks


def test_sequence_and_timestamps(tmp_path, monkeypatch):
    source = ScriptedSource(100, 100, 50)
    report, blocks = run(source, tmp_path, monkeypatch)
    assert [block.sequence for block in blocks] == [0, 1, 2]
    assert blocks[2].timestamp_ns - blocks[0].timestamp_ns == 200_000_000
    assert report.acquired_samples == report.confirmed_samples == 250
    assert report.dropped_blocks == report.unsent_blocks == 0
    assert not report.failed
    assert source.stops == 1


def test_read_error_is_counted_and_leaves_a_gap(tmp_path, monkeypatch):
    source = ScriptedSource(100, SourceError("overflow"), 100)
    report, blocks = run(source, tmp_path, monkeypatch)
    assert [block.sequence for block in blocks] == [0, 2]
    assert report.read_errors == 1
    assert source.starts == 2
    assert not report.failed


def test_persistent_read_errors_stop_the_producer(tmp_path, monkeypatch):
    errors = [SourceError("gone")] * producer_module.MAX_CONSECUTIVE_READ_ERRORS
    report, _ = run(ScriptedSource(*errors, 100), tmp_path, monkeypatch)
    assert report.failed
