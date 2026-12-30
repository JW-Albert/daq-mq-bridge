from types import SimpleNamespace

import pytest
from helpers import RABBITMQ, make_block
from pika.exceptions import AMQPConnectionError

from daq_mq_bridge import consumer as consumer_module
from daq_mq_bridge.codec import encode
from daq_mq_bridge.config import ConsumerConfig
from daq_mq_bridge.consumer import Consumer


class FakeChannel:
    """Delivers messages, then raises `failure` or keeps reporting inactivity."""

    is_open = True

    def __init__(self, messages, failure=None):
        self.messages = messages
        self.failure = failure
        self.acks = []
        self.rejects = []

    def basic_qos(self, prefetch_count):
        pass

    def consume(self, queue, inactivity_timeout):
        for tag, (headers, body) in enumerate(self.messages, start=1):
            yield SimpleNamespace(delivery_tag=tag), SimpleNamespace(headers=headers), body
        if self.failure:
            raise self.failure
        while True:
            yield None, None, None

    def basic_ack(self, tag, multiple=False):
        self.acks.append((tag, multiple))

    def basic_reject(self, tag, requeue):
        assert not requeue
        self.rejects.append(tag)

    def cancel(self):
        pass

    def close(self):
        pass


def run(tmp_path, *channels, blocks_per_file=100):
    remaining = list(channels)

    def open_channel():
        channel = remaining.pop(0)
        return channel, channel

    # Stop once the last channel has delivered everything.
    polls = iter([False] * sum(len(channel.messages) + 3 for channel in channels))
    config = ConsumerConfig(tmp_path, blocks_per_file, 60.0)
    return Consumer(config, RABBITMQ, open_channel).run(lambda: next(polls, True))


def messages(*sequences):
    return [encode(make_block(sequence)) for sequence in sequences]


def test_reports_duplicates_and_gaps(tmp_path):
    channel = FakeChannel(messages(0, 1, 1, 4))
    report = run(tmp_path, channel)
    assert (report.blocks, report.samples) == (3, 12)
    assert (report.duplicates, report.missing) == (1, 2)
    assert channel.acks == [(3, False), (4, True)]


def test_malformed_message_is_rejected(tmp_path):
    channel = FakeChannel([({}, b"junk"), *messages(0)])
    report = run(tmp_path, channel)
    assert channel.rejects == [1]
    assert (report.rejected, report.blocks) == (1, 1)


def test_ack_happens_only_after_the_file_is_written(tmp_path, monkeypatch):
    def full_disk(*_):
        raise OSError("disk full")

    channel = FakeChannel(messages(0, 1))
    monkeypatch.setattr(consumer_module, "write_blocks", full_disk)
    # The flush during shutdown fails, so nothing may be acked.
    run(tmp_path, channel, FakeChannel([]))
    assert channel.acks == []


def test_unwritten_blocks_are_accepted_again_after_reconnect(tmp_path):
    first = FakeChannel(messages(0, 1, 2), failure=AMQPConnectionError())
    second = FakeChannel(messages(0, 1, 2, 3))
    report = run(tmp_path, first, second, blocks_per_file=2)
    # 0 and 1 reached the disk before the failure, 2 did not.
    assert (report.blocks, report.duplicates, report.missing) == (4, 2, 0)


def test_deduplicates_against_files_from_an_earlier_run(tmp_path):
    run(tmp_path, FakeChannel(messages(0, 1)))
    report = run(tmp_path, FakeChannel(messages(1, 2)))
    assert (report.blocks, report.duplicates, report.missing) == (1, 1, 0)


@pytest.mark.parametrize("blocks_per_file", [1, 2, 100])
def test_file_size_does_not_change_the_totals(tmp_path, blocks_per_file):
    report = run(tmp_path, FakeChannel(messages(*range(5))), blocks_per_file=blocks_per_file)
    assert (report.blocks, report.samples, report.missing) == (5, 20, 0)
