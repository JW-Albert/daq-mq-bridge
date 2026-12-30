import threading
import time

from helpers import RABBITMQ, make_block
from pika.exceptions import AMQPConnectionError, NackError, UnroutableError

from daq_mq_bridge.buffer import BlockBuffer
from daq_mq_bridge.publisher import Publisher


class FakeBroker:
    """Raises the queued failures first, then accepts messages."""

    def __init__(self, *failures):
        self.failures = list(failures)
        self.received = []
        self.connections = 0
        self.is_open = True

    def open_channel(self):
        self.connections += 1
        return self, self

    def confirm_delivery(self):
        pass

    def basic_publish(self, *, properties, mandatory, **_):
        assert mandatory
        assert properties.delivery_mode == 2
        if self.failures:
            raise self.failures.pop(0)
        self.received.append(properties.headers["sequence"])

    def process_data_events(self, time_limit):
        pass

    def close(self):
        pass


def filled_buffer(count):
    buffer = BlockBuffer(count)
    for sequence in range(count):
        buffer.put(make_block(sequence))
    buffer.close()
    return buffer


def test_unconfirmed_blocks_are_sent_again_in_order():
    broker = FakeBroker(AMQPConnectionError(), NackError([]), UnroutableError([]), OSError())
    publisher = Publisher(filled_buffer(3), broker.open_channel, RABBITMQ)
    publisher.run()
    assert broker.received == [0, 1, 2]
    assert publisher.failures == 4
    assert broker.connections == 5
    assert publisher.confirmed_samples == 12
    assert publisher.in_flight == 0


def test_shutdown_deadline_limits_retries():
    def unreachable():
        raise AMQPConnectionError()

    buffer = filled_buffer(3)
    publisher = Publisher(buffer, unreachable, RABBITMQ)
    thread = threading.Thread(target=publisher.run, daemon=True)
    thread.start()
    publisher.begin_shutdown(time.monotonic() + 0.2)
    thread.join(5)
    assert not thread.is_alive()
    assert len(buffer) + publisher.in_flight == 3
