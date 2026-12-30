import logging

from helpers import RABBITMQ, make_block
from pika.exceptions import AMQPConnectionError

from daq_mq_bridge.amqp import channel_opener
from daq_mq_bridge.buffer import BlockBuffer
from daq_mq_bridge.config import Credentials
from daq_mq_bridge.publisher import Publisher

PASSWORD = "hunter2-secret"


def test_password_never_reaches_the_log(caplog, monkeypatch):
    seen = []

    def refuse(parameters):
        seen.append(parameters)
        logging.getLogger("pika").debug("connecting with %r", parameters)
        if len(seen) == 3:
            publisher.begin_shutdown(0.0)
        raise AMQPConnectionError(f"cannot connect with {parameters!r}")

    monkeypatch.setattr("pika.BlockingConnection", refuse)
    buffer = BlockBuffer(1)
    buffer.put(make_block())
    publisher = Publisher(buffer, channel_opener(RABBITMQ, Credentials("daq", PASSWORD)), RABBITMQ)
    with caplog.at_level(logging.DEBUG):
        publisher.run()
    assert seen[0].credentials.password == PASSWORD
    assert "not confirmed" in caplog.text
    assert PASSWORD not in caplog.text
