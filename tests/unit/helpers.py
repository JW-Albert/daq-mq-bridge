from uuid import uuid4

import numpy as np

from daq_mq_bridge.config import RabbitMQConfig
from daq_mq_bridge.model import SampleBlock

SESSION = str(uuid4())
RABBITMQ = RabbitMQConfig(
    host="broker",
    port=5672,
    virtual_host="/",
    exchange="daq",
    queue="daq.samples",
    routing_key="samples",
    heartbeat_s=30,
    reconnect_initial_s=0.001,
    reconnect_max_s=0.002,
)


def make_block(sequence=0, samples=4, session_id=SESSION):
    data = np.arange(samples * 2, dtype=np.float32).reshape(samples, 2) + sequence
    return SampleBlock(
        session_id=session_id,
        sequence=sequence,
        timestamp_ns=1_700_000_000_000_000_000 + sequence * samples * 1_000_000,
        sample_rate=1000.0,
        channels=("a", "b"),
        units=("V", "g"),
        data=data,
    )
