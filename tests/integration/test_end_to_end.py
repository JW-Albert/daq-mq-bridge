"""End-to-end tests against a real RabbitMQ container. Run with: pytest -m integration"""

import os
import signal
import socket
import subprocess
import sys
import threading
import time
from uuid import uuid4

import pyarrow.parquet as pq
import pytest

from daq_mq_bridge.amqp import channel_opener, dead_letter_name
from daq_mq_bridge.config import Credentials, parse_config
from daq_mq_bridge.consumer import Consumer
from daq_mq_bridge.producer import Producer
from daq_mq_bridge.sources import create_source

pytestmark = pytest.mark.integration

IMAGE = "rabbitmq:4.4.2-management-alpine"
USERNAME = "test"
PASSWORD = f"secret-{uuid4().hex}"


def docker(*arguments):
    result = subprocess.run(["docker", *arguments], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


class Broker:
    def __init__(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.name = f"daq-mq-bridge-test-{uuid4().hex[:8]}"
        docker(
            "run", "--detach", "--name", self.name, "--hostname", "rabbitmq",
            "--publish", f"127.0.0.1:{self.port}:5672",
            "--env", f"RABBITMQ_DEFAULT_USER={USERNAME}",
            "--env", f"RABBITMQ_DEFAULT_PASS={PASSWORD}",
            IMAGE,
        )  # fmt: skip

    def wait_ready(self, config):
        open_channel = channel_opener(config.rabbitmq, Credentials(USERNAME, PASSWORD))
        deadline = time.monotonic() + 90
        while True:
            try:
                connection, _ = open_channel()
                connection.close()
                return
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)

    def remove(self):
        docker("rm", "--force", "--volumes", self.name)


@pytest.fixture(scope="module")
def broker():
    instance = Broker()
    yield instance
    instance.remove()


@pytest.fixture
def settings(broker, tmp_path):
    """Raw configuration with exchange and queue names unique to the test."""
    name = f"test-{uuid4().hex}"
    data = {
        "source": {
            "type": "simulated",
            "sample_rate": 12800.0,
            "samples_per_block": 1280,
            "simulated": {"frequencies_hz": [50.0, 120.0, 440.0, 1000.0], "noise_std": 0.05},
        },
        "buffer": {"capacity_blocks": 1000},
        "producer": {"shutdown_timeout_s": 60.0},
        "rabbitmq": {
            "host": "127.0.0.1",
            "port": broker.port,
            "exchange": name,
            "queue": name,
            "reconnect_max_s": 2.0,
        },
        "consumer": {"output_dir": str(tmp_path / "out"), "flush_interval_s": 1.0},
    }
    broker.wait_ready(parse_config(data))
    return data


class Background:
    """Runs a producer or consumer in a thread."""

    def __init__(self, runner):
        self._stop = False
        self._result = None
        self._runner = runner
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        self._result = self._runner.run(lambda: self._stop)

    def join(self, timeout=180):
        self._thread.join(timeout)
        assert not self._thread.is_alive()
        assert self._result is not None
        return self._result

    def stop(self):
        self._stop = True
        return self.join()


def make_producer(config):
    open_channel = channel_opener(config.rabbitmq, Credentials(USERNAME, PASSWORD))
    return Producer(config, create_source(config.source), open_channel)


def make_consumer(config):
    open_channel = channel_opener(config.rabbitmq, Credentials(USERNAME, PASSWORD))
    return Consumer(config.consumer, config.rabbitmq, open_channel)


def finish_consumer(consumer, background, blocks, timeout=60):
    deadline = time.monotonic() + timeout
    while consumer.report.blocks < blocks and time.monotonic() < deadline:
        time.sleep(0.2)
    return background.stop()


def stored_samples(config):
    return sum(
        pq.read_metadata(path).num_rows for path in config.consumer.output_dir.rglob("*.parquet")
    )


def test_sixty_seconds_without_loss(settings):
    settings["source"]["simulated"]["duration_s"] = 60.0
    config = parse_config(settings)
    consumer = make_consumer(config)
    consuming = Background(consumer)
    sent = Background(make_producer(config)).join()
    received = finish_consumer(consumer, consuming, sent.confirmed_blocks)
    assert sent.confirmed_samples == 60 * 12800
    assert received.samples == stored_samples(config) == sent.confirmed_samples
    assert received.missing == 0


def test_broker_restart_loses_nothing(broker, settings):
    settings["source"]["simulated"]["duration_s"] = 40.0
    config = parse_config(settings)
    consumer = make_consumer(config)
    consuming = Background(consumer)
    producer = make_producer(config)
    producing = Background(producer)
    time.sleep(5)
    docker("restart", broker.name)
    sent = producing.join()
    received = finish_consumer(consumer, consuming, sent.acquired_blocks)
    assert producer._publisher.failures > 0  # the outage was real
    assert sent.dropped_blocks == sent.unsent_blocks == 0
    assert received.missing == 0
    assert received.samples == stored_samples(config) == sent.acquired_samples


def test_dropped_blocks_equal_the_gap(broker, settings):
    settings["source"]["simulated"]["duration_s"] = 5.0
    settings["buffer"]["capacity_blocks"] = 10
    config = parse_config(settings)
    docker("stop", broker.name)
    try:
        producing = Background(make_producer(config))
        time.sleep(7)  # all 50 blocks are acquired while the broker is down
    finally:
        docker("start", broker.name)
    sent = producing.join()
    broker.wait_ready(config)
    consumer = make_consumer(config)
    received = finish_consumer(consumer, Background(consumer), sent.confirmed_blocks)
    assert sent.dropped_blocks > 0
    assert sent.unsent_blocks == 0
    assert received.missing == sent.dropped_blocks


def test_malformed_message_reaches_the_dead_letter_queue(settings):
    config = parse_config(settings)
    connection, channel = channel_opener(config.rabbitmq, Credentials(USERNAME, PASSWORD))()
    channel.basic_publish(config.rabbitmq.exchange, config.rabbitmq.routing_key, b"junk")
    consuming = Background(make_consumer(config))
    dead = None
    deadline = time.monotonic() + 15
    while dead is None and time.monotonic() < deadline:
        _, _, dead = channel.basic_get(dead_letter_name(config.rabbitmq.queue), auto_ack=True)
        connection.sleep(0.2)
    connection.close()
    assert dead == b"junk"
    assert consuming.stop().rejected == 1


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX signals")
@pytest.mark.parametrize(("reachable", "exit_code"), [(True, 0), (False, 1)])
def test_sigterm_ends_in_time_and_hides_the_password(settings, tmp_path, reachable, exit_code):
    port = settings["rabbitmq"]["port"] if reachable else 1
    path = tmp_path / "config.toml"
    path.write_text(
        f"""
        [source]
        type = "simulated"
        sample_rate = 12800.0
        samples_per_block = 1280
        [rabbitmq]
        host = "127.0.0.1"
        port = {port}
        exchange = "{settings["rabbitmq"]["exchange"]}"
        queue = "{settings["rabbitmq"]["queue"]}"
        [producer]
        shutdown_timeout_s = 3.0
        """
    )
    process = subprocess.Popen(
        [sys.executable, "-m", "daq_mq_bridge", "produce", "--config", str(path)],
        env=os.environ | {"RABBITMQ_USERNAME": USERNAME, "RABBITMQ_PASSWORD": PASSWORD},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        time.sleep(4)
        assert process.poll() is None
        started = time.monotonic()
        process.send_signal(signal.SIGTERM)
        output, _ = process.communicate(timeout=15)
    finally:
        process.kill()
    assert time.monotonic() - started < 3.0 + 2.0  # shutdown timeout plus interpreter exit
    assert process.returncode == exit_code, output
    assert "producer finished" in output
    assert PASSWORD not in output
    if not reachable:
        assert "not confirmed before shutdown" in output
