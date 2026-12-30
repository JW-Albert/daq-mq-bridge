import copy
import tomllib
from pathlib import Path

import pytest

from daq_mq_bridge.config import ConfigError, Credentials, load_config, parse_config

CONFIG_DIR = Path(__file__).parents[2] / "config"
SIMULATED = tomllib.loads((CONFIG_DIR / "simulated.toml").read_text())
NI = tomllib.loads((CONFIG_DIR / "ni.example.toml").read_text())


@pytest.mark.parametrize("name", ["simulated.toml", "ni.example.toml"])
def test_shipped_configs_are_valid(name):
    load_config(CONFIG_DIR / name)


def set_field(data, path, value):
    *parents, key = path
    for parent in parents:
        data = data[parent]
    data[key] = value


@pytest.mark.parametrize(
    ("base", "path", "value", "field"),
    [
        (SIMULATED, ["source", "type"], "other", "source.type"),
        (SIMULATED, ["source", "sample_rate"], 0, "source.sample_rate"),
        (SIMULATED, ["source", "sample_rate"], float("nan"), "source.sample_rate"),
        (SIMULATED, ["source", "samples_per_block"], True, "source.samples_per_block"),
        (SIMULATED, ["source", "samples_per_block"], 10_000_000, "source.samples_per_block"),
        (
            SIMULATED,
            ["source", "simulated", "frequencies_hz"],
            [50.0, 6400.0],
            "source.simulated.frequencies_hz[1]",
        ),
        (SIMULATED, ["buffer", "capacity_blocks"], 0, "buffer.capacity_blocks"),
        (SIMULATED, ["rabbitmq", "port"], 70000, "rabbitmq.port"),
        (SIMULATED, ["rabbitmq", "host"], "", "rabbitmq.host"),
        (SIMULATED, ["consumer", "typo"], 1, "consumer.typo"),
        (NI, ["source", "ni", "channels", 0, "min"], 9.0, "source.ni.channels[0].min"),
        (NI, ["source", "ni", "channels", 1, "name"], "vibration_x", "source.ni.channels[1].name"),
        (
            NI,
            ["source", "ni", "channels", 0, "physical_channel"],
            "Dev1/ai0:3",
            "source.ni.channels[0].physical_channel",
        ),
    ],
)
def test_errors_name_the_field(base, path, value, field):
    data = copy.deepcopy(base)
    set_field(data, path, value)
    with pytest.raises(ConfigError) as error:
        parse_config(data)
    assert str(error.value).startswith(f"{field}:")


def test_password_in_toml_is_rejected_without_echoing_it():
    data = copy.deepcopy(SIMULATED)
    data["rabbitmq"]["password"] = "hunter2-secret"
    with pytest.raises(ConfigError, match="rabbitmq.password") as error:
        parse_config(data)
    assert "hunter2-secret" not in str(error.value)


def test_credentials():
    with pytest.raises(ConfigError, match="RABBITMQ_PASSWORD"):
        Credentials.from_env({"RABBITMQ_USERNAME": "daq"})
    credentials = Credentials.from_env(
        {"RABBITMQ_USERNAME": "daq", "RABBITMQ_PASSWORD": "hunter2-secret"}
    )
    assert "hunter2-secret" not in repr(credentials)
