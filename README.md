# daq-mq-bridge

Streams multi-channel signals from NI data acquisition hardware, or a simulator, through RabbitMQ
into Parquet files, and reports every block that was lost on the way.

[繁體中文](README.zh-TW.md)

## Why

A data acquisition card keeps sampling whether or not the disk or the network keeps up. If one
program reads, sends and stores, a slow step makes the driver's buffer overflow and samples are lost,
often without a trace. This project separates acquisition from storage with RabbitMQ, so either side
can restart on its own. Every block has a sequence number, so missing data shows up as a gap instead
of a silently shorter file.

## Measured results

Integration tests against a real broker, on a GitHub-hosted `ubuntu-latest` runner with Python
3.14.11 and RabbitMQ 4.4.2 in Docker
([run of 2026-12-30](https://github.com/JW-Albert/daq-mq-bridge/actions/runs/52773789485)). All use
the simulated source with 4 channels at 12,800 Hz per channel.

| Scenario | Result |
|---|---|
| 60 seconds | 768,000 samples per channel sent and stored, no gaps |
| Broker restarted during a 40 second run | Everything acquired was stored, no gaps |
| Broker down until the buffer overflowed | Gaps seen by the consumer equal the blocks dropped |
| SIGTERM with a 3 second limit, broker reachable or not | Ends in time; unsent blocks are reported |

These tests check correctness, not maximum throughput. The benchmark that compares JSON with the
binary format has not been run yet, so no figures are given for it. To run everything yourself:

```bash
pip install --editable . --group dev   # Python 3.12 and pip 25.1, or later
pytest                                 # unit tests
pytest -m integration                  # needs Docker, takes a few minutes
python benchmarks/message_format.py    # JSON and binary: size and throughput
```

## Quick start

Only Docker is required.

```bash
git clone https://github.com/JW-Albert/daq-mq-bridge.git && cd daq-mq-bridge
docker compose up
```

This simulates 4 channels at 12,800 Hz. The producer stops by itself after 60 seconds; the consumer
keeps waiting until you press Ctrl+C. Then copy the files out and clean up:

```bash
docker compose cp consumer:/data ./data    # <session_id>/<first>-<last>.parquet
docker compose down --volumes
```

## Architecture

```mermaid
flowchart LR
    S["Source<br/>NI or simulated"] -->|acquisition thread| B["Bounded buffer"]
    B -->|publisher thread,<br/>publisher confirms| R["RabbitMQ<br/>exchange → queue"]
    R --> C["Consumer<br/>checks sequences"]
    C --> P["Parquet files"]
    C -.->|invalid message| D["dead-letter queue"]
```

The producer runs acquisition and publishing in separate threads. The consumer is a separate process
that groups blocks into files. Details are in [docs/architecture.md](docs/architecture.md), the wire
format in [docs/message-format.md](docs/message-format.md).

| Path | Contents |
|---|---|
| `src/daq_mq_bridge/` | Producer, consumer, sources, configuration |
| `config/` | Example settings for the simulator and for NI hardware |
| `tests/` | Unit tests, and integration tests with a real broker |
| `benchmarks/` | JSON against the binary format |

## Design decisions

- **A bounded buffer that drops the oldest block.** An unbounded buffer would exhaust memory during a
  long outage. The cost is data loss once it is full; the loss is counted and visible as a gap.
- **One unconfirmed block at a time.** This keeps the order and makes retries simple. The cost is
  throughput: at most one block per broker round trip.
- **Acknowledge only after the file is synced to disk.** A crashed consumer loses nothing that was
  delivered. The cost is redelivery, so the consumer has to remove duplicates.
- **Timestamps from counting samples, not from the clock at each read.** This removes scheduling
  jitter. The cost is slow drift from the system clock.

## Reliability

Delivery from the buffer to the Parquet files is designed to be **at-least-once**; the consumer
removes duplicates. Data survives broker restarts, network failures shorter than the buffer, and
consumer crashes. Data is lost when the buffer fills up, the producer is killed, shutdown exceeds its
time limit, the driver reports a read error, or the RabbitMQ disk is lost. Each case is described in
[docs/architecture.md](docs/architecture.md#reliability).

## Using NI hardware

**Status: not yet verified on real hardware.** The NI source has only mock-based tests.

1. Install the [NI-DAQmx driver](https://www.ni.com/en/support/downloads/drivers/download.ni-daq-mx.html).
2. Run `pip install '.[ni]'` in this repository.
3. Copy `config/ni.example.toml` and adjust the channels. Voltage, current and accelerometer
   channels are supported.
4. Set the credentials and start both programs, each in its own terminal:

```bash
export RABBITMQ_USERNAME=... RABBITMQ_PASSWORD=...
daq-mq-bridge consume --config my-config.toml
daq-mq-bridge produce --config my-config.toml
```

The credentials are read only from the environment. A password in the TOML file is an error.
Every field is described in [docs/configuration.md](docs/configuration.md).

## Limitations and plans

- One block is in flight at a time, so throughput is limited to one block per broker round trip.
  Use larger blocks on slow links.
- Connections to RabbitMQ are not encrypted. Use a trusted network.
- Run one consumer per queue. Two consumers cannot see each other's duplicates or gaps.
- The queue has no size limit. If the consumer stays offline, it grows until the broker blocks
  publishers.
- Timestamps follow the sample clock and can drift from the system clock during long sessions. See
  [docs/message-format.md](docs/message-format.md).
- After 5 consecutive read errors the producer stops instead of retrying forever.
- Planned for v0.2: ICP DAS PET-AR400 as a source.

## Origin

This project condenses two earlier data acquisition projects by the same author into one pipeline.
The code is a new implementation, not a fork.

| Earlier project | What it does | Kept here | Changed here |
|---|---|---|---|
| [`NiDAQ-Python-Package-Unit`](https://github.com/JW-Albert/NiDAQ-Python-Package-Unit) | Reads NI-DAQmx channels in Python, set up from an INI file | Voltage, current and accelerometer channels, continuous sampling | TOML with validation, clean shutdown, counted read errors |
| [`ICP-DAS_PET-AR400`](https://github.com/JW-Albert/ICP-DAS_PET-AR400) | Reads an ICP DAS PET-AR400 in C++ and sends JSON to RabbitMQ | RabbitMQ between acquisition and consumers, deployment with Docker Compose | Binary blocks with sequence numbers and timestamps, publisher confirms, reconnect during operation, a bounded buffer |

The simulated source, the Parquet consumer, and duplicate and gap detection are new. The PET-AR400
source itself is not included yet.

## Documentation

- [Architecture and reliability](docs/architecture.md)
- [Configuration reference](docs/configuration.md)
- [Message format and Parquet layout](docs/message-format.md)

## License

[MIT](LICENSE)
