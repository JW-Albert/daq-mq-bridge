# daq-mq-bridge

Streams multi-channel signals from NI data acquisition hardware, or a simulator, through RabbitMQ
into Parquet files, and reports every block that was lost on the way.

[繁體中文](README.zh-TW.md)

```text
Source (NI / simulated)
   |  acquisition thread
   v
Bounded buffer
   |  publisher thread: reconnect, publisher confirms
   v
RabbitMQ  exchange -> queue        (invalid messages -> dead-letter queue)
   |
   v
Consumer  checks sequences -> Parquet
```

## Quick start

Only Docker is required.

```bash
git clone https://github.com/JW-Albert/daq-mq-bridge.git && cd daq-mq-bridge
docker compose up
```

This simulates 4 channels at 12,800 Hz for 60 seconds. Copy the files out with
`docker compose cp consumer:/data ./data`, and clean up with `docker compose down --volumes`.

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

## Reliability

Delivery from the buffer to the Parquet files is designed to be **at-least-once**. The consumer
removes duplicates by `session_id` and `sequence`.

Designed not to lose data:

- **RabbitMQ restarts or the network fails**, as long as the buffer does not fill up. The producer
  keeps each block until the broker confirms it, and reconnects with exponential backoff.
- **The queue is missing.** Messages are published as `mandatory`, so the broker returns them, and
  the producer declares the queue again and retries.
- **The consumer crashes.** It acknowledges messages only after the file is synced to disk.

Loses data:

- **The buffer fills up** during a long outage. The oldest blocks are dropped, counted and logged.
- **The producer crashes or is killed.** Blocks in memory are gone.
- **Shutdown takes longer than `producer.shutdown_timeout_s`.** The number of unsent blocks is
  logged and the exit code is 1.
- **The driver reports a read error**, such as an overflow. The error is counted, the task is
  restarted and one sequence number is skipped. The gap shows that samples are missing, not how many.
- **The RabbitMQ disk is lost.** The queue is not replicated.

The consumer finds gaps by looking for missing sequence numbers below the highest one it received.
It cannot see blocks lost at the very end of a session; the producer log reports those.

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

## Limitations and plans

- One block is in flight at a time, so throughput is limited to one block per broker round trip.
  Use larger blocks on slow links.
- Connections to RabbitMQ are not encrypted. Use a trusted network.
- Run one consumer per queue. Two consumers cannot see each other's duplicates or gaps.
- The queue has no size limit. If the consumer stays offline, it grows until the broker blocks
  publishers.
- Timestamps follow the sample clock and can drift from the system clock during long sessions. See
  [docs/message-format.md](docs/message-format.md).
- Planned for v0.2: ICP DAS PET-AR400 as a source.

## Origin

This project condenses two earlier data acquisition projects by the same author into one pipeline.
The code is a new implementation, not a fork.

| Earlier project | What it does | Kept here | Changed here |
|---|---|---|---|
| `NiDAQ-Python-Package-Unit` | Reads NI-DAQmx channels in Python, set up from an INI file | Voltage, current and accelerometer channels, continuous sampling | TOML with validation, clean shutdown, counted read errors |
| [`ICP-DAS_PET-AR400`](https://github.com/JW-Albert/ICP-DAS_PET-AR400) | Reads an ICP DAS PET-AR400 in C++ and sends JSON to RabbitMQ | RabbitMQ between acquisition and consumers, deployment with Docker Compose | Binary blocks with sequence numbers and timestamps, publisher confirms, reconnect during operation, a bounded buffer |

The simulated source, the Parquet consumer, and duplicate and gap detection are new. The PET-AR400
source itself is not included yet.

## License

[MIT](LICENSE)
