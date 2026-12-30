# Configuration

Both programs read one TOML file, passed with `--config`. [config/simulated.toml](../config/simulated.toml)
is used by Docker Compose; [config/ni.example.toml](../config/ni.example.toml) is a starting point for
NI hardware. Unknown fields are errors.

The credentials come only from the environment variables `RABBITMQ_USERNAME` and `RABBITMQ_PASSWORD`.
Both are required.

## `[source]`

| Field | Default | Meaning |
|---|---|---|
| `type` | required | `"simulated"` or `"ni"` |
| `sample_rate` | required | Hz, per channel |
| `samples_per_block` | required | Samples per channel in one block. A block may be at most 16 MiB (samples x channels x 4 bytes) |

### `[source.simulated]`

| Field | Default | Meaning |
|---|---|---|
| `frequencies_hz` | `[50, 120, 440, 1000]` | One sine channel per entry; each must be below half the sample rate |
| `amplitude` | `1.0` | Amplitude of every channel |
| `noise_std` | `0.0` | Standard deviation of the added noise |
| `seed` | `0` | Seed of the noise |
| `duration_s` | `0` | Seconds to run; 0 runs until stopped |
| `realtime` | `true` | `false` generates blocks as fast as possible |

### `[source.ni]`

`read_timeout_s` (default `5.0`) is added to the duration of a block.

Each `[[source.ni.channels]]` entry describes one channel:

| Field | Meaning |
|---|---|
| `physical_channel` | One NI channel, such as `cDAQ1Mod1/ai0`. Ranges and lists are errors |
| `type` | `"voltage"`, `"current"` or `"accelerometer"` |
| `min`, `max` | Expected range in V, A or g; `min` must be below `max` |
| `name` | Column name, defaults to `physical_channel`. Must be unique, not `sequence` or `timestamp_ns` |
| `sensitivity_mv_per_g` | Accelerometer only: sensitivity, above 0 |
| `excitation_a` | Accelerometer only: excitation current in A, 0 or more |

The device may not support the requested rate exactly. The rate it actually uses is stored with the
data, and a warning is logged.

## `[buffer]` and `[producer]`

| Field | Default | Meaning |
|---|---|---|
| `buffer.capacity_blocks` | `600` | Blocks kept in memory while the broker is unreachable |
| `producer.shutdown_timeout_s` | `10.0` | Time allowed to send the remaining blocks. Keep it below `stop_grace_period` in `compose.yaml` (15 s) |

## `[rabbitmq]`

| Field | Default | Meaning |
|---|---|---|
| `host` | required | Broker host name |
| `port` | `5672` | |
| `virtual_host` | `"/"` | |
| `exchange` | `"daq"` | |
| `queue` | `"daq.samples"` | |
| `routing_key` | `"samples"` | |
| `heartbeat_s` | `30` | 5 to 3600 |
| `reconnect_initial_s` | `0.5` | First reconnect delay |
| `reconnect_max_s` | `30` | Longest reconnect delay |

The delay doubles with each failed attempt and is randomised between 50 and 100 percent.

## `[consumer]`

| Field | Default | Meaning |
|---|---|---|
| `output_dir` | `"data"` | Directory for the Parquet files |
| `blocks_per_file` | `100` | 1 to 30,000. The consumer prefetches twice this number |
| `flush_interval_s` | `5.0` | Write a file after this time even if it is not full |
