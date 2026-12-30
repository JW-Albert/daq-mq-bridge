# Message format, version 1

One AMQP message carries one block of samples.

## Body

`shape[0] * shape[1]` values, little-endian IEEE 754 `float32`, row-major: all channels of
the first sample, then all channels of the second sample, and so on.

## Headers

| Header | Type | Meaning |
|---|---|---|
| `format_version` | integer | `1` |
| `session_id` | string | Canonical UUID, new for every producer start |
| `sequence` | integer | Starts at 0 and increases by 1 per block |
| `timestamp_ns` | integer | Estimated UTC time of the first sample, ns since the Unix epoch |
| `sample_rate` | double | Hz, per channel |
| `channels` | list of strings | Unique channel names, in column order |
| `units` | list of strings | One unit per channel |
| `shape` | list of integers | `[samples, channels]` |
| `dtype` | string | `<f4` |

Message properties: `delivery_mode` 2, `content_type` `application/octet-stream`,
`message_id` `<session_id>-<sequence>`.

The consumer rejects a message when a header is missing or has the wrong type, the version or `dtype`
is not supported, the body length does not match `shape`, `session_id` is not a canonical UUID, or the
channel names are empty, repeated or do not match the number of columns. RabbitMQ then moves it to the
dead-letter queue.

## Timestamps

The producer reads the system clock once, at the first block, and derives later timestamps by
counting samples. This avoids scheduling jitter, but any difference between the sample clock and
the system clock accumulates during a session. After a read error the producer reads the system
clock again.

## Topology

| Object | Default name | Properties |
|---|---|---|
| Exchange | `daq` | direct, durable |
| Queue | `daq.samples` | classic, durable, dead-letters to `daq.dead` |
| Dead-letter exchange | `daq.dead` | fanout, durable |
| Dead-letter queue | `daq.samples.dead` | classic, durable |

## Parquet files

Files are named `<output_dir>/<session_id>/<first sequence>-<last sequence>.parquet`. A row is one
sample: `sequence`, `timestamp_ns`, then one `float32` column per channel. The schema metadata holds
`session_id`, `sample_rate`, `units` and `sequences`, the list of sequence ranges in the file.
