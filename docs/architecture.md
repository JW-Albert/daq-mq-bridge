# Architecture

## Processes and threads

| Part | Runs in | Task |
|---|---|---|
| Acquisition thread | producer | Reads blocks from the source, adds sequence number and timestamp, puts them in the buffer |
| Bounded buffer | producer | Holds up to `buffer.capacity_blocks` blocks; drops the oldest when full |
| Publisher | producer | Sends one block, waits for the broker's confirmation, reconnects when needed |
| Consumer | separate process | Checks sequences, removes duplicates, writes Parquet, then acknowledges |

A producer start creates a new `session_id`. Stopping with Ctrl+C or SIGTERM ends acquisition first
and then sends what is left in the buffer, up to `producer.shutdown_timeout_s`.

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
  After 5 consecutive errors the producer stops.
- **The RabbitMQ disk is lost.** The queue is not replicated.

The consumer finds gaps by looking for missing sequence numbers below the highest one it received.
It cannot see blocks lost at the very end of a session; the producer log reports those.
