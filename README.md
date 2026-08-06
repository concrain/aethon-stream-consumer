---
module: infra/sidecar/stream-consumer
type: library
owner: god-node
depends: [infra/sidecar/redis, infra/sidecar/idempotent-consumer]
consumers: [infra/sidecar/chassis]
last-verified: 2026-08-06
---

# aethon-stream-consumer

Generic Redis Streams transport infrastructure.

## What breaks without this?

Any service that consumes Redis Streams must implement consumer group management,
XREADGROUP loops, ACK lifecycle, and PEL reclaim from scratch. Without this
package, every consumer duplicates the same transport boilerplate — violating
SSOT (CLAUDE.global.md section 22).

## How do I use it?

```python
from aethon.stream_consumer import StreamConsumer, ConsumerConfig

config = ConsumerConfig(
    group_name="my-group",
    consumer_name="worker-1",
    streams=["stream:events"],
)
# Or load from environment variables:
# config = ConsumerConfig.from_env()

async def handle(entry):
    print(entry.stream, entry.entry_id, entry.data)

consumer = StreamConsumer(redis_client, config)

# consume() runs until stop() is called.
# In production, wire stop() to a signal handler:
import signal
signal.signal(signal.SIGTERM, lambda *_: consumer.stop())

await consumer.consume(handle)
```

## How does it work?

```mermaid
graph TD
    A[Caller] -->|consume handler| B[StreamConsumer]
    B -->|XREADGROUP| C[Redis Streams]
    B -->|ACK on success| C
    B -->|periodic| D[pel_reclaim]
    D -->|XAUTOCLAIM| C
    B -->|on startup| E[bootstrap_groups]
    E -->|XGROUP CREATE| C
```

## Public API

| Symbol | Type | Description |
|--------|------|-------------|
| `StreamConsumer` | class | XREADGROUP consume loop with ACK and periodic reclaim |
| `ConsumerConfig` | dataclass | Consumer group configuration (group, consumer, streams, tuning) |
| `StreamEntry` | dataclass | Frozen entry: stream name, entry ID, decoded data dict |
| `EntryHandler` | Protocol | `async def __call__(entry: StreamEntry) -> None` |
| `bootstrap_groups` | function | Idempotent consumer group creation (handles BUSYGROUP) |
| `pel_reclaim` | function | XAUTOCLAIM with per-stream error isolation |
| `decode_entry` | function | Bytes-to-str conversion for raw Redis data |

## Configuration

| Env var | Default | Description |
|---------|---------|-------------|
| `STREAM_CONSUMER_GROUP` | _(required)_ | Consumer group name |
| `STREAM_CONSUMER_NAME` | _(required)_ | Consumer name within the group |
| `STREAM_CONSUMER_STREAMS` | _(required)_ | Comma-separated stream keys |
| `STREAM_CONSUMER_BLOCK_MS` | `5000` | XREADGROUP block timeout (ms) |
| `STREAM_CONSUMER_COUNT` | `10` | Max entries per XREADGROUP call |
| `STREAM_CONSUMER_RECLAIM_INTERVAL_S` | `30.0` | Seconds between PEL reclaim sweeps |
| `STREAM_CONSUMER_RECLAIM_MIN_IDLE_MS` | `60000` | Min idle time before reclaiming (ms) |
| `STREAM_CONSUMER_RECLAIM_COUNT` | `100` | Max entries per XAUTOCLAIM call |

## Error handling

| Error | Behaviour |
|-------|-----------|
| `BUSYGROUP` on group create | Swallowed — group already exists (idempotent) |
| Handler raises exception | Entry is NOT acknowledged — remains in PEL for reclaim |
| XAUTOCLAIM fails on one stream | Logged and skipped — other streams still reclaimed |
| XREADGROUP failure | Logged, 1s back-off, loop continues (internal retry) |
| Bootstrap failure (non-BUSYGROUP) | Exception propagates to caller |
