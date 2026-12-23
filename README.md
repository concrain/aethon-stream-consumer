---
module: infra/sidecar/stream-consumer
type: library
owner: god-node
depends: []
consumers: [infra/sidecar/chassis]
related: [rules:rule:idempotent-consumption, knowledge:arch:distributed-patterns]
last-verified: 2026-12-21T12:12:09Z
---

# aethon-stream-consumer

Generic Redis Streams transport infrastructure.

## What breaks without this?

Any service that consumes Redis Streams must implement consumer group management,
XREADGROUP loops, ACK lifecycle, and PEL reclaim from scratch. Without this
package, every consumer duplicates the same transport boilerplate — violating
SSOT (CLAUDE.global.md section 22).

## Install

This package is part of the aethon sidecar family. Clone it beside the other packages with the one-command bootstrap in the [aethon-chassis README](https://github.com/concrain/aethon-chassis#workspace-layout), then add it to your `pixi.toml` as a path dependency:

```toml
[pypi-dependencies]
aethon-stream-consumer = { path = "../stream-consumer", editable = true }
```

Or take it through the chassis, which re-exports every sidecar from one install:

```toml
[pypi-dependencies]
aethon-chassis = { path = "../chassis", editable = true }
```

Source: https://github.com/concrain/aethon-stream-consumer

## Usage

```python
import asyncio
import signal

from redis.asyncio import Redis

from aethon.stream_consumer import (
    ConsumerConfig,
    StreamConsumer,
    StreamEntry,
)


async def handle(entry: StreamEntry) -> None:
    """Process a single stream entry. Raise to leave in PEL for reclaim."""
    print(entry.stream, entry.entry_id, entry.data)


async def main() -> None:
    redis = Redis()
    config = ConsumerConfig(
        group_name="my-group",
        consumer_name="worker-1",
        streams=["stream:events"],
    )
    # Or load from environment variables:
    # config = ConsumerConfig.from_env()

    consumer = StreamConsumer(redis, config)

    # Wire graceful shutdown to SIGTERM.
    signal.signal(signal.SIGTERM, lambda *_: consumer.stop())

    # consume() blocks until stop() is called.
    await consumer.consume(handle)


asyncio.run(main())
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

## Dependencies

| Package | Pin | Notes |
|---------|-----|-------|
| `redis` | `>=7.0,<8` | Async Redis client (`redis.asyncio.Redis`) |

No sidecar package dependencies. Python 3.13 only (`==3.13.*`).

## References

- SSOT (section 22) — justification for extracting shared transport
- `infra/sidecar/chassis/` — re-exports all public symbols for convenience import


Last verified: 2026-08-24

## License

MIT. See [LICENSE](LICENSE).
