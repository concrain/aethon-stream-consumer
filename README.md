# aethon-stream-consumer

A stateless Redis Streams consumer: consumer-group bootstrap, the `XREADGROUP` loop, ACK on success, and periodic `XAUTOCLAIM` of entries a dead consumer left pending. You write the handler; it handles the transport. Async.

![Python 3.13](https://img.shields.io/badge/python-3.13-blue) ![pixi](https://img.shields.io/badge/built%20with-pixi-yellow) ![MIT](https://img.shields.io/badge/license-MIT-green)

## What this solves

Consuming a Redis Stream correctly is about 150 lines nobody wants to write twice: create the group but tolerate `BUSYGROUP`, block on `XREADGROUP`, ACK only after the handler succeeds, and sweep the pending-entries list so a crashed replica's messages get picked up by a live one. Every service that skips one of those steps loses messages eventually. This package is those 150 lines, once.

## Install

```toml
# pixi.toml
[pypi-dependencies]
aethon-stream-consumer = { path = "../stream-consumer", editable = true }
```

Part of the [aethon sidecar family](https://github.com/concrain/aethon-chassis); the chassis README has a one-command bootstrap that clones every package into the expected layout. Depends on `redis>=7` (`redis.asyncio`).

## Quick start

```python
import asyncio, signal
from redis.asyncio import Redis
from aethon.stream_consumer import ConsumerConfig, StreamConsumer, StreamEntry

async def handle(entry: StreamEntry) -> None:
    print(entry.stream, entry.entry_id, entry.data)   # raise to leave it pending

async def main() -> None:
    consumer = StreamConsumer(
        Redis(),
        ConsumerConfig(group_name="billing", consumer_name="worker-1", streams=["orders"]),
        # or ConsumerConfig.from_env()
    )
    signal.signal(signal.SIGTERM, lambda *_: consumer.stop())
    await consumer.consume(handle)       # returns when stop() is called

asyncio.run(main())
```

## How it works

```mermaid
flowchart TD
    start["consume(handler)"] --> boot["bootstrap_groups · XGROUP CREATE (BUSYGROUP ignored)"]
    boot --> read["XREADGROUP · block_ms, count"]
    read --> h["handler(entry)"]
    h -- ok --> ack[XACK] --> read
    h -- raises --> pend[left in PEL] --> read
    read -. every reclaim_interval_s .-> claim["pel_reclaim · XAUTOCLAIM idle > min_idle_ms"]
    claim --> read
```

An entry is acknowledged only after the handler returns. If the handler raises, or the process dies mid-handler, the entry stays in the pending list and is reclaimed by whichever consumer sweeps next. Your handler should therefore be idempotent; pair it with [aethon-idempotent-consumer](https://github.com/concrain/aethon-idempotent-consumer) if it is not.

## Configuration

`ConsumerConfig` fields, with the environment variable `from_env()` reads:

| Field | Env var | Default |
|---|---|---|
| `group_name` | `STREAM_CONSUMER_GROUP` | required |
| `consumer_name` | `STREAM_CONSUMER_NAME` | required |
| `streams` | `STREAM_CONSUMER_STREAMS` (comma-separated) | required |
| `block_ms` | `STREAM_CONSUMER_BLOCK_MS` | `5000` |
| `count` | `STREAM_CONSUMER_COUNT` | `10` |
| `reclaim_interval_s` | `STREAM_CONSUMER_RECLAIM_INTERVAL_S` | `30.0` |
| `reclaim_min_idle_ms` | `STREAM_CONSUMER_RECLAIM_MIN_IDLE_MS` | `60000` |
| `reclaim_count` | `STREAM_CONSUMER_RECLAIM_COUNT` | `100` |

## API

| Symbol | Kind | Notes |
|---|---|---|
| `StreamConsumer(redis, config)` | class | `consume(handler)`, `stop()` |
| `ConsumerConfig` | dataclass | fields above; `from_env()` |
| `StreamEntry` | frozen dataclass | `stream`, `entry_id`, `data: dict[str, str]` |
| `EntryHandler` | Protocol | `async (entry: StreamEntry) -> None` |
| `bootstrap_groups(redis, config)` | function | idempotent group creation |
| `pel_reclaim(redis, config)` | function | one `XAUTOCLAIM` sweep, errors isolated per stream |
| `decode_entry(raw)` | function | bytes → str for a raw entry |

## Failure behaviour

| Situation | Behaviour |
|---|---|
| group already exists | ignored |
| handler raises | not ACKed; reclaimed later |
| `XAUTOCLAIM` fails on one stream | logged; other streams still swept |
| `XREADGROUP` fails | logged, 1 s back-off, loop continues |
| bootstrap fails for another reason | exception propagates |

## Development

```bash
pixi install
pixi run test        # pytest, coverage gate
pixi run lint        # ruff
pixi run typecheck   # pyright
```

## License

MIT. See [LICENSE](LICENSE).
