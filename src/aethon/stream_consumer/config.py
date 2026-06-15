"""Consumer configuration — frozen dataclass with env-based factory."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class ConsumerConfig:
    """Configuration for a Redis Streams consumer.

    Attributes:
        group_name: Consumer group name.
        consumer_name: This consumer's name within the group.
        streams: List of stream keys to consume.
        block_ms: XREADGROUP block timeout in milliseconds.
        count: Max entries per XREADGROUP call.
        reclaim_interval_s: Seconds between PEL reclaim sweeps.
        reclaim_min_idle_ms: Min idle time (ms) before an entry is reclaimed.
        reclaim_count: Max entries per XAUTOCLAIM call.
    """

    group_name: str
    consumer_name: str
    streams: list[str] = field(default_factory=list)
    block_ms: int = 5000
    count: int = 10
    reclaim_interval_s: float = 30.0
    reclaim_min_idle_ms: int = 60000
    reclaim_count: int = 100

    def __post_init__(self) -> None:
        if not self.group_name:
            raise ValueError("group_name must not be empty")
        if not self.consumer_name:
            raise ValueError("consumer_name must not be empty")
        if not self.streams:
            raise ValueError("streams must contain at least one stream key")
        if self.block_ms < 0:
            raise ValueError("block_ms must be non-negative")
        if self.count < 1:
            raise ValueError("count must be at least 1")
        if self.reclaim_interval_s <= 0:
            raise ValueError("reclaim_interval_s must be positive")
        if self.reclaim_min_idle_ms < 0:
            raise ValueError("reclaim_min_idle_ms must be non-negative")
        if self.reclaim_count < 1:
            raise ValueError("reclaim_count must be at least 1")

    @classmethod
    def from_env(cls) -> ConsumerConfig:
        """Build configuration from environment variables.

        Required env vars:
            STREAM_CONSUMER_GROUP
            STREAM_CONSUMER_NAME
            STREAM_CONSUMER_STREAMS  (comma-separated)

        Optional env vars (with defaults):
            STREAM_CONSUMER_BLOCK_MS (5000)
            STREAM_CONSUMER_COUNT (10)
            STREAM_CONSUMER_RECLAIM_INTERVAL_S (30.0)
            STREAM_CONSUMER_RECLAIM_MIN_IDLE_MS (60000)
            STREAM_CONSUMER_RECLAIM_COUNT (100)

        Raises:
            ValueError: If a required env var is missing or a value is invalid.
        """
        group = os.environ.get("STREAM_CONSUMER_GROUP", "")
        if not group:
            raise ValueError("STREAM_CONSUMER_GROUP env var is required")

        consumer = os.environ.get("STREAM_CONSUMER_NAME", "")
        if not consumer:
            raise ValueError("STREAM_CONSUMER_NAME env var is required")

        streams_raw = os.environ.get("STREAM_CONSUMER_STREAMS", "")
        if not streams_raw:
            raise ValueError("STREAM_CONSUMER_STREAMS env var is required")
        streams = [s.strip() for s in streams_raw.split(",") if s.strip()]
        if not streams:
            raise ValueError("STREAM_CONSUMER_STREAMS must contain at least one stream key")

        return cls(
            group_name=group,
            consumer_name=consumer,
            streams=streams,
            block_ms=int(os.environ.get("STREAM_CONSUMER_BLOCK_MS", "5000")),
            count=int(os.environ.get("STREAM_CONSUMER_COUNT", "10")),
            reclaim_interval_s=float(
                os.environ.get("STREAM_CONSUMER_RECLAIM_INTERVAL_S", "30.0")
            ),
            reclaim_min_idle_ms=int(
                os.environ.get("STREAM_CONSUMER_RECLAIM_MIN_IDLE_MS", "60000")
            ),
            reclaim_count=int(os.environ.get("STREAM_CONSUMER_RECLAIM_COUNT", "100")),
        )
