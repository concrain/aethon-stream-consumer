"""Idempotent consumer group creation for Redis Streams."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from redis.asyncio import Redis

    from .config import ConsumerConfig

logger = logging.getLogger(__name__)


async def bootstrap_groups(redis: Redis, config: ConsumerConfig) -> None:  # type: ignore[type-arg]
    """Create consumer groups for all configured streams.

    Issues ``XGROUP CREATE`` with ``mkstream=True`` for each stream.
    If the group already exists (``BUSYGROUP`` error), the error is
    swallowed — this makes the operation idempotent.

    Args:
        redis: An async Redis client.
        config: Consumer configuration with stream keys and group name.
    """
    for stream in config.streams:
        try:
            await redis.xgroup_create(
                name=stream,
                groupname=config.group_name,
                id="0",
                mkstream=True,
            )
            logger.info(
                "Created consumer group %r on stream %r",
                config.group_name,
                stream,
            )
        except Exception as exc:
            # redis-py raises ResponseError with "BUSYGROUP" when the group exists.
            if "BUSYGROUP" in str(exc):
                logger.debug(
                    "Consumer group %r already exists on stream %r",
                    config.group_name,
                    stream,
                )
            else:
                raise
