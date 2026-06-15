"""PEL reclaim via XAUTOCLAIM with per-stream error isolation."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from .decode import decode_entry
from .types import StreamEntry

if TYPE_CHECKING:
    from redis.asyncio import Redis

    from .config import ConsumerConfig

logger = logging.getLogger(__name__)


async def pel_reclaim(redis: Redis, config: ConsumerConfig) -> list[StreamEntry]:  # type: ignore[type-arg]
    """Reclaim idle entries from the Pending Entries List via XAUTOCLAIM.

    Iterates each configured stream independently.  If XAUTOCLAIM fails on
    one stream, the error is logged and processing continues with the
    remaining streams (per-stream error isolation).

    Args:
        redis: An async Redis client.
        config: Consumer configuration with stream keys and reclaim tuning.

    Returns:
        A flat list of reclaimed ``StreamEntry`` objects across all streams.
    """
    reclaimed: list[StreamEntry] = []

    for stream in config.streams:
        try:
            # XAUTOCLAIM returns (new_start_id, [(entry_id, data), ...], deleted_ids)
            result = await redis.xautoclaim(
                name=stream,
                groupname=config.group_name,
                consumername=config.consumer_name,
                min_idle_time=config.reclaim_min_idle_ms,
                start_id="0-0",
                count=config.reclaim_count,
            )
            # result is a 3-tuple: (next_start_id, entries, deleted_ids)
            entries = result[1] if result else []
            for entry_id, raw_data in entries:
                eid = entry_id.decode("utf-8") if isinstance(entry_id, bytes) else str(entry_id)
                reclaimed.append(
                    StreamEntry(
                        stream=stream,
                        entry_id=eid,
                        data=decode_entry(raw_data),
                    )
                )
            if entries:
                logger.info(
                    "Reclaimed %d entries from stream %r",
                    len(entries),
                    stream,
                )
        except Exception:
            logger.exception("PEL reclaim failed for stream %r — skipping", stream)

    return reclaimed
