"""StreamConsumer — XREADGROUP consume loop with ACK lifecycle and periodic PEL reclaim."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING

from opentelemetry import trace
from opentelemetry.propagate import extract
from opentelemetry.trace import SpanKind

from .bootstrap import bootstrap_groups
from .decode import decode_entry
from .reclaim import pel_reclaim
from .types import StreamEntry

if TYPE_CHECKING:
    from redis.asyncio import Redis

    from .config import ConsumerConfig
    from .types import EntryHandler

logger = logging.getLogger(__name__)
_tracer = trace.get_tracer("aethon.stream_consumer")


class StreamConsumer:
    """Async Redis Streams consumer with ACK lifecycle and periodic PEL reclaim.

    Usage::

        consumer = StreamConsumer(redis, config)
        await consumer.consume(my_handler)

    Call ``consumer.stop()`` to signal a graceful shutdown — the consume loop
    will finish its current batch and return.
    """

    def __init__(self, redis: Redis, config: ConsumerConfig) -> None:  # type: ignore[type-arg]
        self._redis = redis
        self._config = config
        self._stop_event = asyncio.Event()

    def stop(self) -> None:
        """Signal the consume loop to stop after the current batch."""
        self._stop_event.set()

    async def consume(self, handler: EntryHandler) -> None:
        """Run the XREADGROUP consume loop.

        On each iteration:
        1. Read a batch of entries from all configured streams.
        2. For each entry, call the handler.  On success, ACK the entry.
           On failure, the entry remains in the PEL for later reclaim.
        3. Periodically run PEL reclaim (XAUTOCLAIM) and dispatch reclaimed
           entries through the same handler.

        The loop runs until ``stop()`` is called.

        Args:
            handler: An async callable matching the ``EntryHandler`` protocol.
        """
        await bootstrap_groups(self._redis, self._config)

        streams = {s: ">" for s in self._config.streams}
        last_reclaim = time.monotonic()

        while not self._stop_event.is_set():
            # --- XREADGROUP ---
            try:
                result = await self._redis.xreadgroup(
                    groupname=self._config.group_name,
                    consumername=self._config.consumer_name,
                    streams=streams,  # type: ignore[arg-type]
                    count=self._config.count,
                    block=self._config.block_ms,
                )
            except Exception:
                logger.exception("XREADGROUP failed")
                # Back off briefly to avoid tight error loops.
                await asyncio.sleep(1)
                continue

            if result:
                await self._dispatch_batch(result, handler)

            # --- Periodic PEL reclaim ---
            now = time.monotonic()
            if now - last_reclaim >= self._config.reclaim_interval_s:
                last_reclaim = now
                try:
                    reclaimed = await pel_reclaim(self._redis, self._config)
                    for entry in reclaimed:
                        await self._handle_and_ack(entry, handler)
                except Exception:
                    logger.exception("PEL reclaim sweep failed")

    async def _dispatch_batch(
        self,
        result: list[tuple[bytes | str, list[tuple[bytes | str, dict[bytes | str, bytes | str]]]]],
        handler: EntryHandler,
    ) -> None:
        """Dispatch a batch of XREADGROUP results through the handler."""
        for stream_raw, entries in result:
            stream = (
                stream_raw.decode("utf-8") if isinstance(stream_raw, bytes) else str(stream_raw)
            )
            for entry_id_raw, raw_data in entries:
                entry_id = (
                    entry_id_raw.decode("utf-8")
                    if isinstance(entry_id_raw, bytes)
                    else str(entry_id_raw)
                )
                entry = StreamEntry(
                    stream=stream,
                    entry_id=entry_id,
                    data=decode_entry(raw_data),
                )
                await self._handle_and_ack(entry, handler)

    async def _handle_and_ack(self, entry: StreamEntry, handler: EntryHandler) -> None:
        """Call the handler and ACK on success.  On failure, leave in PEL."""
        try:
            with _tracer.start_as_current_span(
                f"{entry.stream} {entry.data.get('event_type', 'entry')}",
                context=extract(entry.data),
                kind=SpanKind.CONSUMER,
                attributes={"messaging.system": "redis", "messaging.destination": entry.stream, "messaging.message_id": entry.entry_id, "consumer.group": self._config.group_name},
            ):
                await handler(entry)
            await self._redis.xack(entry.stream, self._config.group_name, entry.entry_id)
        except Exception:
            logger.exception(
                "Handler failed for entry %s on stream %s — leaving in PEL",
                entry.entry_id,
                entry.stream,
            )
