"""Tests for StreamConsumer — handler dispatch, ACK, stop event, periodic reclaim."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import asyncio
import pytest

from aethon.stream_consumer import ConsumerConfig, StreamConsumer, StreamEntry


@pytest.fixture
def mock_redis() -> AsyncMock:
    redis = AsyncMock()
    # Default: xgroup_create succeeds (bootstrap).
    redis.xgroup_create.return_value = True
    return redis


@pytest.fixture
def config() -> ConsumerConfig:
    return ConsumerConfig(
        group_name="test-group",
        consumer_name="test-consumer",
        streams=["stream:a"],
        block_ms=100,
        reclaim_interval_s=1000.0,  # Long interval so reclaim doesn't fire in most tests.
    )


async def test_dispatches_entries_to_handler(
    mock_redis: AsyncMock, config: ConsumerConfig
) -> None:
    """Handler receives decoded StreamEntry objects."""
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)

    # First call returns one entry, second call triggers stop.
    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return [(b"stream:a", [(b"1-0", {b"event": b"created"})])]
        consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect
    await consumer.consume(handler)

    handler.assert_called_once()
    entry = handler.call_args[0][0]
    assert isinstance(entry, StreamEntry)
    assert entry.stream == "stream:a"
    assert entry.entry_id == "1-0"
    assert entry.data == {"event": "created"}


async def test_acks_on_success(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """Successful handler call triggers XACK."""
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)

    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return [(b"stream:a", [(b"1-0", {b"k": b"v"})])]
        consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect
    await consumer.consume(handler)

    mock_redis.xack.assert_called_once_with("stream:a", "test-group", "1-0")


async def test_no_ack_on_handler_failure(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """Failed handler does NOT trigger XACK — entry stays in PEL."""
    handler = AsyncMock(side_effect=RuntimeError("boom"))
    consumer = StreamConsumer(mock_redis, config)

    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return [(b"stream:a", [(b"1-0", {b"k": b"v"})])]
        consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect
    await consumer.consume(handler)

    mock_redis.xack.assert_not_called()


async def test_stop_event_halts_loop(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """Calling stop() before consume causes immediate exit."""
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)
    consumer.stop()
    await consumer.consume(handler)
    handler.assert_not_called()


async def test_bootstrap_called(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """bootstrap_groups is called at the start of consume."""
    consumer = StreamConsumer(mock_redis, config)
    consumer.stop()
    await consumer.consume(AsyncMock())
    mock_redis.xgroup_create.assert_called_once()


async def test_xreadgroup_error_continues(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """XREADGROUP failure doesn't crash the loop — it logs and retries."""
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)

    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise ConnectionError("disconnected")
        consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect

    with patch("aethon.stream_consumer.consumer.asyncio.sleep", new_callable=AsyncMock):
        await consumer.consume(handler)

    assert call_count == 2
    handler.assert_not_called()


async def test_periodic_reclaim(mock_redis: AsyncMock) -> None:
    """Reclaim fires when reclaim_interval_s elapses."""
    config = ConsumerConfig(
        group_name="test-group",
        consumer_name="test-consumer",
        streams=["stream:a"],
        block_ms=100,
        reclaim_interval_s=0.001,
        reclaim_min_idle_ms=60000,
        reclaim_count=100,
    )
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)

    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        await asyncio.sleep(0.002)
        if call_count >= 2:
            consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect
    # xautoclaim returns one reclaimed entry.
    mock_redis.xautoclaim.return_value = (b"0-0", [(b"99-0", {b"r": b"1"})], [])

    await consumer.consume(handler)

    # Reclaim should have dispatched the entry through handler.
    assert mock_redis.xautoclaim.called


async def test_multiple_streams_dispatched(mock_redis: AsyncMock) -> None:
    """Entries from multiple streams in one XREADGROUP are all dispatched."""
    config = ConsumerConfig(
        group_name="g",
        consumer_name="c",
        streams=["stream:a", "stream:b"],
        block_ms=100,
        reclaim_interval_s=1000.0,
    )
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)

    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return [
                (b"stream:a", [(b"1-0", {b"k": b"a"})]),
                (b"stream:b", [(b"2-0", {b"k": b"b"})]),
            ]
        consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect
    await consumer.consume(handler)

    assert handler.call_count == 2
    entries = [call.args[0] for call in handler.call_args_list]
    assert entries[0].stream == "stream:a"
    assert entries[1].stream == "stream:b"


async def test_none_result_does_not_crash(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """XREADGROUP returning None (timeout) is handled gracefully."""
    handler = AsyncMock()
    consumer = StreamConsumer(mock_redis, config)

    call_count = 0

    async def xreadgroup_side_effect(**kwargs: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count >= 2:
            consumer.stop()
        return None

    mock_redis.xreadgroup.side_effect = xreadgroup_side_effect
    await consumer.consume(handler)
    handler.assert_not_called()
