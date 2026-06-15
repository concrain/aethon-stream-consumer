"""Tests for pel_reclaim — XAUTOCLAIM mock, per-stream error isolation."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from aethon.stream_consumer import ConsumerConfig, pel_reclaim


@pytest.fixture
def mock_redis() -> AsyncMock:
    return AsyncMock()


@pytest.fixture
def config() -> ConsumerConfig:
    return ConsumerConfig(
        group_name="test-group",
        consumer_name="test-consumer",
        streams=["stream:a", "stream:b"],
        reclaim_min_idle_ms=60000,
        reclaim_count=100,
    )


async def test_reclaims_entries(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """Entries from XAUTOCLAIM are returned as StreamEntry objects."""
    mock_redis.xautoclaim.side_effect = [
        # stream:a — 2 entries
        (b"0-0", [(b"1-0", {b"key": b"val1"}), (b"2-0", {b"key": b"val2"})], []),
        # stream:b — 1 entry
        (b"0-0", [(b"3-0", {b"key": b"val3"})], []),
    ]
    result = await pel_reclaim(mock_redis, config)
    assert len(result) == 3
    assert result[0].stream == "stream:a"
    assert result[0].entry_id == "1-0"
    assert result[0].data == {"key": "val1"}
    assert result[1].entry_id == "2-0"
    assert result[2].stream == "stream:b"
    assert result[2].entry_id == "3-0"


async def test_empty_pel(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    mock_redis.xautoclaim.return_value = (b"0-0", [], [])
    result = await pel_reclaim(mock_redis, config)
    assert result == []


async def test_per_stream_error_isolation(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """If stream:a fails, stream:b is still processed."""
    mock_redis.xautoclaim.side_effect = [
        RuntimeError("connection error"),
        (b"0-0", [(b"5-0", {b"k": b"v"})], []),
    ]
    result = await pel_reclaim(mock_redis, config)
    assert len(result) == 1
    assert result[0].stream == "stream:b"
    assert result[0].entry_id == "5-0"


async def test_xautoclaim_called_with_correct_args(
    mock_redis: AsyncMock, config: ConsumerConfig
) -> None:
    mock_redis.xautoclaim.return_value = (b"0-0", [], [])
    await pel_reclaim(mock_redis, config)
    calls = mock_redis.xautoclaim.call_args_list
    assert calls[0].kwargs == {
        "name": "stream:a",
        "groupname": "test-group",
        "consumername": "test-consumer",
        "min_idle_time": 60000,
        "start_id": "0-0",
        "count": 100,
    }


async def test_str_entry_ids(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """Entry IDs that are already str (decode_responses=True) are handled."""
    mock_redis.xautoclaim.side_effect = [
        ("0-0", [("1-0", {"key": "val"})], []),
        ("0-0", [], []),
    ]
    result = await pel_reclaim(mock_redis, config)
    assert len(result) == 1
    assert result[0].entry_id == "1-0"
    assert result[0].data == {"key": "val"}
