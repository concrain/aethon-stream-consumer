"""Tests for bootstrap_groups — group creation and BUSYGROUP handling."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from aethon.stream_consumer import ConsumerConfig, bootstrap_groups


@pytest.fixture
def mock_redis() -> AsyncMock:
    return AsyncMock()


@pytest.fixture
def config() -> ConsumerConfig:
    return ConsumerConfig(
        group_name="test-group",
        consumer_name="test-consumer",
        streams=["stream:a", "stream:b"],
    )


async def test_creates_groups_for_all_streams(
    mock_redis: AsyncMock, config: ConsumerConfig
) -> None:
    await bootstrap_groups(mock_redis, config)
    assert mock_redis.xgroup_create.call_count == 2
    calls = mock_redis.xgroup_create.call_args_list
    assert calls[0].kwargs == {
        "name": "stream:a",
        "groupname": "test-group",
        "id": "0",
        "mkstream": True,
    }
    assert calls[1].kwargs == {
        "name": "stream:b",
        "groupname": "test-group",
        "id": "0",
        "mkstream": True,
    }


async def test_busygroup_swallowed(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """BUSYGROUP error is swallowed — group already exists."""
    mock_redis.xgroup_create.side_effect = Exception("BUSYGROUP Consumer Group name already exists")
    # Should not raise.
    await bootstrap_groups(mock_redis, config)
    assert mock_redis.xgroup_create.call_count == 2


async def test_other_errors_propagate(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    mock_redis.xgroup_create.side_effect = RuntimeError("connection lost")
    with pytest.raises(RuntimeError, match="connection lost"):
        await bootstrap_groups(mock_redis, config)


async def test_busygroup_on_some_streams(mock_redis: AsyncMock, config: ConsumerConfig) -> None:
    """First stream gets BUSYGROUP, second succeeds."""
    mock_redis.xgroup_create.side_effect = [
        Exception("BUSYGROUP Consumer Group name already exists"),
        None,
    ]
    await bootstrap_groups(mock_redis, config)
    assert mock_redis.xgroup_create.call_count == 2
