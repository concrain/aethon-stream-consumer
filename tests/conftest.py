"""Shared fixtures for aethon-stream-consumer tests."""

import pytest

from aethon.stream_consumer import ConsumerConfig


@pytest.fixture
def config() -> ConsumerConfig:
    """A minimal valid ConsumerConfig for testing."""
    return ConsumerConfig(
        group_name="test-group",
        consumer_name="test-consumer",
        streams=["stream:a", "stream:b"],
    )
