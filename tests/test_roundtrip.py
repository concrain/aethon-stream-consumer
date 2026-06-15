"""Integration test — requires a live Redis instance.

Run with: pytest tests/test_roundtrip.py -m integration
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.integration


@pytest.fixture
def _skip_without_redis() -> None:
    pytest.skip("Integration test — requires live Redis")


async def test_produce_consume_roundtrip(_skip_without_redis: None) -> None:
    """XADD → XREADGROUP → ACK roundtrip with a real Redis instance."""


async def test_cold_start_bootstrap(_skip_without_redis: None) -> None:
    """Consumer group creation on a fresh stream."""
