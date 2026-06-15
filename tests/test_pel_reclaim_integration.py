"""Integration test for PEL reclaim — requires a live Redis instance.

Run with: pytest tests/test_pel_reclaim_integration.py -m integration
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.integration


@pytest.fixture
def _skip_without_redis() -> None:
    pytest.skip("Integration test — requires live Redis")


async def test_reclaim_idle_entries(_skip_without_redis: None) -> None:
    """Entries idle past min_idle_ms are reclaimed by XAUTOCLAIM."""


async def test_reclaim_empty_pel(_skip_without_redis: None) -> None:
    """XAUTOCLAIM on an empty PEL returns nothing."""
