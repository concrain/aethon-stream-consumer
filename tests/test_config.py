"""Tests for ConsumerConfig construction, defaults, from_env, and validation."""

from __future__ import annotations

import pytest

from aethon.stream_consumer import ConsumerConfig


class TestConstruction:
    def test_defaults(self) -> None:
        cfg = ConsumerConfig(
            group_name="g", consumer_name="c", streams=["s"]
        )
        assert cfg.group_name == "g"
        assert cfg.consumer_name == "c"
        assert cfg.streams == ["s"]
        assert cfg.block_ms == 5000
        assert cfg.count == 10
        assert cfg.reclaim_interval_s == 30.0
        assert cfg.reclaim_min_idle_ms == 60000
        assert cfg.reclaim_count == 100

    def test_custom_values(self) -> None:
        cfg = ConsumerConfig(
            group_name="g",
            consumer_name="c",
            streams=["x"],
            block_ms=1000,
            count=5,
            reclaim_interval_s=10.0,
            reclaim_min_idle_ms=30000,
            reclaim_count=50,
        )
        assert cfg.block_ms == 1000
        assert cfg.count == 5
        assert cfg.reclaim_interval_s == 10.0
        assert cfg.reclaim_min_idle_ms == 30000
        assert cfg.reclaim_count == 50

    def test_frozen(self) -> None:
        cfg = ConsumerConfig(
            group_name="g", consumer_name="c", streams=["s"]
        )
        with pytest.raises(AttributeError):
            cfg.group_name = "other"  # type: ignore[misc]


class TestValidation:
    def test_empty_group_name(self) -> None:
        with pytest.raises(ValueError, match="group_name must not be empty"):
            ConsumerConfig(group_name="", consumer_name="c", streams=["s"])

    def test_empty_consumer_name(self) -> None:
        with pytest.raises(ValueError, match="consumer_name must not be empty"):
            ConsumerConfig(group_name="g", consumer_name="", streams=["s"])

    def test_empty_streams(self) -> None:
        with pytest.raises(ValueError, match="streams must contain at least one"):
            ConsumerConfig(group_name="g", consumer_name="c", streams=[])

    def test_negative_block_ms(self) -> None:
        with pytest.raises(ValueError, match="block_ms must be non-negative"):
            ConsumerConfig(group_name="g", consumer_name="c", streams=["s"], block_ms=-1)

    def test_zero_count(self) -> None:
        with pytest.raises(ValueError, match="count must be at least 1"):
            ConsumerConfig(group_name="g", consumer_name="c", streams=["s"], count=0)

    def test_zero_reclaim_interval(self) -> None:
        with pytest.raises(ValueError, match="reclaim_interval_s must be positive"):
            ConsumerConfig(
                group_name="g", consumer_name="c", streams=["s"], reclaim_interval_s=0
            )

    def test_negative_reclaim_min_idle(self) -> None:
        with pytest.raises(ValueError, match="reclaim_min_idle_ms must be non-negative"):
            ConsumerConfig(
                group_name="g", consumer_name="c", streams=["s"], reclaim_min_idle_ms=-1
            )

    def test_zero_reclaim_count(self) -> None:
        with pytest.raises(ValueError, match="reclaim_count must be at least 1"):
            ConsumerConfig(
                group_name="g", consumer_name="c", streams=["s"], reclaim_count=0
            )


class TestFromEnv:
    def test_required_vars(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("STREAM_CONSUMER_GROUP", "grp")
        monkeypatch.setenv("STREAM_CONSUMER_NAME", "wrk")
        monkeypatch.setenv("STREAM_CONSUMER_STREAMS", "stream:a,stream:b")
        cfg = ConsumerConfig.from_env()
        assert cfg.group_name == "grp"
        assert cfg.consumer_name == "wrk"
        assert cfg.streams == ["stream:a", "stream:b"]

    def test_optional_overrides(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("STREAM_CONSUMER_GROUP", "grp")
        monkeypatch.setenv("STREAM_CONSUMER_NAME", "wrk")
        monkeypatch.setenv("STREAM_CONSUMER_STREAMS", "s")
        monkeypatch.setenv("STREAM_CONSUMER_BLOCK_MS", "2000")
        monkeypatch.setenv("STREAM_CONSUMER_COUNT", "20")
        monkeypatch.setenv("STREAM_CONSUMER_RECLAIM_INTERVAL_S", "15.5")
        monkeypatch.setenv("STREAM_CONSUMER_RECLAIM_MIN_IDLE_MS", "45000")
        monkeypatch.setenv("STREAM_CONSUMER_RECLAIM_COUNT", "200")
        cfg = ConsumerConfig.from_env()
        assert cfg.block_ms == 2000
        assert cfg.count == 20
        assert cfg.reclaim_interval_s == 15.5
        assert cfg.reclaim_min_idle_ms == 45000
        assert cfg.reclaim_count == 200

    def test_missing_group(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("STREAM_CONSUMER_GROUP", raising=False)
        monkeypatch.setenv("STREAM_CONSUMER_NAME", "wrk")
        monkeypatch.setenv("STREAM_CONSUMER_STREAMS", "s")
        with pytest.raises(ValueError, match="STREAM_CONSUMER_GROUP"):
            ConsumerConfig.from_env()

    def test_missing_name(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("STREAM_CONSUMER_GROUP", "grp")
        monkeypatch.delenv("STREAM_CONSUMER_NAME", raising=False)
        monkeypatch.setenv("STREAM_CONSUMER_STREAMS", "s")
        with pytest.raises(ValueError, match="STREAM_CONSUMER_NAME"):
            ConsumerConfig.from_env()

    def test_missing_streams(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("STREAM_CONSUMER_GROUP", "grp")
        monkeypatch.setenv("STREAM_CONSUMER_NAME", "wrk")
        monkeypatch.delenv("STREAM_CONSUMER_STREAMS", raising=False)
        with pytest.raises(ValueError, match="STREAM_CONSUMER_STREAMS"):
            ConsumerConfig.from_env()

    def test_whitespace_streams(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("STREAM_CONSUMER_GROUP", "grp")
        monkeypatch.setenv("STREAM_CONSUMER_NAME", "wrk")
        monkeypatch.setenv("STREAM_CONSUMER_STREAMS", " stream:a , stream:b ")
        cfg = ConsumerConfig.from_env()
        assert cfg.streams == ["stream:a", "stream:b"]

    def test_empty_streams_after_strip(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("STREAM_CONSUMER_GROUP", "grp")
        monkeypatch.setenv("STREAM_CONSUMER_NAME", "wrk")
        monkeypatch.setenv("STREAM_CONSUMER_STREAMS", " , , ")
        with pytest.raises(ValueError, match="STREAM_CONSUMER_STREAMS must contain"):
            ConsumerConfig.from_env()
