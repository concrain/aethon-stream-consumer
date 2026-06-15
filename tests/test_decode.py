"""Tests for decode_entry — bytes/str input, mixed dicts, empty."""

from __future__ import annotations

from aethon.stream_consumer import decode_entry


def test_bytes_keys_and_values() -> None:
    raw = {b"field1": b"value1", b"field2": b"value2"}
    result = decode_entry(raw)
    assert result == {"field1": "value1", "field2": "value2"}


def test_str_keys_and_values() -> None:
    raw = {"field1": "value1", "field2": "value2"}
    result = decode_entry(raw)
    assert result == {"field1": "value1", "field2": "value2"}


def test_mixed_bytes_and_str() -> None:
    raw = {b"byte_key": "str_value", "str_key": b"byte_value"}
    result = decode_entry(raw)
    assert result == {"byte_key": "str_value", "str_key": "byte_value"}


def test_empty_dict() -> None:
    result = decode_entry({})
    assert result == {}


def test_returns_new_dict() -> None:
    raw = {"a": "b"}
    result = decode_entry(raw)
    assert result is not raw
    assert result == {"a": "b"}
