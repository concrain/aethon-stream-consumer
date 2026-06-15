"""Decode raw Redis stream data from bytes to str."""

from __future__ import annotations


def decode_entry(raw_data: dict[str | bytes, str | bytes]) -> dict[str, str]:
    """Convert a raw Redis stream field-value dict to str keys and values.

    Redis returns bytes when ``decode_responses=False`` (the default for
    ``redis-py``).  This function normalises both keys and values to ``str``,
    handling mixed dicts where some fields are already decoded.

    Args:
        raw_data: The raw field-value dict from XREADGROUP / XAUTOCLAIM.

    Returns:
        A new dict with all keys and values as ``str``.
    """
    result: dict[str, str] = {}
    for k, v in raw_data.items():
        key = k.decode("utf-8") if isinstance(k, bytes) else str(k)
        val = v.decode("utf-8") if isinstance(v, bytes) else str(v)
        result[key] = val
    return result
