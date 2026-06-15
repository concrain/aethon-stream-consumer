"""Core types for Redis Streams transport."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class StreamEntry:
    """A single decoded entry from a Redis Stream.

    Attributes:
        stream: The stream key this entry was read from.
        entry_id: The Redis stream entry ID (e.g. "1234567890-0").
        data: The decoded field-value dict (str keys and values).
    """

    stream: str
    entry_id: str
    data: dict[str, str]


@runtime_checkable
class EntryHandler(Protocol):
    """Protocol for async stream entry handlers.

    Implementations process a single StreamEntry.  If the handler raises,
    the entry is NOT acknowledged and remains in the PEL for reclaim.
    """

    async def __call__(self, entry: StreamEntry) -> None: ...
