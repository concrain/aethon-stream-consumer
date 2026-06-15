# Changelog

## [0.1.0] — 2026-06-15

### Added
- `StreamConsumer` — XREADGROUP consume loop with ACK lifecycle and periodic PEL reclaim
- `ConsumerConfig` — frozen dataclass with `from_env()` classmethod
- `StreamEntry` — frozen dataclass for decoded stream entries
- `EntryHandler` — protocol for async entry handlers
- `bootstrap_groups()` — idempotent consumer group creation
- `pel_reclaim()` — XAUTOCLAIM with per-stream error isolation
- `decode_entry()` — bytes-to-str conversion for raw Redis data
