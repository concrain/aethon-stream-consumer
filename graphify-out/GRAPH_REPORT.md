# Graph Report - stream-consumer  (2026-06-15)

## Corpus Check
- 18 files · ~3,539 words
- Verdict: corpus is large enough that graph structure adds value.

## Summary
- 149 nodes · 197 edges · 14 communities (13 shown, 1 thin omitted)
- Extraction: 78% EXTRACTED · 22% INFERRED · 0% AMBIGUOUS · INFERRED: 43 edges (avg confidence: 0.78)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `34d527e3`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- [[_COMMUNITY_Community 0|Community 0]]
- [[_COMMUNITY_Community 1|Community 1]]
- [[_COMMUNITY_Community 2|Community 2]]
- [[_COMMUNITY_Community 3|Community 3]]
- [[_COMMUNITY_Community 4|Community 4]]
- [[_COMMUNITY_Community 5|Community 5]]
- [[_COMMUNITY_Community 6|Community 6]]
- [[_COMMUNITY_Community 7|Community 7]]
- [[_COMMUNITY_Community 8|Community 8]]
- [[_COMMUNITY_Community 9|Community 9]]
- [[_COMMUNITY_Community 10|Community 10]]
- [[_COMMUNITY_Community 11|Community 11]]
- [[_COMMUNITY_Community 13|Community 13]]

## God Nodes (most connected - your core abstractions)
1. `ConsumerConfig` - 21 edges
2. `StreamConsumer` - 19 edges
3. `pel_reclaim()` - 10 edges
4. `TestValidation` - 9 edges
5. `decode_entry()` - 9 edges
6. `TestFromEnv` - 8 edges
7. `bootstrap_groups()` - 7 edges
8. `aethon-stream-consumer` - 7 edges
9. `StreamEntry` - 5 edges
10. `EntryHandler` - 5 edges

## Surprising Connections (you probably didn't know these)
- `config()` --calls--> `ConsumerConfig`  [INFERRED]
  tests/test_reclaim.py → src/aethon/stream_consumer/config.py
- `config()` --calls--> `ConsumerConfig`  [INFERRED]
  tests/test_bootstrap.py → src/aethon/stream_consumer/config.py
- `config()` --calls--> `ConsumerConfig`  [INFERRED]
  tests/test_consumer.py → src/aethon/stream_consumer/config.py
- `config()` --calls--> `ConsumerConfig`  [INFERRED]
  tests/conftest.py → src/aethon/stream_consumer/config.py
- `test_empty_pel()` --calls--> `pel_reclaim()`  [INFERRED]
  tests/test_reclaim.py → src/aethon/stream_consumer/reclaim.py

## Communities (14 total, 1 thin omitted)

### Community 0 - "Community 0"
Cohesion: 0.1
Nodes (23): Async Redis Streams consumer with ACK lifecycle and periodic PEL reclaim.      U, Signal the consume loop to stop after the current batch., StreamConsumer, config(), Tests for StreamConsumer — handler dispatch, ACK, stop event, periodic reclaim., Calling stop() before consume causes immediate exit., bootstrap_groups is called at the start of consume., XREADGROUP failure doesn't crash the loop — it logs and retries. (+15 more)

### Community 1 - "Community 1"
Cohesion: 0.11
Nodes (6): ConsumerConfig, Configuration for a Redis Streams consumer.      Attributes:         group_name:, Tests for ConsumerConfig construction, defaults, from_env, and validation., TestConstruction, TestFromEnv, TestValidation

### Community 2 - "Community 2"
Cohesion: 0.16
Nodes (10): Protocol, Idempotent consumer group creation for Redis Streams., Consumer configuration — frozen dataclass with env-based factory., StreamConsumer — XREADGROUP consume loop with ACK lifecycle and periodic PEL rec, Decode raw Redis stream data from bytes to str., aethon-stream-consumer: Generic Redis Streams transport infrastructure.      fro, PEL reclaim via XAUTOCLAIM with per-stream error isolation., EntryHandler (+2 more)

### Community 3 - "Community 3"
Cohesion: 0.19
Nodes (12): pel_reclaim(), Reclaim idle entries from the Pending Entries List via XAUTOCLAIM.      Iterates, config(), Tests for pel_reclaim — XAUTOCLAIM mock, per-stream error isolation., Entries from XAUTOCLAIM are returned as StreamEntry objects., If stream:a fails, stream:b is still processed., Entry IDs that are already str (decode_responses=True) are handled., test_empty_pel() (+4 more)

### Community 4 - "Community 4"
Cohesion: 0.21
Nodes (10): bootstrap_groups(), Create consumer groups for all configured streams.      Issues ``XGROUP CREATE``, config(), Tests for bootstrap_groups — group creation and BUSYGROUP handling., BUSYGROUP error is swallowed — group already exists., First stream gets BUSYGROUP, second succeeds., test_busygroup_on_some_streams(), test_busygroup_swallowed() (+2 more)

### Community 5 - "Community 5"
Cohesion: 0.2
Nodes (9): aethon-stream-consumer, code:python (from aethon.stream_consumer import StreamConsumer, ConsumerC), code:mermaid (graph TD), Configuration, Error handling, How do I use it?, How does it work?, Public API (+1 more)

### Community 6 - "Community 6"
Cohesion: 0.33
Nodes (8): decode_entry(), Convert a raw Redis stream field-value dict to str keys and values.      Redis r, Tests for decode_entry — bytes/str input, mixed dicts, empty., test_bytes_keys_and_values(), test_empty_dict(), test_mixed_bytes_and_str(), test_returns_new_dict(), test_str_keys_and_values()

### Community 7 - "Community 7"
Cohesion: 0.29
Nodes (5): Dispatch a batch of XREADGROUP results through the handler., Call the handler and ACK on success.  On failure, leave in PEL., Run the XREADGROUP consume loop.          On each iteration:         1. Read a b, A single decoded entry from a Redis Stream.      Attributes:         stream: The, StreamEntry

### Community 8 - "Community 8"
Cohesion: 0.29
Nodes (5): Integration test — requires a live Redis instance.  Run with: pytest tests/test_, XADD → XREADGROUP → ACK roundtrip with a real Redis instance., Consumer group creation on a fresh stream., test_cold_start_bootstrap(), test_produce_consume_roundtrip()

### Community 9 - "Community 9"
Cohesion: 0.29
Nodes (5): Integration test for PEL reclaim — requires a live Redis instance.  Run with: py, Entries idle past min_idle_ms are reclaimed by XAUTOCLAIM., XAUTOCLAIM on an empty PEL returns nothing., test_reclaim_empty_pel(), test_reclaim_idle_entries()

### Community 10 - "Community 10"
Cohesion: 0.5
Nodes (3): config(), Shared fixtures for aethon-stream-consumer tests., A minimal valid ConsumerConfig for testing.

### Community 11 - "Community 11"
Cohesion: 0.5
Nodes (3): [0.1.0] — 2026-06-15, Added, Changelog

## Knowledge Gaps
- **53 isolated node(s):** `Shared fixtures for aethon-stream-consumer tests.`, `A minimal valid ConsumerConfig for testing.`, `Tests for pel_reclaim — XAUTOCLAIM mock, per-stream error isolation.`, `Entries from XAUTOCLAIM are returned as StreamEntry objects.`, `If stream:a fails, stream:b is still processed.` (+48 more)
  These have ≤1 connection - possible missing edges or undocumented components.
- **1 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `ConsumerConfig` connect `Community 1` to `Community 0`, `Community 2`, `Community 3`, `Community 4`, `Community 10`?**
  _High betweenness centrality (0.308) - this node is a cross-community bridge._
- **Why does `StreamConsumer` connect `Community 0` to `Community 1`, `Community 2`, `Community 7`?**
  _High betweenness centrality (0.295) - this node is a cross-community bridge._
- **Why does `decode_entry()` connect `Community 6` to `Community 2`, `Community 3`, `Community 7`?**
  _High betweenness centrality (0.085) - this node is a cross-community bridge._
- **Are the 18 inferred relationships involving `ConsumerConfig` (e.g. with `StreamConsumer` and `config()`) actually correct?**
  _`ConsumerConfig` has 18 INFERRED edges - model-reasoned connections that need verification._
- **Are the 12 inferred relationships involving `StreamConsumer` (e.g. with `StreamEntry` and `ConsumerConfig`) actually correct?**
  _`StreamConsumer` has 12 INFERRED edges - model-reasoned connections that need verification._
- **Are the 5 inferred relationships involving `pel_reclaim()` (e.g. with `test_reclaims_entries()` and `test_empty_pel()`) actually correct?**
  _`pel_reclaim()` has 5 INFERRED edges - model-reasoned connections that need verification._
- **Are the 5 inferred relationships involving `decode_entry()` (e.g. with `test_bytes_keys_and_values()` and `test_str_keys_and_values()`) actually correct?**
  _`decode_entry()` has 5 INFERRED edges - model-reasoned connections that need verification._