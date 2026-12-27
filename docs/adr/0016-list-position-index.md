# 16. Indexing list positions in pages

Status: accepted, 2026-12-28. Specializes the in-memory table in [ADR 11](0011-collection-members.md) for large lists.

## Context

Each element of a large list has a separate record. Its member name encodes a position in eight bytes. Pushes and pops mostly touch consecutive positions, but the member map kept a string and an entry with an unused order pointer for each one. A profile of pipelined `LPUSH` pointed to member insertion and garbage collection. See the [paired measurements](../benchmarks.md#list-position-index).

## Decision

Interpret the existing eight bytes as an unsigned big-endian integer. The upper 60 bits select a page in a map; the lower four select a slot. A page holds a 16-bit occupancy mask and 16 locations (file ID, value length, offset), with no pointers in the slots. An occupied slot can have an empty value. An empty page is removed. Only table-encoded lists use this representation. A member of a different length stays in the ordinary map.

The shard lock protects both indexes. Iteration reconstructs member names from occupied slots; list order still comes from the list metadata, not map iteration. Relocation checks the generation, file and offset before replacing a location. A generation change drops the entire table and its live-byte count. The loader resolves cross-log rollbacks before rebuilding pages.

## Consequences

- A full page needs one map entry for 16 positions. A sparse page can cost more than individual entries. A map that grew to at least 4,096 pages is rebuilt when it shrinks to a sixteenth of its peak size.
- A full scan, including a database copy, reconstructs the eight-byte names. A mixed table needs to sample both representations for random selection. Normal list commands address positions directly.
- Records, generation numbers, checksums, snapshots and Raft entries do not change. Negative positions retain their two's-complement encoding. No migration is needed.
