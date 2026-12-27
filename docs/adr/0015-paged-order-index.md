# 15. A paged order index for collection members

Status: accepted, 2026-12-27. Replaces the skiplist implementation in [ADR 12](0012-ordered-members.md), not the ordering or the file format.

## Context

The member map answers lookups by name. For ranks and ranges the engine also needs to find a member by value, count everything below a bound and walk in either direction. Each score change in a large sorted set searched a pointer-linked skiplist twice. In a Linux CPU profile of two million pipelined `ZADD` commands, the predecessor search alone accounted for about 31% of sampled CPU time. Most samples in that loop were at the comparison with the next node's prefix.

## Decision

Use a counted B+ tree in memory. A leaf holds sorted slots, each with an eight-byte, zero-padded big-endian prefix and a pointer to the same member node as the map. Equal prefixes are resolved by comparing the complete values as bytes, then the member names. Stream values are omitted: only the IDs order the entries. Each internal slot holds the maximum key of its child; a parallel array holds the child pointers and subtree sizes. A search by value descends through the first maximum at or above the bound. A search by rank skips whole subtrees by size.

A page splits at 30 slots into two pages of 15. After a deletion a non-root page with fewer than 10 slots merges with a sibling if together they have at most 25 slots, or borrows a slot otherwise. The gap prevents a removal followed by reinsertion from repeatedly merging and splitting the same pages. A root with one child collapses. The leaves are linked in both directions; the index keeps the first and last leaf. Changes are made under the existing shard lock. A score change reuses the member node but replaces its value with an independent copy, so an earlier reply can still read the previous bytes after the lock is released.

A transaction overlays the final changes per member, including proposals of the current term. It sorts the old nodes to exclude and the new values to include separately. The rank of addition `i` is `i` plus the number of unchanged stored nodes below it. These ranks increase, so an interior seek binary-searches the additions. To translate a visible stored rank into a physical one, the view lazily caches the stored rank of each excluded node minus the number of earlier exclusions. Walking from either end needs no rank cache.

## Consequences

- For `n` stored members, insertion, removal, rank and count take O(log n) with fixed page width. A range takes O(log n + r) for `r` results without an overlay. Starting at either end takes O(1).
- For `k` changes affecting this collection, sorting the overlay takes O(k log k) time and O(k) space. Counting then takes O(log n + log k). The first interior seek can also require O(k log n) to build the exclusion ranks; searching additions costs O(log k × (log n + log k)). A walk may skip up to `k` excluded nodes. Gathering changes from a transaction or proposal map is separate from these costs.
- Pages trade bounded array moves and spare capacity for fewer dependent pointer loads. Splits and merges have to maintain both subtree sizes and links. Model tests check order, ranks, ties and both directions, and a lifecycle test checks separators, occupancy and leaf links through a full drain and reuse.
- The tree is rebuilt from member records on open. No tree pages are serialized. Existing log records, checksums, snapshot data and the Redis-compatible `OBJECT ENCODING` answers `skiplist` and `stream` do not change.
