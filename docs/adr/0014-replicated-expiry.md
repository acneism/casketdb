# 14. Replicating expiry as deletes from the leader

Status: accepted, 2026-12-26. Replaces the rule for physical expiry in [ADR 5](0005-raft-effect-replication.md).

## Context

A large hash has a record for the key and a record per field, tied by a generation ([ADR 11](0011-collection-members.md)). The leader accepts PERSIST just before the hash expires. It replicates the key record with the same generation and no deadline, not another copy of every field.

A follower can restart after the old deadline with that entry still to replay. If it discards the hash on load, applying PERSIST brings back the key but not its fields. The same loss is possible during merge or snapshot restore. Even perfectly synchronized clocks do not prevent it: nodes apply the same entry at different times.

## Decision

Keep visibility separate from physical expiry. A client transaction uses the node's clock and treats a key at or past its deadline as missing. In a cluster, load, merge, replay and snapshot restore keep the key and its members regardless of that clock.

Only the leader, once ready to accept writes, proposes expiry. It finds candidates in the active expiry cycle, rechecks the deadlines under the key locks and skips keys with a pending proposal in its term. It proposes ordinary key deletes through the same path as other writes. Every node applies them in log order. Without Raft, expiry stays local.

## Consequences

- A delayed PERSIST or TTL extension preserves the members. Expiring a collection needs one key delete, not a tombstone per member.
- Nodes can disagree about visibility near a deadline. A read barrier orders writes, not clocks.
- Expiry adds Raft traffic. Until a delete is applied, an expired key can still occupy memory and be copied by merge. Without a majority, reads can hide keys but expiry cannot commit.
- No new entry kind is needed. Older nodes can still discard members on their own, so wire compatibility is not enough for a [rolling upgrade](../replication.md#upgrades).
