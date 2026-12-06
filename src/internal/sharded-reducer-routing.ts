// Routing logic of `ShardedReducerDOPeer` (see `../do-reducer.ts`).
// This module is internal: `../do-reducer.ts` imports it and the build bundles it, but no public entry point
// exports it. It is a separate module only so that the tests can verify the routing invariants directly.

import type { ShardId } from "../do-sharding";
import type { ShardedReducerDORole } from "../do-reducer";

/**
 * @internal
 * Destination of the next hop, returned by `computeShardedReducerNextHop()`.
 */
export interface ShardedReducerDONextHop {
    role: ShardedReducerDORole;
    shardId: ShardId;
}

/**
 * @internal
 * Returns the next hop for the deltas of root `rootShardId` that are pending in ingest Durable Object `shardId`.
 *
 * All roots use the same static tree over the ingest Durable Objects. Entries for different roots can therefore
 * share one RPC whenever their paths overlap, and superimposing the trees of all roots does not increase the
 * number of senders of any ingest Durable Object.
 *
 * Positions `0 .. fanIn - 1` send directly to their root. The other positions are arranged in layers. Layer 0 has
 * `fanIn` positions, layer 1 has `fanIn^2` positions, layer 2 has `fanIn^3` positions, and so on. The children of
 * a parent are spread through its child layer with a stride instead of in one contiguous block. As a result, a
 * partially filled child layer is spread over all its parents, while every parent still has at most `fanIn`
 * children.
 *
 * The parent position is always smaller than the child position, so a delta never loops. If
 * `N <= fanIn + fanIn^2 + ... + fanIn^H`, each delta reaches its root in at most `H` hops
 * (for example, `N = 100` and `fanIn = 10` need at most 2 hops).
 */
export function computeShardedReducerNextHop(
    shardId: ShardId,
    rootShardId: ShardId,
    fanIn: number,
): ShardedReducerDONextHop {
    if (shardId < fanIn) {
        return { role: "root", shardId: rootShardId };
    }

    let levelStart = 0;
    let levelSize = fanIn;
    while (shardId >= levelStart + levelSize) {
        levelStart += levelSize;
        levelSize *= fanIn;
    }

    // `levelSize` is the size of the layer that contains `shardId`. The parent layer is `fanIn` times smaller.
    const parentCount = levelSize / fanIn;
    const parentLevelStart = levelStart - parentCount;
    const positionInLevel = shardId - levelStart;
    return {
        role: "ingest",
        shardId: parentLevelStart + (positionInLevel % parentCount),
    };
}
