import { xxHash32 } from "js-xxhash";

// This module is internal. `StaticShardedDO` and `ShardedReducerDOPeer` share it, and the package does not export it.

// Golden Ratio constant used for better hash scattering
// See https://softwareengineering.stackexchange.com/a/402543
const GOLDEN_RATIO = 0x9e3779b1;

/**
 * Returns the shard of a key, from 0 to `numShards - 1`.
 *
 * WARNING: Never change it. The stored data of every key is in the shard that this function gives.
 */
export function shardForKey(key: string, numShards: number): number {
    return xxHash32(key, GOLDEN_RATIO) % numShards;
}
