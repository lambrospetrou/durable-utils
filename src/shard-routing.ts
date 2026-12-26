import { xxHash32 } from "js-xxhash";

// This module is internal, and the package does not export it.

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

/** The levels of the ingest shards: 0 to 15, 16 to 255, 256 to 4,095, and so on. */
const LEVEL_FACTOR = 16;

/**
 * Returns the number of ingest shards in the levels below the level of this one. The shard sends its deltas to one of them.
 * It is 0 for the lowest level, which sends to the roots.
 *
 * It depends only on the shard number. So a group of any size has the levels that it needs, and a change of the size moves
 * nothing. The deltas always go to a lower level, so they need at most 3 hops to a root with up to 4,096 shards.
 */
export function numShardsBelow(shard: number): number {
    let start = 0;
    for (let end = LEVEL_FACTOR; shard >= end; end *= LEVEL_FACTOR) {
        start = end;
    }
    return start;
}
