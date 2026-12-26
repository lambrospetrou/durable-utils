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

const FAN_IN = 16;

/**
 * Returns the ingest shard that merges the deltas of this one, or `undefined` when the shard sends to the roots.
 *
 * It removes the first digit of the shard number in base 16: 0x2a5 -> 0xa5 -> 0x5 -> root. So the parent is always a
 * smaller number, and it depends on nothing else. A group of any size has a tree, and a change of the size moves nothing.
 *
 * | Shards | Hops to a root | Senders to a root | Senders to one shard |
 * | ------ | -------------- | ----------------- | -------------------- |
 * | 16     | 1              | 16                | 0                    |
 * | 256    | 2              | 16                | 15                   |
 * | 1,024  | 3              | 16                | 18                   |
 */
export function parentShard(shard: number): number | undefined {
    if (shard < FAN_IN) {
        return undefined;
    }
    let size = FAN_IN;
    while (size * FAN_IN <= shard) {
        size *= FAN_IN;
    }
    return shard % size;
}
