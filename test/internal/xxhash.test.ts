import { describe, expect, it } from "vitest";
import { GOLDEN_RATIO, hash32 } from "../../src/internal/xxhash";

describe("hash32", () => {
    it("never changes the hash of a key", () => {
        // `StaticShardedDO` and `ShardedReducerDO` select shards with these values, and earlier releases stored data
        // with them (computed with the pure JS `js-xxhash` package). A change moves keys away from their data.
        const pinned: Array<[string, number]> = [
            ["", 917998311],
            ["test", 2848015416],
            ["hello-key", 19224802],
            ["test-02-hashed-differently", 4049537902],
            ["key-0", 360824288],
            ["key-99", 2130062150],
            ["campaign:42", 3850138463],
            ["λάμπρος", 777724318],
            ["😀🚀", 3566604557],
            // Exactly one 16-byte stripe, several stripes with a tail, and multi-byte characters across stripes.
            ["0123456789abcdef", 1927871225],
            ["the-quick-brown-fox-jumps-over-the-lazy-dog", 2587341546],
            ["é".repeat(100), 3205291771],
        ];
        expect(GOLDEN_RATIO).toBe(0x9e3779b1);
        for (const [key, expected] of pinned) {
            expect(hash32(key), key).toBe(expected);
        }
    });

    it("supports a custom seed", () => {
        expect(hash32("0123456789abcdef", 0)).toBe(3267648361);
        expect(hash32("the-quick-brown-fox-jumps-over-the-lazy-dog", 0)).toBe(1265662042);
        expect(hash32("é".repeat(100), 0)).toBe(4136643595);
    });

    it("hashes keys longer than the internal buffer", () => {
        expect(hash32("x".repeat(10_000))).toBe(625459832);
        // A shorter key after the buffer grew must not read stale bytes.
        expect(hash32("test")).toBe(2848015416);
    });
});
