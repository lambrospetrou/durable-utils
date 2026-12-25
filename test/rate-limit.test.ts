import { describe, expect, it } from "vitest";
import * as sharding from "../src/do-sharding";
import * as deprecated from "../src/elastic-sharded-do";
import * as rateLimit from "../src/rate-limit";

describe("The entries of the package", () => {
    it("should export the new API without the deprecated names of version 0.3.9", () => {
        expect(Object.keys(rateLimit).sort()).toEqual(["RateLimiter", "WorkBudget"]);
        expect(Object.keys(sharding).sort()).toEqual(["ElasticShardedDO", "FixedShardedDO", "StaticShardedDO"]);
    });

    it("should keep the names of version 0.3.9 in the old entry", () => {
        const names = ["ElasticOverloadedError", "ElasticRefusal", "ElasticShard", "ElasticShardedDO"];
        expect(Object.keys(deprecated).sort()).toEqual(names);
    });
});
