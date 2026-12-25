import { env } from "cloudflare:test";
import { describe, expect, it, vi } from "vitest";
import {
    ElasticOverloadedError,
    ElasticRefusal,
    type ElasticReply,
    ElasticShard,
    ElasticShardedDO,
    type ElasticShardedDOOptions,
} from "../src/elastic-sharded-do";
import { WorkBudget } from "../src/work-budget";

// The API of version 0.3.9.

function makeGroup(options?: Partial<ElasticShardedDOOptions>) {
    return new ElasticShardedDO(env.ElasticDO, {
        shardGroupName: crypto.randomUUID(),
        maxUnitsPerSecondPerShard: 500,
        rateLimit: { binding: { limit: async () => ({ success: true }) }, limit: 50_000 },
        ...options,
    });
}

function throwOverloaded(): never {
    throw Object.assign(new Error("Durable Object is overloaded."), { overloaded: true });
}

describe("ElasticShard", () => {
    it("should reject an invalid maxRps", () => {
        for (const maxRps of [0, -1, 1.5, NaN]) {
            expect(() => new ElasticShard({ maxRps })).toThrowError("Invalid maxRps");
        }
    });

    it("should refuse the requests above maxRps, and an ElasticRefusal", async () => {
        const shard = new ElasticShard({ maxRps: 2, platform: { now: () => 0 } });
        expect(await shard.run(() => "a")).toMatchObject({ ok: true, value: "a" });
        const refused: ElasticReply<string> = await shard.run(async () => {
            throw new ElasticRefusal("queue full");
        });
        // A caller that uses `call()` gets the reason too.
        expect(refused).toEqual({ ok: false, rejectedBy: "handler", reason: "queue full", cost: 1 });
        const handler = vi.fn();
        expect((await shard.run(handler)).ok).toBe(false);
        expect(handler).not.toHaveBeenCalled();
    });

    it("should remove .overloaded from the errors of the handler", async () => {
        const original = Object.assign(new TypeError("busy"), { overloaded: true });
        const shard = new ElasticShard({ maxRps: 2 });
        await expect(shard.run(() => Promise.reject(original))).rejects.toBe(original);
        expect(original).not.toHaveProperty("overloaded");
        await expect(shard.run(() => Promise.reject(undefined))).rejects.toBeUndefined();
    });
});

describe("The deprecated API of ElasticShardedDO", () => {
    it("should return the value of a Durable Object", async () => {
        const group = makeGroup();
        expect(await group.one((stub, shard) => stub.echo(`a${shard}`))).toBe("a0");
        expect(await group.tryOne((stub) => stub.echo("b"))).toEqual({ ok: true, shard: 0, result: "b" });
        await expect(group.one((stub) => stub.fail())).rejects.toThrowError("handler failed");
    });

    it("should work with each combination of the old and the new API", async () => {
        const old = new ElasticShard({ maxRps: 10 });
        const budget = new WorkBudget({ maxUnitsPerSecond: 10 });
        const group = makeGroup();
        expect(await group.one(() => old.run(() => "a"))).toBe("a");
        expect(await group.one(() => budget.run(() => "a"))).toBe("a");
        expect((await group.tryOne(() => budget.run((work) => work.reject()))).ok).toBe(false);
    });

    it("should fail with an ElasticOverloadedError when no shard takes the request", async () => {
        const refused = await makeGroup({ maxShards: 1 }).tryOne(async () => ({ ok: false }));
        expect(refused).toMatchObject({ ok: false, shard: 0, error: { overloaded: true, cause: undefined } });
        expect(!refused.ok && String(refused.error)).toContain("is overloaded after 1 sends");

        const error = await makeGroup()
            .one(async () => throwOverloaded())
            .catch((e: unknown) => e as Error);
        expect(error).toBeInstanceOf(ElasticOverloadedError);
        expect(error).toMatchObject({
            message: expect.stringContaining("after 4 sends"),
            cause: { message: "Durable Object is overloaded." },
        });
    });

    it("should return the other errors, with the last shard", async () => {
        const error = new Error("connection lost");
        const fail = () => Promise.reject(error);
        expect(await makeGroup().tryOne(fail)).toEqual({ ok: false, shard: 0, error });
        const retried = await makeGroup({ maxShards: 2 }).tryOne(fail, { shouldRetry: () => true });
        expect(retried).toEqual({ ok: false, shard: 1, error });
        const invalid = await makeGroup().tryOne(async () => "a" as unknown as ElasticReply<string>);
        expect(invalid).toMatchObject({ ok: false, error: { name: "TypeError" } });
        // Without a retry, the caller gets the error of the runtime.
        const once = await makeGroup({ idempotent: false }).tryOne(async () => throwOverloaded());
        expect(once).toMatchObject({ ok: false, error: { name: "Error", overloaded: true } });
    });

    it("should not change the reply of the doer", async () => {
        const reply = Object.freeze({ ok: true as const, value: "a" });
        expect(await makeGroup().one(async () => reply)).toBe("a");
        const refusal = Object.freeze({ ok: false as const });
        const refused = await makeGroup().tryOne(async () => refusal);
        expect(refused).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError" } });
    });

    it("should throw an error of shouldRetry, and return an error of the stub with its shard", async () => {
        const failing = makeGroup().tryOne(async () => Promise.reject(new Error("connection lost")), {
            shouldRetry: () => {
                throw new Error("bad shouldRetry");
            },
        });
        await expect(failing).rejects.toThrowError("bad shouldRetry");

        const error = new Error("no options");
        const group = makeGroup({
            minShards: 4,
            shardGetOptionsFn: () => {
                throw error;
            },
            platform: { now: () => Date.now(), random: () => 0.75 },
        });
        expect(await group.tryOne((stub) => stub.echo("a"))).toEqual({ ok: false, shard: 3, error });
    });

    it("should keep the error of a send as the cause when a shard then refuses the request", async () => {
        const error = new Error("connection lost");
        let sends = 0;
        const doer = async (): Promise<ElasticReply<string>> => {
            if (++sends === 1) throw error;
            return { ok: false };
        };
        const result = await makeGroup({ maxShards: 2 }).tryOne(doer, { shouldRetry: () => true });
        expect(result).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError", cause: error } });
    });
});
