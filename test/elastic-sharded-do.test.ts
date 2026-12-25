import { env } from "cloudflare:workers";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
    ElasticOverloadedError,
    ElasticPlatform,
    ElasticRefusal,
    ElasticReply,
    ElasticShard,
    ElasticShardedDO,
    ElasticShardedDOOptions,
} from "../src/elastic-sharded-do";
import type { ElasticDO } from "./workers-test";

const T0 = 1_750_000_000_000;

/** A platform with a clock that only the test moves. */
function makePlatform(ms = T0) {
    return {
        ms,
        now: function () {
            return this.ms;
        },
        random: () => Math.random(),
    };
}

/** A binding that says that these shards are hot, and that the others are not. */
function makeRateLimit(isHot: (shard: number) => boolean = () => false, limit = 50_000) {
    const calls: { group: string; shard: number; second: number; delta: number }[] = [];
    const binding: RateLimit = {
        async limit({ key, delta }) {
            const [group, shard, second] = key.split("/");
            calls.push({ group, shard: Number(shard), second: Number(second), delta: delta! });
            return { success: !isHot(Number(shard)) };
        },
    };
    return { calls, rateLimit: { binding, limit } };
}

function makeGroup(options?: Partial<ElasticShardedDOOptions>) {
    return new ElasticShardedDO(env.ElasticDO, {
        shardGroupName: crypto.randomUUID(),
        maxRpsPerShard: 500,
        rateLimit: makeRateLimit().rateLimit,
        ...options,
    });
}

/** Calls no Durable Object. It gives this reply for each send, and it keeps the shard of each send. */
function makeDoer(replyFn: (shard: number, sends: number) => unknown = () => ({ ok: true, value: "done" })) {
    const sent: number[] = [];
    const doer = async (_: DurableObjectStub<ElasticDO>, shard: number) => {
        sent.push(shard);
        return replyFn(shard, sent.length) as ElasticReply<string>;
    };
    return { sent, doer };
}

function throwOverloaded(): never {
    throw Object.assign(new Error("Durable Object is overloaded."), { overloaded: true });
}

afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
});

describe("ElasticShard", () => {
    it("should reject an invalid maxRps", () => {
        for (const maxRps of [0, -1, 1.5, NaN, Infinity]) {
            expect(() => new ElasticShard({ maxRps })).toThrowError("Invalid maxRps");
        }
    });

    it("should refuse the requests of a second above maxRps, and run the others", async () => {
        const platform = makePlatform();
        const shard = new ElasticShard({ maxRps: 3, platform });
        const handler = vi.fn(() => "done");
        const replies = await Promise.all([1, 2, 3, 4, 5].map(() => shard.run(handler)));
        expect(replies.map((r) => r.ok)).toEqual([true, true, true, false, false]);
        expect(replies[0]).toEqual({ ok: true, value: "done" });
        expect(replies[4]).toEqual({ ok: false });
        expect(handler).toHaveBeenCalledTimes(3);

        platform.ms = T0 + 999;
        expect((await shard.run(handler)).ok).toBe(false);
        platform.ms = T0 + 1_000;
        expect((await shard.run(handler)).ok).toBe(true);
    });

    it("should not refuse requests when the clock goes back", async () => {
        const platform = makePlatform();
        const shard = new ElasticShard({ maxRps: 1, platform });
        await shard.run(() => 0);
        expect(await shard.run(() => 0)).toEqual({ ok: false });
        platform.ms = T0 - 10_000;
        expect(await shard.run(() => 0)).toEqual({ ok: true, value: 0 });
    });

    it("should start the handler before it yields", () => {
        let started = false;
        void new ElasticShard({ maxRps: 1 }).run(() => {
            started = true;
        });
        expect(started).toBe(true);
    });

    it("should turn an ElasticRefusal into a refusal", async () => {
        const reply = await new ElasticShard({ maxRps: 1 }).run(() => {
            throw new ElasticRefusal();
        });
        expect(reply).toEqual({ ok: false });
    });

    it("should remove .overloaded from the errors of the handler", async () => {
        const original = Object.assign(new TypeError("busy"), { overloaded: true });
        const error = await new ElasticShard({ maxRps: 1 }).run(() => Promise.reject(original)).catch((e) => e);
        expect(error).toBe(original);
        expect(error).not.toHaveProperty("overloaded");
    });

    it("should not change the other errors of the handler", async () => {
        for (const original of [new Error("broken"), "broken", undefined, null]) {
            await expect(new ElasticShard({ maxRps: 1 }).run(() => Promise.reject(original))).rejects.toBe(original);
        }
    });
});

describe("ElasticShardedDO", () => {
    it("should reject invalid arguments", () => {
        for (const shardGroupName of ["", " \t\n "]) {
            expect(() => makeGroup({ shardGroupName })).toThrowError("Invalid shard group name");
        }
        for (const name of ["maxRpsPerShard", "minShards", "maxShards", "maxAttempts"]) {
            for (const value of [0, -1, 1.5, NaN, Infinity]) {
                expect(() => makeGroup({ [name]: value })).toThrowError(`Invalid ${name}`);
            }
        }
        expect(() => makeGroup({ minShards: 4, maxShards: 3 })).toThrowError("must not be below minShards");

        const { binding } = makeRateLimit().rateLimit;
        for (const limit of [0, 499, 500.5, NaN]) {
            expect(() => makeGroup({ rateLimit: { binding, limit } })).toThrowError("Invalid rateLimit.limit");
        }
        expect(() => makeGroup({ rateLimit: { binding, limit: 500 } })).not.toThrow();
        for (const rateLimit of [undefined!, { binding: undefined!, limit: 50_000 }]) {
            expect(() => makeGroup({ rateLimit })).toThrowError("Invalid rateLimit.binding");
        }
    });

    it("should return the value of the handler, and give the shard to the callback", async () => {
        const group = makeGroup({ shardGroupName: "echo-group" });
        expect(await group.one((stub, shard) => stub.echo(`a${shard}`))).toBe("a0");
        expect(await group.tryOne((stub) => stub.echo("b"))).toEqual({ ok: true, shard: 0, result: "b" });
        expect(await group.stub(0).handled()).toBe(2);
        expect(await env.ElasticDO.getByName("echo-group-0").handled()).toBe(2);
    });

    it("should ask the binding one time for each send, with units for the rate of a shard", async () => {
        const platform = makePlatform(T0 + 7_999);
        for (const { limit, maxRpsPerShard, delta } of [
            { limit: 50_000, maxRpsPerShard: 400, delta: 125 },
            { limit: 50_000, maxRpsPerShard: 600, delta: 83 },
            { limit: 600, maxRpsPerShard: 600, delta: 1 },
        ]) {
            const { calls, rateLimit } = makeRateLimit(undefined, limit);
            const group = makeGroup({ rateLimit, maxRpsPerShard, platform });
            await group.one(makeDoer().doer);
            expect(calls).toEqual([{ group: group.stub(0).id.toString(), shard: 0, second: T0 / 1_000 + 7, delta }]);
        }
    });

    it("should grow with the real binding, and give each shard its rate at most", async () => {
        const group = makeGroup({
            maxRpsPerShard: 5,
            platform: makePlatform(),
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
        });
        const results = await Promise.all(Array.from({ length: 40 }, () => group.tryOne((stub) => stub.echo("a"))));
        const perShard = new Map<number, number>();
        for (const { ok, shard } of results) {
            expect(ok).toBe(true);
            perShard.set(shard, (perShard.get(shard) ?? 0) + 1);
        }
        expect(Math.max(...perShard.values())).toBeLessThanOrEqual(5);
        expect(perShard.size).toBeGreaterThanOrEqual(8);
        expect(group.width).toBeGreaterThanOrEqual(8);
    });

    it("should use another shard of the same width after one hot shard", async () => {
        const { calls, rateLimit } = makeRateLimit((shard) => shard === calls[0].shard);
        const group = makeGroup({ rateLimit, minShards: 8 });
        const { sent, doer } = makeDoer();
        await group.one(doer);
        expect(calls.map((c) => c.shard)).toEqual([expect.any(Number), sent[0]]);
        expect(sent).not.toContain(calls[0].shard);
        expect(group.width).toBe(8);
    });

    it("should grow by any number of levels before the first send, with picks from the new shards only", async () => {
        const { calls, rateLimit } = makeRateLimit((shard) => shard < 64);
        const group = makeGroup({ rateLimit, minShards: 2 });
        const { sent, doer } = makeDoer();
        await group.one(doer);
        // Two shards of each range: 0 to 1, 2 to 3, 4 to 7, 8 to 15, 16 to 31, and 32 to 63. Then one from 64 to 127.
        expect(calls.map((c) => Math.max(1, Math.floor(Math.log2(c.shard || 1)) + 1))).toEqual([
            1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7,
        ]);
        expect(new Set(calls.map((c) => c.shard)).size).toBe(calls.length);
        expect(sent).toEqual([calls.at(-1)!.shard]);
        expect(group.width).toBe(128);
    });

    it("should pick each shard with the same probability", async () => {
        const counts = new Array(16).fill(0);
        const { doer } = makeDoer((shard) => {
            counts[shard]++;
            return { ok: true, value: null };
        });
        const { rateLimit } = makeRateLimit((shard) => shard < 8);
        const group = makeGroup({ rateLimit, minShards: 8, maxShards: 16 });
        for (let i = 0; i < 4_000; i++) await group.one(doer);
        // Each of the 8 new shards must get about 500 requests. The limits are more than 6 standard deviations away.
        expect(counts.slice(0, 8)).toEqual(new Array(8).fill(0));
        expect(Math.min(...counts.slice(8))).toBeGreaterThan(370);
        expect(Math.max(...counts.slice(8))).toBeLessThan(630);
    });

    it("should use the current second for each question", async () => {
        const platform = makePlatform();
        const { calls, rateLimit } = makeRateLimit((shard) => {
            platform.ms += 1_000;
            return shard < 2;
        });
        await makeGroup({ rateLimit, platform }).one(makeDoer().doer);
        expect(calls.map((c) => c.second - T0 / 1_000)).toEqual([0, 1, 2]);
    });

    it.each([
        { minShards: 1, maxShards: 1, asks: 1 },
        { minShards: 2, maxShards: 2, asks: 2 },
        { minShards: 8, maxShards: 8, asks: 4 },
        // Two shards at each of the widths 2 and 4, and four shards at the width 8.
        { minShards: 2, maxShards: 8, asks: 8 },
        // The widths are 3, 6, and 11.
        { minShards: 3, maxShards: 11, asks: 8 },
    ])("should not send to hot shards from $minShards to $maxShards shards", async ({ asks, ...options }) => {
        const { calls, rateLimit } = makeRateLimit(() => true);
        // A request that can be sent only one time can still ask about more than one shard.
        const group = makeGroup({ rateLimit, ...options, maxAttempts: 1 });
        const { sent, doer } = makeDoer();
        const result = await group.tryOne(doer);
        expect(result).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError", overloaded: true } });
        expect(!result.ok && String(result.error)).toContain("after 0 sends");
        expect(sent).toEqual([]);
        expect(new Set(calls.map((c) => c.shard)).size).toBe(asks);
        expect(calls.length).toBe(asks);
    });

    it("should send the request when the binding throws", async () => {
        const { rateLimit } = makeRateLimit(() => {
            throw new Error("no answer");
        });
        expect(await makeGroup({ rateLimit }).one((stub) => stub.echo("a"))).toBe("a");
    });

    it("should send a refused request to another shard, and grow", async () => {
        const group = makeGroup();
        await group.stub(0).setBusy(true);
        expect(await group.tryOne((stub) => stub.echo("a"))).toEqual({ ok: true, shard: 1, result: "a" });
        expect(group.width).toBe(2);
        expect(await group.stub(0).handled()).toBe(0);
    });

    it("should treat a runtime .overloaded error as a refusal", async () => {
        const group = makeGroup();
        const sent: number[] = [];
        const error = await group
            .one(async (stub, shard): Promise<ElasticReply<string>> => {
                sent.push(shard);
                await stub.throwOverloaded();
                throw new Error("unreachable");
            })
            .catch((e) => e);
        expect(error).toBeInstanceOf(ElasticOverloadedError);
        expect(error).toMatchObject({ overloaded: true, cause: { overloaded: true } });
        expect(error.message).toContain("after 4 sends");
        // Each send goes to another shard, and doubles the width.
        expect(sent.length).toBe(4);
        expect(new Set(sent).size).toBe(4);
        expect(group.width).toBe(16);
    });

    it("should send a request one time with maxAttempts 1", async () => {
        const { sent, doer } = makeDoer(throwOverloaded);
        const group = makeGroup({ maxAttempts: 1 });
        expect(await group.tryOne(doer)).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError" } });
        expect(sent).toEqual([0]);
    });

    it("should send a request that is not idempotent again only after a refusal", async () => {
        const group = makeGroup({ idempotent: false });
        const { sent, doer } = makeDoer((shard) => (shard === 0 ? { ok: false } : throwOverloaded()));
        const result = await group.tryOne(doer);
        expect(result).toMatchObject({ ok: false, shard: 1, error: { message: "Durable Object is overloaded." } });
        expect(sent).toEqual([0, 1]);

        // The application can still accept the error.
        const accepted = makeDoer(() => (accepted.sent.length < 3 ? throwOverloaded() : { ok: true, value: "a" }));
        const other = makeGroup({ idempotent: false });
        expect(await other.tryOne(accepted.doer, { shouldRetry: () => true })).toMatchObject({ ok: true });
        expect(new Set(accepted.sent).size).toBe(3);
    });

    it("should use the lower shards again when the group cannot grow and the new shards refuse", async () => {
        // Each request can use shards 1 to 3 when the shards 0 and 4 refuse it.
        const { doer } = makeDoer((shard) => (shard % 4 === 0 ? { ok: false } : { ok: true, value: "a" }));
        for (let i = 0; i < 100; i++) {
            expect(await makeGroup({ minShards: 4, maxShards: 5 }).tryOne(doer)).toMatchObject({ ok: true });
        }
    });

    it("should pick each shard one time when random() always returns the same number", async () => {
        for (const random of [0, 0.5, 1 - Number.EPSILON]) {
            const { sent, doer } = makeDoer(() => ({ ok: false }));
            const platform = { now: () => T0, random: () => random };
            await makeGroup({ minShards: 2, maxShards: 5, maxAttempts: 10, platform }).tryOne(doer);
            expect([...sent].sort()).toEqual([0, 1, 2, 3, 4]);
        }
    });

    it("should not send again when only hot shards are left after a refusal", async () => {
        const { sent, doer } = makeDoer(throwOverloaded);
        const { rateLimit } = makeRateLimit(() => sent.length > 0);
        const result = await makeGroup({ rateLimit, minShards: 8, maxShards: 8 }).tryOne(doer);
        expect(result).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError" } });
        expect(result).toMatchObject({ error: { cause: { message: "Durable Object is overloaded." } } });
        expect(sent.length).toBe(1);
    });

    it("should not shrink when requests with different clocks alternate", async () => {
        const platform = makePlatform();
        const hot = makeRateLimit((shard) => shard < 16);
        const { doer } = makeDoer();
        const options = { shardGroupName: crypto.randomUUID(), platform };
        const group = makeGroup({ ...options, rateLimit: hot.rateLimit });
        while (group.width < 32) await group.one(doer);
        const quiet = makeGroup(options);
        for (let i = 0; i < 10; i++) {
            platform.ms = T0 + (i % 2) * 1_000;
            await quiet.one(doer);
        }
        // Only the one new second makes the group shrink.
        expect(quiet.width).toBe(32);
    });

    it("should not send a request again to a shard that refused it", async () => {
        for (const { maxShards, sends } of [
            { maxShards: 1, sends: 1 },
            { maxShards: 3, sends: 3 },
            { maxShards: 4, sends: 4 },
        ]) {
            const { sent, doer } = makeDoer(() => ({ ok: false }));
            const result = await makeGroup({ maxShards }).tryOne(doer);
            expect(result).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError" } });
            expect(sent.length).toBe(sends);
            expect(new Set(sent).size).toBe(sends);
        }
    });

    it("should not retry when a Durable Object that the handler calls is overloaded", async () => {
        const group = makeGroup();
        const error = await group.one((stub) => stub.callOverloaded()).catch((e) => e);
        expect(error.message).toContain("Durable Object is overloaded.");
        expect(error.overloaded).toBeUndefined();
        expect(await group.stub(0).handled()).toBe(1);
        expect(group.width).toBe(1);
    });

    it("should retry other errors only when shouldRetry returns true, and on other shards", async () => {
        const group = makeGroup();
        await expect(group.one((stub) => stub.fail())).rejects.toThrowError("handler failed");
        expect(await group.stub(0).handled()).toBe(1);
        expect(group.width).toBe(1);

        const shouldRetry = vi.fn((_error: unknown, _nextAttempt: number, _shard: number) => true);
        const { sent, doer } = makeDoer(() => {
            throw new Error("handler failed");
        });
        const result = await group.tryOne(doer, { shouldRetry });
        expect(result).toMatchObject({ ok: false, shard: sent[3], error: { message: "handler failed" } });
        expect(sent.length).toBe(4);
        expect(new Set(sent).size).toBe(4);
        expect(shouldRetry.mock.calls.map((args) => args.slice(1))).toEqual([
            [2, sent[0]],
            [3, sent[1]],
            [4, sent[2]],
        ]);
    });

    it("should return the error, and not an overload, when shouldRetry accepts it but no shard is left", async () => {
        for (const maxShards of [1, 2]) {
            const error = new Error("connection lost");
            const { sent, doer } = makeDoer(() => {
                throw error;
            });
            const result = await makeGroup({ maxShards }).tryOne(doer, { shouldRetry: () => true });
            expect(result).toEqual({ ok: false, shard: maxShards - 1, error });
            expect(sent.length).toBe(maxShards);
        }
    });

    it("should keep the error of a send when the binding stops the retry", async () => {
        const error = new Error("connection lost");
        const { sent, doer } = makeDoer(() => {
            throw error;
        });
        const { rateLimit } = makeRateLimit(() => sent.length > 0);
        const result = await makeGroup({ rateLimit, maxShards: 2 }).tryOne(doer, { shouldRetry: () => true });
        expect(result).toMatchObject({ ok: false, error: { name: "ElasticOverloadedError", cause: error } });
    });

    it("should fail with no retry when the reply is not from ElasticShard", async () => {
        for (const reply of [undefined, "a", { value: "a" }, { ok: 1, value: "a" }]) {
            const { sent, doer } = makeDoer(() => reply);
            const result = await makeGroup().tryOne(doer, { shouldRetry: () => true });
            expect(result).toMatchObject({ ok: false, error: { name: "TypeError" } });
            expect(sent).toEqual([0]);
        }
    });

    it("should start at half of the recent width, so that the width halves each second", async () => {
        const platform = makePlatform();
        let hotBelow = 8;
        const { calls, rateLimit } = makeRateLimit((shard) => shard < hotBelow);
        const group = makeGroup({ rateLimit, maxShards: 16, platform });
        const { doer } = makeDoer();
        while (group.width < 16) await group.tryOne(doer);

        hotBelow = 0;
        const widths: number[] = [];
        for (let second = 1; second <= 6; second++) {
            platform.ms = T0 + second * 1_000;
            calls.length = 0;
            for (let i = 0; i < 50; i++) await group.one(doer);
            widths.push(Math.max(...calls.map((c) => c.shard)) + 1);
        }
        expect(widths).toEqual([8, 4, 2, 1, 1, 1]);
        expect(group.width).toBe(1);
    });

    it("should use exactly maxShards shards, and halve any width", async () => {
        const platform = makePlatform();
        let hotBelow = 8;
        const { calls, rateLimit } = makeRateLimit((shard) => shard < hotBelow);
        const group = makeGroup({ rateLimit, maxShards: 11, platform });
        const { sent, doer } = makeDoer();
        while (new Set(sent).size < 3) await group.tryOne(doer);
        expect([...new Set(sent)].sort((a, b) => a - b)).toEqual([8, 9, 10]);
        expect(group.width).toBe(11);

        hotBelow = 0;
        const widths: number[] = [];
        for (let second = 1; second <= 5; second++) {
            platform.ms = T0 + second * 1_000;
            calls.length = 0;
            for (let i = 0; i < 50; i++) await group.one(doer);
            widths.push(Math.max(...calls.map((c) => c.shard)) + 1);
        }
        expect(widths).toEqual([6, 3, 2, 1, 1]);
    });

    it("should share the width between the instances of one group only", async () => {
        const shardGroupName = crypto.randomUUID();
        const { doer } = makeDoer((shard) => ({ ok: shard > 0, value: "a" }));
        await makeGroup({ shardGroupName }).one(doer);
        expect(makeGroup({ shardGroupName }).width).toBe(2);
        expect(makeGroup({ shardGroupName, minShards: 3 }).width).toBe(3);
        expect(makeGroup({ shardGroupName, maxShards: 1 }).width).toBe(1);
        expect(makeGroup().width).toBe(1);
    });

    it("should keep the width of the 1,000 groups with the newest use", async () => {
        const group = makeGroup();
        await group.one(makeDoer((shard) => ({ ok: shard > 0, value: "a" })).doer);
        const useOtherGroups = (n: number) => {
            for (let i = 0; i < n; i++) void makeGroup().width;
        };
        useOtherGroups(999);
        expect(group.width).toBe(2);
        useOtherGroups(999);
        expect(group.width).toBe(2);
        useOtherGroups(1_000);
        expect(group.width).toBe(1);
    });

    it("should pass the options of each shard to get()", () => {
        const get = vi.spyOn(env.ElasticDO, "get");
        const options = { locationHint: "weur", retry: { maxRetries: 0 } } as const;
        const group = makeGroup({ shardGetOptionsFn: (shard) => (shard === 7 ? options : undefined) });
        group.stub(7);
        group.stub(8);
        expect(get.mock.calls.map((args) => args[1])).toEqual([options, undefined]);
    });

    it("should use the namespace of the jurisdiction for the shards and for the binding", async () => {
        const euNamespace = {
            idFromName: (name: string) => `eu:${name}`,
            get: (id: string) => ({ echo: async () => ({ ok: true, value: id }) }),
        };
        const jurisdiction = vi.fn((_name: string) => euNamespace);
        const { calls, rateLimit } = makeRateLimit();
        const group = new ElasticShardedDO({ jurisdiction } as unknown as typeof env.ElasticDO, {
            shardGroupName: "a",
            maxRpsPerShard: 500,
            jurisdiction: "eu",
            rateLimit,
        });
        expect(await group.one((stub) => stub.echo("a"))).toBe("eu:a-0");
        expect(jurisdiction.mock.calls).toEqual([["eu"]]);
        expect(calls[0].group).toBe("eu:a-0");
    });
});

/**
 * Runs the real classes in virtual time: many Worker isolates, and shards that refuse above the same rate.
 */
describe("ElasticShardedDO in a simulation", { timeout: 60_000 }, () => {
    const MAX_RPS = 100;
    const ISOLATES = 10;
    const ROUND_TRIP_MS = 10;

    let platform: ElasticPlatform;
    beforeEach(() => {
        vi.useFakeTimers({ toFake: ["Date", "setTimeout"], now: T0 });
        let seed = 42;
        platform = {
            now: () => Date.now(),
            // mulberry32
            random: () => {
                seed = (seed + 0x6d2b79f5) | 0;
                let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
                t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
                return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
            },
        };
    });

    /**
     * The binding answers from a copy on the machine, and updates the copy in the background.
     * So the first call of a machine for a key passes, and the next one knows the count. Each isolate has its own machine.
     */
    function makeRateLimit(counts: Map<string, number>): ElasticShardedDOOptions["rateLimit"] {
        const limit = 50_000;
        const seen = new Map<string, number>();
        const binding: RateLimit = {
            async limit({ key: isolateKey, delta }) {
                // The ID of the group has the number of the isolate, but in production all isolates have the same ID.
                const key = isolateKey.split("/").slice(-2).join("/");
                const success = (seen.get(key) ?? 0) < limit;
                if (success) counts.set(key, (counts.get(key) ?? 0) + delta!);
                setTimeout(() => seen.set(key, counts.get(key) ?? 0), 2);
                return { success };
            },
        };
        return { binding, limit };
    }

    /** With `silent`, a shard that refuses cannot reply. With `memory: false`, each request has a new isolate. */
    function makeSimulation(options?: { silent?: boolean; memory?: boolean; maxShards?: number }) {
        const run = crypto.randomUUID();
        const shards = new Map<string, ElasticShard>();
        const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
        const counts = new Map<string, number>();
        const rateLimits = Array.from({ length: ISOLATES }, () => makeRateLimit(counts));
        const totals = { ok: 0, failed: 0, sends: 0 };
        let used = new Set<string>();
        let isolateCount = 0;

        const makeIsolate = (machine: number) => {
            // The width of an isolate has the ID of shard 0 as its key, so each isolate has its own IDs.
            const isolate = isolateCount++;
            const namespace = {
                idFromName: (name: string) => ({ name, toString: () => `${run}/${isolate}/${name}` }),
                get: ({ name }: { name: string }) => ({
                    async run(): Promise<ElasticReply<null>> {
                        totals.sends++;
                        used.add(name);
                        await wait(ROUND_TRIP_MS / 2);
                        let shard = shards.get(name);
                        if (!shard) shards.set(name, (shard = new ElasticShard({ maxRps: MAX_RPS, platform })));
                        const reply = await shard.run(() => null);
                        await wait(ROUND_TRIP_MS / 2);
                        if (!reply.ok && options?.silent) throwOverloaded();
                        return reply;
                    },
                }),
            };
            return new ElasticShardedDO(namespace as unknown as DurableObjectNamespace<undefined>, {
                shardGroupName: "group",
                maxRpsPerShard: MAX_RPS,
                maxShards: options?.maxShards,
                rateLimit: rateLimits[machine],
                platform,
            });
        };
        const isolates = Array.from({ length: ISOLATES }, (_, machine) => makeIsolate(machine));

        /** Sends requests at a steady rate, and returns the numbers of this time. */
        return async (seconds: number, rps: number) => {
            const before = { ...totals };
            used = new Set();
            const stepMs = 10;
            for (let ms = stepMs, sent = 0; ms <= seconds * 1_000; ms += stepMs) {
                for (; sent < (rps * ms) / 1_000; sent++) {
                    const machine = Math.floor(platform.random() * ISOLATES);
                    const isolate = options?.memory === false ? makeIsolate(machine) : isolates[machine];
                    void isolate
                        .tryOne((stub) => (stub as any).run() as Promise<ElasticReply<null>>)
                        .then((result) => totals[result.ok ? "ok" : "failed"]++);
                }
                await vi.advanceTimersByTimeAsync(stepMs);
            }
            return {
                failed: totals.failed - before.failed,
                sends: totals.sends - before.sends,
                ok: totals.ok - before.ok,
                shards: used.size,
            };
        };
    }

    it.each([{ memory: true }, { memory: false }])(
        "should find the right number of shards in a burst, and shrink after it, with memory: $memory",
        async ({ memory }) => {
            const send = makeSimulation({ silent: true, memory });
            await send(3, 50);
            // 20 shards are necessary, so 32 is the right width.
            const burst = await send(5, 2_000);
            expect(burst.failed).toBe(0);
            // The binding lets some requests pass to a full shard, which refuses them.
            expect(burst.sends).toBeLessThan(11_000);
            expect(burst.shards).toBeGreaterThanOrEqual(20);
            expect(burst.shards).toBeLessThanOrEqual(32);

            await send(6, 50);
            const after = await send(5, 50);
            expect(after.failed).toBe(0);
            expect(after.shards).toBeLessThanOrEqual(2);
        },
    );

    it("should not fail requests when the largest group has just enough shards", async () => {
        const send = makeSimulation({ maxShards: 16 });
        await send(2, 1_400);
        // The group has a rate of 1,600 requests per second.
        expect((await send(5, 1_400)).failed).toBe(0);
    });

    it("should keep most requests away from a full group, and serve its capacity", async () => {
        const send = makeSimulation({ maxShards: 4 });
        await send(2, 4_000);
        // The group has a rate of 400 requests per second, and the requests have a rate of 4,000.
        const { ok, sends, failed } = await send(5, 4_000);
        expect(ok).toBeGreaterThanOrEqual(2_000);
        expect(sends).toBeLessThan(3_000);
        expect(failed).toBeGreaterThan(16_000);
    });
});
