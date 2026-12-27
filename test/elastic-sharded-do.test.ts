import { env } from "cloudflare:workers";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ElasticPlatform, ElasticShardedDO, ElasticShardedDOOptions } from "../src/elastic-sharded-do";
import { WorkBudget, type WorkResult } from "../src/work-budget";
import { waitForRateLimitWindow } from "./rate-limit-window";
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
        maxUnitsPerSecondPerShard: 500,
        rateLimit: makeRateLimit().rateLimit,
        ...options,
    });
}

/** Calls no Durable Object. It gives this reply for each send, and it keeps the shard of each send. */
function makeDoer(replyFn: (shard: number, sends: number) => unknown = () => ({ ok: true, value: "done", cost: 1 })) {
    const sent: number[] = [];
    const doer = async (_: DurableObjectStub<ElasticDO>, shard: number) => {
        sent.push(shard);
        const reply = replyFn(shard, sent.length);
        // Each RPC call returns a new object.
        return (reply === REJECTED ? { ...REJECTED } : reply) as WorkResult<string>;
    };
    return { sent, doer };
}

/** The result of a shard that has no units left. */
const REJECTED = { ok: false, rejectedBy: "budget", cost: 0 };

function throwOverloaded(): never {
    throw Object.assign(new Error("Durable Object is overloaded."), { overloaded: true });
}

afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
});

describe("ElasticShardedDO", () => {
    it("should reject invalid arguments", () => {
        for (const shardGroupName of ["", " \t\n "]) {
            expect(() => makeGroup({ shardGroupName })).toThrowError("Invalid shard group name");
        }
        for (const name of ["maxUnitsPerSecondPerShard", "minShards", "maxShards", "maxAttempts"]) {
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
        expect(await group.call((stub, shard) => stub.echo(`a${shard}`))).toEqual({
            ok: true,
            shard: 0,
            value: "a0",
            cost: 1,
            attempts: 1,
        });
        expect(await group.call((stub) => stub.echo("b"))).toEqual({
            ok: true,
            shard: 0,
            value: "b",
            cost: 1,
            attempts: 1,
        });
        expect(await group.stub(0).handled()).toBe(2);
        expect(await env.ElasticDO.getByName("echo-group-0").handled()).toBe(2);
    });

    it("should ask the binding one time for each send, with units for the rate of a shard", async () => {
        const platform = makePlatform(T0 + 7_999);
        for (const { limit, maxUnitsPerSecondPerShard, delta } of [
            { limit: 50_000, maxUnitsPerSecondPerShard: 400, delta: 125 },
            { limit: 50_000, maxUnitsPerSecondPerShard: 600, delta: 83 },
            { limit: 600, maxUnitsPerSecondPerShard: 600, delta: 1 },
        ]) {
            const { calls, rateLimit } = makeRateLimit(undefined, limit);
            const group = makeGroup({ rateLimit, maxUnitsPerSecondPerShard, platform });
            await group.call(makeDoer().doer);
            expect(calls).toEqual([{ group: group.stub(0).id.toString(), shard: 0, second: T0 / 1_000 + 7, delta }]);
        }
    });

    it.each([
        // The rate is 500 units per second, so 1 unit has a delta of 100.
        { name: "no cost", reply: undefined, deltas: [100] },
        { name: "a cost of 1", reply: 1, deltas: [100] },
        { name: "a larger cost", reply: 10, deltas: [100, 900] },
        { name: "a fraction", reply: 2.5, deltas: [100, 150] },
        { name: "a part of a delta", reply: 2.509, deltas: [100, 150] },
        { name: "less than the smallest delta", reply: 1.001, deltas: [100, 1] },
        { name: "more than the rate of a shard", reply: 5_000, deltas: [100, 50_000] },
    ])("should count the units of a request one time, with $name", async ({ reply, deltas }) => {
        const { calls, rateLimit } = makeRateLimit();
        const { doer } = makeDoer(() => ({ ok: true, value: "a", cost: reply }));
        expect(await makeGroup({ rateLimit }).call(doer)).toMatchObject({ ok: true, value: "a" });
        expect(calls.map((c) => c.delta)).toEqual(deltas);
        expect(new Set(calls.map((c) => c.shard))).toEqual(new Set([0]));
    });

    it("should return the cost that the shard counted, and the number of attempts", async () => {
        const group = makeGroup();
        const response = await group.call((stub) => stub.work(7.5));
        expect(response).toEqual({ ok: true, shard: 0, value: 7.5, cost: 7.5, attempts: 1 });

        // The first shard rejects it, so only the second one has a cost.
        const { doer } = makeDoer((shard) => (shard === 0 ? REJECTED : { ok: true, value: "a", cost: 4 }));
        expect(await group.call(doer)).toEqual({ ok: true, shard: 1, value: "a", cost: 4, attempts: 2 });
    });

    it("should accept the results of a Durable Object that uses version 0.3.9", async () => {
        const { calls, rateLimit } = makeRateLimit();
        const { doer } = makeDoer((shard) => (shard === 0 ? { ok: false } : { ok: true, value: "a" }));
        const group = makeGroup({ rateLimit });
        expect(await group.call(doer)).toEqual({ ok: true, shard: 1, value: "a", attempts: 2 });
        expect(calls.map((c) => c.delta)).toEqual([100, 100]);
        expect(group.width).toBe(2);
    });

    it("should count the rest of the cost in the second of the reply", async () => {
        const platform = makePlatform();
        const { calls, rateLimit } = makeRateLimit();
        const { doer } = makeDoer(() => {
            platform.ms += 2_000;
            return { ok: true, value: "a", cost: 3 };
        });
        await makeGroup({ rateLimit, platform }).call(doer);
        expect(calls.map((c) => c.second - T0 / 1_000)).toEqual([0, 2]);
    });

    it("should count the units that a shard counted before it rejected the request", async () => {
        const { calls, rateLimit } = makeRateLimit();
        const results = [REJECTED, { ok: false, rejectedBy: "handler", cost: 3 }, { ok: true, value: "a", cost: 5 }];
        const { doer } = makeDoer((_, sends) => results[sends - 1]);
        expect(await makeGroup({ rateLimit }).call(doer)).toMatchObject({ ok: true, cost: 5, attempts: 3 });
        expect(calls.map((c) => c.delta)).toEqual([100, 100, 200, 100, 400]);
    });

    it("should return the value when the binding cannot count the rest of the cost", async () => {
        const { sent, doer } = makeDoer(() => ({ ok: true, value: "a", cost: 5 }));
        const { rateLimit } = makeRateLimit(() => {
            if (sent.length > 0) throw new Error("no answer");
            return false;
        });
        expect(await makeGroup({ rateLimit }).call(doer)).toEqual({
            ok: true,
            shard: 0,
            value: "a",
            cost: 5,
            attempts: 1,
        });
    });

    it("should limit one Durable Object by the cost of its requests, with maxShards 1", async () => {
        await waitForRateLimitWindow();
        const group = makeGroup({
            maxUnitsPerSecondPerShard: 50,
            maxShards: 1,
            platform: makePlatform(),
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
        });
        const results = [];
        for (let i = 0; i < 8; i++) {
            results.push(await group.call((stub) => stub.work(10)));
        }
        // 5 requests of 10 units use the 50 units. The others do not reach the Durable Object.
        expect(results.map((r) => r.ok)).toEqual([true, true, true, true, true, false, false, false]);
        expect(results[7]).toEqual({ ok: false, rejectedBy: "limiter", shard: 0, cost: 0, attempts: 0 });
        expect(await group.stub(0).handled()).toBe(5);
    });

    it("should grow with the real binding, and give each shard its rate at most", async () => {
        await waitForRateLimitWindow();
        const group = makeGroup({
            maxUnitsPerSecondPerShard: 5,
            platform: makePlatform(),
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
        });
        const results = await Promise.all(Array.from({ length: 40 }, () => group.call((stub) => stub.echo("a"))));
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
        await group.call(doer);
        expect(calls.map((c) => c.shard)).toEqual([expect.any(Number), sent[0]]);
        expect(sent).not.toContain(calls[0].shard);
        expect(group.width).toBe(8);
    });

    it("should grow by any number of levels before the first send, with picks from the new shards only", async () => {
        const { calls, rateLimit } = makeRateLimit((shard) => shard < 64);
        const group = makeGroup({ rateLimit, minShards: 2 });
        const { sent, doer } = makeDoer();
        await group.call(doer);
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
        for (let i = 0; i < 4_000; i++) await group.call(doer);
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
        await makeGroup({ rateLimit, platform }).call(makeDoer().doer);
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
        const result = await group.call(doer);
        expect(result).toEqual({ ok: false, rejectedBy: "limiter", shard: calls.at(-1)!.shard, cost: 0, attempts: 0 });
        expect(sent).toEqual([]);
        expect(new Set(calls.map((c) => c.shard)).size).toBe(asks);
        expect(calls.length).toBe(asks);
    });

    it("should send the request when the binding throws", async () => {
        const { rateLimit } = makeRateLimit(() => {
            throw new Error("no answer");
        });
        expect(await makeGroup({ rateLimit }).call((stub) => stub.echo("a"))).toMatchObject({ ok: true, value: "a" });
    });

    it("should send a rejected request to another shard, and grow", async () => {
        const group = makeGroup();
        await group.stub(0).setBusy(true);
        expect(await group.call((stub) => stub.echo("a"))).toEqual({
            ok: true,
            shard: 1,
            value: "a",
            cost: 1,
            attempts: 2,
        });
        expect(group.width).toBe(2);
        expect(await group.stub(0).handled()).toBe(0);
    });

    it("should treat a runtime .overloaded error as a full shard", async () => {
        const group = makeGroup();
        const sent: number[] = [];
        const error = await group
            .call(async (stub, shard): Promise<WorkResult<string>> => {
                sent.push(shard);
                await stub.throwOverloaded();
                throw new Error("unreachable");
            })
            .catch((e) => e);
        // A shard can have applied the request, so the result is the error of the runtime, and not a rejection.
        expect(error).toMatchObject({ overloaded: true });
        expect(error.message).toContain("Durable Object is overloaded.");
        // Each send goes to another shard, and doubles the width.
        expect(sent.length).toBe(4);
        expect(new Set(sent).size).toBe(4);
        expect(group.width).toBe(16);
    });

    it("should send a request one time with maxAttempts 1", async () => {
        const { sent, doer } = makeDoer(throwOverloaded);
        const group = makeGroup({ maxAttempts: 1 });
        await expect(group.call(doer)).rejects.toThrowError("Durable Object is overloaded.");
        expect(sent).toEqual([0]);
        const rejected = makeDoer(() => REJECTED);
        expect(await makeGroup({ maxAttempts: 1 }).call(rejected.doer)).toEqual({ ...REJECTED, shard: 0, attempts: 1 });
        expect(rejected.sent).toEqual([0]);
    });

    it("should send a request that is not idempotent again only after a rejection", async () => {
        const group = makeGroup({ idempotent: false });
        const { sent, doer } = makeDoer((shard) => (shard === 0 ? REJECTED : throwOverloaded()));
        await expect(group.call(doer)).rejects.toThrowError("Durable Object is overloaded.");
        expect(sent).toEqual([0, 1]);
        // Only the rejection makes the group grow.
        expect(group.width).toBe(2);

        // The application can still accept the error.
        const accepted = makeDoer(() =>
            accepted.sent.length < 3 ? throwOverloaded() : { ok: true, value: "a", cost: 1 },
        );
        const other = makeGroup({ idempotent: false });
        expect(await other.call(accepted.doer, { shouldRetry: () => true })).toMatchObject({ ok: true });
        expect(new Set(accepted.sent).size).toBe(3);
    });

    it("should use the lower shards again when the group cannot grow and the new shards reject", async () => {
        // Each request can use shards 1 to 3 when the shards 0 and 4 reject it.
        const { doer } = makeDoer((shard) => (shard % 4 === 0 ? REJECTED : { ok: true, value: "a", cost: 1 }));
        for (let i = 0; i < 100; i++) {
            const result = await makeGroup({ minShards: 4, maxShards: 5 }).call(doer);
            expect(result).toMatchObject({ ok: true });
        }
    });

    it("should pick each shard one time when random() always returns the same number", async () => {
        for (const random of [0, 0.5, 1 - Number.EPSILON]) {
            const { sent, doer } = makeDoer(() => REJECTED);
            const platform = { now: () => T0, random: () => random };
            await makeGroup({ minShards: 2, maxShards: 5, maxAttempts: 10, platform }).call(doer);
            expect([...sent].sort()).toEqual([0, 1, 2, 3, 4]);
        }
    });

    it("should throw the last error when more than one attempt fails", async () => {
        const { doer } = makeDoer((_, sends) => {
            if (sends > 2) return REJECTED;
            throw new Error(`failure ${sends}`);
        });
        await expect(makeGroup().call(doer, { shouldRetry: () => true })).rejects.toThrowError("failure 2");
    });

    it("should keep the disposer of the RPC result", async () => {
        const dispose = vi.fn();
        const { doer } = makeDoer(() =>
            Object.defineProperty({ ok: true, value: "a", cost: 1 }, Symbol.dispose, { value: dispose }),
        );
        const result = await makeGroup().call(doer);
        (result as unknown as Disposable)[Symbol.dispose]();
        expect(dispose).toHaveBeenCalledTimes(1);
    });

    it("should not send again when only hot shards are left after a rejection", async () => {
        const { sent, doer } = makeDoer(() => ({ ok: false, rejectedBy: "handler", reason: "busy", cost: 1 }));
        const { rateLimit } = makeRateLimit(() => sent.length > 0);
        const result = await makeGroup({ rateLimit, minShards: 8, maxShards: 8 }).call(doer);
        // The result has the last rejection only.
        expect(result).toEqual({ ok: false, rejectedBy: "limiter", shard: expect.any(Number), cost: 0, attempts: 1 });
        expect(sent.length).toBe(1);
    });

    it("should return the reason of the handler when no shard is left", async () => {
        const group = makeGroup({ maxShards: 1 });
        await group.stub(0).setBusy(true);
        const result = await group.call((stub) => stub.echo("a"));
        expect(result).toEqual({ ok: false, rejectedBy: "handler", reason: "not now", shard: 0, cost: 1, attempts: 1 });
    });

    it("should throw the error of an attempt when all the other shards reject the request", async () => {
        const { sent, doer } = makeDoer((_, sends) => (sends === 1 ? throwOverloaded() : REJECTED));
        await expect(makeGroup().call(doer)).rejects.toThrowError("Durable Object is overloaded.");
        expect(sent.length).toBe(4);
        const other = makeDoer((_, sends) => (sends === 1 ? throwOverloaded() : { ok: true, value: "a", cost: 1 }));
        expect(await makeGroup().call(other.doer)).toMatchObject({ ok: true, value: "a" });
    });

    it("should not shrink when requests with different clocks alternate", async () => {
        const platform = makePlatform();
        const hot = makeRateLimit((shard) => shard < 16);
        const { doer } = makeDoer();
        const options = { shardGroupName: crypto.randomUUID(), platform };
        const group = makeGroup({ ...options, rateLimit: hot.rateLimit });
        while (group.width < 32) await group.call(doer);
        const quiet = makeGroup(options);
        for (let i = 0; i < 10; i++) {
            platform.ms = T0 + (i % 2) * 1_000;
            await quiet.call(doer);
        }
        // Only the one new second makes the group shrink.
        expect(quiet.width).toBe(32);
    });

    it("should not send a request again to a shard that rejected it", async () => {
        for (const { maxShards, sends } of [
            { maxShards: 1, sends: 1 },
            { maxShards: 3, sends: 3 },
            { maxShards: 4, sends: 4 },
        ]) {
            const { sent, doer } = makeDoer(() => REJECTED);
            const result = await makeGroup({ maxShards }).call(doer);
            expect(result).toEqual({ ...REJECTED, shard: sent.at(-1), attempts: sends });
            expect(sent.length).toBe(sends);
            expect(new Set(sent).size).toBe(sends);
        }
    });

    it("should treat an .overloaded error of a Durable Object that the handler calls as a full shard", async () => {
        const group = makeGroup({ maxShards: 2 });
        const error = await group.call((stub) => stub.callOverloaded()).catch((e) => e);
        expect(error).toMatchObject({ overloaded: true });
        expect(await group.stub(0).handled()).toBe(1);
        expect(await group.stub(1).handled()).toBe(1);

        const once = makeGroup({ maxShards: 2, idempotent: false });
        await expect(once.call((stub) => stub.callOverloaded())).rejects.toMatchObject({ overloaded: true });
        expect(await once.stub(0).handled()).toBe(1);
        expect(once.width).toBe(1);
    });

    it("should retry other errors only when shouldRetry returns true, and on other shards", async () => {
        const group = makeGroup();
        await expect(group.call((stub) => stub.fail())).rejects.toThrowError("handler failed");
        expect(await group.stub(0).handled()).toBe(1);
        expect(group.width).toBe(1);

        const shouldRetry = vi.fn((_error: unknown, _nextAttempt: number, _shard: number) => true);
        const { sent, doer } = makeDoer(() => {
            throw new Error("handler failed");
        });
        await expect(group.call(doer, { shouldRetry })).rejects.toThrowError("handler failed");
        expect(sent.length).toBe(4);
        expect(new Set(sent).size).toBe(4);
        expect(shouldRetry.mock.calls.map((args) => args.slice(1))).toEqual([
            [2, sent[0]],
            [3, sent[1]],
            [4, sent[2]],
        ]);
    });

    it("should throw the error, and not reject the request, when shouldRetry accepts it but no shard is left", async () => {
        for (const maxShards of [1, 2]) {
            const error = new Error("connection lost");
            const { sent, doer } = makeDoer(() => {
                throw error;
            });
            await expect(makeGroup({ maxShards }).call(doer, { shouldRetry: () => true })).rejects.toBe(error);
            expect(sent.length).toBe(maxShards);
        }
    });

    it("should throw the error of a send when the binding stops the retry", async () => {
        const error = new Error("connection lost");
        const { sent, doer } = makeDoer(() => {
            throw error;
        });
        const { rateLimit } = makeRateLimit(() => sent.length > 0);
        const group = makeGroup({ rateLimit, maxShards: 2 });
        await expect(group.call(doer, { shouldRetry: () => true })).rejects.toBe(error);
    });

    it("should fail with no retry when the result is not from WorkBudget", async () => {
        for (const reply of [undefined, "a", { value: "a" }, { ok: 1, value: "a" }]) {
            const { sent, doer } = makeDoer(() => reply);
            await expect(makeGroup().call(doer, { shouldRetry: () => true })).rejects.toThrowError(TypeError);
            expect(sent).toEqual([0]);
        }
    });

    it("should start at half of the recent width, so that the width halves each second", async () => {
        const platform = makePlatform();
        let hotBelow = 8;
        const { calls, rateLimit } = makeRateLimit((shard) => shard < hotBelow);
        const group = makeGroup({ rateLimit, maxShards: 16, platform });
        const { doer } = makeDoer();
        while (group.width < 16) await group.call(doer);

        hotBelow = 0;
        const widths: number[] = [];
        for (let second = 1; second <= 6; second++) {
            platform.ms = T0 + second * 1_000;
            calls.length = 0;
            for (let i = 0; i < 50; i++) await group.call(doer);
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
        while (new Set(sent).size < 3) await group.call(doer);
        expect([...new Set(sent)].sort((a, b) => a - b)).toEqual([8, 9, 10]);
        expect(group.width).toBe(11);

        hotBelow = 0;
        const widths: number[] = [];
        for (let second = 1; second <= 5; second++) {
            platform.ms = T0 + second * 1_000;
            calls.length = 0;
            for (let i = 0; i < 50; i++) await group.call(doer);
            widths.push(Math.max(...calls.map((c) => c.shard)) + 1);
        }
        expect(widths).toEqual([6, 3, 2, 1, 1]);
    });

    it("should share the width between the instances of one group only", async () => {
        const shardGroupName = crypto.randomUUID();
        const { doer } = makeDoer((shard) => ({ ok: shard > 0, value: "a" }));
        await makeGroup({ shardGroupName }).call(doer);
        expect(makeGroup({ shardGroupName }).width).toBe(2);
        expect(makeGroup({ shardGroupName, minShards: 3 }).width).toBe(3);
        expect(makeGroup({ shardGroupName, maxShards: 1 }).width).toBe(1);
        expect(makeGroup().width).toBe(1);
    });

    it("should keep the width of the 1,000 groups with the newest use", async () => {
        const group = makeGroup();
        await group.call(makeDoer((shard) => ({ ok: shard > 0, value: "a" })).doer);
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
            get: (id: string) => ({ echo: async () => ({ ok: true, value: id, cost: 1 }) }),
        };
        const jurisdiction = vi.fn((_name: string) => euNamespace);
        const { calls, rateLimit } = makeRateLimit();
        const group = new ElasticShardedDO({ jurisdiction } as unknown as typeof env.ElasticDO, {
            shardGroupName: "a",
            maxUnitsPerSecondPerShard: 500,
            jurisdiction: "eu",
            rateLimit,
        });
        expect(await group.call((stub) => stub.echo("a"))).toMatchObject({ value: "eu:a-0" });
        expect(jurisdiction.mock.calls).toEqual([["eu"]]);
        expect(calls[0].group).toBe("eu:a-0");
    });
});

/**
 * Runs the real classes in virtual time: many Worker isolates, and shards that reject above the same rate.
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

    /**
     * With `silent`, a shard that rejects cannot reply. With `memory: false`, each request has a new isolate.
     * Each request uses `cost` units.
     */
    function makeSimulation(options?: { silent?: boolean; memory?: boolean; maxShards?: number; cost?: number }) {
        const run = crypto.randomUUID();
        const shards = new Map<string, WorkBudget>();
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
                    async run(): Promise<WorkResult<null>> {
                        totals.sends++;
                        used.add(name);
                        await wait(ROUND_TRIP_MS / 2);
                        let budget = shards.get(name);
                        if (!budget)
                            shards.set(name, (budget = new WorkBudget({ maxUnitsPerSecond: MAX_RPS, platform })));
                        const reply = await budget.run((work) => {
                            work.charge(options?.cost ?? 1);
                            return null;
                        });
                        await wait(ROUND_TRIP_MS / 2);
                        if (!reply.ok && options?.silent) throwOverloaded();
                        return reply;
                    },
                }),
            };
            return new ElasticShardedDO(namespace as unknown as DurableObjectNamespace<undefined>, {
                shardGroupName: "group",
                maxUnitsPerSecondPerShard: MAX_RPS,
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
                        .call((stub) => (stub as any).run() as Promise<WorkResult<null>>)
                        .then(
                            (result) => totals[result.ok ? "ok" : "failed"]++,
                            () => totals.failed++,
                        );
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
            // The binding lets some requests pass to a full shard, which rejects them.
            expect(burst.sends).toBeLessThan(11_000);
            expect(burst.shards).toBeGreaterThanOrEqual(20);
            expect(burst.shards).toBeLessThanOrEqual(32);

            await send(6, 50);
            const after = await send(5, 50);
            expect(after.failed).toBe(0);
            expect(after.shards).toBeLessThanOrEqual(2);
        },
    );

    it("should size the group by the cost of the requests", async () => {
        const send = makeSimulation({ cost: 10 });
        await send(3, 5);
        // The same 2,000 units per second as the burst with a cost of 1, so 20 shards are necessary.
        const burst = await send(5, 200);
        expect(burst.failed).toBe(0);
        expect(burst.shards).toBeGreaterThanOrEqual(20);
        expect(burst.shards).toBeLessThanOrEqual(32);

        // Each isolate has a request every 2 seconds, so its width halves every 2 seconds.
        await send(20, 5);
        expect((await send(5, 5)).shards).toBeLessThanOrEqual(2);
    });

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
