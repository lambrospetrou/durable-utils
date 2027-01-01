import { env } from "cloudflare:workers";
import { describe, expect, it, vi } from "vitest";
import { RateLimiter, type RateLimiterOptions } from "../src/rate-limiter";
import type { WorkResult } from "../src/work-budget";
import { waitForRateLimitWindow } from "./rate-limit-window";

const T0 = 1_750_000_000_000;

/** A binding that keeps its calls, and that answers with `successFn`. */
function makeRateLimit(successFn: (calls: number) => boolean = () => true) {
    const calls: { key: string; second: number; delta: number }[] = [];
    const binding: RateLimit = {
        async limit({ key, delta }) {
            const end = key.lastIndexOf("/");
            calls.push({ key: key.slice(0, end), second: Number(key.slice(end + 1)), delta: delta! });
            return { success: successFn(calls.length) };
        },
    };
    return { calls, rateLimit: { binding, limit: 50_000 } };
}

function makeLimiter(options?: Partial<RateLimiterOptions>) {
    return new RateLimiter({
        maxUnitsPerSecond: 500,
        rateLimit: makeRateLimit().rateLimit,
        platform: { now: () => T0 },
        ...options,
    });
}

const makeStub = () => env.ElasticDO.getByName(crypto.randomUUID());

describe("RateLimiter", () => {
    it("should reject invalid arguments", async () => {
        for (const maxUnitsPerSecond of [0, -1, 1.5, NaN, Infinity, undefined!]) {
            expect(() => makeLimiter({ maxUnitsPerSecond })).toThrowError("Invalid maxUnitsPerSecond");
        }
        expect(() => makeLimiter({ rateLimit: undefined! })).toThrowError("Invalid rateLimit.binding");
        const { binding } = makeRateLimit().rateLimit;
        expect(() => makeLimiter({ rateLimit: { binding, limit: 499 } })).toThrowError(
            "must be an integer of at least maxUnitsPerSecond",
        );
    });

    it("should return the value and the cost, for each kind of Durable Object ID", async () => {
        const { calls, rateLimit } = makeRateLimit();
        const limiter = makeLimiter({ rateLimit });
        const uniqueId = env.ElasticDO.newUniqueId();
        for (const id of [
            env.ElasticDO.idFromName(crypto.randomUUID()),
            makeStub().id,
            uniqueId,
            env.ElasticDO.idFromString(uniqueId.toString()),
        ]) {
            calls.length = 0;
            const echo = await limiter.call(id.toString(), () =>
                env.ElasticDO.get(id, { locationHint: "weur" }).echo("a"),
            );
            expect(echo).toEqual({ ok: true, value: "a", cost: 1 });
            const work = await limiter.call(id.toString(), async () => env.ElasticDO.get(id).work(2.5));
            expect(work).toEqual({ ok: true, value: 2.5, cost: 2.5 });
            expect(new Set(calls.map((c) => c.key))).toEqual(new Set([id.toString()]));
        }
        expect(await env.ElasticDO.get(uniqueId).handled()).toBe(4);
    });

    it("should count the cost one time, in the seconds of the send and of the reply", async () => {
        let now = T0;
        const { calls, rateLimit } = makeRateLimit();
        const limiter = makeLimiter({ rateLimit, platform: { now: () => now } });
        const key = "tenant/a";
        const send = async (): Promise<WorkResult<string>> => {
            now += 1_000;
            return { ok: true, value: "a", cost: 10 };
        };
        const second = T0 / 1_000;
        // The rate is 500 units per second, so 1 unit has a delta of 100.
        expect(await limiter.call(key, send)).toEqual({ ok: true, value: "a", cost: 10 });
        expect(calls).toEqual([
            { key, second, delta: 100 },
            { key, second: second + 1, delta: 900 },
        ]);
    });

    it("should reject an invalid key with no send", async () => {
        const send = vi.fn();
        for (const key of ["", undefined, null, makeStub().id]) {
            await expect(makeLimiter().call(key as string, send)).rejects.toThrowError("Invalid key");
        }
        expect(send).not.toHaveBeenCalled();
    });

    it("should limit another service by the cost that the callback returns", async () => {
        const { calls, rateLimit } = makeRateLimit();
        const result = await makeLimiter({ rateLimit }).call("service:search", async () => {
            const reply = { rows: ["a", "b"], tokens: 3 };
            return { ok: true, value: reply.rows, cost: reply.tokens };
        });
        expect(result).toEqual({ ok: true, value: ["a", "b"], cost: 3 });
        expect(calls.map((c) => [c.key, c.delta])).toEqual([
            ["service:search", 100],
            ["service:search", 200],
        ]);
    });

    it("should limit each key by the cost of its requests, with the real binding", async () => {
        await waitForRateLimitWindow();
        let now = T0;
        const limiter = makeLimiter({
            maxUnitsPerSecond: 50,
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
            platform: { now: () => now },
        });
        const [a, b] = [makeStub(), makeStub()];
        const send = async (stub: typeof a) => {
            const results = [];
            for (let i = 0; i < 7; i++) {
                results.push((await limiter.call(stub.id.toString(), () => stub.work(10))).ok);
            }
            return results.filter((ok) => ok).length;
        };
        expect(await send(a)).toBe(5);
        expect(await send(b)).toBe(5);
        expect(await a.handled()).toBe(5);
        now += 1_000;
        expect(await send(a)).toBe(5);
        expect(await a.handled()).toBe(10);
    });

    it("should reject the request with no send when the units are used up", async () => {
        const send = vi.fn();
        const limiter = makeLimiter({ rateLimit: makeRateLimit(() => false).rateLimit });
        expect(await limiter.call("a", send)).toStrictEqual({ ok: false, rejectedBy: "limiter", cost: 0 });
        expect(send).not.toHaveBeenCalled();
    });

    it("should return the rejection of the Durable Object with no retry", async () => {
        const { calls, rateLimit } = makeRateLimit();
        const limiter = makeLimiter({ rateLimit });
        const stub = makeStub();
        await stub.setBusy(true);
        const send = vi.fn(() => stub.echo("a"));
        const result = await limiter.call("a", send);
        expect(result).toEqual({ ok: false, rejectedBy: "handler", reason: "not now", cost: 1 });
        expect(send).toHaveBeenCalledTimes(1);
        expect(calls.map((c) => c.delta)).toEqual([100]);

        // The Durable Object has 1,000 units each second, and it cannot do more work after this request.
        await stub.setBusy(false);
        expect(await stub.work(100_000)).toMatchObject({ ok: true });
        expect(await limiter.call("a", () => stub.echo("a"))).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
    });

    it("should throw the errors of the callback unchanged, and never retry", async () => {
        const limiter = makeLimiter();
        for (const error of [new Error("broken"), Object.assign(new Error("busy"), { overloaded: true }), undefined]) {
            const send = vi.fn(() => Promise.reject(error));
            await expect(limiter.call("a", send)).rejects.toBe(error);
            expect(send).toHaveBeenCalledTimes(1);
        }
        const stub = makeStub();
        await expect(limiter.call("a", () => stub.fail())).rejects.toThrowError("handler failed");
    });

    it("should throw when the result is not a WorkResult", async () => {
        for (const result of [undefined, "a", { value: "a" }]) {
            const send = async () => result as unknown as WorkResult<string>;
            await expect(makeLimiter().call("a", send)).rejects.toThrowError(TypeError);
        }
    });

    it("should send the request when the binding throws", async () => {
        const { rateLimit } = makeRateLimit(() => {
            throw new Error("no answer");
        });
        const stub = makeStub();
        expect(await makeLimiter({ rateLimit }).call("a", () => stub.work(5))).toMatchObject({
            ok: true,
            value: 5,
        });
    });
});
