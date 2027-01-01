import { runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import {
    oneValue,
    type Reducer,
    type ReducerNextShard,
    reducerLayers,
    ShardedReducerDO,
    type ShardedReducerDOOptions,
    ShardedReducerDOPeer,
    type ShardedReducerDOPeerOptions,
} from "../src/do-reducer";
import { shardForKey } from "../src/shard-routing";
import { reduceLogsLocally, type RequestLog } from "./reducer-api-usage";

type Options = Partial<Omit<ShardedReducerDOOptions, "ingest">> & {
    ingest?: Partial<ShardedReducerDOOptions["ingest"]>;
};

function options({ ingest, ...rest }: Options = {}): ShardedReducerDOOptions {
    return {
        shardGroupName: crypto.randomUUID(),
        flushIntervalMs: 20,
        ...rest,
        ingest: {
            maxUnitsPerSecondPerShard: 1_000,
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
            ...ingest,
        },
    };
}

const counter = (o?: Options) => new ShardedReducerDO(env.CounterReducerDO, options(o));

/** A key for each root. */
function keysForRoots(numRootShards: number): string[] {
    return Array.from({ length: numRootShards }, (_, root) => {
        for (let i = 0; ; i++) {
            if (shardForKey(`key-${i}`, numRootShards) === root) return `key-${i}`;
        }
    });
}

// Some tests leave rows that no target takes. Their Durable Objects still log errors while the test runner stops, and the runner
// fails after a log at that time.
vi.spyOn(console, "error").mockImplementation(() => {});

const until = (assertion: () => Promise<void>, timeout = 5_000) => vi.waitFor(assertion, { timeout, interval: 20 });

// The tests start many Durable Objects at the same time, so they are slow on a busy machine. `until` finds the values that
// do not arrive.
describe.concurrent("ShardedReducerDO", { timeout: 20_000 }, () => {
    it("should reject invalid arguments", async ({ expect }) => {
        expect(() => counter({ shardGroupName: " " })).toThrowError("Invalid shard group name");
        expect(() => counter({ numRootShards: 0 })).toThrowError("Invalid numRootShards");
        expect(() => counter({ flushIntervalMs: 1.5 })).toThrowError("Invalid flushIntervalMs");
        // One Durable Object must be able to take the calls of 4 senders.
        expect(() => counter({ flushIntervalMs: 3 })).toThrowError("must be at least 4 for maxUnitsPerSecondPerShard");
        expect(() => counter({ ingest: { maxUnitsPerSecondPerShard: 50 } })).toThrowError("must be at least 80");
        expect(counter({ flushIntervalMs: 4 }).ingest.width).toBe(1);
    });

    it("should get the sizes of the layers from the rate of a Durable Object and the flush interval", ({ expect }) => {
        expect(reducerLayers(400, 50)).toEqual({
            fanIn: 20,
            directShards: 2,
            finalMergeShards: 8,
            nearShards: 80,
            extraMergeShards: 80,
            maxIngestShards: 1_682,
        });
        expect(reducerLayers(400, 100)).toMatchObject({ fanIn: 40, directShards: 5, finalMergeShards: 15 });
        // The smallest group: 1 sender of each kind for the root.
        expect(reducerLayers(400, 10)).toEqual({
            fanIn: 4,
            directShards: 1,
            finalMergeShards: 1,
            nearShards: 2,
            extraMergeShards: 2,
            maxIngestShards: 11,
        });
    });

    it("should reduce the writes of many keys, and keep a value of 0", async ({ expect }) => {
        const group = counter({ numRootShards: 3 });
        expect(await group.get("k0")).toBeUndefined();
        const keys = Array.from({ length: 35 }, (_, i) => `k${i}`);
        for (let round = 0; round < 4; round++) {
            const result = await group.send(keys.map((key, i) => ({ key, value: i })));
            expect(result).toMatchObject({ ok: true, cost: 35, shard: 0, attempts: 1 });
        }
        // 35 keys for 3 roots, with 10 keys in a batch, also need more than one flush.
        await until(async () => {
            expect(await Promise.all(keys.map((key) => group.get(key)))).toEqual(keys.map((_, i) => 4 * i));
        });
        expect(await group.ingest.stub(0).waitingRows()).toEqual([]);
    });

    /** The merges that the shards got, from the first number to the one before the last number. */
    const merges = async (group: string, kind: string, first: number, last: number) => {
        const stubs = Array.from({ length: last - first }, (_, i) =>
            env.CounterReducerDO.getByName(`${group}-${kind}-${first + i}`),
        );
        return (await Promise.all(stubs.map((stub) => stub.calls()))).reduce((n, { merge }) => n + merge, 0);
    };

    it("should merge the deltas of a large group in the two merge layers", async ({ expect }) => {
        const o = options({ ingest: { minShards: 1_024 } });
        const group = new ShardedReducerDO(env.CounterReducerDO, o);
        await Promise.all(
            Array.from({ length: 50 }, async () => {
                expect((await group.send([{ key: "hot", value: 1 }])).ok).toBe(true);
            }),
        );
        await until(async () => expect(await group.get("hot")).toBe(50), 15_000);
        // Most of the 1,024 ingest shards send to layer 2, and it sends to the 8 shards of layer 1.
        expect(await merges(o.shardGroupName, "merge2", 0, 48)).toBeGreaterThan(0);
        expect(await merges(o.shardGroupName, "merge1", 0, 8)).toBeGreaterThan(0);
        expect(await merges(o.shardGroupName, "merge1", 8, 16)).toBe(0);
        expect(await merges(o.shardGroupName, "ingest", 0, 16)).toBe(0);
        // The root has the 2 ingest shards and the 8 merge shards as its senders. Each of them sends some times.
        expect(await merges(o.shardGroupName, "root", 0, 1)).toBeLessThan(40);
    });

    /** A client that picks the Durable Object that gets the writes. */
    const direct = (name: string) => ({
        send: (shard: string, next: ReducerNextShard | undefined, key: string, count: number) =>
            env.CounterReducerDO.getByName(`${name}-${shard}`).reduceIngest({
                route: { group: name, numRootShards: 1, flushIntervalMs: 20, finalMergeShards: 8, next },
                writes: Array.from({ length: count }, () => ({ key, value: 1 })),
            }),
        get: (key: string) => env.CounterReducerDO.getByName(`${name}-root-0`).reduceGet(key),
    });

    const toMerge = { layer: 1, shard: 0, numShards: 8 } as const;

    it("should send to another merge shard when its own fails", async ({ expect }) => {
        const { shardGroupName: name } = options();
        const { send, get } = direct(name);
        const own = env.CounterReducerDO.getByName(`${name}-merge1-0`);
        await own.configure({ failMerges: true });
        await send("ingest-2", toMerge, "a", 1);
        await until(async () => expect(await get("a")).toBe(1));
        expect((await own.calls()).merge).toBe(1);
        expect(await merges(name, "merge1", 1, 8)).toBe(1);
        // The sender stays with the other shard for some time.
        await send("ingest-2", toMerge, "a", 1);
        await until(async () => expect(await get("a")).toBe(2));
        expect((await own.calls()).merge).toBe(1);
        expect(await merges(name, "merge1", 1, 8)).toBe(2);
    });

    it("should send to another merge shard when its own has no units left", async ({ expect }) => {
        const { shardGroupName: name } = options();
        const { send, get } = direct(name);
        await send("merge1-0", undefined, "b", 4_000);
        await send("ingest-2", toMerge, "a", 1);
        await until(async () => expect(await get("a")).toBe(1));
        // Its own shard rejected the call, and another one took it.
        expect(await merges(name, "merge1", 0, 1)).toBe(1);
        expect(await merges(name, "merge1", 1, 8)).toBe(1);
        await until(async () => expect(await get("b")).toBe(4_000));
    });

    it("should send to another merge shard when its own does not answer", { timeout: 20_000 }, async ({ expect }) => {
        const { shardGroupName: name } = options();
        const { send, get } = direct(name);
        const own = env.CounterReducerDO.getByName(`${name}-merge1-0`);
        await own.configure({ holdMerges: true });
        await send("ingest-2", toMerge, "a", 1);
        await until(async () => expect(await merges(name, "merge1", 1, 8)).toBe(1));
        await until(async () => expect(await get("a")).toBe(1));
        // The first shard also has the rows. So they arrive two times when it continues.
        await own.configure({});
        await until(async () => expect(await get("a")).toBe(2));
    });

    it("should send the rows of layer 2 to layer 1, and try again when all the shards fail", async ({ expect }) => {
        const { shardGroupName: name } = options();
        const { send, get } = direct(name);
        const stub = (shard: string) => env.CounterReducerDO.getByName(`${name}-${shard}`);
        await Promise.all(["merge2-0", "merge2-1"].map((shard) => stub(shard).configure({ failMerges: true })));
        await send("ingest-90", { layer: 2, shard: 0, numShards: 2 }, "a", 1);
        await until(async () => expect(await merges(name, "merge2", 0, 2)).toBeGreaterThan(3));
        expect(await stub("ingest-90").waitingRows()).toEqual([{ key: "a", id: "", row: 1 }]);
        await stub("merge2-1").configure({});
        await until(async () => expect(await get("a")).toBe(1));
        // Shard 1 of layer 2 sends to shard 1 of layer 1.
        expect((await stub("merge1-1").calls()).merge).toBe(1);
        expect(await merges(name, "merge1", 0, 8)).toBe(1);
    });

    it("should reject the calls to a root above its rate", async ({ expect }) => {
        const results = await runInDurableObject(env.CounterReducerDO.getByName(crypto.randomUUID()), (_, ctx) => {
            const peer = new ShardedReducerDOPeer<number>(ctx, env.CounterReducerDO, {
                reducer: oneValue((a, b) => a + b),
                maxUnitsPerSecond: 5,
                rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
            });
            const calls = Array.from({ length: 8 }, () => peer.merge({ keys: [["a", [["", 1]]]] }));
            return Promise.all(calls).then((all) => [...all, peer.get("a")]);
        });
        expect(results.slice(0, 5)).toEqual(Array(5).fill({ ok: true, value: [], cost: 1 }));
        expect(results.slice(5, 8)).toEqual(Array(3).fill({ ok: false, rejectedBy: "budget", cost: 0 }));
        expect(results[8]).toBe(5);
    });

    it("should grow the ingest shards with the traffic, and need no change of the data", async ({ expect }) => {
        const o = options({ flushIntervalMs: 200, ingest: { maxUnitsPerSecondPerShard: 20 } });
        const shards = new Set<number>();
        let sent = 0;
        for (let i = 0; i < 40; i++) {
            const result = await new ShardedReducerDO(env.CounterReducerDO, o).send(
                Array.from({ length: 10 }, () => ({ key: "k", value: 1 })),
            );
            if (result.ok) sent += 10;
            shards.add(result.shard);
        }
        expect(shards.size).toBeGreaterThan(4);
        // Other limits for the group are not a problem: the deltas of the old shards still arrive.
        const smaller = counter({ ...o, ingest: { maxShards: 2 } });
        // The 2 shards can be hot in this second. A rejected write is in no shard, so it is safe to send it again.
        await until(async () => expect((await smaller.send([{ key: "k", value: 1 }])).ok).toBe(true));
        await until(async () => expect(await smaller.get("k")).toBe(sent + 1));
    });

    it("should not flush without end after the number of roots changes while a root fails", async ({ expect }) => {
        const o = options();
        const [, key] = keysForRoots(2);
        const before = new ShardedReducerDO(env.CounterReducerDO, { ...o, numRootShards: 2 });
        const after = new ShardedReducerDO(env.CounterReducerDO, { ...o, numRootShards: 1 });
        await before.roots.one(key!, (root) => root.configure({ failMerges: true }));
        await before.send([{ key: key!, value: 1 }]);
        await until(async () =>
            expect(await before.roots.one(key!, async (root) => (await root.calls()).merge)).toBeGreaterThan(0),
        );
        await after.send([{ key: key!, value: 1 }]);
        await until(async () => expect(await after.get(key!)).toBe(2));

        // The Durable Objects run in the isolate of the test, so they use the same function.
        const timers = vi.spyOn(globalThis, "setTimeout");
        try {
            await scheduler.wait(500);
            expect(timers.mock.calls.filter(([, ms]) => ms !== undefined && ms <= 0).length).toBeLessThan(5);
        } finally {
            timers.mockRestore();
        }
    });

    describe("with values that are too large", () => {
        const usage = () => new ShardedReducerDO(env.ApiUsageReducerDO, options());
        /** The path is a part of the value, so each different path makes the value of the customer larger. */
        const log = (customerId: string, path: string) => ({
            key: customerId,
            value: { customerId, clientId: "c", path, status: 200, bytes: 1, latencyMs: 1, userAgent: "x" },
        });

        it("should only keep the key that its root cannot store", async ({ expect }) => {
            const group = usage();
            const shard = group.ingest.stub(0);
            await group.send([log("big", "a".repeat(3_000_000))]);
            await until(async () => expect((await group.get("big"))?.requests).toBe(1));
            await group.send([log("big", "b".repeat(3_000_000)), log("good", "/a")]);
            await until(async () => expect((await group.get("good"))?.requests).toBe(1));
            await group.send([log("good", "/b")]);
            await until(async () => expect((await group.get("good"))?.requests).toBe(2));
            expect((await group.get("big"))?.requests).toBe(1);
            expect(await shard.waitingKeys()).toEqual(["big"]);

            // The delta is not lost: the root takes it when it has space.
            await group.roots.one("big", (root) => root.reduceDelete("big"));
            await until(async () => expect((await group.get("big"))?.requests).toBe(1), 15_000);
            expect(await shard.waitingKeys()).toEqual([]);
        });

        it("should only keep the key that a merge shard cannot store", async ({ expect }) => {
            const { shardGroupName: name } = options();
            const stub = (shard: string) => env.ApiUsageReducerDO.getByName(`${name}-${shard}`);
            const send = (shard: string, next: ReducerNextShard | undefined, writes: ReturnType<typeof log>[]) =>
                stub(shard).reduceIngest({
                    route: { group: name, numRootShards: 1, flushIntervalMs: 20, finalMergeShards: 1, next },
                    writes,
                });
            // The merge shard of the sender has a large delta that waits for the root.
            await stub("root-0").configure({ failMerges: true });
            // The first one is on its way to the root, and the second one waits behind it.
            for (const path of ["a", "b"]) {
                await send("merge1-0", undefined, [log("big", path.repeat(4_500_000))]);
                await until(async () => expect((await stub("root-0").calls()).merge).toBeGreaterThanOrEqual(1), 15_000);
            }
            const next = { layer: 1, shard: 0, numShards: 1 } as const;
            await send("ingest-2", next, [log("big", "c".repeat(4_500_000)), log("good", "/a")]);
            await until(async () => expect(await stub("ingest-2").waitingKeys()).toEqual(["big"]));
        });

        it("should send fewer rows when all of them are too large for one call", async ({ expect }) => {
            // The writes wait for each other in one flush. They are more than 32 MiB, which is the limit of one call.
            const group = new ShardedReducerDO(env.ApiUsageReducerDO, options({ flushIntervalMs: 4_000 }));
            const keys = Array.from({ length: 10 }, (_, i) => `key-${i}`);
            for (const key of keys) await group.send([log(key, "a".repeat(3_700_000))]);
            expect(await group.get("key-0")).toBeUndefined();
            for (const key of keys) {
                await until(async () => expect((await group.get(key))?.requests).toBe(1), 15_000);
            }
        });
    });

    it("should flush with the timer, and set one alarm for many flushes", async ({ expect }) => {
        const group = counter();
        const shard = group.ingest.stub(0);
        const alarmTimes = new Set<number | null>();
        for (let i = 1; i <= 5; i++) {
            await group.send([{ key: "k", value: 1 }]);
            await until(async () => expect(await group.get("k")).toBe(i));
            alarmTimes.add(await shard.alarmTime());
        }
        expect((await group.roots.one("k", (root) => root.calls())).merge).toBe(5);
        expect((await shard.calls()).alarm).toBe(0);
        expect([...alarmTimes]).toEqual([expect.any(Number)]);
    });

    it("should send the deltas in storage with the alarm after a crash", async ({ expect }) => {
        // Only the test starts a flush.
        const group = counter({ flushIntervalMs: 60_000 });
        await group.send([{ key: "k", value: 2 }]);
        // With `rejects`, the error of the RPC promise also becomes an unhandled rejection.
        try {
            await group.ingest.stub(0).crash();
        } catch {}
        expect((await group.ingest.stub(0).calls()).ingest).toBe(0);
        expect(await group.ingest.stub(0).waitingRows()).toEqual([{ key: "k", id: "", row: 2 }]);
        expect(await runDurableObjectAlarm(group.ingest.stub(0) as DurableObjectStub)).toBe(true);
        expect(await group.get("k")).toBe(2);
        expect(await group.ingest.stub(0).waitingRows()).toEqual([]);
        // Nothing waits, so there is no other alarm.
        expect(await group.ingest.stub(0).alarmTime()).toBeNull();
    });

    it("should write nothing in the ingest shards with `memory`", async ({ expect }) => {
        const group = new ShardedReducerDO(env.MemoryCounterReducerDO, options({ flushIntervalMs: 60_000 }));
        await group.send([{ key: "k", value: 2 }]);
        const shard = group.ingest.stub(0);
        expect(await shard.storageSize()).toBe(0);
        expect(await shard.alarmTime()).toBeNull();

        const fast = new ShardedReducerDO(env.MemoryCounterReducerDO, options());
        await fast.send([{ key: "k", value: 3 }]);
        await until(async () => expect(await fast.get("k")).toBe(3));
    });

    it("should send the writes that waited behind a failed flush, with no alarm and no new write", async ({
        expect,
    }) => {
        const group = new ShardedReducerDO(env.MemoryCounterReducerDO, options({ flushIntervalMs: 100 }));
        const calls = () => group.roots.one("k", async (root) => (await root.calls()).merge);
        await group.roots.one("k", (root) => root.configure({ failMerges: true }));
        await group.send([{ key: "k", value: 1 }]);
        await until(async () => expect(await calls()).toBeGreaterThan(0));
        await group.send([{ key: "k", value: 10 }]);
        // The timer of the second write runs while the first one waits for its next attempt.
        await until(async () => expect(await calls()).toBeGreaterThan(2));
        await group.roots.one("k", (root) => root.configure({}));
        await until(async () => expect(await group.get("k")).toBe(11), 4_000);
    });

    it("should count the writes that arrive during a flush one time", async ({ expect }) => {
        const group = counter();
        await group.roots.one("k", (root) => root.configure({ holdMerges: true }));
        await group.send([{ key: "k", value: 1 }]);
        await until(async () => {
            expect((await group.roots.one("k", (root) => root.calls())).merge).toBe(1);
        });
        await group.send([{ key: "k", value: 10 }]);
        // A restart now must lose neither the delta in flight nor the new write.
        expect(await group.ingest.stub(0).waitingRows()).toMatchObject([{ row: 1 }, { row: 10 }]);
        await group.roots.one("k", (root) => root.configure({ holdMerges: false }));
        await until(async () => expect(await group.get("k")).toBe(11));
        expect(await group.ingest.stub(0).waitingRows()).toEqual([]);
    });

    it("should not delay a root when another root fails, and lose nothing", async ({ expect }) => {
        const [broken, healthy] = keysForRoots(2);
        const group = counter({ numRootShards: 2 });
        await group.roots.one(broken, (root) => root.configure({ failMerges: true }));
        await group.send([{ key: broken, value: 1 }]);
        // After some failures, the wait for the broken root is much longer than a flush.
        await until(async () => {
            expect((await group.roots.one(broken, (root) => root.calls())).merge).toBeGreaterThan(5);
        });
        const start = Date.now();
        await group.send([
            { key: healthy, value: 5 },
            { key: broken, value: 2 },
        ]);
        await until(async () => expect(await group.get(healthy)).toBe(5));
        expect(Date.now() - start).toBeLessThan(500);

        await group.roots.one(broken, (root) => root.configure({ failMerges: false }));
        await until(async () => expect(await group.get(broken)).toBe(3));
    });

    it("should not delay a root when another root is slow", async ({ expect }) => {
        const [slow, healthy] = keysForRoots(2);
        const group = counter({ numRootShards: 2 });
        await group.roots.one(slow, (root) => root.configure({ holdMerges: true }));
        await group.send([{ key: slow, value: 1 }]);
        await until(async () => expect((await group.roots.one(slow, (root) => root.calls())).merge).toBe(1));
        await group.send([
            { key: healthy, value: 5 },
            { key: slow, value: 2 },
        ]);
        await until(async () => expect(await group.get(healthy)).toBe(5));
        expect(await group.get(slow)).toBeUndefined();
        await group.roots.one(slow, (root) => root.configure({}));
        await until(async () => expect(await group.get(slow)).toBe(3));
    });

    it("should send the writes one time after an overload, also with an undefined option", async ({ expect }) => {
        const group = counter({ ingest: { idempotent: undefined } });
        let sends = 0;
        const send = group.ingest.call(async () => {
            sends++;
            throw Object.assign(new Error("overloaded"), { overloaded: true });
        });
        await expect(send).rejects.toThrowError("overloaded");
        expect(sends).toBe(1);
    });

    it("should check the options of the peer", async ({ expect }) => {
        const reducer = { ingest: () => {}, merge: () => {} };
        const peer = (options: Partial<ShardedReducerDOPeerOptions<number>>) => () =>
            runInDurableObject(env.CounterReducerDO.getByName(crypto.randomUUID()), (_, ctx) => {
                const rateLimit = { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 };
                new ShardedReducerDOPeer(ctx, env.CounterReducerDO, {
                    reducer,
                    maxUnitsPerSecond: 400,
                    rateLimit,
                    ...options,
                });
            });
        await peer({})();
        await expect(peer({ rateLimit: undefined })()).rejects.toThrowError("Invalid rateLimit.binding");
        await expect(peer({ maxPendingRows: 0 })()).rejects.toThrowError("Invalid maxPendingRows");
        await expect(peer({ maxRowsPerBatch: 0 })()).rejects.toThrowError("Invalid maxRowsPerBatch");
        // @ts-expect-error The rows in the root have another type, so `applyToRoot` must exist.
        reducer satisfies Reducer<number, number, string>;
    });

    it("should reject writes when too many rows wait", async ({ expect }) => {
        const group = counter({ ingest: { maxShards: 1 } });
        await group.roots.one("k", (root) => root.configure({ failMerges: true }));
        const writes = Array.from({ length: 100 }, (_, i) => ({ key: `k${i}`, value: 1 }));
        expect((await group.send(writes)).ok).toBe(true);
        await until(async () => {
            expect(await group.send([{ key: "k", value: 1 }])).toMatchObject({
                ok: false,
                rejectedBy: "handler",
                reason: "Too many rows wait for their root",
            });
        });
    });

    it("should reduce the logs of the API usage scenario", async ({ expect }) => {
        const group = new ShardedReducerDO(env.ApiUsageReducerDO, options({ ingest: { minShards: 4 } }));
        const logs: RequestLog[] = Array.from({ length: 300 }, (_, i) => ({
            customerId: `customer-${i % 3}`,
            clientId: `client-${i % 70}`,
            path: ["/a", "/b", "/health"][(i % 7) % 3],
            status: [200, 200, 404, 500][i % 4],
            bytes: i,
            latencyMs: (i * 37) % 900,
            userAgent: i % 11 === 0 ? "internal-monitor/1" : "browser",
        }));
        for (let i = 0; i < logs.length; i += 30) {
            const writes = logs.slice(i, i + 30).map((log) => ({ key: log.customerId, value: log }));
            expect((await group.send(writes)).ok).toBe(true);
        }
        for (const customer of ["customer-0", "customer-1", "customer-2"]) {
            const expected = reduceLogsLocally(logs.filter((log) => log.customerId === customer));
            await until(async () => expect(await group.get(customer)).toEqual(expected));
        }

        // An error of the reducer rejects all the writes of the call.
        const bad = { ...logs[1], customerId: "customer-9" };
        const send = group.send([
            { key: "customer-9", value: bad },
            { key: "customer-9", value: { ...bad, latencyMs: -1 } },
        ]);
        await expect(send).rejects.toThrowError("negative latency");
        await scheduler.wait(200);
        expect(await group.get("customer-9")).toBeUndefined();
    });
});
