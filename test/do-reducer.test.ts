import { runDurableObjectAlarm } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import { ShardedReducerDO, type ShardedReducerDOOptions } from "../src/do-reducer";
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

const until = (assertion: () => Promise<void>, timeout = 5_000) => vi.waitFor(assertion, { timeout, interval: 20 });

// The tests start many Durable Objects at the same time, so they are slow on a busy machine. `until` finds the values that
// do not arrive.
describe.concurrent("ShardedReducerDO", { timeout: 20_000 }, () => {
    it("should reject invalid arguments", async ({ expect }) => {
        expect(() => counter({ shardGroupName: " " })).toThrowError("Invalid shard group name");
        expect(() => counter({ numRootShards: 0 })).toThrowError("Invalid numRootShards");
        expect(() => counter({ flushIntervalMs: 1.5 })).toThrowError("Invalid flushIntervalMs");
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
        expect(await group.ingest.stub(0).storedDeltas()).toEqual([]);
    });

    /** The merges that the shards got, from the first number to the one before the last number. */
    const merges = async (group: string, kind: string, first: number, last: number) => {
        const stubs = Array.from({ length: last - first }, (_, i) =>
            env.CounterReducerDO.getByName(`${group}-${kind}-${first + i}`),
        );
        return (await Promise.all(stubs.map((stub) => stub.calls()))).reduce((n, { merge }) => n + merge, 0);
    };

    it("should merge the deltas of a large group in the merge shards", async ({ expect }) => {
        const o = options({ ingest: { minShards: 1_024 } });
        const group = new ShardedReducerDO(env.CounterReducerDO, o);
        await Promise.all(
            Array.from({ length: 50 }, async () => {
                expect((await group.send([{ key: "hot", value: 1 }])).ok).toBe(true);
            }),
        );
        await until(async () => expect(await group.get("hot")).toBe(50), 15_000);
        expect(await merges(o.shardGroupName, "merge", 0, 16)).toBeGreaterThan(0);
        expect(await merges(o.shardGroupName, "ingest", 0, 16)).toBe(0);
    });

    /** A client that picks the Durable Object that gets the writes. */
    const direct = (name: string) => ({
        send: (shard: string, viaMergeShard: boolean, key: string, count: number) =>
            env.CounterReducerDO.getByName(`${name}-${shard}`).reduceIngest({
                route: { group: name, numRootShards: 1, flushIntervalMs: 20, viaMergeShard },
                writes: Array.from({ length: count }, () => ({ key, value: 1 })),
            }),
        get: (key: string) => env.CounterReducerDO.getByName(`${name}-root-0`).reduceGet(key),
    });

    it("should not call the merge shards that are hot in the rate limiting binding", async ({ expect }) => {
        const { shardGroupName: name } = options();
        const { send, get } = direct(name);
        const sender = env.CounterReducerDO.getByName(`${name}-ingest-16`);
        await sender.configure({ isLimiterFull: true });
        await send("ingest-16", true, "a", 1);
        await until(async () => expect((await sender.limiterKeys()).length).toBeGreaterThan(16));
        expect(await merges(name, "merge", 0, 32)).toBe(0);
        expect(await sender.storedDeltas()).toEqual([["a", 1]]);
        await sender.configure({});
        await until(async () => expect(await get("a")).toBe(1));
    });

    it("should use more merge shards when the first ones have no units left", async ({ expect }) => {
        const { shardGroupName: name } = options();
        const { send, get } = direct(name);
        const first = Array.from({ length: 16 }, (_, shard) => shard);
        await Promise.all(first.map((shard) => send(`merge-${shard}`, false, "b", 4_000)));
        await send("ingest-16", true, "a", 1);
        await until(async () => expect(await get("a")).toBe(1));
        // The first shard rejected the call, and the next one took it.
        expect(await merges(name, "merge", 0, 16)).toBe(1);
        expect(await merges(name, "merge", 16, 32)).toBe(1);
        await until(async () => expect(await get("b")).toBe(16 * 4_000));
    });

    it("should grow the ingest shards with the traffic, and need no change of the data", async ({ expect }) => {
        const o = options({ ingest: { maxUnitsPerSecondPerShard: 20 } });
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
        expect(await group.ingest.stub(0).storedDeltas()).toEqual([["k", 2]]);
        expect(await runDurableObjectAlarm(group.ingest.stub(0) as DurableObjectStub)).toBe(true);
        expect(await group.get("k")).toBe(2);
        expect(await group.ingest.stub(0).storedDeltas()).toEqual([]);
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

    it("should count the writes that arrive during a flush one time", async ({ expect }) => {
        const group = counter();
        await group.roots.one("k", (root) => root.configure({ holdMerges: true }));
        await group.send([{ key: "k", value: 1 }]);
        await until(async () => {
            expect((await group.roots.one("k", (root) => root.calls())).merge).toBe(1);
        });
        await group.send([{ key: "k", value: 10 }]);
        // A restart now must lose neither the delta in flight nor the new write.
        expect(await group.ingest.stub(0).storedDeltas()).toEqual([["k", 11]]);
        await group.roots.one("k", (root) => root.configure({ holdMerges: false }));
        await until(async () => expect(await group.get("k")).toBe(11));
        expect(await group.ingest.stub(0).storedDeltas()).toEqual([]);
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

    it("should reject writes when too many keys wait", async ({ expect }) => {
        const group = counter({ ingest: { maxShards: 1 } });
        await group.roots.one("k", (root) => root.configure({ failMerges: true }));
        const writes = Array.from({ length: 100 }, (_, i) => ({ key: `k${i}`, value: 1 }));
        expect((await group.send(writes)).ok).toBe(true);
        await until(async () => {
            expect(await group.send([{ key: "k", value: 1 }])).toMatchObject({
                ok: false,
                rejectedBy: "handler",
                reason: "Too many keys wait for their root",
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
