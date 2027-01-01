import { runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import { ShardedReducerDO, type ReducerRoute } from "../src/do-reducer";
import { type FilePart, PACK_SIZE } from "./workers-test";

const KEY = "cities";

const cityGroup = (minShards = 1) =>
    new ShardedReducerDO(env.CitiesReducerDO, {
        shardGroupName: crypto.randomUUID(),
        flushIntervalMs: 20,
        ingest: {
            minShards,
            maxUnitsPerSecondPerShard: 1_000,
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
        },
    });

type CityGroup = ReturnType<typeof cityGroup>;

const add = (group: CityGroup, cities: string[]) => group.send([{ key: KEY, value: cities }]);

/** Reads the cities in pages, because one RPC call returns at most 32 MiB. */
async function* allCities(group: CityGroup, pageSize = 10_000): AsyncGenerator<string> {
    let after = "";
    while (true) {
        const page = await group.roots.one(KEY, async (root) => await root.page(after, pageSize));
        yield* page;
        if (page.length < pageSize) return;
        after = page.at(-1)!;
    }
}

// Some tests leave rows that no target takes. Their Durable Objects still log errors while the test runner stops, and the runner
// fails after a log at that time.
vi.spyOn(console, "error").mockImplementation(() => {});

const until = (assertion: () => Promise<void>, timeout = 5_000) => vi.waitFor(assertion, { timeout, interval: 50 });

describe("ShardedReducerDO with a table in the root", { timeout: 30_000 }, () => {
    it("should keep one row for each city, and no row of the library", async ({ expect }) => {
        const group = cityGroup(64);
        await Promise.all([
            add(group, ["Athens", "London", "Paris"]),
            add(group, ["London", "Lisbon"]),
            add(group, ["Paris", "Athens", "Tokyo"]),
        ]);
        const expected = ["Athens", "Lisbon", "London", "Paris", "Tokyo"];
        await until(async () => expect(await Array.fromAsync(allCities(group, 2))).toEqual(expected));
        expect(await group.get(KEY)).toBeUndefined();
        expect(await group.roots.one(KEY, async (root) => await root.storageSize())).toBe(0);
    });

    it("should keep a set that is larger than the limit of one value", async ({ expect }) => {
        const group = cityGroup();
        const cities = Array.from(
            { length: 120_000 },
            (_, i) => `City ${String(i).padStart(6, "0")} ${"x".repeat(88)}`,
        );
        for (let i = 0; i < cities.length; i += 10_000) {
            // Half of the names are also in the batch before.
            expect((await add(group, cities.slice(Math.max(0, i - 5_000), i + 10_000))).ok).toBe(true);
        }
        const last = cities.at(-1)!;
        await until(async () => {
            expect(await group.roots.one(KEY, async (root) => await root.page(last.slice(0, 11), 1))).toEqual([last]);
        }, 20_000);
        const read = await Array.fromAsync(allCities(group));
        expect(read.length).toBe(cities.length);
        expect(read).toEqual(cities);
        expect(read.reduce((size, { length }) => size + length, 0)).toBeGreaterThan(11_000_000);
    });

    it("should undo all the rows of a delta that fails, and try again", async ({ expect }) => {
        const group = cityGroup();
        const names = () => Array.fromAsync(allCities(group));
        expect(await names()).toEqual([]);
        const inRoot = (statement: string) =>
            group.roots.one(KEY, (root) =>
                runInDurableObject(root, (_, { storage }) => void storage.sql.exec(statement)),
            );
        await inRoot(
            `CREATE TRIGGER fail BEFORE INSERT ON cities WHEN new.name = 'Berlin' BEGIN SELECT RAISE(ABORT, 'simulated error'); END`,
        );
        await add(group, ["Athens", "Berlin", "Cairo"]);
        await until(async () =>
            expect((await group.roots.one(KEY, async (root) => await root.calls())).merge).toBeGreaterThan(1),
        );
        expect(await names()).toEqual([]);
        await inRoot("DROP TRIGGER fail");
        await until(async () => expect(await names()).toEqual(["Athens", "Berlin", "Cairo"]));
    });
});

describe("ShardedReducerDO with parts of rows", { timeout: 30_000 }, () => {
    const orderGroup = (minShards: number) =>
        new ShardedReducerDO(env.OrdersReducerDO, {
            shardGroupName: crypto.randomUUID(),
            flushIntervalMs: 20,
            ingest: {
                minShards,
                maxUnitsPerSecondPerShard: 1_000,
                rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
            },
        });

    // With 512 shards, almost all the parts go through a merge shard.
    it.for([1, 512])("should bring the parts of %d shards together in the root", async (minShards, { expect }) => {
        const group = orderGroup(minShards);
        const ids = Array.from({ length: 30 }, (_, i) => `order-${String(i).padStart(2, "0")}`);
        const parts = ids.flatMap((orderId, i) => [
            { orderId, customer: `c${i}` },
            { orderId, status: "paid" },
            { orderId, total: i === 0 ? null : i },
        ]);
        await Promise.all(parts.map(async (value) => expect((await group.send([{ key: "s", value }])).ok).toBe(true)));
        await group.send([{ key: "s2", value: { orderId: "other", total: 1 } }]);

        const expected = Object.fromEntries(
            ids.map((id, i) => [id, { customer: `c${i}`, status: "paid", total: i === 0 ? null : i }]),
        );
        await until(async () => expect(await group.get("s")).toEqual(expected));
        expect(Object.keys((await group.get("s"))!)).toEqual(ids);
        expect(await group.roots.one("s", async (root) => await root.order("s", "order-07"))).toEqual(
            expected["order-07"],
        );
        await until(async () => expect(await group.get("s2")).toEqual({ other: { total: 1 } }));

        const pairs = await group.roots.one("s", async (root) => await root.pairs("s"));
        expect(pairs).toEqual(ids.flatMap((a) => ids.map((b) => `${a}+${b}`)));

        await group.roots.one("s", (root) => root.reduceDelete("s"));
        expect(await group.get("s")).toBeUndefined();
        expect(await group.get("s2")).toEqual({ other: { total: 1 } });
    });
});

describe("ShardedReducerDO with many rows for each key", { timeout: 40_000 }, () => {
    const rowGroup = (flushIntervalMs = 20) => {
        const name = crypto.randomUUID();
        const stub = (shard: string) => env.RowsReducerDO.getByName(`${name}-${shard}`);
        const route: ReducerRoute = {
            group: name,
            numRootShards: 1,
            flushIntervalMs,
            finalMergeShards: 8,
            next: { layer: 1, shard: 0, numShards: 8 },
        };
        return {
            stub,
            root: stub("root-0"),
            /** Sends to an ingest shard, which sends to the merge shards. */
            send: (shard: number, value: FilePart | number[]) =>
                stub(`ingest-${shard}`).reduceIngest({ route, writes: [{ key: "k", value }] }),
            route,
        };
    };
    type RowGroup = ReturnType<typeof rowGroup>;

    const fileOf = (size: number) => Uint8Array.from({ length: size }, (_, i) => i * 31 + (i >> 9));
    const digest = async (bytes: Uint8Array<ArrayBuffer>) =>
        new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)).join();

    /** The number of rows and the digest of a file in the root. */
    const readFile = async ({ root }: RowGroup, size: number) => {
        const bytes = new Uint8Array(size);
        let [numRows, offset, after] = [0, 0, ""];
        for (let chunk; (chunk = await root.chunk("k", after)); numRows++) {
            bytes.set(new Uint8Array(chunk.bytes), offset);
            offset += chunk.bytes.byteLength;
            after = chunk.id;
        }
        return { numRows, digest: await digest(bytes) };
    };

    it("should move a write of 30 MB as many rows, also after a crash", async ({ expect }) => {
        const group = rowGroup(1_000);
        const sender = group.stub("ingest-16");
        const bytes = fileOf(30_000_000);
        expect((await group.send(16, { file: "f", bytes })).ok).toBe(true);
        expect((await sender.waitingKeys()).length).toBe(30);
        try {
            await sender.crash();
        } catch {
            // The call fails, because the Durable Object stops.
        }
        await runDurableObjectAlarm(group.stub("ingest-16"));
        const expected = { numRows: 30, digest: await digest(bytes) };
        await until(async () => expect(await readFile(group, bytes.length)).toEqual(expected), 20_000);
        await until(async () => expect(await group.stub("ingest-16").waitingRows()).toEqual([]));
        // One call has about 8 MB, because the limit is 32 MiB, and the rows of a call are in memory.
        const calls = await Promise.all(Array.from({ length: 8 }, (_, i) => group.stub(`merge1-${i}`).calls()));
        expect(calls.reduce((n, { merge }) => n + merge, 0)).toBeGreaterThanOrEqual(4);
    });

    it("should let a merge shard make other rows from the rows that it gets", async ({ expect }) => {
        const group = rowGroup();
        await group.root.configure({ holdMerges: true });
        const events = Array.from({ length: 3_000 }, (_, i) => i);
        const senders = Array.from({ length: 300 }, (_, i) => i);
        await Promise.all(senders.map((i) => group.send(16 + (i % 40), events.slice(i * 10, i * 10 + 10))));
        await until(async () => {
            const waiting = await Promise.all(
                senders.slice(0, 40).map((i) => group.stub(`ingest-${16 + i}`).waitingKeys()),
            );
            expect(waiting.flat()).toEqual([]);
        });
        await group.root.configure({});
        await until(async () => expect((await group.root.packs("k")).flat().length).toBe(events.length));
        const packs = await group.root.packs("k");
        expect(packs.flat().sort((a, b) => a - b)).toEqual(events);
        expect(packs.length).toBeLessThan(senders.length / 2);
        expect(Math.max(...packs.map((pack) => pack.length))).toBeLessThanOrEqual(PACK_SIZE);
    });

    it("should keep a row that changes while its old version is on the way", async ({ expect }) => {
        const { stub, root, route } = rowGroup();
        const sender = stub("ingest-0");
        const send = (byte: number) =>
            sender.reduceIngest({
                route: { ...route, next: undefined },
                writes: [{ key: "k", value: { file: "f", bytes: Uint8Array.of(byte) } }],
            });
        await root.configure({ holdMerges: true });
        await send(1);
        await until(async () => expect((await root.calls()).merge).toBe(1));
        await send(2);
        await send(3);
        expect(await sender.waitingRows()).toMatchObject([{ row: Uint8Array.of(1) }, { row: Uint8Array.of(3) }]);
        await root.configure({});
        await until(async () => expect(await sender.waitingRows()).toEqual([]));
        expect(new Uint8Array((await root.chunk("k", ""))!.bytes)).toEqual(Uint8Array.of(3));

        // The next instance finds both versions, and sends them in the same order.
        await root.configure({ failMerges: true });
        await send(4);
        await until(async () => expect((await root.calls()).merge).toBeGreaterThan(2));
        await send(5);
        expect(await sender.waitingRows()).toMatchObject([{ row: Uint8Array.of(4) }, { row: Uint8Array.of(5) }]);
        try {
            await sender.crash();
        } catch {
            // The call fails, because the Durable Object stops.
        }
        await root.configure({});
        await runDurableObjectAlarm(stub("ingest-0"));
        await until(async () => expect(await stub("ingest-0").waitingRows()).toEqual([]));
        expect(new Uint8Array((await root.chunk("k", ""))!.bytes)).toEqual(Uint8Array.of(5));
    });

    it.for(["throw", "async", "lazy"] as const)(
        "should undo the writes of a function that fails (%s)",
        async (failure, { expect }) => {
            const { stub, root, send, route } = rowGroup();
            const [ingest, merge] = [stub("ingest-16"), stub("merge1-0")];
            const error = failure === "throw" ? "simulated reducer error" : "must be synchronous";

            await ingest.fail(failure);
            let message = "";
            try {
                await send(16, [1]);
            } catch (thrown) {
                message = String(thrown);
            }
            expect(message).toContain(error);
            expect(await ingest.log()).toEqual([]);
            expect(await ingest.waitingRows()).toEqual([]);

            await merge.fail(failure);
            const toMerge = { route: { ...route, next: undefined }, keys: [["k", [["a", [1]]]]] } as const;
            expect(await merge.reduceMerge(structuredClone(toMerge) as any)).toMatchObject({
                ok: true,
                value: [["k", expect.stringContaining(error)]],
            });
            expect(await merge.log()).toEqual([]);
            expect(await merge.waitingRows()).toEqual([]);

            await root.fail(failure);
            const toRoot = { keys: [["k", [["a", [1]]]]] };
            expect(await root.reduceMerge(toRoot as any)).toMatchObject({
                value: [["k", expect.stringContaining(error)]],
            });
            expect(await root.log()).toEqual([]);
            expect(await root.packs("k")).toEqual([]);

            await root.fail();
            expect(await root.reduceMerge(toRoot as any)).toMatchObject({ ok: true, value: [] });
            expect(await root.log()).toEqual(["applyToRoot"]);
            expect(await root.packs("k")).toEqual([[1]]);
        },
    );
});
