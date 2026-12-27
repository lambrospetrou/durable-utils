import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import { ShardedReducerDO } from "../src/do-reducer";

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

const until = (assertion: () => Promise<void>, timeout = 5_000) => vi.waitFor(assertion, { timeout, interval: 50 });

describe("ShardedReducerDO with a table in the root", { timeout: 30_000 }, () => {
    it("should keep one row for each city, and no value", async ({ expect }) => {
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
