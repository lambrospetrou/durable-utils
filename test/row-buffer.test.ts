import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import { RowBuffer, RowsView, type RefusedKey, type ReducerRow } from "../src/row-buffer";
import type { WorkResult } from "../src/work-budget";

type Call = { target: string; keys: [key: string, rows: ReducerRow<any>[]][] };
type Reply = WorkResult<RefusedKey[]>;
const TAKEN: Reply = { ok: true, value: [], cost: 1 };

/** Runs the test in a Durable Object, with a buffer that sends to this function. The target is the first letter of the key. */
function withBuffer(
    test: (context: {
        storage: DurableObjectStorage;
        calls: Call[];
        put: (key: string, id: string, row: unknown) => void;
        open: (durable?: boolean, storage?: DurableObjectStorage) => RowBuffer<any>;
        stored: () => unknown[];
        /** The number of times that a flush looked at a key. */
        looks: () => number;
    }) => Promise<void>,
    reply: (call: Call, numCalls: number) => Reply | Promise<Reply> = () => TAKEN,
    { flushIntervalMs = 10, maxRowsPerBatch = 4 } = {},
) {
    let looks = 0;
    return runInDurableObject(env.ElasticDO.getByName(crypto.randomUUID()), async (_, { storage }) => {
        const calls: Call[] = [];
        const open = (durable = true, bufferStorage: DurableObjectStorage = storage) =>
            new RowBuffer<any>(bufferStorage, {
                prefix: "p:",
                durable,
                maxRowsPerBatch,
                flushIntervalMs: () => flushIntervalMs,
                targetOf: (key) => (looks++, key[0]!),
                send: async (target, keys) => {
                    const call = { target, keys: structuredClone(keys) };
                    calls.push(call);
                    return await reply(call, calls.length);
                },
            });
        const buffer = open();
        await test({
            storage,
            calls,
            put: (key, id, row) => buffer.change([{ key }], (rows) => rows.put(id, row)),
            open,
            stored: () => Array.from(storage.kv.list({ prefix: "p:" }), ([, row]) => row),
            looks: () => looks,
        });
        await storage.deleteAlarm();
    });
}

// Some tests leave rows that no target takes. Their Durable Objects still log errors while the test runner stops, and the runner
// fails after a log at that time.
vi.spyOn(console, "error").mockImplementation(() => {});

const until = (assertion: () => void) => vi.waitFor(assertion, { timeout: 5_000, interval: 5 });

describe("RowBuffer", () => {
    it("should send one batch to each target, and delete the rows", async ({ expect }) => {
        await withBuffer(async ({ calls, put, stored }) => {
            put("a1", "x", 0);
            put("a2", "x", 2);
            put("b1", "x", 3);
            put("a1", "x", 1);
            expect(stored()).toEqual([1, 2, 3]);
            await until(() => expect(stored()).toEqual([]));
            expect(calls).toEqual([
                {
                    target: "a",
                    keys: [
                        ["a1", [["x", 1]]],
                        ["a2", [["x", 2]]],
                    ],
                },
                { target: "b", keys: [["b1", [["x", 3]]]] },
            ]);
        });
    });

    it("should send the rows of a large key in more than one batch", async ({ expect }) => {
        await withBuffer(async ({ calls, put, stored }) => {
            for (let i = 0; i < 10; i++) put("a", `${i}`, i);
            await until(() => expect(stored()).toEqual([]));
            expect(calls.map(({ keys }) => keys[0]![1].map(([, row]) => row))).toEqual([
                [0, 1, 2, 3],
                [4, 5, 6, 7],
                [8, 9],
            ]);
        });
    });

    it("should send the same rows again after an error, and the changes after them", async ({ expect }) => {
        const failed = Promise.withResolvers<void>();
        await withBuffer(
            async ({ calls, put, stored }) => {
                put("a", "x", 1);
                await until(() => expect(calls.length).toBe(1));
                put("a", "x", 2);
                expect(stored()).toEqual([1, 2]);
                failed.reject(new Error("simulated error"));
                await until(() => expect(stored()).toEqual([]));
                expect(calls.map(({ keys }) => keys[0]![1])).toEqual([[["x", 1]], [["x", 1]], [["x", 2]]]);
            },
            async (_, numCalls) => {
                if (numCalls === 1) await failed.promise;
                return TAKEN;
            },
        );
    });

    it("should try a refused key alone, and not delay the other keys", async ({ expect }) => {
        await withBuffer(
            async ({ calls, put, stored }) => {
                put("a-bad", "x", 1);
                put("a-good", "x", 2);
                await until(() => expect(calls.length).toBeGreaterThan(2));
                expect(stored()).toEqual([1]);
                expect(calls.slice(1).every(({ keys }) => keys.length === 1 && keys[0]![0] === "a-bad")).toBe(true);
                put("a-good", "x", 3);
                await until(() => expect(calls.some(({ keys }) => keys[0]![1][0]![1] === 3)).toBe(true));
            },
            ({ keys }) => ({ ...TAKEN, value: keys.filter(([key]) => key === "a-bad").map(([key]) => [key, "no"]) }),
        );
    });

    it("should find both versions of a row in the next instance", async ({ expect }) => {
        let isDown = true;
        await withBuffer(
            async ({ storage, calls, put, open, stored }) => {
                put("a", "x", 1);
                await until(() => expect(calls.length).toBe(1));
                put("a", "x", 2);
                const rows = [...storage.kv.list({ prefix: "p:" })];
                isDown = false;
                await until(() => expect(stored()).toEqual([]));
                rows.forEach(([key, row]) => storage.kv.put(key, row));
                calls.length = 0;

                const next = open();
                expect(next.numRows).toBe(2);
                await next.alarm();
                await until(() => expect(stored()).toEqual([]));
                expect(calls.map(({ keys }) => keys[0]![1])).toEqual([[["x", 1]], [["x", 2]]]);
            },
            () => {
                if (isDown) throw new Error("simulated error");
                return TAKEN;
            },
        );
    });

    it("should undo all the changes after an error, and keep nothing in storage when it is not durable", async ({
        expect,
    }) => {
        await withBuffer(async ({ storage, calls, open, stored }) => {
            for (const durable of [true, false]) {
                calls.length = 0;
                const buffer = open(durable);
                const change = (fail: boolean) => () =>
                    buffer.change([{ key: "a" }, { key: "b" }], (rows, { key }) => {
                        rows.put("x", 1);
                        storage.kv.put(`own-${durable}`, 1);
                        if (fail && key === "b") throw new Error("simulated error");
                    });
                expect(change(true)).toThrowError("simulated error");
                expect([buffer.numRows, stored(), storage.kv.get(`own-${durable}`)]).toEqual([0, [], undefined]);
                change(false)();
                expect([buffer.numRows, stored()]).toEqual([2, durable ? [1, 1] : []]);
                await until(() => expect([buffer.numRows, calls.length]).toEqual([0, 2]));
            }
        });
    });

    it("should not wait for a slow target before it sends to the others", async ({ expect }) => {
        const slow = Promise.withResolvers<void>();
        await withBuffer(
            async ({ calls, put, stored }) => {
                put("a1", "x", 1);
                await until(() => expect(calls.length).toBe(1));
                put("b", "x", 2);
                put("a1", "x", 3);
                put("a2", "x", 4);
                await until(() => expect(stored()).toEqual([1, 3, 4]));
                await scheduler.wait(50);
                // The slow target gets no other call at the same time.
                expect(calls.map(({ target }) => target)).toEqual(["a", "b"]);
                slow.resolve();
                await until(() => expect(stored()).toEqual([]));
                expect(calls.slice(2).flatMap(({ keys }) => keys)).toEqual([
                    ["a2", [["x", 4]]],
                    ["a1", [["x", 3]]],
                ]);
            },
            async ({ target }) => {
                if (target === "a") await slow.promise;
                return TAKEN;
            },
        );
    });

    it("should limit the bytes of all the running calls", async ({ expect }) => {
        const bytesOf = ({ keys }: Call) => keys.flatMap(([, rows]) => rows).reduce((n, [, row]) => n + row.length, 0);
        let [bytes, maxBytes, sent] = [0, 0, 0];
        await withBuffer(
            async ({ put, stored }) => {
                for (const target of "abcdefghijkl") {
                    for (const id of "123") put(target, id, new Uint8Array(3_000_000));
                }
                await until(() => expect(sent).toBe(36 * 3_000_000));
                await until(() => expect(stored()).toEqual([]));
                expect(maxBytes).toBeGreaterThan(12_000_000);
                expect(maxBytes).toBeLessThan(32_000_000);
            },
            async (call) => {
                bytes += bytesOf(call);
                maxBytes = Math.max(maxBytes, bytes);
                await scheduler.wait(10);
                bytes -= bytesOf(call);
                sent += bytesOf(call);
                return TAKEN;
            },
        );
    });

    it("should count the full buffer of a small view", async ({ expect }) => {
        await withBuffer(async ({ calls, put, stored }) => {
            const chunk = new Uint8Array(5_000_000);
            for (let i = 0; i < 4; i++) put("a", `${i}`, chunk.subarray(i, i + 1));
            await until(() => expect(stored()).toEqual([]));
            expect(calls.map(({ keys }) => keys[0]![1].length)).toEqual([2, 2]);
        });
    });

    it("should send the refused keys in one call", async ({ expect }) => {
        let [running, maxRunning] = [0, 0];
        await withBuffer(
            async ({ calls, put }) => {
                for (let i = 0; i < 12; i++) put(`a${i}`, "x", i);
                await until(() => expect(calls.length).toBeGreaterThan(8));
                expect(maxRunning).toBeLessThanOrEqual(2);
                expect(Math.max(...calls.slice(3).map(({ keys }) => keys.length))).toBeGreaterThan(1);
            },
            async ({ keys }) => {
                maxRunning = Math.max(maxRunning, ++running);
                await scheduler.wait(1);
                running--;
                return { ...TAKEN, value: keys.map(([key]) => [key, "no"]) };
            },
        );
    });

    it("should not send more often to the other targets while some are slow", async ({ expect }) => {
        await withBuffer(
            async ({ calls, put }) => {
                const end = Date.now() + 1_000;
                for (let i = 0; Date.now() < end; i++) {
                    for (const target of "abcdefghi") put(`${target}${i}`, "x", i);
                    await scheduler.wait(5);
                }
                // 20 flushes in this time.
                expect(calls.filter(({ target }) => target === "a").length).toBeLessThan(35);
            },
            async ({ target }) => {
                if (target !== "a") await scheduler.wait(60 + (target.charCodeAt(0) % 10) * 3);
                return TAKEN;
            },
            { flushIntervalMs: 50, maxRowsPerBatch: 500 },
        );
    });

    it("should let many refused keys share a flush", async ({ expect }) => {
        await withBuffer(
            async ({ put, looks }) => {
                for (let i = 0; i < 1_000; i++) put(`a${i}`, "x", i);
                await scheduler.wait(1_000);
                expect(looks()).toBeGreaterThan(2_000);
                expect(looks()).toBeLessThan(35_000);
            },
            ({ keys }) => ({ ...TAKEN, value: keys.map(([key]) => [key, "no"]) }),
            { flushIntervalMs: 50, maxRowsPerBatch: 500 },
        );
    });

    it("should wait before the next batch of a target with many rows", async ({ expect }) => {
        await withBuffer(
            async ({ calls, put, stored }) => {
                for (let i = 0; i < 12; i++) put("a", `${i}`, i);
                await until(() => expect(calls.length).toBe(1));
                await scheduler.wait(30);
                expect(calls.length).toBe(1);
                await until(() => expect(stored()).toEqual([]));
                expect(calls.map(({ keys }) => keys[0]![1].length)).toEqual([4, 4, 4]);
            },
            () => TAKEN,
            { flushIntervalMs: 60 },
        );
    });

    it("should wait longer after each rejection", async ({ expect }) => {
        await withBuffer(
            async ({ calls, put, stored }) => {
                put("a", "x", 1);
                await scheduler.wait(600);
                expect(calls.length).toBeGreaterThan(2);
                expect(calls.length).toBeLessThan(12);
                expect(stored()).toEqual([1]);
            },
            () => ({ ok: false, rejectedBy: "budget", cost: 0 }),
        );
    });

    it("should send the rows again when it cannot delete them", async ({ expect }) => {
        await withBuffer(async ({ storage, calls, open, stored }) => {
            let transactions = 0;
            const failing = {
                kv: storage.kv,
                transactionSync: <T>(fn: () => T) => {
                    if (++transactions === 2) throw new Error("simulated storage error");
                    return storage.transactionSync(fn);
                },
            } as DurableObjectStorage;
            const buffer = open(true, failing);
            buffer.change([{ key: "a" }], (rows) => rows.put("x", 1));
            await until(() => expect(calls.length).toBe(1));
            await until(() => expect(buffer.numRows).toBe(0));
            expect(calls.length).toBe(2);
            expect(stored()).toEqual([]);
        });
    });

    it("should refuse a name that the storage changes", async ({ expect }) => {
        await withBuffer(async ({ put, stored }) => {
            for (const [key, id] of [
                ["a", "order 😀".slice(0, 7)],
                ["a\uDE00", "x"],
            ] as const) {
                expect(() => put(key, id, 1)).toThrowError("not valid Unicode");
            }
            put("a😀", "😀", 1);
            expect(stored()).toEqual([1]);
            await until(() => expect(stored()).toEqual([]));
        });
    });

    it("should list the rows with their changes, also when the loop changes them", ({ expect }) => {
        const stored = new Map<string, number | null>([
            ["a", 1],
            ["b", 2],
            ["c", 3],
            ["d", null],
        ]);
        const rows = new RowsView<number | null>({ get: (id) => stored.get(id), list: () => stored });
        rows.put("b", 20);
        rows.put("e", 5);
        rows.delete("e");
        rows.put("f", 6);
        const seen = [];
        for (const [id, row] of rows.list()) {
            seen.push([id, row]);
            rows.put(`${id}-new`, row);
            rows.delete(id);
            if (id === "a") rows.delete("c");
        }
        expect(seen).toEqual([
            ["a", 1],
            ["d", null],
            ["b", 20],
            ["f", 6],
        ]);
        expect(Array.from(rows.list(), ([id]) => id)).toEqual(["a-new", "d-new", "b-new", "f-new"]);
        expect(rows.get("a")).toBeUndefined();
        expect(rows.get("d-new")).toBeNull();
    });
});
