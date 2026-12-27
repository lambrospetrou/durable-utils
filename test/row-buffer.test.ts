import { runInDurableObject } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import { RowBuffer, RowsView, type RefusedKey, type ReducerRow } from "../src/row-buffer";
import type { WorkResult } from "../src/work-budget";

type Call = { target: string; keys: [key: string, rows: ReducerRow<number>[]][] };
type Reply = WorkResult<RefusedKey[]>;
const TAKEN: Reply = { ok: true, value: [], cost: 1 };

/** Runs the test in a Durable Object, with a buffer that sends to this function. The target is the first letter of the key. */
function withBuffer(
    test: (context: {
        storage: DurableObjectStorage;
        calls: Call[];
        put: (key: string, id: string, row: number) => void;
        open: (durable?: boolean) => RowBuffer<number>;
        stored: () => unknown[];
    }) => Promise<void>,
    reply: (call: Call, numCalls: number) => Reply | Promise<Reply> = () => TAKEN,
) {
    return runInDurableObject(env.ElasticDO.getByName(crypto.randomUUID()), async (_, { storage }) => {
        const calls: Call[] = [];
        const open = (durable = true) =>
            new RowBuffer<number>(storage, {
                prefix: "p:",
                durable,
                maxRowsPerBatch: 4,
                flushIntervalMs: () => 10,
                targetOf: (key) => key[0]!,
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
