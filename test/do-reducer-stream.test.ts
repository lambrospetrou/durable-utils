import { env } from "cloudflare:workers";
import { describe, it, vi } from "vitest";
import { ShardedReducerDO } from "../src/do-reducer";
import { sendLines } from "./reducer-stream";

const NUM_KEYS = 50;
const NUM_LINES = 3_333;

/** The lines are not at the borders of the chunks. */
function linesStream(failAt = Infinity): ReadableStream<Uint8Array> {
    const text = Array.from({ length: NUM_LINES }, (_, i) => `ключ-${i % NUM_KEYS} ${i % 7}`).join("\n");
    const bytes = new TextEncoder().encode(text);
    let offset = 0;
    return new ReadableStream({
        type: "bytes",
        pull(controller) {
            if (offset >= failAt) {
                controller.error(new Error("the upload stopped"));
            } else if (offset < bytes.length) {
                controller.enqueue(bytes.slice(offset, (offset += 1_001)));
            } else {
                controller.close();
            }
        },
    });
}

const expected = Array.from({ length: NUM_KEYS }, () => 0);
for (let i = 0; i < NUM_LINES; i++) expected[i % NUM_KEYS]! += i % 7;

const groupOf = (shardGroupName: string) =>
    new ShardedReducerDO(env.CounterReducerDO, {
        shardGroupName,
        flushIntervalMs: 20,
        ingest: {
            maxUnitsPerSecondPerShard: 1_000,
            rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
        },
    });
const totals = (group: ReturnType<typeof groupOf>) =>
    Promise.all(expected.map(async (_, i) => (await group.get(`ключ-${i}`)) ?? 0));
const until = (assertion: () => Promise<void>) => vi.waitFor(assertion, { timeout: 10_000, interval: 50 });

describe("ShardedReducerDO with a stream", { timeout: 30_000 }, () => {
    it("should reduce a stream that a Worker reads", async ({ expect }) => {
        const group = groupOf(crypto.randomUUID());
        expect(await sendLines(group, linesStream())).toBe(NUM_LINES);
        await until(async () => expect(await totals(group)).toEqual(expected));
    });

    it("should reduce a stream that a Durable Object reads", async ({ expect }) => {
        const name = crypto.randomUUID();
        expect(await env.UploadDO.getByName(name).upload(name, linesStream())).toBe(NUM_LINES);
        await until(async () => expect(await totals(groupOf(name))).toEqual(expected));
    });

    it("should keep the batches before the end of a stream that breaks", async ({ expect }) => {
        const group = groupOf(crypto.randomUUID());
        await expect(sendLines(group, linesStream(20_000))).rejects.toThrow("the upload stopped");
        const sum = async () => (await totals(group)).reduce((a, b) => a + b, 0);
        await until(async () => expect(await sum()).toBeGreaterThan(0));
        expect(await sum()).toBeLessThan(expected.reduce((a, b) => a + b, 0));
    });
});
