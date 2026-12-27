// An example of a `ShardedReducerDO` that gets its writes from a stream. The code that reads the stream can run in a Worker, or
// in a Durable Object such as `UploadDO`. It sends small batches, so it never has the full stream in memory.
//
// - Each batch goes to an ingest shard of its own, so one large stream uses many shards.
// - The loop waits for each `send()`, and the stream waits for the loop. So a busy group slows the sender down.
// - The full stream is not one transaction. When the stream breaks, the batches before stay. To send the stream again, use a
//   reducer that can get a write two times, such as a set, or rows with an ID from the file and the line.

import type { ReducerWrite, ShardedReducerDO } from "../src/do-reducer";
import type { CounterReducerDO } from "./workers-test";

const LINES_PER_BATCH = 100;

async function* readLines(body: ReadableStream<Uint8Array>): AsyncGenerator<string> {
    const decoder = new TextDecoder();
    let rest = "";
    for await (const bytes of body) {
        const lines = (rest + decoder.decode(bytes, { stream: true })).split("\n");
        rest = lines.pop()!;
        yield* lines;
    }
    rest += decoder.decode();
    if (rest) yield rest;
}

/** Sends the lines `<key> <count>` of the stream to the group, and returns the number of lines. */
export async function sendLines(
    group: ShardedReducerDO<CounterReducerDO>,
    body: ReadableStream<Uint8Array>,
): Promise<number> {
    let numLines = 0;
    let writes: ReducerWrite<number>[] = [];
    const sendBatch = async () => {
        // No shard took a rejected batch, so it is safe to send it again.
        while (!(await group.send(writes)).ok) {
            await scheduler.wait(100);
        }
        numLines += writes.length;
        writes = [];
    };
    for await (const line of readLines(body)) {
        const [key, count] = line.split(" ");
        writes.push({ key: key!, value: Number(count) });
        if (writes.length === LINES_PER_BATCH) await sendBatch();
    }
    if (writes.length > 0) await sendBatch();
    return numLines;
}
