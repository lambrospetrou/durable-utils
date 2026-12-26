// Runs one scenario on each layout, at the same time, and prints one JSON line for each run. See README.md.
//   BENCH_URL=... BENCH_TOKEN=... node run.mjs <units per second> <writes per send> [seconds] [maxShards] [layouts]
import { randomUUID } from "node:crypto";

const { BENCH_URL, BENCH_TOKEN, MIN_SHARDS = "0" } = process.env;
const [units, batch, seconds = "20", maxShards = "0", layouts = "levels,elastic-layer,pinned-layer"] =
    process.argv.slice(2);
const KEYS = 20;
const SENDS_PER_CALLER = 40;
const WARM_UP_SECONDS = Math.min(8, Math.floor(seconds / 2));

async function call(path, params) {
    const response = await fetch(`${BENCH_URL}${path}?${new URLSearchParams(params)}`, {
        headers: { authorization: `Bearer ${BENCH_TOKEN}` },
    });
    if (!response.ok)
        throw new Error(
            `${path}: ${response.status} ${(await response.text()).replace(/<(style|script)[^]*?<\/\1>|<[^>]*>|\s+/g, " ").slice(0, 1_000)}`,
        );
    return await response.json();
}

function percentiles(pairs) {
    const counts = new Map();
    for (const [value, count] of pairs) counts.set(value, (counts.get(value) ?? 0) + count);
    const sorted = [...counts].sort((a, b) => a[0] - b[0]);
    const total = sorted.reduce((sum, [, count]) => sum + count, 0);
    const at = (fraction) => {
        let seen = 0;
        return sorted.find(([, count]) => (seen += count) >= fraction * total)?.[0];
    };
    return { p50: at(0.5), p90: at(0.9), p99: at(0.99), max: sorted.at(-1)?.[0] };
}

const sum = (items, name) => items.reduce((total, item) => total + item[name], 0);

async function run(name) {
    // For example `elastic-layer:16:100:4`, with `minShards`, `maxUnitsPerSecondPerShard`, and `maxAttempts` of the merge group.
    const [layout, ...numbers] = name.split(":");
    const [mergeMin, mergeUnits, mergeAttempts] = numbers.map(Number);
    const elasticLayer = JSON.stringify({
        minShards: mergeMin,
        maxUnitsPerSecondPerShard: mergeUnits,
        maxAttempts: mergeAttempts,
    });
    const group = `${layout}-${randomUUID()}`;
    const params = { group, minShards: MIN_SHARDS, maxShards, layout, elasticLayer };
    const callers = Math.max(4, Math.ceil(units / batch / SENDS_PER_CALLER));
    const startAt = Date.now() + 3_000;
    const load = { ...params, sends: units / batch / callers, batch, seconds, keys: KEYS, startAt };
    const replies = await Promise.all(Array.from({ length: callers }, () => call("/load", load)));

    const accepted = sum(replies, "accepted");
    let delays;
    let inRoot;
    const deadline = Date.now() + 15_000;
    do {
        delays = await call("/delays", params);
        inRoot = delays.flatMap(([, buckets]) => buckets).reduce((total, [, count]) => total + count, 0);
    } while (inRoot < accepted && Date.now() < deadline);

    const shards = [...new Set(replies.flatMap((reply) => reply.shards))].sort((a, b) => a - b);
    const { ingest, merge, root, colos } = await call("/stats", { ...params, shards: shards.join() });
    const inMs = ({ p50, p90, p99, max }) => ({ p50: p50 * 10, p90: p90 * 10, p99: p99 * 10, max: max * 10 });
    const isWarm = ([second]) => second >= Math.floor(startAt / 1_000) + WARM_UP_SECONDS;
    const all = [...ingest, ...merge];
    const requests = sum(replies, "attempts") + sum(all, "merges") + sum(all, "rejectedMerges") + root.merges;
    return {
        layout: name,
        units: Number(units),
        batch: Number(batch),
        ingestShards: ingest.length,
        mergeShards: merge.length,
        // The writes that are not in the root. After an error, it is not certain that a write is in a shard.
        missing: accepted - inRoot,
        rejectedPercent: +((100 * sum(replies, "rejected")) / (units * seconds)).toFixed(2),
        errors: sum(replies, "errors"),
        errorSeconds: replies
            .flatMap((reply) => reply.errorSeconds)
            .reduce((all, [second, count]) => ({ ...all, [second]: (all[second] ?? 0) + count }), {}),
        error: replies.find((reply) => reply.error)?.error,
        sendMs: percentiles(replies.flatMap((reply) => reply.latencies)),
        visibleMs: inMs(percentiles(delays.filter(isWarm).flatMap(([, buckets]) => buckets))),
        warmUpVisibleMs: inMs(percentiles(delays.filter((delay) => !isWarm(delay)).flatMap(([, buckets]) => buckets))),
        rejectedMergesPercent: +(
            (100 * sum(all, "rejectedMerges")) /
            (sum(all, "merges") + sum(all, "rejectedMerges") || 1)
        ).toFixed(1),
        peakMergesPerSecond: {
            root: root.peakMergesPerSecond,
            other: Math.max(0, ...all.map((s) => s.peakMergesPerSecond)),
        },
        // The merge shards from the first: accepted and rejected calls, and the most calls in one second.
        mergeShardCalls: merge
            .map((shard) => `${shard.merges}+${shard.rejectedMerges}/${shard.peakMergesPerSecond}`)
            .join(" "),
        senderHot: sum(ingest, "hot"),
        requestsPerSend: +(requests / ((units / batch) * seconds)).toFixed(3),
        colos: {
            callers: [...new Set(replies.map((reply) => reply.colo))].join(),
            objects: [...new Set(colos)].join(),
        },
    };
}

await Promise.all(layouts.split(",").map(async (layout) => console.log(JSON.stringify(await run(layout)))));
