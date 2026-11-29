// A real world `ShardedReducerDO` scenario used by `do-reducer-api-usage.test.ts` and `ApiUsageReducerDO`:
// per-customer API usage metering.
//
// Every request that an API gateway Worker serves produces a `RequestLog`. The logs of a customer come from many
// clients and colos at once, far more than one Durable Object can write, so they are spread across the ingest
// Durable Objects by client, and reduced into one `UsageSummary` per customer on its root Durable Object. Billing,
// quota checks, and dashboards then read the summary of a customer with a single call.
//
// The reducer shows the parts of a non-trivial aggregation:
// - Filtering: health checks and internal monitoring traffic are not billable, and the `ingest` operator drops them
//   by returning `undefined`.
// - Validation: a log with a negative latency is a bug in the gateway, and the `ingest` operator throws, which
//   rejects all the writes of the call.
// - Several mergeable accumulators in one value: counters, a fixed-bucket latency histogram (for percentiles), a
//   HyperLogLog sketch (for an approximate count of unique clients), and per-endpoint counts.
// - Derived fields: the root computes the error rate, the latency percentiles, the unique client estimate, and the
//   top endpoints in `apply`, so that reads need no extra work.
//
// All the accumulators are associative and commutative, as `ShardedReducerDOPeer` requires. The HyperLogLog
// registers merge with `max`, which is also idempotent, so the unique client estimate is not affected by a delta that
// is delivered twice. The counters are not idempotent (see "at-least-once" in `src/do-reducer.ts`).

import { hash32 } from "../src/internal/xxhash";
import type { ShardedReducerDOOperators } from "../src/do-reducer";

export interface RequestLog {
    customerId: string;
    clientId: string;
    path: string;
    status: number;
    bytes: number;
    latencyMs: number;
    userAgent: string;
}

export interface UsageDelta {
    requests: number;
    errors4xx: number;
    errors5xx: number;
    bytes: number;
    /** Counts per latency bucket, see `LATENCY_BUCKETS_MS`. */
    latency: number[];
    /** HyperLogLog registers of the client ids. */
    clients: number[];
    /** Request counts per path. */
    paths: Record<string, number>;
}

export interface UsageSummary extends UsageDelta {
    errorRate: number;
    p50Ms: number;
    p99Ms: number;
    uniqueClients: number;
    topPaths: Array<[path: string, requests: number]>;
}

/** Upper bounds of the latency histogram buckets, the last bucket holds everything slower. */
export const LATENCY_BUCKETS_MS = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, Infinity];

// 2^8 registers give a standard error of about 1.04 / sqrt(256) = 6.5%.
const HLL_BITS = 8;
const HLL_REGISTERS = 1 << HLL_BITS;
const HLL_SEED = 0x5eed;

/** Logs that are not billable usage, and that the `ingest` operator drops. */
export function isBillable(log: RequestLog): boolean {
    return log.path !== "/health" && !log.userAgent.startsWith("internal-monitor/");
}

export function emptyUsage(): UsageDelta {
    return {
        requests: 0,
        errors4xx: 0,
        errors5xx: 0,
        bytes: 0,
        latency: new Array(LATENCY_BUCKETS_MS.length).fill(0),
        clients: new Array(HLL_REGISTERS).fill(0),
        paths: {},
    };
}

function latencyBucket(latencyMs: number): number {
    return LATENCY_BUCKETS_MS.findIndex((upperBound) => latencyMs <= upperBound);
}

function addClient(registers: number[], clientId: string): void {
    const h = hash32(clientId, HLL_SEED);
    const index = h >>> (32 - HLL_BITS);
    // Position of the first set bit in the remaining bits, 1-based.
    const rest = (h << HLL_BITS) >>> 0;
    const rank = rest === 0 ? 32 - HLL_BITS + 1 : Math.clz32(rest) + 1;
    if (rank > registers[index]) {
        registers[index] = rank;
    }
}

export function estimateUniqueClients(registers: number[]): number {
    const m = registers.length;
    const alpha = 0.7213 / (1 + 1.079 / m);
    let sum = 0;
    let zeros = 0;
    for (const r of registers) {
        sum += 2 ** -r;
        if (r === 0) {
            zeros++;
        }
    }
    const estimate = (alpha * m * m) / sum;
    // Linear counting for small cardinalities.
    if (estimate <= 2.5 * m && zeros > 0) {
        return Math.round(m * Math.log(m / zeros));
    }
    return Math.round(estimate);
}

function latencyPercentile(buckets: number[], q: number): number {
    const total = buckets.reduce((a, b) => a + b, 0);
    let seen = 0;
    for (let i = 0; i < buckets.length; i++) {
        seen += buckets[i];
        if (seen >= q * total) {
            return LATENCY_BUCKETS_MS[i];
        }
    }
    return LATENCY_BUCKETS_MS[LATENCY_BUCKETS_MS.length - 1];
}

// Returns a new delta, the operators never change their inputs.
function addLog(current: UsageDelta, log: RequestLog): UsageDelta {
    const delta: UsageDelta = {
        ...current,
        latency: [...current.latency],
        clients: [...current.clients],
        paths: { ...current.paths },
    };
    delta.requests++;
    if (log.status >= 500) {
        delta.errors5xx++;
    } else if (log.status >= 400) {
        delta.errors4xx++;
    }
    delta.bytes += log.bytes;
    delta.latency[latencyBucket(log.latencyMs)]++;
    addClient(delta.clients, log.clientId);
    delta.paths[log.path] = (delta.paths[log.path] ?? 0) + 1;
    return delta;
}

function combineUsage(a: UsageDelta, b: UsageDelta): UsageDelta {
    const paths = { ...a.paths };
    for (const [path, count] of Object.entries(b.paths)) {
        paths[path] = (paths[path] ?? 0) + count;
    }
    return {
        requests: a.requests + b.requests,
        errors4xx: a.errors4xx + b.errors4xx,
        errors5xx: a.errors5xx + b.errors5xx,
        bytes: a.bytes + b.bytes,
        latency: a.latency.map((count, i) => count + b.latency[i]),
        clients: a.clients.map((r, i) => Math.max(r, b.clients[i])),
        paths,
    };
}

export function summarizeUsage(delta: UsageDelta): UsageSummary {
    return {
        ...delta,
        errorRate: delta.requests === 0 ? 0 : (delta.errors4xx + delta.errors5xx) / delta.requests,
        p50Ms: latencyPercentile(delta.latency, 0.5),
        p99Ms: latencyPercentile(delta.latency, 0.99),
        uniqueClients: estimateUniqueClients(delta.clients),
        topPaths: Object.entries(delta.paths)
            .sort(([pathA, a], [pathB, b]) => b - a || pathA.localeCompare(pathB))
            .slice(0, 3),
    };
}

/**
 * Reduces the logs of one customer directly, without Durable Objects, to compute the expected summary in the tests.
 */
export function reduceLogsLocally(logs: RequestLog[]): UsageSummary {
    return summarizeUsage(logs.filter(isBillable).reduce(addLog, emptyUsage()));
}

export const apiUsageOperators: ShardedReducerDOOperators<RequestLog, UsageDelta, UsageSummary> = {
    ingest: (current, log) => {
        if (log.latencyMs < 0) {
            throw new Error(`Invalid request log of '${log.customerId}': negative latency`);
        }
        // `undefined` drops the log, and leaves the pending delta as it is.
        return isBillable(log) ? addLog(current ?? emptyUsage(), log) : undefined;
    },
    combine: combineUsage,
    // The stored state includes the derived fields, which are recomputed from the merged accumulators.
    apply: (state, delta) => summarizeUsage(state === undefined ? delta : combineUsage(state, delta)),
};
