import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import { ShardedReducerDO, ShardedReducerDOSendOptions } from "../src/do-reducer";
import { isBillable, reduceLogsLocally, RequestLog, UsageSummary } from "./reducer-api-usage";
import type { ApiUsageReducerDO } from "./workers-test";

type ApiUsageReducer = ShardedReducerDO<ApiUsageReducerDO>;

// Per-customer API usage metering with `ShardedReducerDO`, see `./reducer-api-usage.ts` for the reducer.

// Deterministic pseudo-random numbers (mulberry32), so that every run sends the same logs.
function seededRandom(seed: number): () => number {
    let a = seed >>> 0;
    return () => {
        a = (a + 0x6d2b79f5) >>> 0;
        let t = a;
        t = Math.imul(t ^ (t >>> 15), t | 1);
        t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

interface CustomerProfile {
    customerId: string;
    /** Share of all the traffic. */
    weight: number;
    clients: number;
}

const CUSTOMERS: CustomerProfile[] = [
    // One hot customer with most of the traffic, the case that one Durable Object per customer cannot keep up with.
    { customerId: "acme", weight: 0.55, clients: 400 },
    { customerId: "globex", weight: 0.2, clients: 150 },
    { customerId: "initech", weight: 0.15, clients: 80 },
    { customerId: "umbrella", weight: 0.1, clients: 25 },
];
const PATHS = ["/v1/orders", "/v1/users", "/v1/search", "/v1/checkout", "/health"];

function generateLogs(count: number, random: () => number): RequestLog[] {
    const pick = <T>(items: T[]): T => items[Math.floor(random() * items.length)];
    const logs: RequestLog[] = [];
    for (let i = 0; i < count; i++) {
        let r = random();
        const customer = CUSTOMERS.find((c) => (r -= c.weight) < 0) ?? CUSTOMERS[0];
        const s = random();
        const status = s < 0.85 ? 200 : s < 0.92 ? 404 : s < 0.96 ? 429 : s < 0.99 ? 500 : 503;
        logs.push({
            customerId: customer.customerId,
            clientId: `${customer.customerId}-client-${Math.floor(random() * customer.clients)}`,
            path: pick(PATHS),
            status,
            bytes: Math.floor(random() * 50_000),
            // Mostly fast with a long tail.
            latencyMs: Math.round(-Math.log(1 - random()) * 40),
            userAgent: random() < 0.05 ? "internal-monitor/1.0" : "sdk-js/4.2",
        });
    }
    return logs;
}

// Errors are what customers dispute on their invoice, so they are buffered in storage, and the rest only in memory.
function sendOptions(log: RequestLog): ShardedReducerDOSendOptions {
    return { durability: log.status >= 400 ? "storage" : "memory" };
}

async function sendAll(reducer: ApiUsageReducer, logs: RequestLog[], concurrency = 100): Promise<void> {
    for (let i = 0; i < logs.length; i += concurrency) {
        await Promise.all(
            logs.slice(i, i + concurrency).map((log) =>
                // Logs are spread by client, so the logs of one customer reach many ingest Durable Objects.
                reducer.send(
                    { hashKey: log.clientId, reductionKey: `customer:${log.customerId}`, payload: log },
                    sendOptions(log),
                ),
            ),
        );
    }
}

async function waitForSummary(
    reducer: ApiUsageReducer,
    customerId: string,
    expectedRequests: number,
    timeoutMs = 15_000,
): Promise<UsageSummary | undefined> {
    const deadline = Date.now() + timeoutMs;
    let summary: UsageSummary | undefined;
    while (Date.now() < deadline) {
        summary = await reducer.get(`customer:${customerId}`);
        if (summary?.requests === expectedRequests) {
            return summary;
        }
        await new Promise((resolve) => setTimeout(resolve, 25));
    }
    return summary;
}

describe("ShardedReducerDO: per-customer API usage metering", { timeout: 60_000 }, () => {
    it("reduces filtered request logs from many ingest DOs into exact per-customer summaries", async () => {
        const reducer = new ShardedReducerDO(env.ApiUsageReducerDO, {
            shardGroupName: "api-usage",
            numIngestShards: 16,
            numRootShards: 3,
            // 16 ingest DOs with fanIn 3 need up to 3 hops (3 + 9 < 16 <= 3 + 9 + 27).
            fanIn: 3,
            flushIntervalMs: 20,
        });

        const logs = generateLogs(1_500, seededRandom(42));
        const logsOf = (customerId: string, until = logs.length) =>
            logs.slice(0, until).filter((log) => log.customerId === customerId);

        // The hot customer writes through most of the ingest Durable Objects, not one.
        const acmeShards = new Set(logsOf("acme").map((log) => reducer.ingestShardForKey(log.clientId)));
        expect(acmeShards.size).toBeGreaterThanOrEqual(14);
        // There is traffic to filter out.
        expect(logs.filter((log) => !isBillable(log)).length).toBeGreaterThan(200);

        // Two rounds: the second round of logs is applied on top of the stored summaries.
        const firstRound = 1_000;
        for (const [from, until] of [
            [0, firstRound],
            [firstRound, logs.length],
        ]) {
            await sendAll(reducer, logs.slice(from, until));

            for (const { customerId } of CUSTOMERS) {
                const expected = reduceLogsLocally(logsOf(customerId, until));
                const actual = await waitForSummary(reducer, customerId, expected.requests);
                // Every field matches the direct reduction, including the HyperLogLog registers, whose merge does
                // not depend on the order or the grouping of the deltas.
                expect(actual).toEqual(expected);
            }
        }

        // Sanity checks of the final summaries against the raw logs.
        for (const { customerId } of CUSTOMERS) {
            const billable = logsOf(customerId).filter(isBillable);
            const summary = (await reducer.get(`customer:${customerId}`))!;

            expect(summary.requests).toBe(billable.length);
            expect(summary.requests).toBeLessThan(logsOf(customerId).length);
            expect(summary.paths["/health"]).toBeUndefined();
            expect(summary.errors5xx).toBe(billable.filter((log) => log.status >= 500).length);
            expect(summary.bytes).toBe(billable.reduce((sum, log) => sum + log.bytes, 0));
            expect(summary.latency.reduce((a, b) => a + b, 0)).toBe(billable.length);
            expect(summary.p50Ms).toBeLessThanOrEqual(summary.p99Ms);
            expect(summary.topPaths.length).toBe(3);

            // The HyperLogLog estimate is close to the exact number of unique clients.
            const uniqueClients = new Set(billable.map((log) => log.clientId)).size;
            expect(Math.abs(summary.uniqueClients - uniqueClients) / uniqueClients).toBeLessThan(0.15);
        }

        // A customer that never sent a request has no summary.
        expect(await reducer.get("customer:hooli")).toBeUndefined();
    });

    it("stores an empty summary for a customer with only filtered traffic", async () => {
        const reducer = new ShardedReducerDO(env.ApiUsageReducerDO, {
            shardGroupName: "api-usage-filtered",
            numIngestShards: 4,
            numRootShards: 1,
            flushIntervalMs: 20,
        });
        const probes: RequestLog[] = Array.from({ length: 20 }, (_, i) => ({
            customerId: "status-page",
            clientId: `probe-${i}`,
            path: "/health",
            status: 200,
            bytes: 2,
            latencyMs: 1,
            userAgent: "internal-monitor/1.0",
        }));
        await sendAll(reducer, probes);

        // The `ingest` operator cannot drop a write, so filtered writes still create the key, with zero requests.
        // Filter in the Worker before `send()` to avoid that, and the call to the ingest Durable Object.
        const expected = reduceLogsLocally(probes);
        expect(expected.requests).toBe(0);
        const deadline = Date.now() + 10_000;
        let summary: UsageSummary | undefined;
        while (summary === undefined && Date.now() < deadline) {
            summary = await reducer.get("customer:status-page");
            await new Promise((resolve) => setTimeout(resolve, 25));
        }
        expect(summary).toEqual(expected);
        expect(summary!.uniqueClients).toBe(0);
    });
});
