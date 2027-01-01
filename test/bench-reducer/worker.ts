// @ts-expect-error The project has no Node.js types.
import { createHash } from "node:crypto";
import { DurableObject } from "cloudflare:workers";
import {
    oneValue,
    reducerLayers,
    ShardedReducerDO,
    ShardedReducerDOPeer,
    type ReducerIngestMessage,
    type ReducerMergeMessage,
} from "../../src/do-reducer";

interface BenchEnv {
    REDUCER: DurableObjectNamespace<BenchReducerDO>;
    RATE_LIMITER: RateLimit;
    /** A secret. Without it, the Worker rejects all requests. */
    BENCH_TOKEN?: string;
}

/** The time of a write, in ms. For the key `IDS_KEY`, it is the ID of a send, which is less than 0. */
type Input = number;
/** The number of writes for each 10 ms of write time. */
type Delta = Map<number, number>;
/** The number of writes for each second of write time, and for each 10 ms of delay from the write to the root. */
type State = Map<number, Map<number, number>>;

/** Its state has the number of times that each send arrived. */
const IDS_KEY = "ids";
const BUCKET_MS = 10;
const MAX_UNITS_PER_SECOND = 400;
/** The default of `ShardedReducerDO`. */
const FLUSH_INTERVAL_MS = 50;
const RATE_LIMIT = 50_000;

const add = <K>(map: Map<K, number>, key: K, count: number) => map.set(key, (map.get(key) ?? 0) + count);

/** The storage of the peer, in memory. So also the roots write no rows. */
function memoryState(ctx: DurableObjectState): DurableObjectState {
    const values = new Map<string, unknown>();
    const kv = {
        get: (key: string) => values.get(key),
        put: (key: string, value: unknown) => void values.set(key, value),
        delete: (key: string) => values.delete(key),
        list: ({ prefix = "" } = {}) => [...values].filter(([key]) => key.startsWith(prefix)),
    };
    const storage = { kv, transactionSync: <T>(fn: () => T) => fn() };
    return { id: ctx.id, storage } as unknown as DurableObjectState;
}

/** The real storage of the peer. It counts the operations that write a row. */
function countedState(ctx: DurableObjectState, onWrite: () => void): DurableObjectState {
    const { storage } = ctx;
    const kv = {
        get: (key: string) => storage.kv.get(key),
        list: (options: SyncKvListOptions) => storage.kv.list(options),
        put: (key: string, value: unknown) => (onWrite(), storage.kv.put(key, value)),
        delete: (key: string) => (onWrite(), storage.kv.delete(key)),
    };
    const counted = {
        kv,
        transactionSync: <T>(fn: () => T) => storage.transactionSync(fn),
        setAlarm: (at: number) => (onWrite(), storage.setAlarm(at)),
    };
    return { id: ctx.id, storage: counted } as unknown as DurableObjectState;
}

/** The failed flushes of this isolate, for each group. The Durable Objects of an isolate share it. */
const failedFlushes = new Map<string, number>();
let isolateId: string | undefined;
const logError = console.error;
console.error = (...args) => {
    const { target } = (args[0] ?? {}) as { target?: string };
    const [, group, kind] = /^(.*)-(root|merge)\d?\b/.exec(target ?? "") ?? [];
    if (group) add(failedFlushes, `${group}/${kind}`, 1);
    else logError(...args);
};

const block = new Uint8Array(1_000_000);

/** Uses the CPU. It is a native function, because the speed of a loop in JavaScript depends on its optimization. */
function burn(blocks: number) {
    const hash = createHash("sha512");
    for (let i = 0; i < blocks; i++) hash.update(block);
    return hash.digest("hex");
}

export class BenchReducerDO extends DurableObject<BenchEnv> {
    #stats = {
        bornAt: Date.now(),
        writes: 0,
        rejectedSends: 0,
        merges: 0,
        rejectedMerges: 0,
        peakMergesPerSecond: 0,
        hot: 0,
        rowWrites: 0,
        alarms: 0,
        /** The deltas that the instance before this one left in storage. */
        recovered: 0,
    };
    #second = { id: 0, merges: 0 };
    /** From the name of the group: `B<blocks for each merge>-T<blocks for each merge in a root>-`. */
    #cost = /B(\d+)-T(\d+)-/
        .exec(this.ctx.id.name ?? "")
        ?.slice(1)
        .map(Number) ?? [0, 0];
    #keepAlive?: ReturnType<typeof setTimeout>;
    #isDurable = /-durable-/.test(this.ctx.id.name ?? "");
    #state = this.#isDurable ? countedState(this.ctx, () => this.#stats.rowWrites++) : memoryState(this.ctx);

    #peer = new ShardedReducerDOPeer<Input, Delta, State>(this.#state, this.env.REDUCER, {
        reducer: oneValue<Input, Delta, State>({
            ingest: (delta, at) => add(new Map(delta), at < 0 ? at : Math.floor(at / BUCKET_MS), 1),
            merge: (a, b) => {
                const result = new Map(a);
                b.forEach((count, bucket) => add(result, bucket, count));
                return result;
            },
            // It changes the state, because no other code uses it.
            applyToRoot: (state = new Map(), delta, key) => {
                if (key === IDS_KEY) {
                    delta.forEach((count, id) => state.set(id, add(state.get(id) ?? new Map(), 0, count)));
                    return state;
                }
                const now = Date.now();
                delta.forEach((count, bucket) => {
                    const at = bucket * BUCKET_MS;
                    const second = Math.floor(at / 1_000);
                    const delays = state.get(second) ?? new Map<number, number>();
                    state.set(second, add(delays, Math.max(0, Math.floor((now - at) / BUCKET_MS)), count));
                });
                return state;
            },
        }),
        maxUnitsPerSecond: MAX_UNITS_PER_SECOND,
        rateLimit: {
            binding: {
                limit: async (options) => {
                    const outcome = await this.env.RATE_LIMITER.limit(options);
                    if (!outcome.success) this.#stats.hot++;
                    return outcome;
                },
            },
            limit: RATE_LIMIT,
        },
        durability: this.#isDurable ? "storage" : "memory",
    });

    constructor(ctx: DurableObjectState, env: BenchEnv) {
        super(ctx, env);
        if (this.#isDurable) {
            this.#stats.recovered = [...ctx.storage.kv.list({ prefix: "__du_reducer:p:" })].length;
        }
    }

    /** Without a timer, an idle Durable Object loses the counters. */
    #stayInMemory() {
        this.#keepAlive ??= setTimeout(() => (this.#keepAlive = undefined), 45_000);
    }

    async reduceIngest(msg: ReducerIngestMessage<Input>) {
        this.#stayInMemory();
        const result = await this.#peer.ingest(msg);
        if (result.ok) this.#stats.writes += msg.writes.length;
        else this.#stats.rejectedSends++;
        return result;
    }

    async reduceMerge(msg: ReducerMergeMessage<Delta>) {
        this.#stayInMemory();
        const id = Math.floor(Date.now() / 1_000);
        if (id !== this.#second.id) this.#second = { id, merges: 0 };
        this.#stats.peakMergesPerSecond = Math.max(this.#stats.peakMergesPerSecond, ++this.#second.merges);
        const result = await this.#peer.merge(msg);
        if (result.ok) burn(this.#cost[msg.route ? 0 : 1]!);
        if (result.ok) this.#stats.merges++;
        else this.#stats.rejectedMerges++;
        return result;
    }

    async reduceGet(key: string) {
        return this.#peer.get(key);
    }

    async alarm() {
        this.#stayInMemory();
        this.#stats.alarms++;
        await this.#peer.alarm();
    }

    crash() {
        this.ctx.abort("The benchmark stopped this Durable Object");
    }

    async clean() {
        await this.ctx.storage.deleteAlarm();
        await this.ctx.storage.deleteAll();
    }

    stats() {
        isolateId ??= crypto.randomUUID();
        const group = this.ctx.id.name!.replace(/-(root|ingest|merge\d)-\d+$/, "");
        const failed = {
            merge: failedFlushes.get(`${group}/merge`) ?? 0,
            root: failedFlushes.get(`${group}/root`) ?? 0,
        };
        return { ...this.#stats, isolateId, failed };
    }

    burn(blocks: number) {
        return burn(blocks);
    }

    /** The delays of these keys of this root, for each second of write time. */
    delays(keys: number): [second: number, [bucket: number, count: number][]][] {
        const total: State = new Map();
        for (let i = 0; i < keys; i++) {
            this.#peer.get(`k${i}`)?.forEach((delays, second) => {
                const sum = total.get(second) ?? new Map<number, number>();
                delays.forEach((count, bucket) => add(sum, bucket, count));
                total.set(second, sum);
            });
        }
        return [...total].map(([second, delays]) => [second, [...delays]]);
    }

    /** The number of times that each send arrived. */
    ids(): [id: number, count: number][] {
        return [...(this.#peer.get(IDS_KEY) ?? [])].map(([id, counts]) => [id, counts.get(0)!]);
    }

    async colo() {
        return await fetchColo();
    }
}

async function fetchColo() {
    const trace = await (await fetch("https://www.cloudflare.com/cdn-cgi/trace")).text();
    return /colo=(\w+)/.exec(trace)?.[1];
}

/** Sends writes for some seconds at a fixed rate, and does not wait for the slow ones. */
async function load(group: ShardedReducerDO<BenchReducerDO>, params: URLSearchParams) {
    const [sendsPerSecond, batch, seconds, keys] = ["sends", "batch", "seconds", "keys"].map((name) =>
        Number(params.get(name)),
    ) as [number, number, number, number];
    const startAt = Number(params.get("startAt"));
    const ids: number[] = [];
    const shards = new Set<number>();
    const latencies = new Map<number, number>();
    /** The number of errors for each second of the run. */
    const errorSeconds = new Map<number, number>();
    const failedShards = new Map<number, number>();
    const result = { accepted: 0, rejected: 0, attempts: 0, errors: 0, error: "", colo: await fetchColo() };
    const send = async () => {
        const at = Date.now();
        try {
            const writes = Array.from({ length: batch }, () => ({
                key: `k${Math.floor(Math.random() * keys)}`,
                value: at,
            }));
            const id = -Math.ceil(Math.random() * 2 ** 52);
            if (params.has("ids")) writes.push({ key: IDS_KEY, value: id });
            const reply = await group.send(writes, {
                shouldRetry: (_error, _attempt, shard) => {
                    add(failedShards, shard, 1);
                    return false;
                },
            });
            result.attempts += reply.attempts;
            if (reply.ok) {
                result.accepted += batch;
                if (params.has("ids")) ids.push(id);
                shards.add(reply.shard);
                add(latencies, Date.now() - at, 1);
            } else {
                result.rejected += batch;
            }
        } catch (error) {
            result.errors += batch;
            add(errorSeconds, Math.floor((at - startAt) / 1_000), 1);
            result.error = String(error);
        }
    };
    await scheduler.wait(Math.max(0, startAt - Date.now()));
    const pending: Promise<void>[] = [];
    // A different phase for each caller, so that the callers do not send at the same time.
    const phase = Math.random();
    for (let sent = 0; sent < sendsPerSecond * seconds; sent++) {
        const wait = startAt + ((sent + phase) * 1_000) / sendsPerSecond - Date.now();
        if (wait > 0) await scheduler.wait(wait);
        pending.push(send());
    }
    await Promise.all(pending);
    return {
        ...result,
        ids,
        shards: [...shards],
        latencies: [...latencies],
        errorSeconds: [...errorSeconds],
        failedShards: [...failedShards],
    };
}

async function stats(env: BenchEnv, name: string, params: URLSearchParams) {
    const read = (kind: string, ids: number[]) =>
        Promise.all(ids.map(async (id) => ({ id, ...(await env.REDUCER.getByName(`${name}-${kind}-${id}`).stats()) })));
    const ingest = await read("ingest", (params.get("shards") || "0").split(",").map(Number));
    const merge = [];
    // First merge layer 1, and then merge layer 2. The shards of a layer that are in use have no gaps.
    const layers = reducerLayers(MAX_UNITS_PER_SECOND, FLUSH_INTERVAL_MS);
    for (const [kind, numShards] of [
        ["merge1", layers.finalMergeShards],
        ["merge2", layers.extraMergeShards],
    ] as const) {
        for (let id = 0; id < numShards; id += 8) {
            const next = await read(
                kind,
                Array.from({ length: Math.min(8, numShards - id) }, (_, i) => id + i),
            );
            merge.push(
                ...next.filter(({ merges, rejectedMerges, recovered }) => merges + rejectedMerges + recovered > 0),
            );
            if (next.every(({ merges, recovered }) => merges + recovered === 0)) break;
        }
    }
    const colos = await Promise.all(
        ["root-0", ...ingest.slice(0, 5).map(({ id }) => `ingest-${id}`)].map((shard) =>
            env.REDUCER.getByName(`${name}-${shard}`).colo(),
        ),
    );
    return { ingest, merge, colos, root: await env.REDUCER.getByName(`${name}-root-0`).stats() };
}

export default {
    async fetch(request, env) {
        const url = new URL(request.url);
        if (!env.BENCH_TOKEN || request.headers.get("authorization") !== `Bearer ${env.BENCH_TOKEN}`) {
            return new Response("Forbidden", { status: 403 });
        }
        const params = url.searchParams;
        const name = params.get("group") ?? "";
        const group = new ShardedReducerDO<BenchReducerDO>(env.REDUCER, {
            shardGroupName: name,
            flushIntervalMs: FLUSH_INTERVAL_MS,
            ingest: {
                maxUnitsPerSecondPerShard: MAX_UNITS_PER_SECOND,
                minShards: Number(params.get("minShards")) || undefined,
                maxShards: Number(params.get("maxShards")) || undefined,
                rateLimit: { binding: env.RATE_LIMITER, limit: RATE_LIMIT },
            },
        });
        switch (url.pathname) {
            case "/load":
                return Response.json(await load(group, params));
            case "/burn": {
                const ms = [];
                for (let i = 0; i < 8; i++) {
                    const stub = env.REDUCER.getByName(`burn-${i}`);
                    await stub.burn(1);
                    const startAt = Date.now();
                    await stub.burn(Number(params.get("blocks")));
                    ms.push(Date.now() - startAt);
                }
                return Response.json(ms);
            }
            case "/delays":
                return Response.json(await env.REDUCER.getByName(`${name}-root-0`).delays(Number(params.get("keys"))));
            case "/ids":
                return Response.json(await env.REDUCER.getByName(`${name}-root-0`).ids());
            case "/crash":
            case "/clean": {
                // `shards` ingest shards, all the merge shards, and the root.
                const layers = reducerLayers(MAX_UNITS_PER_SECOND, FLUSH_INTERVAL_MS);
                const names = [
                    ...Array.from({ length: Number(params.get("shards")) }, (_, id) => `ingest-${id}`),
                    ...Array.from({ length: layers.finalMergeShards }, (_, id) => `merge1-${id}`),
                    ...Array.from({ length: layers.extraMergeShards }, (_, id) => `merge2-${id}`),
                    "root-0",
                ];
                const stubs = names.map((shard) => env.REDUCER.getByName(`${name}-${shard}`));
                if (url.pathname === "/clean") {
                    await Promise.all(stubs.map((stub) => stub.clean()));
                } else {
                    await scheduler.wait(Math.max(0, Number(params.get("at")) - Date.now()));
                    // Each call fails, because the Durable Object stops.
                    await Promise.allSettled(stubs.map((stub) => stub.crash()));
                }
                return Response.json(names.length);
            }
            case "/stats":
                return Response.json(await stats(env, name, params));
            default:
                return new Response("Not found", { status: 404 });
        }
    },
} satisfies ExportedHandler<BenchEnv>;
