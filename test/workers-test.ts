import { DurableObject } from "cloudflare:workers";
import { RegionPlaceableTarget, RegionPlaceableWorkerEntrypoint } from "../src/experimental/region-placer";
import {
    AcceptorClient,
    PrepareNode,
    AcceptNode,
    PrepareResult,
    AcceptResult,
    BallotNumber,
} from "../src/experimental/consensus/caspaxos";
import { WorkBudget, type WorkResult } from "../src/work-budget";
import {
    type ReducerIngestMessage,
    type ReducerMergeMessage,
    oneValue,
    ShardedReducerDO,
    ShardedReducerDOPeer,
    type ShardedReducerDOTarget,
} from "../src/do-reducer";
import { sendLines } from "./reducer-stream";
import { apiUsageReducer, type RequestLog, type UsageDelta, type UsageSummary } from "./reducer-api-usage";
export { RegionPlacer, RegionPlacerDO } from "../src/experimental/region-placer";

export class SQLiteDO extends DurableObject {
    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
    }

    async actorId() {
        return String(this.ctx.id);
    }

    async echo(s: string) {
        return s;
    }

    async sql(query: string) {
        return this.ctx.storage.sql.exec(query).toArray();
    }
}

export class CASPaxosDO extends DurableObject implements PrepareNode, AcceptNode {
    private acceptorClient: AcceptorClient;
    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
        this.acceptorClient = new AcceptorClient(ctx.storage);
    }

    async actorId() {
        return String(this.ctx.id);
    }

    async prepare(key: string, tick: BallotNumber, extra?: any): Promise<PrepareResult> {
        return await this.acceptorClient.prepare(key, tick, extra);
    }

    async accept(
        key: string,
        ballot: BallotNumber,
        value: any,
        promise: BallotNumber,
        extra?: any,
    ): Promise<AcceptResult> {
        return await this.acceptorClient.accept(key, ballot, value, promise, extra);
    }
}

/** The fields that let a test make the reducer fail, and count its calls. */
abstract class ReducerDO<Input, Row, Result, RootRow = Result>
    extends DurableObject<Env>
    implements ShardedReducerDOTarget<Input, Row, Result>
{
    protected abstract peer: ShardedReducerDOPeer<Input, Row, RootRow>;

    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
        this.#hold.resolve();
    }

    #failMerges = false;
    /** The merges wait for it. */
    #hold = Promise.withResolvers<void>();
    #calls = { ingest: 0, merge: 0, alarm: 0 };
    #isLimiterFull = false;
    #limiterKeys: string[] = [];
    protected rateLimit = {
        binding: {
            limit: async (options: RateLimitOptions) => {
                this.#limiterKeys.push(options.key);
                return this.#isLimiterFull ? { success: false } : this.env.ELASTIC_RATE_LIMITER.limit(options);
            },
        },
        limit: 50_000,
    };

    configure(options: { failMerges?: boolean; holdMerges?: boolean; isLimiterFull?: boolean }) {
        this.#failMerges = options.failMerges ?? false;
        this.#isLimiterFull = options.isLimiterFull ?? false;
        this.#hold.resolve();
        this.#hold = Promise.withResolvers<void>();
        if (!options.holdMerges) this.#hold.resolve();
    }

    calls() {
        return this.#calls;
    }

    /** The keys of the rate limiting binding that this Durable Object used. */
    limiterKeys() {
        return this.#limiterKeys;
    }

    /** The rows in storage that wait for the next Durable Object, from the oldest. */
    waitingRows(): { key: string; id: string; row: unknown }[] {
        const prefix = "__du_reducer:p:";
        return [...this.ctx.storage.kv.list({ prefix })].map(([storageKey, row]) => {
            const [, length, rest] = /^\d+:(\d+):([^]*)$/.exec(storageKey.slice(prefix.length))!;
            return { key: rest!.slice(0, Number(length)), id: rest!.slice(Number(length)), row };
        });
    }

    /** The keys of the rows in storage. */
    waitingKeys(): string[] {
        return this.waitingRows().map(({ key }) => key);
    }

    /** The number of keys in storage. */
    storageSize(): number {
        return [...this.ctx.storage.kv.list()].length;
    }

    /** Removes the instance from memory, with its timers. */
    crash() {
        this.ctx.abort("simulated crash");
    }

    alarmTime() {
        return this.ctx.storage.getAlarm();
    }

    async reduceIngest(msg: ReducerIngestMessage<Input>) {
        this.#calls.ingest++;
        return this.peer.ingest(msg);
    }

    async reduceMerge(msg: ReducerMergeMessage<Row>) {
        this.#calls.merge++;
        await this.#hold.promise;
        if (this.#failMerges) throw new Error("simulated merge error");
        return this.peer.merge(msg);
    }

    async reduceDelete(key: string) {
        this.peer.delete(key);
    }

    async reduceGet(key: string): Promise<Result | undefined> {
        return this.peer.get(key) as Result | undefined;
    }

    async alarm() {
        this.#calls.alarm++;
        await this.peer.alarm();
    }
}

export class CounterReducerDO extends ReducerDO<number, number, number> {
    protected peer = new ShardedReducerDOPeer<number>(this.ctx, this.env.CounterReducerDO, {
        reducer: oneValue((a, b) => a + b),
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
        maxPendingRows: 100,
        maxRowsPerBatch: 10,
    });
}

export class MemoryCounterReducerDO extends ReducerDO<number, number, number> {
    protected peer = new ShardedReducerDOPeer<number>(this.ctx, this.env.MemoryCounterReducerDO, {
        reducer: oneValue((a, b) => a + b),
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
        durability: "memory",
    });
}

export class ApiUsageReducerDO extends ReducerDO<RequestLog, UsageDelta, UsageSummary> {
    protected peer = new ShardedReducerDOPeer<RequestLog, UsageDelta, UsageSummary>(
        this.ctx,
        this.env.ApiUsageReducerDO,
        {
            reducer: apiUsageReducer,
            maxUnitsPerSecond: 1_000,
            rateLimit: this.rateLimit,
        },
    );
}

/** The set of all the cities. Each write is a batch of names, and the root has one row for each city in its own table. */
export class CitiesReducerDO extends ReducerDO<string[], Set<string>, never> {
    protected peer = new ShardedReducerDOPeer<string[], Set<string>, never>(this.ctx, this.env.CitiesReducerDO, {
        reducer: {
            ...oneValue<string[], Set<string>>({
                ingest: (waiting, cities) => new Set([...(waiting ?? []), ...cities]),
                merge: (a, b) => new Set([...a, ...b]),
            }),
            applyToRoot: (_, incoming) => {
                const sql = this.#sql();
                for (const [, cities] of incoming) {
                    for (const city of cities) sql.exec("INSERT OR IGNORE INTO cities VALUES (?)", city);
                }
            },
        },
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
    });

    /** Only a root needs the table, and the ingest shards have the same class. */
    #sql() {
        const { sql } = this.ctx.storage;
        sql.exec("CREATE TABLE IF NOT EXISTS cities (name TEXT PRIMARY KEY) WITHOUT ROWID");
        return sql;
    }

    /** The next cities in alphabetical order. */
    page(after: string, limit: number): string[] {
        return this.#sql()
            .exec<{ name: string }>("SELECT name FROM cities WHERE name > ? ORDER BY name LIMIT ?", after, limit)
            .toArray()
            .map(({ name }) => name);
    }
}

export type Order = { customer?: string; status?: string; total?: number | null };
export type OrderPart = { orderId: string } & Order;

/** The orders of a shop. Each write has some fields of an order, and the root has all of them. */
export class OrdersReducerDO extends ReducerDO<OrderPart, Order, Record<string, Order>, Order> {
    protected peer = new ShardedReducerDOPeer<OrderPart, Order>(this.ctx, this.env.OrdersReducerDO, {
        reducer: {
            ingest: (rows, { orderId, ...part }) => rows.put(orderId, { ...rows.get(orderId), ...part }),
            merge: (rows, incoming) => {
                for (const [orderId, part] of incoming) rows.put(orderId, { ...rows.get(orderId), ...part });
            },
        },
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
    });

    override async reduceGet(shop: string) {
        const orders = Object.fromEntries(this.peer.rows(shop).list());
        return Object.keys(orders).length > 0 ? orders : undefined;
    }

    /** Reads the rows with two loops at the same time, and with other work between two rows. */
    async pairs(shop: string): Promise<string[]> {
        const pairs = [];
        for (const [a] of this.peer.rows(shop).list()) {
            await scheduler.wait(1);
            for (const [b] of this.peer.rows(shop).list()) pairs.push(`${a}+${b}`);
        }
        return pairs;
    }

    order(shop: string, orderId: string) {
        return this.peer.rows(shop).get(orderId);
    }
}

export type FilePart = { file: string; bytes: Uint8Array };
export const CHUNK_BYTES = 1_000_000;
export const PACK_SIZE = 100;

/**
 * Many rows for each key. A write is a file, which becomes rows of 1 MB, or some events. The merge shards pack the events of
 * many rows into full rows. Each function also writes to a table of its own, and can fail after that.
 */
export class RowsReducerDO extends ReducerDO<FilePart | number[], Uint8Array | number[], never> {
    #failure?: "throw" | "async" | "lazy";
    protected peer = new ShardedReducerDOPeer<FilePart | number[], Uint8Array | number[], never>(
        this.ctx,
        this.env.RowsReducerDO,
        {
            reducer: {
                ingest: (rows, input) => {
                    if (Array.isArray(input)) {
                        rows.add(input);
                    } else {
                        for (let i = 0; i * CHUNK_BYTES < input.bytes.length; i++) {
                            const chunk = input.bytes.slice(i * CHUNK_BYTES, (i + 1) * CHUNK_BYTES);
                            rows.put(`${input.file}/${String(i).padStart(4, "0")}`, chunk);
                        }
                    }
                    return this.#log("ingest");
                },
                merge: (rows, incoming) => {
                    const events: number[] = [];
                    for (const [id, row] of incoming) {
                        if (Array.isArray(row)) events.push(...row);
                        else rows.put(id, row);
                    }
                    for (const [id, row] of events.length > 0 ? rows.list() : []) {
                        if (Array.isArray(row) && row.length < PACK_SIZE) {
                            events.push(...row);
                            rows.delete(id);
                        }
                    }
                    for (let i = 0; i < events.length; i += PACK_SIZE) rows.add(events.slice(i, i + PACK_SIZE));
                    return this.#log("merge");
                },
                applyToRoot: (_, incoming, key) => {
                    for (const [id, row] of incoming) {
                        const [bytes, events] = Array.isArray(row) ? [null, JSON.stringify(row)] : [row, null];
                        this.#sql().exec("INSERT OR REPLACE INTO files VALUES (?, ?, ?, ?)", key, id, bytes, events);
                    }
                    return this.#log("applyToRoot");
                },
            },
            maxUnitsPerSecond: 1_000,
            rateLimit: this.rateLimit,
        },
    );

    #sql() {
        const { sql } = this.ctx.storage;
        sql.exec(
            "CREATE TABLE IF NOT EXISTS files (key TEXT, id TEXT, bytes BLOB, events TEXT, PRIMARY KEY (key, id)) WITHOUT ROWID",
        );
        sql.exec("CREATE TABLE IF NOT EXISTS log (name TEXT)");
        return sql;
    }

    #log(name: string): any {
        this.#sql().exec("INSERT INTO log VALUES (?)", name);
        if (this.#failure === "throw") throw new Error("simulated reducer error");
        // A query that only runs when the code waits for it.
        if (this.#failure === "lazy") return { then: () => {} };
        if (this.#failure === "async") return Promise.reject(new Error("too late for the transaction"));
    }

    fail(failure?: "throw" | "async" | "lazy") {
        this.#failure = failure;
    }

    /** The functions that ran, without the ones that failed. */
    log(): string[] {
        return this.#sql()
            .exec<{ name: string }>("SELECT name FROM log")
            .toArray()
            .map(({ name }) => name);
    }

    /** The next chunk of a file. */
    chunk(key: string, after: string) {
        return this.#sql()
            .exec<{ id: string; bytes: ArrayBuffer }>(
                "SELECT id, bytes FROM files WHERE key = ? AND id > ? AND bytes NOT NULL ORDER BY id LIMIT 1",
                key,
                after,
            )
            .toArray()[0];
    }

    packs(key: string): number[][] {
        return this.#sql()
            .exec<{ events: string }>("SELECT events FROM files WHERE key = ? AND events NOT NULL", key)
            .toArray()
            .map(({ events }) => JSON.parse(events));
    }
}

/** A Durable Object outside the group that reads a stream, and sends its lines to the group. */
export class UploadDO extends DurableObject<Env> {
    async upload(shardGroupName: string, body: ReadableStream<Uint8Array>): Promise<number> {
        const group = new ShardedReducerDO(this.env.CounterReducerDO, {
            shardGroupName,
            flushIntervalMs: 20,
            ingest: {
                maxUnitsPerSecondPerShard: 1_000,
                rateLimit: { binding: this.env.ELASTIC_RATE_LIMITER, limit: 50_000 },
            },
        });
        return await sendLines(group, body);
    }
}

export class ElasticDO extends DurableObject<Env> {
    #busy = false;
    #handled = 0;
    #budget = new WorkBudget({ maxUnitsPerSecond: 1_000 });

    setBusy(busy: boolean) {
        this.#busy = busy;
    }

    handled() {
        return this.#handled;
    }

    async echo(value: string): Promise<WorkResult<string>> {
        return this.#budget.run((work) => {
            if (this.#busy) work.reject("not now");
            this.#handled++;
            return value;
        });
    }

    async work(units: number): Promise<WorkResult<number>> {
        return this.#budget.run((work) => {
            this.#handled++;
            work.charge(units);
            return units;
        });
    }

    async fail(): Promise<WorkResult<string>> {
        return this.#budget.run(async () => {
            this.#handled++;
            throw new Error("handler failed");
        });
    }

    /** The handler calls another Durable Object, and that one is overloaded. */
    async callOverloaded(): Promise<WorkResult<string>> {
        return this.#budget.run(async () => {
            this.#handled++;
            return await this.env.ElasticDO.getByName("nested").throwOverloaded();
        });
    }

    /** Fails in the same way as a call that the runtime rejects: an error with `.overloaded`, and no reply. */
    async throwOverloaded(): Promise<string> {
        throw Object.assign(new Error("Durable Object is overloaded."), { overloaded: true });
    }
}

export default {
    async fetch(request: Request, env: Env, ctx: ExecutionContext) {
        const { pathname, searchParams } = new URL(request.url);

        console.log("FETCH", pathname, searchParams.get("hint"));

        if (pathname === "/region-placer/autoinfer" || pathname === "/region-placer/auxiliary") {
            const locationHint = searchParams.get("hint") ?? "eeur";

            // console.log("LOCATION HINT", locationHint);

            // FIXME SUPER WEIRD that removing ALL the console.log below makes the tests hang.
            // Keeping at least one console.log everything works fine. Vitest setup is buggy...
            let stubToDipose: Disposable | null = null;
            try {
                if (pathname === "/region-placer/autoinfer") {
                    // console.log("AUTOINFER", locationHint);
                    stubToDipose = await env.TargetWorker.regionPlace(locationHint as DurableObjectLocationHint);
                    // console.log("AUTOINFER TARGET PLACED", locationHint);
                } else {
                    // console.log("AUXILIARY", locationHint);
                    stubToDipose = await env.RegionPlacer.place(
                        locationHint as DurableObjectLocationHint,
                        "TargetWorker",
                    );
                }
                const workerTarget = stubToDipose as unknown as ITargetWorker;
                // console.log("TARGET LOCATION", locationHint);
                const targetLocationHint = await workerTarget.targetLocationHint();
                // console.log("TARGET PINGING", locationHint);
                const result = await workerTarget.ping("boomer");
                // console.log("RESPONDING", locationHint);
                return new Response(`${result} @ ${targetLocationHint}`);
            } finally {
                // DO NOT REMOVE FOR NOW.
                console.log("DISPOSING", locationHint);
                if (stubToDipose) {
                    stubToDipose[Symbol.dispose]();
                }
            }
        }

        return new Response("-_-", { status: 404 });
    },
};

interface ITargetWorker extends RegionPlaceableTarget {
    ping(v: string): Promise<string>;
}

export class TargetWorker extends RegionPlaceableWorkerEntrypoint {
    async ping(v: string) {
        console.log("TargetWorker: hello from ping...", v);
        // console.log("ping: BEFORE timeout...");
        // await new Promise(function (resolve: (value: unknown) => void) {
        //     setTimeout(() => resolve(undefined), 5_000);
        // });
        // console.log("ping: AFTER timeout...");
        return "ping:" + v;
    }
}
