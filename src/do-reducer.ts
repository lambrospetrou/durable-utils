import { ElasticShardedDO, type ElasticResult, type ElasticShardedDOOptions } from "./elastic-sharded-do.js";
import { StaticShardedDO, type TryOneOptions } from "./do-sharding.js";
import { stubByName } from "./do-utils";
import { shardForKey } from "./shard-routing.js";
import { assertPositiveInteger } from "./unit-counter.js";
import { WorkBudget, type WorkResult } from "./work-budget.js";

/**
 * # Sharded Reducer DO
 *
 * Reduces a very high rate of writes to one value for each key, and one Durable Object has the value of a key.
 *
 * ```text
 * send() ──> ingest-0..W   ElasticShardedDO: any shard takes any write, and W follows the traffic
 *             │ timer        one delta for each key
 *             ├──> merge-0..M   ElasticShardedDO: only for the ingest shards from 16, so that a root has few senders
 *             ↓      ↓
 *            root-0..R-1   StaticShardedDO: hash(key) % R, has the value <── get()
 * ```
 *
 * An ingest shard only has deltas that are on their way to a root. So the number of ingest shards can change at any time,
 * and a shard that gets no new writes sends the rest of its deltas on its own timer.
 *
 * A timer in memory starts each flush, because an alarm costs a request and a row. The alarm is only for the deltas in storage
 * of a Durable Object that stopped before its timer.
 *
 * A key has one value, or many rows with a `RowReducer`. Each row waits in the storage on its own, so the data of a key can be
 * larger than one value.
 *
 * - The reducer must be pure, associative, and commutative, because the deltas arrive in any order and grouping.
 * - A root can apply a delta two times, when a call fails after the root applied it. Use an idempotent reducer, such as
 *   max or set union, when this is not acceptable.
 * - A key that its root cannot take, for example because its value is more than the 8 MB limit of the storage, waits and tries
 *   again until the root takes it. It does not delay the other keys.
 * - A read is behind the writes by about one `flushIntervalMs` for each hop: 1 hop up to 16 ingest shards, and 2 above.
 */

/** The longest wait before the next send to a Durable Object that fails. */
const MAX_BACKOFF_MS = 10_000;
/** The alarm is this much later than the flush. While there is traffic, the Durable Object runs one alarm in this time. */
const FALLBACK_ALARM_MS = 5_000;
/** A batch gets no more rows after this size. One RPC call can have 32 MiB, and one row 8 MB. */
const MAX_BATCH_BYTES = 8_000_000;
/** The ingest shards below this number send to the roots. */
const DIRECT_SHARDS = 16;
/** Each ingest shard makes few calls, so it is slow to find out how wide the merge group must be. Thus the group starts with some shards. */
const MIN_MERGE_SHARDS = 16;
const MAX_MERGE_SHARDS = 256;

/** Where the rows go. It travels with each message, because a Durable Object cannot get options when it starts. */
export interface ReducerRoute {
    group: string;
    numRootShards: number;
    flushIntervalMs: number;
    locationHint?: DurableObjectLocationHint;
    /** The rows go to a merge shard, and not to the roots. */
    viaMergeShard: boolean;
}

export interface ReducerWrite<Input> {
    key: string;
    value: Input;
}

export interface ReducerIngestMessage<Input> {
    route: ReducerRoute;
    writes: ReducerWrite<Input>[];
}

export interface ReducerMergeMessage<Row> {
    /** Only a merge shard gets a route. A root keeps the rows. */
    route?: ReducerRoute;
    keys: [key: string, rows: ReducerRow<Row>[]][];
}

export type ReducerRow<Row> = [id: string, row: Row];

/** A key with rows that the Durable Object did not take, for example because they are too large for its storage. */
export type RefusedKey = [key: string, error: string];

/**
 * The RPC methods of your Durable Object class. Each one calls the method of `ShardedReducerDOPeer` with the same purpose.
 */
export interface ShardedReducerDOTarget<Input, Row = Input, State = Row> extends Rpc.DurableObjectBranded {
    reduceIngest(msg: ReducerIngestMessage<Input>): Promise<WorkResult<void>>;
    reduceMerge(msg: ReducerMergeMessage<Row>): Promise<WorkResult<RefusedKey[]>>;
    reduceGet(key: string): Promise<State | undefined>;
}

/**
 * The functions of a reducer that has different types for the writes, the deltas, and the value. A delta has the writes of one
 * key that are on their way to its root. The functions must not change their arguments.
 */
export interface ReducerOperators<Input, Delta = Input, State = Delta> {
    /** Adds a write to the delta of its key. Return `undefined` to drop the write. An error rejects the full `send()`. */
    ingest: (delta: Delta | undefined, input: Input, key: string) => Delta | undefined;
    /** Merges two deltas of a key. It must not throw. */
    combine: (a: Delta, b: Delta, key: string) => Delta;
    /**
     * Adds a delta to the value of a key. Return `undefined` to store no value.
     *
     * It runs in a transaction on the root of the key. So it can also write to your own SQL tables, for example when the result
     * has many rows, or is larger than one value can be. An error undoes all its writes, and the delta tries again later. Read
     * the tables with your own RPC method: `group.roots.one(key, (root) => root.yourMethod())`.
     */
    applyToRoot: (state: State | undefined, delta: Delta, key: string) => State | undefined;
}

/**
 * The rows of one key that wait in this Durable Object for the next send. A row can be anything that `ctx.storage.kv` can
 * store. Do not change a row that you get: put a new one.
 *
 * The rows that the Durable Object sends at this moment are not here. A `put` with the ID of such a row makes a new row, which
 * the next send has.
 */
export interface ReducerRows<Row> {
    get(id: string): Row | undefined;
    put(id: string, row: Row): void;
    /** Puts a row with a new unique ID, and returns the ID. */
    add(row: Row): string;
    delete(id: string): void;
    /** Reads one row at a time from the storage. */
    list(): Iterable<ReducerRow<Row>>;
}

/**
 * A reducer that has many rows for each key, for example when the data of one key is larger than one value can be.
 *
 * - Each function runs in a transaction. An error undoes everything that it wrote to the storage of the Durable Object, also
 *   to your own tables. The functions must be synchronous.
 * - The rows of a key can arrive at the root in more than one call. They arrive in any order, also two versions of one row.
 * - A row can arrive two times, with the same ID. This changes nothing when the root replaces the row with this ID. But rows
 *   that `mergeRows` puts under new IDs can count two times.
 */
export interface RowReducer<Input, Row> {
    /** Changes the waiting rows for one write. An error rejects the full `send()`, and undoes all its writes. */
    ingestRows: (rows: ReducerRows<Row>, input: Input, key: string) => void;
    /** Changes the waiting rows of a merge shard for the rows that arrived. The default puts each row under its ID. */
    mergeRows?: (rows: ReducerRows<Row>, incoming: ReducerRow<Row>[], key: string) => void;
    /** Writes the rows that arrived to your own tables in the root. Read them with your own RPC method. */
    applyRowsToRoot: (incoming: ReducerRow<Row>[], key: string) => void;
}

interface RowSet {
    /** It is in the storage key, so that the same row can be in two sets. */
    id: number;
    rows: Set<string>;
}

/** The waiting rows of a key. The reducer changes the open set. The sent set stays the same until another Durable Object has it. */
interface RowSets {
    sent?: RowSet;
    open?: RowSet;
}

/** An estimate of the bytes of a row in an RPC message. A value can have a reference to itself, so `seen` stops the recursion. */
function sizeOf(value: unknown, seen = new Set<unknown>()): number {
    if (typeof value === "string") {
        return value.length;
    }
    if (typeof value !== "object" || value === null || seen.has(value)) {
        return 8;
    }
    if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) {
        return value.byteLength;
    }
    seen.add(value);
    const isList = value instanceof Map || value instanceof Set || Array.isArray(value);
    let size = 8;
    for (const item of isList ? value : Object.entries(value)) {
        // The entries of a map and an object are arrays.
        size += sizeOf(item, seen);
    }
    return size;
}

/** The same functions as `ctx.storage.kv`, but in memory. */
function memoryRows(): Pick<SyncKvStorage, "get" | "put" | "delete"> {
    const rows = new Map<string, unknown>();
    return {
        get: <T>(key: string) => rows.get(key) as T | undefined,
        put: (key, value) => void rows.set(key, value),
        delete: (key) => rows.delete(key),
    };
}

/** The functions run in a transaction, which ends before the first `await`. */
function assertSync(result: unknown): void {
    if (result instanceof Promise) {
        // The error below is the only one that the caller must see.
        result.catch(() => {});
        throw new Error("The functions of a reducer must be synchronous");
    }
}

/** The changes of the reducer to the open rows of a key. They are in memory, so a row that changes often is one write. */
class RowsView<Row> implements ReducerRows<Row> {
    /** `undefined` is a deleted row. */
    readonly changes = new Map<string, Row | undefined>();

    constructor(
        readonly set: RowSet,
        readonly read: (id: string) => Row | undefined,
    ) {}

    get(id: string): Row | undefined {
        if (this.changes.has(id)) {
            return this.changes.get(id);
        }
        return this.set.rows.has(id) ? this.read(id) : undefined;
    }

    put(id: string, row: Row): void {
        this.changes.set(id, row);
    }

    add(row: Row): string {
        const id = crypto.randomUUID();
        this.put(id, row);
        return id;
    }

    delete(id: string): void {
        this.changes.set(id, undefined);
    }

    *list(): Iterable<ReducerRow<Row>> {
        // A copy, because the reducer can change the rows in its loop.
        for (const id of new Set([...this.set.rows, ...this.changes.keys()])) {
            const row = this.get(id);
            if (row !== undefined) {
                yield [id, row];
            }
        }
    }
}

export interface ShardedReducerDOPeerOptions<Input, Row = Input, State = Row> {
    /**
     * - One merge function, when the writes, the deltas, and the value have the same type.
     * - `ReducerOperators`, when the types are different. `Row` is the type of a delta, because a delta is the one row of its key.
     * - `RowReducer`, when a key has many rows.
     */
    reducer:
        | RowReducer<Input, Row>
        | ReducerOperators<Input, Row, State>
        | ((a: Input & Row & State, b: Input & Row & State) => State);

    /**
     * The writes per second that one ingest shard takes, before it rejects them. See `maxUnitsPerSecond` of `WorkBudget`.
     * One write costs 1 unit, and so does one call to a merge shard.
     */
    maxUnitsPerSecond: number;

    /** The same binding that the callers use in `ingest.rateLimit`, for the calls to the merge shards. */
    rateLimit: ElasticShardedDOOptions["rateLimit"];

    /**
     * - `storage`: a write is in storage before `send()` returns, until the next Durable Object has it.
     * - `memory`: a write is only in memory until it is in the root. A restart loses it, but the ingest shards write no rows and set no alarm.
     *
     * The value in a root is always in storage. Defaults to `storage`.
     */
    durability?: "storage" | "memory";

    /**
     * A shard rejects writes, and the rows of other shards, while this number of rows wait. So an outage of a root reaches
     * the callers, and does not use all the memory. A key without `RowReducer` has 1 or 2 rows. Defaults to 10,000.
     */
    maxPendingRows?: number;

    /** The largest number of rows in one call to another shard. Defaults to 500. */
    maxRowsPerBatch?: number;

    /** The prefix of the storage keys. Defaults to `__du_reducer:`. */
    storagePrefix?: string;
}

/** The value is in an object, so that a missing value and a value such as `0` are different. */
interface Box<V> {
    v: V;
}

/**
 * The part of `DurableObjectNamespace` that the peer uses. A structural type stops TypeScript from expanding the RPC types
 * of your class, which would refer to itself.
 */
export interface ReducerNamespace {
    idFromName(name: string): DurableObjectId;
    jurisdiction(jurisdiction: DurableObjectJurisdiction): unknown;
}

/**
 * The part of a `ShardedReducerDO` group that runs in your Durable Object class. It owns the alarm of the Durable Object.
 * The class must use the SQLite storage backend.
 */
export class ShardedReducerDOPeer<Input, Row = Input, State = Row> {
    #ctx: DurableObjectState;
    #namespace: DurableObjectNamespace<undefined>;
    #reducer: Required<RowReducer<Input, Row>>;
    #budget: WorkBudget;
    #maxUnitsPerSecond: number;
    #rateLimit: ElasticShardedDOOptions["rateLimit"];
    #durable: boolean;
    #maxPendingRows: number;
    #maxRowsPerBatch: number;
    #prefix: string;

    #isLoaded = false;
    #route?: ReducerRoute;
    /** This instance set an alarm that did not run yet. */
    #hasAlarm = false;
    #timer?: ReturnType<typeof setTimeout>;
    #timerAt = Infinity;
    /** The last flush. The next one waits for it. */
    #flushing: Promise<void> = Promise.resolve();
    /** The IDs of the waiting rows of each key. The rows are in `#rows`. */
    #keys = new Map<string, RowSets>();
    #numRows = 0;
    #nextSetId = 0;
    /** Where the rows wait: in storage, or in memory. */
    #rows: Pick<SyncKvStorage, "get" | "put" | "delete">;
    /** The targets that failed or rejected the last call, and `<target>/<key>` for each key that its target refused. */
    #failing = new Map<string, { failures: number; retryAt: number; maxRows?: number }>();

    constructor(
        ctx: DurableObjectState,
        namespace: ReducerNamespace,
        options: ShardedReducerDOPeerOptions<Input, Row, State>,
    ) {
        const { reducer, maxPendingRows = 10_000, maxRowsPerBatch = 500 } = options;
        assertPositiveInteger("maxPendingRows", maxPendingRows);
        assertPositiveInteger("maxRowsPerBatch", maxRowsPerBatch);
        this.#ctx = ctx;
        // The other Durable Objects of the group are in the jurisdiction of this one.
        const jurisdiction = ctx.id.jurisdiction as DurableObjectJurisdiction | undefined;
        this.#namespace = (
            jurisdiction ? namespace.jurisdiction(jurisdiction) : namespace
        ) as DurableObjectNamespace<undefined>;
        this.#budget = new WorkBudget({ maxUnitsPerSecond: options.maxUnitsPerSecond });
        this.#maxUnitsPerSecond = options.maxUnitsPerSecond;
        this.#rateLimit = options.rateLimit;
        this.#durable = options.durability !== "memory";
        this.#rows = this.#durable ? ctx.storage.kv : memoryRows();
        this.#maxPendingRows = maxPendingRows;
        this.#maxRowsPerBatch = maxRowsPerBatch;
        this.#prefix = options.storagePrefix ?? "__du_reducer:";
        if (typeof reducer === "function") {
            const merge = reducer as (a: any, b: any) => any;
            const fold = (a: any, b: any) => (a === undefined ? b : merge(a, b));
            this.#reducer = this.#singleRow({ ingest: fold, combine: merge, applyToRoot: fold });
        } else if ("ingestRows" in reducer) {
            this.#reducer = {
                mergeRows: (rows, incoming) => incoming.forEach(([id, row]) => rows.put(id, row)),
                ...reducer,
            };
        } else {
            this.#reducer = this.#singleRow(reducer);
        }
    }

    /** A reducer with one value for each key is a reducer with one row for each key. */
    #singleRow({
        ingest,
        combine,
        applyToRoot,
    }: ReducerOperators<Input, Row, State>): Required<RowReducer<Input, Row>> {
        const { kv } = this.#ctx.storage;
        return {
            ingestRows: (rows, input, key) => {
                const delta = ingest(rows.get(""), input, key);
                if (delta !== undefined) {
                    rows.put("", delta);
                }
            },
            mergeRows: (rows, incoming, key) => {
                for (const [id, delta] of incoming) {
                    const waiting = rows.get(id);
                    rows.put(id, waiting === undefined ? delta : combine(waiting, delta, key));
                }
            },
            applyRowsToRoot: (incoming, key) => {
                for (const [, delta] of incoming) {
                    const state = applyToRoot(kv.get<Box<State>>(this.#stateKey(key))?.v, delta, key);
                    if (state !== undefined) {
                        kv.put<Box<State>>(this.#stateKey(key), { v: state });
                    }
                }
            },
        };
    }

    /** Takes all the writes of one `send()`, or none of them. Call it from `reduceIngest()`. */
    async ingest({ route, writes }: ReducerIngestMessage<Input>): Promise<WorkResult<void>> {
        return this.#budget.run(async (work) => {
            this.#load();
            if (this.#numRows >= this.#maxPendingRows) {
                work.reject("Too many rows wait for their root");
            }
            work.charge(writes.length);
            await this.#prepare(route);
            this.#change(writes, (rows, { value, key }) => this.#reducer.ingestRows(rows, value, key));
        });
    }

    /** Takes the rows of another Durable Object of the group. Call it from `reduceMerge()`. */
    async merge({ route, keys }: ReducerMergeMessage<Row>): Promise<WorkResult<RefusedKey[]>> {
        /** One key that fails must not stop the others. */
        const takeEach = (take: (key: string, rows: ReducerRow<Row>[]) => void): RefusedKey[] =>
            keys.flatMap(([key, rows]) => {
                try {
                    take(key, rows);
                    return [];
                } catch (error) {
                    return [[key, String(error)]];
                }
            });
        if (route) {
            return this.#budget.run(async (work) => {
                this.#load();
                if (this.#numRows >= this.#maxPendingRows) {
                    work.reject("Too many rows wait for their root");
                }
                await this.#prepare(route);
                return takeEach((key, incoming) =>
                    this.#change([{ key }], (rows) => this.#reducer.mergeRows(rows, incoming, key)),
                );
            });
        }
        const value = takeEach((key, incoming) =>
            this.#ctx.storage.transactionSync(() => assertSync(this.#reducer.applyRowsToRoot(incoming, key))),
        );
        return { ok: true, value, cost: 1 };
    }

    /** Returns the value of a key, on its root. Call it from `reduceGet()`. */
    get(key: string): State | undefined {
        return this.#ctx.storage.kv.get<Box<State>>(this.#stateKey(key))?.v;
    }

    /** Deletes the value of a key, on its root. The rows that are on their way create it again. */
    delete(key: string): boolean {
        return this.#ctx.storage.kv.delete(this.#stateKey(key));
    }

    /** Sends the rows that the instance before this one left in storage. Call it from `alarm()`. */
    async alarm(): Promise<void> {
        this.#hasAlarm = false;
        this.#load();
        await this.#flush();
        if (this.#keys.size > 0) {
            await this.#ensureAlarm();
        }
    }

    #flush(): Promise<void> {
        const send = () => this.#sendPending();
        this.#flushing = this.#flushing.then(send, send);
        return this.#flushing;
    }

    /** Sends one batch to a merge shard, or to each root. */
    async #sendPending(): Promise<void> {
        const route = this.#route;
        if (!route) {
            return;
        }

        // A write that arrives during the flush changes the open rows, and never the sent ones.
        const now = Date.now();
        const batches = new Map<
            string,
            { target: string; size: number; numRows: number; keys: Map<string, ReducerRow<Row>[]> }
        >();
        let isBatchFull = false;
        for (const [key, sets] of this.#keys) {
            const target = route.viaMergeShard
                ? `${route.group}-merge`
                : `${route.group}-root-${shardForKey(key, route.numRootShards)}`;
            // A key that its target refused goes alone, so that it cannot delay the other keys.
            const keyLane = `${target}/${key}`;
            const lane = this.#failing.has(keyLane) ? keyLane : target;
            const { maxRows = this.#maxRowsPerBatch, retryAt = 0 } = this.#failing.get(lane) ?? {};
            if (retryAt > now) {
                continue;
            }
            const batch = batches.get(lane) ?? {
                target,
                size: 0,
                numRows: 0,
                keys: new Map<string, ReducerRow<Row>[]>(),
            };
            batches.set(lane, batch);
            if (batch.numRows >= maxRows || batch.size >= MAX_BATCH_BYTES) {
                isBatchFull = true;
                continue;
            }
            if (!sets.sent) {
                sets.sent = sets.open;
                sets.open = undefined;
            }
            const rows: ReducerRow<Row>[] = [];
            for (const id of sets.sent!.rows) {
                if (batch.numRows >= maxRows || batch.size >= MAX_BATCH_BYTES) {
                    isBatchFull = true;
                    break;
                }
                const row = this.#rows.get<Box<Row>>(this.#rowKey(key, sets.sent!, id))!.v;
                rows.push([id, row]);
                batch.numRows++;
                batch.size += sizeOf(row);
            }
            batch.keys.set(key, rows);
        }
        // No row goes there now, for example because the number of roots changed. Its time in the past must not start a flush.
        for (const [lane, { retryAt }] of this.#failing) {
            if (retryAt <= now && !batches.has(lane)) {
                this.#failing.delete(lane);
            }
        }

        await Promise.all(Array.from(batches, ([lane, { target, keys }]) => this.#send(route, lane, target, keys)));

        // The writes that arrived during the flush have set a timer. The rest of the rows need one here.
        const retryAt = Math.min(...Array.from(this.#failing.values(), (failing) => failing.retryAt));
        const nextAt = isBatchFull ? Date.now() : retryAt;
        if (nextAt < Infinity) {
            this.#setTimer(nextAt);
        }
    }

    /** Sends one batch. The rows that no Durable Object takes stay in the sent set of their key. */
    async #send(
        route: ReducerRoute,
        lane: string,
        target: string,
        batch: Map<string, ReducerRow<Row>[]>,
    ): Promise<void> {
        const { locationHint, viaMergeShard, flushIntervalMs } = route;
        const failed = (failedLane: string, error: unknown) => {
            const failures = (this.#failing.get(failedLane)?.failures ?? 0) + 1;
            const backoffMs = Math.min(flushIntervalMs * 2 ** failures, MAX_BACKOFF_MS);
            this.#failing.set(failedLane, {
                failures,
                retryAt: Date.now() + backoffMs * (0.5 + Math.random() / 2),
                // Fewer rows in the next call, because all of them can be too large for one call.
                maxRows: Math.max(1, Math.floor([...batch.values()].reduce((n, rows) => n + rows.length, 0) / 2)),
            });
            console.error({
                message: "ShardedReducerDO: a flush failed",
                target: failedLane,
                failures,
                error: String(error),
            });
        };
        let delivered: string[] = [];
        try {
            const merge = (stub: unknown, toRoute?: ReducerRoute) =>
                (stub as ShardedReducerDOTarget<Input, Row, State>).reduceMerge({
                    route: toRoute,
                    keys: [...batch],
                });
            const result = viaMergeShard
                ? await new ElasticShardedDO(this.#namespace, {
                      shardGroupName: target,
                      minShards: MIN_MERGE_SHARDS,
                      maxShards: MAX_MERGE_SHARDS,
                      maxAttempts: 2,
                      idempotent: false,
                      // The merge shards have the same class, so they have the same limit.
                      maxUnitsPerSecondPerShard: this.#maxUnitsPerSecond,
                      rateLimit: this.#rateLimit,
                      shardGetOptionsFn: () => ({ locationHint }),
                  }).call((stub) => merge(stub, { ...route, viaMergeShard: false }))
                : await merge(stubByName(this.#namespace, target, { locationHint }));
            if (result.ok) {
                const refused = new Map(result.value);
                delivered = [...batch.keys()].filter((key) => !refused.has(key));
                if (lane === target || refused.size === 0) {
                    this.#failing.delete(lane);
                }
                refused.forEach((error, key) => failed(`${target}/${key}`, error));
            } else {
                const maxRows = this.#failing.get(lane)?.maxRows;
                this.#failing.set(lane, { failures: 0, retryAt: Date.now() + flushIntervalMs, maxRows });
            }
        } catch (error) {
            failed(lane, error);
        }
        const isDelivered = new Set(delivered);
        try {
            this.#ctx.storage.transactionSync(() => {
                for (const key of delivered) {
                    for (const [id] of batch.get(key)!) {
                        this.#rows.delete(this.#rowKey(key, this.#keys.get(key)!.sent!, id));
                    }
                }
            });
        } catch (error) {
            // The rows stay in storage, so the next instance sends them again.
            console.error({ message: "ShardedReducerDO: a cleanup failed", target, error: String(error) });
        }
        for (const [key, rows] of batch) {
            const sets = this.#keys.get(key)!;
            // To the end, so that the other keys are first in the next flush.
            this.#keys.delete(key);
            if (isDelivered.has(key)) {
                rows.forEach(([id]) => sets.sent!.rows.delete(id));
                this.#numRows -= rows.length;
                if (sets.sent!.rows.size === 0) {
                    sets.sent = undefined;
                }
            }
            if (sets.sent || sets.open) {
                this.#keys.set(key, sets);
            }
            // The timer of these rows can be over, because they waited behind the sent ones.
            if (sets.open && !sets.sent) {
                this.#setTimer(Date.now() + flushIntervalMs);
            }
        }
    }

    /** Stores what a row needs before it can wait in this Durable Object. */
    async #prepare(route: ReducerRoute): Promise<void> {
        if (JSON.stringify(route) !== JSON.stringify(this.#route)) {
            if (this.#durable) {
                this.#ctx.storage.kv.put(`${this.#prefix}route`, route);
            }
            this.#route = route;
        }
        // Before the rows, so that a row in storage never waits without an alarm.
        await this.#ensureAlarm();
    }

    /** Lets the reducer change the open rows of the keys, in one transaction. */
    #change<E extends { key: string }>(entries: E[], change: (rows: ReducerRows<Row>, entry: E) => void): void {
        const views = new Map<string, RowsView<Row>>();
        this.#ctx.storage.transactionSync(() => {
            for (const entry of entries) {
                const { key } = entry;
                let view = views.get(key);
                if (!view) {
                    const set = this.#keys.get(key)?.open ?? { id: this.#nextSetId++, rows: new Set() };
                    view = new RowsView(set, (id) => this.#rows.get<Box<Row>>(this.#rowKey(key, set, id))?.v);
                    views.set(key, view);
                }
                assertSync(change(view, entry));
            }
            for (const [key, { set, changes }] of views) {
                for (const [id, row] of changes) {
                    if (row !== undefined) {
                        this.#rows.put<Box<Row>>(this.#rowKey(key, set, id), { v: row });
                    } else if (set.rows.has(id)) {
                        this.#rows.delete(this.#rowKey(key, set, id));
                    }
                }
            }
        });
        // The transaction cannot fail now, so the IDs are the same as in the storage.
        for (const [key, { set, changes }] of views) {
            this.#numRows -= set.rows.size;
            changes.forEach((row, id) => (row === undefined ? set.rows.delete(id) : set.rows.add(id)));
            this.#numRows += set.rows.size;
            const sent = this.#keys.get(key)?.sent;
            const open = set.rows.size > 0 ? set : undefined;
            if (sent || open) {
                this.#keys.set(key, { sent, open });
            } else {
                this.#keys.delete(key);
            }
            if (open) {
                this.#setTimer(Date.now() + this.#route!.flushIntervalMs);
            }
        }
    }

    #load(): void {
        if (this.#isLoaded) {
            return;
        }
        const { kv } = this.#ctx.storage;
        this.#route = kv.get<ReducerRoute>(`${this.#prefix}route`);
        const prefix = `${this.#prefix}p:`;
        for (const [storageKey, box] of kv.list<Box<Row>>({ prefix })) {
            const [, setId, keyLength, keyAndRow] = /^(\d+):(\d+):([^]*)$/.exec(storageKey.slice(prefix.length))!;
            const key = keyAndRow!.slice(0, Number(keyLength));
            const id = Number(setId);
            let { sent, open } = this.#keys.get(key) ?? {};
            // The list is in the order of the sets, so when a key has two sets, the first one was sent.
            if (open && open.id !== id) {
                sent = open;
                open = undefined;
            }
            open ??= { id, rows: new Set() };
            open.rows.add(keyAndRow!.slice(key.length));
            this.#keys.set(key, { sent, open });
            this.#numRows++;
            this.#nextSetId = Math.max(this.#nextSetId, id + 1);
            if (!this.#durable) {
                this.#rows.put(storageKey, box);
            }
        }
        // The class used `storage` before. Nothing deletes these rows later.
        if (!this.#durable) {
            for (const [key, sets] of this.#keys) {
                for (const set of [sets.sent, sets.open]) {
                    set?.rows.forEach((id) => kv.delete(this.#rowKey(key, set, id)));
                }
            }
        }
        this.#isLoaded = true;
    }

    /** Starts a flush at this time, or earlier when a timer exists. */
    #setTimer(at: number): void {
        if (this.#timerAt <= at) {
            return;
        }
        clearTimeout(this.#timer);
        this.#timerAt = at;
        this.#timer = setTimeout(() => {
            this.#timerAt = Infinity;
            void this.#flush();
        }, at - Date.now());
    }

    async #ensureAlarm(): Promise<void> {
        if (!this.#durable || this.#hasAlarm) {
            return;
        }
        this.#hasAlarm = true;
        try {
            await this.#ctx.storage.setAlarm(Date.now() + this.#route!.flushIntervalMs + FALLBACK_ALARM_MS);
        } catch (error) {
            this.#hasAlarm = false;
            throw error;
        }
    }

    /** The ID of the set has a fixed length, for the order of the list. The length of the key separates it from the ID of the row. */
    #rowKey(key: string, set: RowSet, id: string): string {
        return `${this.#prefix}p:${String(set.id).padStart(16, "0")}:${key.length}:${key}${id}`;
    }

    #stateKey(key: string): string {
        return `${this.#prefix}s:${key}`;
    }
}

export interface ShardedReducerDOOptions {
    /** The name of the group. Different groups in the same Durable Object namespace are independent. */
    shardGroupName: string;

    /**
     * The options of the ingest shards. See `ElasticShardedDO`. One write costs 1 unit.
     * `idempotent` defaults to `false` here, because a write that runs two times counts two times.
     */
    ingest: Omit<ElasticShardedDOOptions, "shardGroupName">;

    /**
     * The number of roots. Defaults to 1. More roots serve more reads, and more different keys.
     *
     * WARNING: Never change this value for a group that is in use. The values of most keys would be in another root.
     */
    numRootShards?: number;

    /**
     * The time that an ingest shard collects writes, before it sends one delta for each key. Defaults to 100.
     * A larger value costs fewer requests, and the reads are more behind. You can change it at any time.
     */
    flushIntervalMs?: number;

    /** Where the Durable Objects of the group start. */
    locationHint?: DurableObjectLocationHint;
}

type InputOf<T> = T extends { reduceIngest(msg: ReducerIngestMessage<infer I>): any } ? I : never;
type StateOf<T> = T extends { reduceGet(key: string): Promise<infer S> } ? Exclude<S, undefined> : never;

/**
 * The client of a group. Your Durable Object class implements `ShardedReducerDOTarget` with a `ShardedReducerDOPeer`.
 */
export class ShardedReducerDO<T extends ShardedReducerDOTarget<any, any, any>, Input = InputOf<T>, State = StateOf<T>> {
    /** The shards that take the writes. */
    readonly ingest: ElasticShardedDO<T>;
    /** The shards that have the values. The partition key is the key of the value. */
    readonly roots: StaticShardedDO<T>;
    #route: Omit<ReducerRoute, "viaMergeShard">;

    constructor(namespace: DurableObjectNamespace<T>, options: ShardedReducerDOOptions) {
        const { numRootShards = 1, flushIntervalMs = 100, locationHint, ingest } = options;
        assertPositiveInteger("numRootShards", numRootShards);
        assertPositiveInteger("flushIntervalMs", flushIntervalMs);
        const group = options.shardGroupName.trim();
        if (!group) {
            throw new Error("Invalid shard group name, must not be empty or only whitespace");
        }
        this.#route = { group, numRootShards, flushIntervalMs, locationHint };
        this.ingest = new ElasticShardedDO(namespace, {
            idempotent: false,
            shardGetOptionsFn: () => ({ locationHint }),
            ...ingest,
            shardGroupName: `${group}-ingest`,
        });
        this.roots = new StaticShardedDO(
            ingest.jurisdiction ? namespace.jurisdiction(ingest.jurisdiction) : namespace,
            {
                numShards: numRootShards,
                shardGroupName: `${group}-root`,
                shardLocationHintFn: () => locationHint,
            },
        );
    }

    /**
     * Sends the writes to one ingest shard with one call. The shard takes all of them, or none.
     * @returns `ok: false` when no shard took the writes, so it is safe to send them again later. After an error, a shard can
     *   have taken them.
     */
    async send(writes: ReducerWrite<Input>[], options?: TryOneOptions): Promise<ElasticResult<void>> {
        return await this.ingest.call((stub, shard) => {
            const target = stub as unknown as ShardedReducerDOTarget<Input, unknown, State>;
            return target.reduceIngest({ route: { ...this.#route, viaMergeShard: shard >= DIRECT_SHARDS }, writes });
        }, options);
    }

    /** Reads the value of a key from its root. It is `undefined` when no write of the key is in the root. */
    async get(key: string, options?: TryOneOptions): Promise<State | undefined> {
        return await this.roots.one(
            key,
            (stub) => (stub as unknown as ShardedReducerDOTarget<Input, unknown, State>).reduceGet(key),
            options,
        );
    }
}
