import { ElasticShardedDO, type ElasticResult, type ElasticShardedDOOptions } from "./elastic-sharded-do.js";
import { StaticShardedDO, type TryOneOptions } from "./do-sharding.js";
import { stubByName } from "./do-utils";
import { RowBuffer, RowsView, type ReducerRow, type ReducerRows, type RefusedKey } from "./row-buffer.js";
import { shardForKey } from "./shard-routing.js";
import { defaultPlatform } from "./platform.js";
import { assertPositiveInteger, UnitCounter } from "./unit-counter.js";
import { WorkBudget, type WorkResult, type WorkContext } from "./work-budget.js";

export type { ReducerRow, ReducerRows, RefusedKey };

/**
 * # Sharded Reducer DO
 *
 * Spreads a very high rate of writes over many Durable Objects, and brings the result of each key together in one of them.
 * So a read of the full result is one call.
 *
 * ```text
 * send() ──> ingest-0..W   ElasticShardedDO: any shard takes any write, and W follows the traffic
 *             │ timer        the rows of each key, after the reducer merged the writes into them
 *             ├──> merge-0..M   ElasticShardedDO: only for the ingest shards from 16, so that a root has few senders
 *             ↓      ↓
 *            root-0..R-1   StaticShardedDO: hash(key) % R, has the result <── get()
 * ```
 *
 * An ingest shard only has rows that are on their way to a root. So the number of ingest shards can change at any time, and a
 * shard that gets no new writes sends the rest of its rows on its own timer.
 *
 * - The reducer must be pure, associative, and commutative, because the rows arrive in any order and grouping.
 * - A root can get a row two times, when a call fails after the root took it. Use an idempotent reducer, such as max or set
 *   union, when this is not acceptable.
 * - A key that its root cannot take, for example because a row is more than the 8 MB limit of the storage, waits and tries
 *   again until the root takes it. It does not delay the other keys, until `maxPendingRows` rows wait.
 * - A read is behind the writes by about one `flushIntervalMs` for each hop: 1 hop up to 16 ingest shards, and 2 above.
 */

/** The ingest shards below this number send to the roots. */
const DIRECT_SHARDS = 16;
/** Each ingest shard makes few calls, so it is slow to find out how wide the merge group must be. Thus the group starts with some shards. */
const MIN_MERGE_SHARDS = 16;
const MAX_MERGE_SHARDS = 256;
/** The rows that `rows().list()` has in memory. Each one can have 8 MB. */
const ROWS_PER_READ = 4;
/** The ID of the row of a reducer from `oneValue()`. */
const ONE_VALUE_ID = "";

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

/**
 * The RPC methods of your Durable Object class. `reduceIngest()` and `reduceMerge()` call the method of `ShardedReducerDOPeer`
 * with the same purpose. `reduceGet()` returns anything that you want to read for a key, and `ShardedReducerDO.get()` returns
 * the same.
 */
export interface ShardedReducerDOTarget<Input, Row = Input, Result = Row> extends Rpc.DurableObjectBranded {
    reduceIngest(msg: ReducerIngestMessage<Input>): Promise<WorkResult<void>>;
    reduceMerge(msg: ReducerMergeMessage<Row>): Promise<WorkResult<RefusedKey[]>>;
    reduceGet(key: string): Promise<Result | undefined>;
}

/**
 * How the writes of a key become its result. Each key has rows, and each function changes the rows that the key has in one
 * Durable Object. Use `oneValue()` when one row is enough.
 *
 * - Each function runs in a transaction. An error undoes everything that it wrote to the storage of the Durable Object, also
 *   to your own tables. The functions must be synchronous.
 * - The rows of a key can arrive in more than one call. They arrive in any order, also two versions of one row.
 * - A row can arrive two times, with the same ID. This changes nothing when it replaces the row with this ID, but a row that
 *   you put under a new ID counts two times.
 */
export type Reducer<Input, Row = Input, RootRow = Row> = {
    /** Puts one write into the waiting rows of an ingest shard. An error rejects the full `send()`, and undoes all its writes. */
    ingest: (rows: ReducerRows<Row>, input: Input, key: string) => void;
    /** Puts the rows of another Durable Object into the waiting rows of a merge shard. */
    merge: (rows: ReducerRows<Row>, incoming: ReducerRow<Row>[], key: string) => void;
} & ([Row] extends [RootRow] ? Partial<RootReducer<Row, RootRow>> : RootReducer<Row, RootRow>);

export interface RootReducer<Row, RootRow> {
    /**
     * Puts the rows of another Durable Object into the result of the key, in its root. Defaults to `merge`.
     *
     * The library stores `rows`. You can also write to your own tables, and leave `rows` empty. `RootRow` is then `never`.
     * When `RootRow` is not the same type as `Row`, you must give this function.
     */
    applyToRoot: (rows: ReducerRows<RootRow>, incoming: ReducerRow<Row>[], key: string) => void;
}

/** The functions for a key with one row. They get and return the row, and they must not change their arguments. */
export interface OneValueFunctions<Input, Row = Input, RootRow = Row> {
    /** Adds a write to the waiting row. Return `undefined` to drop the write. */
    ingest: (waiting: Row | undefined, input: Input, key: string) => Row | undefined;
    /** Merges two rows. */
    merge: (a: Row, b: Row, key: string) => Row;
    /** Adds a row to the value in the root. Return `undefined` to change no value. Defaults to `merge`. */
    applyToRoot?: (value: RootRow | undefined, incoming: Row, key: string) => RootRow | undefined;
}

/**
 * A reducer that has one value for each key, of at most 8 MB. Read it with `ShardedReducerDOPeer.get()`.
 *
 * One function is enough when the writes and the value have the same type: `oneValue<number>((a, b) => a + b)`.
 */
export function oneValue<Value>(merge: (a: Value, b: Value, key: string) => Value): Reducer<Value>;
export function oneValue<Input, Row = Input, RootRow = Row>(
    functions: OneValueFunctions<Input, Row, RootRow>,
): Reducer<Input, Row, RootRow>;
export function oneValue(functions: OneValueFunctions<any> | OneValueFunctions<any>["merge"]): Reducer<any> {
    const merge = typeof functions === "function" ? functions : functions.merge;
    const fold = (a: any, b: any, key: string) => (a === undefined ? b : merge(a, b, key));
    const { ingest = fold, applyToRoot = fold } = typeof functions === "function" ? {} : functions;
    const change =
        (fn: (value: any, incoming: any, key: string) => any) =>
        (rows: ReducerRows<any>, incoming: any, key: string): void => {
            const value = fn(rows.get(ONE_VALUE_ID), incoming, key);
            if (value !== undefined) {
                rows.put(ONE_VALUE_ID, value);
            }
        };
    const changeEach =
        (fn: (value: any, incoming: any, key: string) => any) =>
        (rows: ReducerRows<any>, incoming: ReducerRow<any>[], key: string): void =>
            incoming.forEach(([, row]) => change(fn)(rows, row, key));
    return { ingest: change(ingest), merge: changeEach(fold), applyToRoot: changeEach(applyToRoot) };
}

/** The functions run in a transaction, which ends before the first `await`. */
function assertSync(result: unknown): void {
    // Also a query of a library that only runs when the code waits for it.
    if (typeof (result as PromiseLike<unknown> | undefined)?.then === "function") {
        if (result instanceof Promise) {
            // The error below is the only one that the caller must see.
            result.catch(() => {});
        }
        throw new Error("The functions of a reducer must be synchronous");
    }
}

export interface ShardedReducerDOPeerOptions<Input, Row = Input, RootRow = Row> {
    /** How the writes become the result. See `Reducer`, and `oneValue()` for one value for each key. */
    reducer: Reducer<Input, Row, RootRow>;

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
     * The rows in a root are always in storage. Defaults to `storage`.
     */
    durability?: "storage" | "memory";

    /**
     * A shard rejects writes, and the rows of other shards, while this number of rows wait. So an outage of a root reaches
     * the callers. It counts rows and not bytes, so use a lower number for large rows with the `memory` durability. A key of `oneValue()` has 1 or 2 rows. Defaults to 10,000.
     */
    maxPendingRows?: number;

    /** The largest number of rows in one call to another shard. Defaults to 500. */
    maxRowsPerBatch?: number;

    /** The prefix of the storage keys. Defaults to `__du_reducer:`. */
    storagePrefix?: string;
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
 * The part of a `ShardedReducerDO` group that runs in your Durable Object class. It uses the alarm of the ingest shards and of
 * the merge shards. The class must use the SQLite storage backend.
 */
export class ShardedReducerDOPeer<Input, Row = Input, RootRow = Row> {
    #storage: DurableObjectStorage;
    #namespace: DurableObjectNamespace<undefined>;
    #options: ShardedReducerDOPeerOptions<Input, Row, RootRow>;
    #budget: WorkBudget;
    #maxPendingRows: number;
    #prefix: string;
    #buffer: RowBuffer<Row>;
    /** It is always there while rows wait. */
    #route?: ReducerRoute;

    constructor(
        ctx: DurableObjectState,
        namespace: ReducerNamespace,
        options: ShardedReducerDOPeerOptions<Input, Row, RootRow>,
    ) {
        const { maxUnitsPerSecond, maxPendingRows = 10_000, maxRowsPerBatch = 500 } = options;
        assertPositiveInteger("maxPendingRows", maxPendingRows);
        assertPositiveInteger("maxRowsPerBatch", maxRowsPerBatch);
        // Checks the options, which the first call to a merge shard needs. A small group makes no such call.
        new UnitCounter(options.rateLimit, maxUnitsPerSecond, "maxUnitsPerSecond", defaultPlatform);
        this.#storage = ctx.storage;
        // The other Durable Objects of the group are in the jurisdiction of this one.
        const jurisdiction = ctx.id.jurisdiction as DurableObjectJurisdiction | undefined;
        this.#namespace = (
            jurisdiction ? namespace.jurisdiction(jurisdiction) : namespace
        ) as DurableObjectNamespace<undefined>;
        this.#options = options;
        this.#budget = new WorkBudget({ maxUnitsPerSecond });
        this.#maxPendingRows = maxPendingRows;
        this.#prefix = options.storagePrefix ?? "__du_reducer:";
        this.#buffer = new RowBuffer<Row>(ctx.storage, {
            prefix: `${this.#prefix}p:`,
            durable: options.durability !== "memory",
            maxRowsPerBatch,
            flushIntervalMs: () => this.#route!.flushIntervalMs,
            targetOf: (key) => {
                const { group, viaMergeShard, numRootShards } = this.#route!;
                return viaMergeShard ? `${group}-merge` : `${group}-root-${shardForKey(key, numRootShards)}`;
            },
            send: (target, keys) => this.#send(target, keys),
        });
    }

    /** Takes all the writes of one `send()`, or none of them. Call it from `reduceIngest()`. */
    async ingest({ route, writes }: ReducerIngestMessage<Input>): Promise<WorkResult<void>> {
        return this.#budget.run(async (work) => {
            await this.#prepare(work, route, writes.length);
            this.#buffer.change(writes, (rows, { value, key }) =>
                assertSync(this.#options.reducer.ingest(rows, value, key)),
            );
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
                await this.#prepare(work, route, 1);
                return takeEach((key, incoming) =>
                    this.#buffer.change([{ key }], (rows) =>
                        assertSync(this.#options.reducer.merge(rows, incoming, key)),
                    ),
                );
            });
        }
        return { ok: true, value: takeEach((key, incoming) => this.#applyToRoot(key, incoming)), cost: 1 };
    }

    /** Returns the value of a key of `oneValue()`, on its root. Call it from `reduceGet()`. */
    get(key: string): RootRow | undefined {
        return this.rows(key).get(ONE_VALUE_ID);
    }

    /** Returns the rows of a key, on its root. `list()` reads some rows at a time, in the order of the IDs. */
    rows(key: string): Pick<ReducerRows<RootRow>, "get" | "list"> {
        const { kv } = this.#storage;
        const prefix = this.#rootKey(key);
        return {
            get: (id) => kv.get<RootRow>(prefix + id),
            *list() {
                // The storage has only one `kv.list()` at a time, and the caller can start another one in its loop.
                let startAfter: string | undefined;
                while (true) {
                    const page = [...kv.list<RootRow>({ prefix, startAfter, limit: ROWS_PER_READ })];
                    for (const [storageKey, row] of page) {
                        yield [storageKey.slice(prefix.length), row];
                    }
                    if (page.length < ROWS_PER_READ) {
                        return;
                    }
                    startAfter = page.at(-1)![0];
                }
            },
        };
    }

    /** Deletes the rows of a key, on its root. The rows that are on their way create it again. */
    delete(key: string): void {
        this.#storage.transactionSync(() => {
            for (const id of Array.from(this.rows(key).list(), ([id]) => id)) {
                this.#storage.kv.delete(this.#rootKey(key) + id);
            }
        });
    }

    /** Sends the rows that the instance before this one left in storage. Call it from `alarm()`. */
    async alarm(): Promise<void> {
        this.#loadRoute();
        await this.#buffer.alarm();
    }

    #applyToRoot(key: string, incoming: ReducerRow<Row>[]): void {
        const { reducer } = this.#options;
        // Without `applyToRoot`, the two types of rows are the same.
        const apply = reducer.applyToRoot ?? (reducer.merge as unknown as NonNullable<typeof reducer.applyToRoot>);
        this.#storage.transactionSync(() => {
            const rows = new RowsView(this.rows(key));
            assertSync(apply(rows, incoming, key));
            rows.save(this.#storage.kv, (id) => this.#rootKey(key) + id);
        });
    }

    /** Checks that there is space for more rows, and stores what they need before they can wait in this Durable Object. */
    async #prepare(work: WorkContext, route: ReducerRoute, units: number): Promise<void> {
        this.#loadRoute();
        if (this.#buffer.numRows >= this.#maxPendingRows) {
            work.reject("Too many rows wait for their root");
        }
        work.charge(units);
        if (JSON.stringify(route) !== JSON.stringify(this.#route)) {
            if (this.#options.durability !== "memory") {
                this.#storage.kv.put(`${this.#prefix}route`, route);
            }
            this.#route = route;
        }
        await this.#buffer.ensureAlarm();
    }

    /** Sends the rows to a merge shard, or to a root. */
    async #send(target: string, keys: ReducerMergeMessage<Row>["keys"]): Promise<WorkResult<RefusedKey[]>> {
        const { locationHint, viaMergeShard } = this.#route!;
        const merge = (stub: unknown, route?: ReducerRoute) =>
            (stub as ShardedReducerDOTarget<Input, Row, unknown>).reduceMerge({ route, keys });
        if (!viaMergeShard) {
            return await merge(stubByName(this.#namespace, target, { locationHint }));
        }
        const route = { ...this.#route!, viaMergeShard: false };
        return await new ElasticShardedDO(this.#namespace, {
            shardGroupName: target,
            minShards: MIN_MERGE_SHARDS,
            maxShards: MAX_MERGE_SHARDS,
            maxAttempts: 2,
            idempotent: false,
            // The merge shards have the same class, so they have the same limit.
            maxUnitsPerSecondPerShard: this.#options.maxUnitsPerSecond,
            rateLimit: this.#options.rateLimit,
            shardGetOptionsFn: () => ({ locationHint }),
        }).call((stub) => merge(stub, route));
    }

    #loadRoute(): void {
        this.#route ??= this.#storage.kv.get<ReducerRoute>(`${this.#prefix}route`);
    }

    /** The start of the storage key of each row in the root. The length of the key separates it from the ID of the row. */
    #rootKey(key: string): string {
        return `${this.#prefix}s:${key.length}:${key}`;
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
     * WARNING: Never change this value for a group that is in use. The results of most keys would be in another root.
     */
    numRootShards?: number;

    /**
     * The time that an ingest shard collects writes, before it sends the rows of each key. Defaults to 100.
     * A larger value costs fewer requests, and the reads are more behind. You can change it at any time.
     */
    flushIntervalMs?: number;

    /** Where the Durable Objects of the group start. */
    locationHint?: DurableObjectLocationHint;
}

type InputOf<T> = T extends { reduceIngest(msg: ReducerIngestMessage<infer I>): any } ? I : never;
type ResultOf<T> = T extends { reduceGet(key: string): Promise<infer R> } ? Exclude<R, undefined> : never;

/**
 * The client of a group. Your Durable Object class implements `ShardedReducerDOTarget` with a `ShardedReducerDOPeer`.
 */
export class ShardedReducerDO<
    T extends ShardedReducerDOTarget<any, any, any>,
    Input = InputOf<T>,
    Result = ResultOf<T>,
> {
    /** The shards that take the writes. */
    readonly ingest: ElasticShardedDO<T>;
    /** The shards that have the results. The partition key is the key of the writes. Use it to call your own RPC methods. */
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
            ...ingest,
            idempotent: ingest.idempotent ?? false,
            shardGetOptionsFn: ingest.shardGetOptionsFn ?? (() => ({ locationHint })),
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
            const target = stub as unknown as ShardedReducerDOTarget<Input, unknown, Result>;
            return target.reduceIngest({ route: { ...this.#route, viaMergeShard: shard >= DIRECT_SHARDS }, writes });
        }, options);
    }

    /** Returns what `reduceGet()` of your class returns on the root of the key. */
    async get(key: string, options?: TryOneOptions): Promise<Result | undefined> {
        return await this.roots.one(
            key,
            (stub) => (stub as unknown as ShardedReducerDOTarget<Input, unknown, Result>).reduceGet(key),
            options,
        );
    }
}
