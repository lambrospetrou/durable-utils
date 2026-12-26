import { ElasticShardedDO, type ElasticResult, type ElasticShardedDOOptions } from "./elastic-sharded-do.js";
import { StaticShardedDO, type TryOneOptions } from "./do-sharding.js";
import { stubByName } from "./do-utils";
import { numShardsBelow, shardForKey } from "./shard-routing.js";
import { assertPositiveInteger } from "./unit-counter.js";
import { WorkBudget, type WorkResult } from "./work-budget.js";

/**
 * # Sharded Reducer DO
 *
 * Reduces a very high rate of writes to one value for each key, and one Durable Object has the value of a key.
 *
 * ```text
 * send() ──> ingest-0..W   ElasticShardedDO: any shard takes any write, and W follows the traffic
 *             │  ↑ │ timer   one delta for each key
 *             │  └─┘         the shards from 16 send to a shard of a lower level, which merges the deltas
 *             └──────────> root-0..R-1   StaticShardedDO: hash(key) % R, has the value <── get()
 * ```
 *
 * An ingest shard only has deltas that are on their way to a root. So the number of ingest shards can change at any time,
 * and a shard that gets no new writes sends the rest of its deltas on its own timer.
 *
 * A timer in memory starts each flush, because an alarm costs a request and a row. The alarm is only for the deltas in storage
 * of a Durable Object that stopped before its timer.
 *
 * - The reducer must be pure, associative, and commutative, because the deltas arrive in any order and grouping.
 * - A root can apply a delta two times, when a call fails after the root applied it. Use an idempotent reducer, such as
 *   max or set union, when this is not acceptable.
 * - A read is behind the writes by about one `flushIntervalMs` for each hop: 1 hop up to 16 ingest shards, 2 up to 256, and
 *   3 up to 4,096.
 * - A call from one ingest shard to another is a normal request of the elastic group, and costs 1 unit. When the shards of
 *   the lower levels have no units left, the deltas wait. In most cases, this is until the next second.
 */

/** The longest wait before the next send to a Durable Object that fails. */
const MAX_BACKOFF_MS = 10_000;
/** The alarm is this much later than the flush. While there is traffic, the Durable Object runs one alarm in this time. */
const FALLBACK_ALARM_MS = 5_000;
/** The target of the deltas that any shard of the lower levels can take. */
const LOWER_LEVELS = "lower-levels";

/**
 * EXPERIMENTAL. Where the ingest shards from 16 send their deltas:
 * - `levels`: to the ingest shards of the lower levels.
 * - `elastic-layer`: to a separate elastic group, which sends them to the roots.
 * - `pinned-layer`: the same, but each ingest shard always uses the same merge shard.
 * - `pinned-retry`: the same, but after a rejection, the ingest shard tries one other merge shard.
 */
export type ReducerLayout = "levels" | "elastic-layer" | "pinned-layer" | "pinned-retry";
/** EXPERIMENTAL. The options of the merge group. `sendersPerMergeShard` is for the pinned layouts, and the others are for `elastic-layer`. */
export type MergeGroupOptions = Partial<
    Pick<ElasticShardedDOOptions, "minShards" | "maxShards" | "maxAttempts" | "maxUnitsPerSecondPerShard">
> & { sendersPerMergeShard?: number };
const MAX_MERGE_SHARDS = 64;
const SENDERS_PER_MERGE_SHARD = 32;
const MIN_OTHER_MERGE_SHARDS = 3;

/** Where the deltas go. It travels with each message, because a Durable Object cannot get options when it starts. */
export interface ReducerRoute {
    group: string;
    numRootShards: number;
    flushIntervalMs: number;
    locationHint?: DurableObjectLocationHint;
    /** The target rate of the ingest shards, for the calls between them. */
    maxUnitsPerSecondPerShard: number;
    layout?: ReducerLayout;
    mergeGroup?: MergeGroupOptions;
    /** The number of the ingest shard that gets the message. It is 0 for a merge shard, which also sends to the roots. */
    shard: number;
}

export interface ReducerWrite<Input> {
    key: string;
    value: Input;
}

export interface ReducerIngestMessage<Input> {
    route: ReducerRoute;
    writes: ReducerWrite<Input>[];
}

export interface ReducerMergeMessage<Delta> {
    /** Only an ingest shard gets a route. A root keeps the deltas. */
    route?: ReducerRoute;
    deltas: [key: string, delta: Delta][];
}

/**
 * The RPC methods of your Durable Object class. Each one calls the method of `ShardedReducerDOPeer` with the same purpose.
 */
export interface ShardedReducerDOTarget<Input, Delta = Input, State = Delta> extends Rpc.DurableObjectBranded {
    reduceIngest(msg: ReducerIngestMessage<Input>): Promise<WorkResult<void>>;
    reduceMerge(msg: ReducerMergeMessage<Delta>): Promise<WorkResult<void>>;
    reduceGet(key: string): Promise<State | undefined>;
}

/**
 * The functions of a reducer that has different types for the writes, the deltas, and the value.
 * They must not change their arguments, and a delta or a value must not be `undefined`.
 */
export interface ReducerOperators<Input, Delta = Input, State = Delta> {
    /** Adds a write to the delta of its key. Return `undefined` to drop the write. An error rejects the full `send()`. */
    ingest: (delta: Delta | undefined, input: Input, key: string) => Delta | undefined;
    /** Merges two deltas of a key. */
    combine: (a: Delta, b: Delta, key: string) => Delta;
    /** Adds a delta to the value of a key. */
    apply: (state: State | undefined, delta: Delta, key: string) => State;
}

export interface ShardedReducerDOPeerOptions<Input, Delta = Input, State = Delta> {
    /** One merge function when the writes, the deltas, and the value have the same type. */
    reducer: ReducerOperators<Input, Delta, State> | ((a: Input & Delta & State, b: Input & Delta & State) => State);

    /**
     * The writes per second that one ingest shard takes, before it rejects them. See `maxUnitsPerSecond` of `WorkBudget`.
     * One write costs 1 unit, and so does one call from another ingest shard.
     */
    maxUnitsPerSecond: number;

    /**
     * EXPERIMENTAL. The units of one call from another ingest shard. Defaults to 1. Use more when a merge needs much CPU
     * time: with 400 units per second and merges of 30 ms, 16 units give at most 25 merges per second.
     */
    unitsPerMerge?: number;

    /** The same binding that the callers use in `ingest.rateLimit`, for the calls between the ingest shards. */
    rateLimit: ElasticShardedDOOptions["rateLimit"];

    /**
     * - `storage`: a write is in storage before `send()` returns, until the next Durable Object has it.
     * - `memory`: a write is only in memory until it is in the root. A restart loses it, but the ingest shards write no rows and set no alarm.
     *
     * The value in a root is always in storage. Defaults to `storage`.
     */
    durability?: "storage" | "memory";

    /**
     * An ingest shard rejects writes, and the deltas of other shards, while this number of keys wait. So an outage of a root
     * reaches the callers, and does not use all the memory. Defaults to 10,000.
     */
    maxPendingKeys?: number;

    /** The largest number of keys in one call to another shard. Defaults to 500. */
    maxKeysPerBatch?: number;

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
export class ShardedReducerDOPeer<Input, Delta = Input, State = Delta> {
    #ctx: DurableObjectState;
    #namespace: DurableObjectNamespace<undefined>;
    #operators: ReducerOperators<Input, Delta, State>;
    #budget: WorkBudget;
    #unitsPerMerge: number;
    #rateLimit: ElasticShardedDOOptions["rateLimit"];
    #durable: boolean;
    #maxPendingKeys: number;
    #maxKeysPerBatch: number;
    #prefix: string;

    #isLoaded = false;
    #route?: ReducerRoute;
    /** This instance set an alarm that did not run yet. */
    #hasAlarm = false;
    #timer?: ReturnType<typeof setTimeout>;
    #timerAt = Infinity;
    /** The last flush. The next one waits for it. */
    #flushing: Promise<void> = Promise.resolve();
    /** The deltas that wait for the next flush. */
    #pending = new Map<string, Delta>();
    /** The deltas of the flush that runs now. Storage has `combine(inflight, pending)` for each key. */
    #inflight = new Map<string, Delta>();
    /** The targets that failed or rejected the last call. */
    #failing = new Map<string, { failures: number; retryAt: number }>();

    constructor(
        ctx: DurableObjectState,
        namespace: ReducerNamespace,
        options: ShardedReducerDOPeerOptions<Input, Delta, State>,
    ) {
        const { reducer, maxPendingKeys = 10_000, maxKeysPerBatch = 500 } = options;
        assertPositiveInteger("maxPendingKeys", maxPendingKeys);
        assertPositiveInteger("maxKeysPerBatch", maxKeysPerBatch);
        this.#ctx = ctx;
        // The other Durable Objects of the group are in the jurisdiction of this one.
        const jurisdiction = ctx.id.jurisdiction as DurableObjectJurisdiction | undefined;
        this.#namespace = (
            jurisdiction ? namespace.jurisdiction(jurisdiction) : namespace
        ) as DurableObjectNamespace<undefined>;
        this.#budget = new WorkBudget({ maxUnitsPerSecond: options.maxUnitsPerSecond });
        this.#unitsPerMerge = options.unitsPerMerge ?? 1;
        this.#rateLimit = options.rateLimit;
        this.#durable = options.durability !== "memory";
        this.#maxPendingKeys = maxPendingKeys;
        this.#maxKeysPerBatch = maxKeysPerBatch;
        this.#prefix = options.storagePrefix ?? "__du_reducer:";
        if (typeof reducer === "function") {
            const merge = reducer as (a: any, b: any) => any;
            const fold = (a: any, b: any) => (a === undefined ? b : merge(a, b));
            this.#operators = { ingest: fold, combine: merge, apply: fold };
        } else {
            this.#operators = reducer;
        }
    }

    /** Takes all the writes of one `send()`, or none of them. Call it from `reduceIngest()`. */
    async ingest({ route, writes }: ReducerIngestMessage<Input>): Promise<WorkResult<void>> {
        return this.#budget.run(async (work) => {
            this.#load();
            if (this.#pending.size >= this.#maxPendingKeys) {
                work.reject("Too many keys wait for their root");
            }
            work.charge(writes.length);
            await this.#buffer(route, writes, (delta, { value, key }) => this.#operators.ingest(delta, value, key));
        });
    }

    /** Takes the deltas of another Durable Object of the group. Call it from `reduceMerge()`. */
    async merge({ route, deltas }: ReducerMergeMessage<Delta>): Promise<WorkResult<void>> {
        if (route) {
            return this.#budget.run(async (work) => {
                this.#load();
                if (this.#pending.size >= this.#maxPendingKeys) {
                    work.reject("Too many keys wait for their root");
                }
                work.charge(this.#unitsPerMerge);
                const entries = deltas.map(([key, delta]) => ({ key, delta }));
                await this.#buffer(route, entries, (pending, { key, delta }) => this.#combine(key, pending, delta));
            });
        }
        const { kv } = this.#ctx.storage;
        this.#ctx.storage.transactionSync(() => {
            for (const [key, delta] of deltas) {
                const state = kv.get<Box<State>>(this.#stateKey(key))?.v;
                kv.put<Box<State>>(this.#stateKey(key), { v: this.#operators.apply(state, delta, key) });
            }
        });
        return { ok: true, value: undefined, cost: 1 };
    }

    /** Returns the value of a key, on its root. Call it from `reduceGet()`. */
    get(key: string): State | undefined {
        return this.#ctx.storage.kv.get<Box<State>>(this.#stateKey(key))?.v;
    }

    /** Deletes the value of a key, on its root. The deltas that are on their way create it again. */
    delete(key: string): boolean {
        return this.#ctx.storage.kv.delete(this.#stateKey(key));
    }

    /** Sends the deltas that the instance before this one left in storage. Call it from `alarm()`. */
    async alarm(): Promise<void> {
        this.#hasAlarm = false;
        this.#load();
        await this.#flush();
        if (this.#pending.size > 0 || this.#inflight.size > 0) {
            await this.#ensureAlarm();
        }
    }

    #flush(): Promise<void> {
        const send = () => this.#sendPending();
        this.#flushing = this.#flushing.then(send, send);
        return this.#flushing;
    }

    /** Sends one batch to a shard of a lower level, or to each root. */
    async #sendPending(): Promise<void> {
        const route = this.#route;
        if (!route) {
            return;
        }

        // Everything up to the first `await` sees the same pending deltas. Later writes are for the next flush.
        const now = Date.now();
        const numBelow = numShardsBelow(route.shard);
        const batches = new Map<string, Map<string, Delta>>();
        let isBatchFull = false;
        for (const [key, delta] of this.#pending) {
            const target =
                numBelow === 0 ? `${route.group}-root-${shardForKey(key, route.numRootShards)}` : LOWER_LEVELS;
            if ((this.#failing.get(target)?.retryAt ?? 0) > now) {
                continue;
            }
            const batch = batches.get(target) ?? new Map<string, Delta>();
            if (batch.size >= this.#maxKeysPerBatch) {
                isBatchFull = true;
                continue;
            }
            batches.set(target, batch.set(key, delta));
        }
        for (const batch of batches.values()) {
            for (const [key, delta] of batch) {
                this.#inflight.set(key, delta);
                this.#pending.delete(key);
            }
        }

        await Promise.all(Array.from(batches, ([target, batch]) => this.#send(route, numBelow, target, batch)));

        // The writes that arrived during the flush have set a timer. The rest of the deltas need one here.
        const retryAt = Math.min(...Array.from(this.#failing.values(), (failing) => failing.retryAt));
        const nextAt = isBatchFull ? Date.now() : retryAt;
        if (nextAt < Infinity) {
            this.#setTimer(nextAt);
        }
    }

    /** Sends one batch. The deltas go back to `#pending` when no Durable Object takes them. */
    async #send(route: ReducerRoute, numBelow: number, target: string, batch: Map<string, Delta>): Promise<void> {
        let isDelivered = false;
        try {
            const { group, locationHint, maxUnitsPerSecondPerShard, layout, mergeGroup } = route;
            const merge = (stub: unknown, message: ReducerMergeMessage<Delta>) =>
                (stub as ShardedReducerDOTarget<Input, Delta, State>).reduceMerge(message);
            const deltas = [...batch];
            let result: WorkResult<void>;
            if (numBelow === 0) {
                result = await merge(stubByName(this.#namespace, target, { locationHint }), { deltas });
            } else if (layout === "pinned-layer" || layout === "pinned-retry") {
                // The number of merge shards follows the number of ingest shards, and each one has a fixed number of senders.
                const pinned = Math.floor(
                    (route.shard - 16) / (mergeGroup?.sendersPerMergeShard ?? SENDERS_PER_MERGE_SHARD),
                );
                const mergeOn = (shard: number) =>
                    merge(stubByName(this.#namespace, `${group}-merge-${shard}`, { locationHint }), {
                        route: { ...route, shard: 0 },
                        deltas,
                    });
                result = await mergeOn(pinned);
                if (!result.ok && layout === "pinned-retry") {
                    // The merge shards below this one have senders too, because the ingest group grows from its first shard.
                    const others = Math.max(pinned, MIN_OTHER_MERGE_SHARDS);
                    result = await mergeOn((pinned + 1 + Math.floor(Math.random() * others)) % (others + 1));
                }
            } else {
                const isLayer = layout === "elastic-layer";
                const mergers = new ElasticShardedDO(this.#namespace, {
                    ...(isLayer
                        ? {
                              shardGroupName: `${group}-merge`,
                              maxShards: mergeGroup?.maxShards ?? MAX_MERGE_SHARDS,
                              minShards: mergeGroup?.minShards,
                          }
                        : // The same group that the callers use, but with a fixed width. So its shards have the same counts of units.
                          { shardGroupName: `${group}-ingest`, minShards: numBelow, maxShards: numBelow }),
                    maxUnitsPerSecondPerShard:
                        (isLayer && mergeGroup?.maxUnitsPerSecondPerShard) || maxUnitsPerSecondPerShard,
                    rateLimit: this.#rateLimit,
                    maxAttempts: (isLayer && mergeGroup?.maxAttempts) || 2,
                    idempotent: false,
                    shardGetOptionsFn: () => ({ locationHint }),
                });
                result = await mergers.call((stub, shard) =>
                    merge(stub, { route: { ...route, shard: isLayer ? 0 : shard }, deltas }),
                );
            }
            isDelivered = result.ok;
            if (isDelivered) {
                this.#failing.delete(target);
            } else {
                this.#failing.set(target, { failures: 0, retryAt: Date.now() + route.flushIntervalMs });
            }
        } catch (error) {
            const failures = (this.#failing.get(target)?.failures ?? 0) + 1;
            const backoffMs = Math.min(route.flushIntervalMs * 2 ** failures, MAX_BACKOFF_MS);
            this.#failing.set(target, { failures, retryAt: Date.now() + backoffMs * (0.5 + Math.random() / 2) });
            console.error({
                message: "ShardedReducerDO: a flush failed",
                group: route.group,
                target,
                failures,
                error: String(error),
            });
        }
        for (const [key, delta] of batch) {
            this.#inflight.delete(key);
            if (!isDelivered) {
                this.#pending.set(key, this.#combine(key, delta, this.#pending.get(key)));
            }
        }
        if (isDelivered) {
            try {
                this.#persist(batch.keys(), this.#pending);
            } catch (error) {
                // The deltas stay in storage, so the next instance sends them again.
                console.error({ message: "ShardedReducerDO: a cleanup failed", target, error: String(error) });
            }
        }
    }

    /** Adds the entries to the pending deltas, all of them or none. */
    async #buffer<E extends { key: string }>(
        route: ReducerRoute,
        entries: E[],
        fold: (delta: Delta | undefined, entry: E) => Delta | undefined,
    ): Promise<void> {
        if (JSON.stringify(route) !== JSON.stringify(this.#route)) {
            if (this.#durable) {
                this.#ctx.storage.kv.put(`${this.#prefix}route`, route);
            }
            this.#route = route;
        }
        // Before the deltas, so that a delta in storage never waits without an alarm.
        await this.#ensureAlarm();
        const updates = new Map<string, Delta>();
        for (const entry of entries) {
            const { key } = entry;
            const delta = fold(updates.has(key) ? updates.get(key) : this.#pending.get(key), entry);
            if (delta !== undefined) {
                updates.set(key, delta);
            }
        }
        this.#persist(updates.keys(), updates);
        for (const [key, delta] of updates) {
            this.#pending.set(key, delta);
        }
        if (updates.size > 0) {
            this.#setTimer(Date.now() + route.flushIntervalMs);
        }
    }

    /** Writes the deltas of these keys that no other Durable Object has: the ones in flight, and the given ones. */
    #persist(keys: Iterable<string>, deltas: Map<string, Delta>): void {
        if (!this.#durable) {
            return;
        }
        const { kv } = this.#ctx.storage;
        this.#ctx.storage.transactionSync(() => {
            for (const key of keys) {
                const pending = deltas.get(key);
                const inflight = this.#inflight.get(key);
                if (pending === undefined && inflight === undefined) {
                    kv.delete(this.#pendingKey(key));
                } else {
                    const v = pending === undefined ? inflight! : this.#combine(key, inflight, pending);
                    kv.put<Box<Delta>>(this.#pendingKey(key), { v });
                }
            }
        });
    }

    #load(): void {
        if (this.#isLoaded) {
            return;
        }
        const { kv } = this.#ctx.storage;
        this.#route = kv.get<ReducerRoute>(`${this.#prefix}route`);
        const prefix = this.#pendingKey("");
        for (const [key, { v }] of [...kv.list<Box<Delta>>({ prefix })]) {
            this.#pending.set(key.slice(prefix.length), v);
            // The class used `storage` before. Nothing deletes these deltas later.
            if (!this.#durable) {
                kv.delete(key);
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

    #combine(key: string, a: Delta | undefined, b: Delta | undefined): Delta {
        return a === undefined ? b! : b === undefined ? a : this.#operators.combine(a, b, key);
    }

    #pendingKey(key: string): string {
        return `${this.#prefix}p:${key}`;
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

    /** EXPERIMENTAL. It is here to compare the layouts. Defaults to `levels`. */
    layout?: ReducerLayout;
    /** EXPERIMENTAL. */
    mergeGroup?: MergeGroupOptions;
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
    #route: Omit<ReducerRoute, "shard">;

    constructor(namespace: DurableObjectNamespace<T>, options: ShardedReducerDOOptions) {
        const { numRootShards = 1, flushIntervalMs = 100, locationHint, ingest, layout, mergeGroup } = options;
        assertPositiveInteger("numRootShards", numRootShards);
        assertPositiveInteger("flushIntervalMs", flushIntervalMs);
        const group = options.shardGroupName.trim();
        if (!group) {
            throw new Error("Invalid shard group name, must not be empty or only whitespace");
        }
        const { maxUnitsPerSecondPerShard } = ingest;
        this.#route = {
            group,
            numRootShards,
            flushIntervalMs,
            locationHint,
            maxUnitsPerSecondPerShard,
            layout,
            mergeGroup,
        };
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
            return target.reduceIngest({ route: { ...this.#route, shard }, writes });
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
