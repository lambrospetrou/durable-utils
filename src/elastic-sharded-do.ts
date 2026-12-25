import type { ShardId, TryOneOptions, TryResult } from "./do-sharding.js";
import { stubByName } from "./do-utils";
import { type ElasticDoer, ElasticOverloadedError } from "./elastic-deprecated.js";
import { defaultPlatform, type Platform } from "./platform.js";
import { assertPositiveInteger, currentSecond, type RateLimitBindingOptions, UnitCounter } from "./unit-counter.js";
import type { WorkResult } from "./work-budget.js";

// The package exports this file as `durable-utils/elastic-sharded-do`, only for code that uses the names of version 0.3.9.
// New code imports `ElasticShardedDO` from `durable-utils/do-sharding`.
export {
    type ElasticDoer,
    ElasticOverloadedError,
    ElasticRefusal,
    type ElasticReply,
    ElasticShard,
    type ElasticShardOptions,
} from "./elastic-deprecated.js";

/**
 * The functions of the shared `Platform` that `ElasticShardedDO` uses.
 */
export type ElasticPlatform = Pick<Platform, "now" | "random">;

export interface ElasticShardedDOOptions {
    /**
     * The name of the group. A shard has the name `${shardGroupName}-${index}`.
     * Different groups in the same Durable Object namespace do not interfere with each other.
     */
    shardGroupName: string;

    /**
     * The units of work per second that the callers of one Cloudflare location send to one shard, before they use another
     * shard. The group grows when its shards reach this rate. A request costs 1 unit, unless the handler calls
     * `work.charge()`. So without costs, this is a number of requests per second.
     *
     * Start with the same number as `maxUnitsPerSecond` of `WorkBudget`. The locations do not share their counts, so use a
     * smaller number when the requests come from many locations. For example, for shards with `maxUnitsPerSecond: 400`:
     *
     * - Callers in one location: use 400.
     * - Callers in two locations with similar traffic: use 200. With 400, each location sends up to 400 units per second to
     *   the same shard, which rejects about half of them. Each rejection costs a request to a Durable Object.
     *
     * The best number depends on where your traffic comes from. A smaller number uses more shards. A number that is too
     * large cannot overload a shard, because `WorkBudget` has its own limit.
     */
    maxUnitsPerSecondPerShard: number;

    /**
     * The rate limiting binding that counts the units of each shard. One binding can serve any number of groups.
     * All the Workers that call a group must use a binding with the same `namespace_id`.
     *
     * See https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/.
     */
    rateLimit: RateLimitBindingOptions;

    /**
     * The smallest number of shards that the callers use. Defaults to 1.
     */
    minShards?: number;

    /**
     * The largest number of shards that the callers use. Defaults to 1,024.
     */
    maxShards?: number;

    /**
     * The largest number of sends to a Durable Object for one request. Defaults to 4.
     * A question to the rate limiting binding is not a send. Use at least 2, because a rejected request makes the group
     * grow only when it can go to another shard.
     */
    maxAttempts?: number;

    /**
     * Set it to `false` when a request must not run two times. Defaults to `true`.
     *
     * A shard that rejects a request did not apply it, so the request always goes to another shard. But after an
     * `.overloaded` error of the runtime, it is not certain that the shard did nothing. With `false`, the caller gets this
     * error, unless `shouldRetry` accepts it, and the error does not make the group grow. So set the
     * `maxUnitsPerSecond` of `WorkBudget` below the rate that overloads the Durable Object.
     */
    idempotent?: boolean;

    /**
     * The jurisdiction of all the shards, for example `"eu"`. Defaults to the jurisdiction of the given namespace.
     * It is a part of the ID of each shard. So all the callers of a group must use the same value, and another value
     * gives other Durable Objects.
     */
    jurisdiction?: DurableObjectJurisdiction;

    /**
     * A function that returns the options of `DurableObjectNamespace.get()` for a specific shard, such as `locationHint`.
     * See https://developers.cloudflare.com/durable-objects/api/namespace/#get.
     */
    shardGetOptionsFn?: (shard: ShardId) => DurableObjectNamespaceGetDurableObjectOptions | undefined;

    /**
     * The sources of time and randomness. Defaults to `defaultPlatform`.
     */
    platform?: ElasticPlatform;
}

/**
 * The result of a request to a group.
 */
export type ElasticResult<R> = WorkResult<R> & {
    /** The last shard that the request picked: the one that gave the value, or the last one that rejected the request. */
    shard: ShardId;
    /**
     * The number of sends to a Durable Object, from 0 to `maxAttempts`. It is 0 when the rate limiting binding stopped the
     * request before the first send. `cost` belongs to the last shard that the request picked. So it is 0 when `rejectedBy`
     * is `limiter`, also when another shard counted units before.
     */
    attempts: number;
};

/** The width doubles after this number of hot shards at one width. */
const HOT_PICKS_TO_GROW = 2;
/** At the largest width, the request is rejected after this number of hot shards. */
const MAX_HOT_PICKS = 4;

/**
 * The width that the requests of this isolate needed. It only decides where the next request starts to look for a shard,
 * so a wrong value costs time only. It halves in each second that has a request, while half of the shards are enough
 * and no shard rejects a request.
 */
class RecentWidth {
    #second = 0;
    #previous = 0;
    #current = 0;

    /** The largest width that a request needed in this second, or in the last second before it that had a request. */
    get value(): number {
        return Math.max(this.#previous, this.#current);
    }

    startSecond(second: number): void {
        // Each request of the isolate has its own clock, so a request can be in an earlier second than the one before it.
        if (second > this.#second) {
            this.#second = second;
            this.#previous = this.#current;
            this.#current = 0;
        }
    }

    needed(width: number): void {
        this.#current = Math.max(this.#current, width);
    }
}

/**
 * The widths of this isolate, for each group. They are outside of `ElasticShardedDO`, because a Worker can create one for
 * each request. The order of the map is from the oldest to the newest last use.
 */
const recentWidths = new Map<string, RecentWidth>();
const MAX_GROUPS = 1_000;

/**
 * A client for a group of Durable Objects that grows and shrinks with its traffic.
 * Any shard can get any request, so there is no partition key. Use `StaticShardedDO` when a key must reach one shard.
 *
 * Each request looks for a shard below `maxUnitsPerSecondPerShard`, and the rate limiting binding knows the rate of each
 * shard.
 * The request starts with few shards. When they are hot, it doubles the number of shards, and picks from the new ones.
 *
 * Requests must be idempotent, because a request can run on more than one shard. Otherwise set `idempotent` to `false`.
 */
export class ElasticShardedDO<T extends Rpc.DurableObjectBranded | undefined> {
    #doNamespace: DurableObjectNamespace<T>;
    #shardGroupName: string;
    #minShards: number;
    #maxShards: number;
    #maxAttempts: number;
    #idempotent: boolean;
    #shardGetOptionsFn: ElasticShardedDOOptions["shardGetOptionsFn"];
    #platform: ElasticPlatform;
    #counter: UnitCounter;
    /** The ID of shard 0, which is unique for each namespace, jurisdiction, and group. */
    #groupId: string;

    constructor(doNamespace: DurableObjectNamespace<T>, options: ElasticShardedDOOptions) {
        const { minShards = 1, maxShards = 1_024, maxAttempts = 4 } = options;
        const shardGroupName = options.shardGroupName.trim();
        if (!shardGroupName) {
            throw new Error("Invalid shard group name, must not be empty or only whitespace");
        }
        const { maxUnitsPerSecondPerShard: maxUnits } = options;
        for (const [name, value] of Object.entries({
            maxUnitsPerSecondPerShard: maxUnits,
            minShards,
            maxShards,
            maxAttempts,
        })) {
            assertPositiveInteger(name, value);
        }
        if (maxShards < minShards) {
            throw new Error(`Invalid maxShards [${maxShards}], must not be below minShards [${minShards}]`);
        }
        const platform = options.platform ?? defaultPlatform;
        this.#counter = new UnitCounter(options.rateLimit, maxUnits, "maxUnitsPerSecondPerShard", platform);

        this.#doNamespace = options.jurisdiction ? doNamespace.jurisdiction(options.jurisdiction) : doNamespace;
        this.#shardGroupName = shardGroupName;
        this.#groupId = this.#doNamespace.idFromName(`${shardGroupName}-0`).toString();
        this.#minShards = minShards;
        this.#maxShards = maxShards;
        this.#maxAttempts = maxAttempts;
        this.#idempotent = options.idempotent ?? true;
        this.#shardGetOptionsFn = options.shardGetOptionsFn;
        this.#platform = platform;
    }

    /**
     * The number of shards that this Worker isolate used last, for logs and metrics.
     * Other isolates can use another number.
     */
    get width(): number {
        return Math.max(this.#minShards, this.#recentWidth().value);
    }

    /**
     * Get the stub of one shard, for a later request that must reach the same shard, such as an ack.
     */
    stub(shard: ShardId): DurableObjectStub<T> {
        return stubByName(this.#doNamespace, `${this.#shardGroupName}-${shard}`, this.#shardGetOptionsFn?.(shard));
    }

    /**
     * Send one request to one shard, and try other shards when the shard rejects it or is overloaded.
     *
     * A result with `ok: false` shows that no shard applied the request. It has the last rejection, so `rejectedBy` can be
     * `limiter` after another shard rejected the request.
     *
     * An error of an attempt is thrown, unless another shard takes the request. After an error, a shard can have applied the
     * request. The next attempt runs after an `.overloaded` error of the runtime, unless `idempotent` is `false`, and after
     * the errors that `shouldRetry` accepts.
     * @param send Calls the Durable Object, and returns its result. It runs one time for each attempt, and it must return a
     *   new object each time, because `call()` adds `shard` and `attempts` to it.
     * @param options With `shouldRetry`, other errors can also send the request to another shard.
     * @returns The value, or who rejected the request, and the cost, the shard, and the number of attempts.
     */
    async call<R>(
        send: (stub: DurableObjectStub<T>, shard: ShardId) => Promise<WorkResult<R>>,
        options?: TryOneOptions,
    ): Promise<ElasticResult<R>> {
        const { result, shard, attempts, failure } = await this.#send(send, options);
        if (failure) {
            throw failure.error;
        }
        // The same object, so that it keeps the disposer of the RPC result.
        return Object.assign(result, { shard, attempts });
    }

    /**
     * Send one request to one shard, and try other shards when the shard is overloaded.
     * @returns The value. It throws the error of the request, or an `ElasticOverloadedError` when no shard took it.
     * @deprecated Use `call()`, which returns a rejected request as a value, and has the cost.
     */
    async one<R>(doer: ElasticDoer<T, R>, options?: TryOneOptions): Promise<R> {
        const response = await this.tryOne(doer, options);
        if (!response.ok) {
            throw response.error;
        }
        return response.result;
    }

    /**
     * The same as `one()`, but it returns the error in a `TryResult`.
     * @deprecated Use `call()`, which returns a rejected request as a value, and has the cost.
     */
    async tryOne<R>(doer: ElasticDoer<T, R>, options?: TryOneOptions): Promise<TryResult<R>> {
        // A reply with no cost counts as 1 unit.
        const send = doer as (stub: DurableObjectStub<T>, shard: ShardId) => Promise<WorkResult<R>>;
        const { result, shard, attempts, failure, isLastFailed } = await this.#send(send, options);
        // With an error that `shouldRetry` accepted, no shard is left, but the group is not overloaded.
        if (failure && isLastFailed) {
            return { ok: false, shard, error: failure.error };
        }
        if (result.ok) {
            return { ok: true, shard, result: result.value };
        }
        const message = `Shard group [${this.#shardGroupName}] is overloaded after ${attempts} sends`;
        return { ok: false, shard, error: new ElasticOverloadedError(message, { cause: failure?.error }) };
    }

    /**
     * The request of `call()`, `one()`, and `tryOne()`. `failure` has the last error of an attempt. `isLastFailed` shows that
     * the last attempt had it, and that it was not an overload.
     */
    async #send<R>(
        send: (stub: DurableObjectStub<T>, shard: ShardId) => Promise<WorkResult<R>>,
        options: TryOneOptions | undefined,
    ): Promise<{
        result: WorkResult<R>;
        shard: ShardId;
        attempts: number;
        failure?: { error: unknown };
        isLastFailed?: boolean;
    }> {
        const recent = this.#recentWidth();
        recent.startSecond(currentSecond(this.#platform));
        // Half of the recent width, so that the group shrinks when half of the shards are enough.
        let width = Math.max(this.#minShards, Math.ceil(recent.value / 2));
        recent.needed(width);

        // The request picks from the shards `first` to `width - 1`. It never picks the same shard again.
        let first = 0;
        const tried = new Set<ShardId>();
        let untried = width;
        let hotPicks = 0;
        let sends = 0;
        // After an error, a shard can have applied the request, so the result cannot be a rejection.
        let failure: { error: unknown } | undefined;
        while (true) {
            const shard = pickShard(first, untried, tried, this.#platform);
            tried.add(shard);
            untried--;
            const target = `${this.#groupId}/${shard}`;

            let result: WorkResult<R> = { ok: false, rejectedBy: "limiter", cost: 0 };
            // The shard cannot take more work now, so the group must grow.
            let isFull = false;
            let failed = false;
            if (!(await this.#counter.add(target, 1))) {
                hotPicks++;
            } else {
                sends++;
                try {
                    result = await send(this.stub(shard), shard);
                } catch (error) {
                    isFull = this.#idempotent && !!(error as { overloaded?: boolean } | undefined)?.overloaded;
                    failed = true;
                    failure = { error };
                    if (!isFull && (sends >= this.#maxAttempts || !options?.shouldRetry?.(error, sends + 1, shard))) {
                        return { result, shard, attempts: sends, failure, isLastFailed: true };
                    }
                }
                if (!failed) {
                    try {
                        await this.#counter.settle(target, result);
                    } catch (error) {
                        return { result, shard, attempts: sends, failure: { error }, isLastFailed: true };
                    }
                    if (result.ok) {
                        return { result, shard, attempts: sends };
                    }
                    isFull = true;
                }
            }

            const isLargest = width >= this.#maxShards;
            if (!isLargest && (isFull || untried === 0 || hotPicks >= HOT_PICKS_TO_GROW)) {
                // The shards below the old width are probably hot or full, so the new ones are better.
                first = width;
                width = Math.min(width * 2, this.#maxShards);
                untried = width - first;
                hotPicks = 0;
                recent.needed(width);
            } else if (untried === 0) {
                // The group cannot grow, so the shards below the old width are the only ones that are left.
                first = 0;
                untried = width - tried.size;
            }
            if (sends >= this.#maxAttempts || (isLargest && (untried === 0 || hotPicks >= MAX_HOT_PICKS))) {
                return { result, shard, attempts: sends, failure, isLastFailed: failed && !isFull };
            }
        }
    }

    #recentWidth(): RecentWidth {
        const key = `${this.#groupId}/${this.#minShards}/${this.#maxShards}`;
        const recent = recentWidths.get(key) ?? new RecentWidth();
        recentWidths.delete(key);
        recentWidths.set(key, recent);
        if (recentWidths.size > MAX_GROUPS) {
            recentWidths.delete(recentWidths.keys().next().value!);
        }
        return recent;
    }
}

/** Picks one of the `untried` shards from `first` that are not in `tried`. All these shards have the same probability. */
function pickShard(
    first: number,
    untried: number,
    tried: ReadonlySet<ShardId>,
    platform: Pick<ElasticPlatform, "random">,
): ShardId {
    let shard = first + Math.floor(platform.random() * untried);
    for (const other of [...tried].sort((a, b) => a - b)) {
        if (other >= first && other <= shard) shard++;
    }
    return shard;
}
