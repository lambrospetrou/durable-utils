import type { ShardId, TryOneOptions, TryResult } from "./do-sharding.js";
import { stubByName } from "./do-utils";

/**
 * The answer of a shard. Return it unchanged from the RPC method of the Durable Object.
 * With `ok: false`, the shard is overloaded, and it did not apply the request.
 */
export type ElasticReply<R> = { ok: true; value: R } | { ok: false };

/**
 * Provides the time and the randomness that `ElasticShard` and `ElasticShardedDO` use.
 * Give a custom implementation to control these, for example to make tests deterministic.
 */
export interface ElasticPlatform {
    /**
     * @returns The current time in milliseconds, with the same contract as `Date.now()`.
     */
    now(): number;

    /**
     * @returns A number in the range [0, 1), with the same contract as `Math.random()`.
     */
    random(): number;
}

/**
 * The default `ElasticPlatform` that uses `Date.now()` and `Math.random()`.
 */
export const defaultElasticPlatform: ElasticPlatform = {
    now: () => Date.now(),
    random: () => Math.random(),
};

///////////////////////////////////////////////////////////////////////////////
// The Durable Object side.

/**
 * A handler throws this error to refuse a request after it started, for example because too much work waits already.
 * The handler must not have changed anything, because the caller sends the request to another shard.
 */
export class ElasticRefusal extends Error {
    name = "ElasticRefusal";
}

export interface ElasticShardOptions {
    /**
     * The largest number of requests that this Durable Object runs in one second. It refuses the others.
     * Set it to what the handler can take. This limit is exact, wherever the requests come from.
     *
     * Start with the same number for `maxRpsPerShard` of the callers. When the requests come from many Cloudflare
     * locations, a smaller `maxRpsPerShard` is better, because each location counts its own requests only. The callers
     * then find a full shard earlier, and this shard refuses fewer requests. For example, for a handler that can take 400
     * requests per second:
     *
     * - Callers in one location: `maxRps: 400` here, and `maxRpsPerShard: 400`.
     * - Callers in two locations with similar traffic: `maxRps: 400` here, and `maxRpsPerShard: 200`.
     */
    maxRps: number;

    /**
     * The source of time. Defaults to `defaultElasticPlatform`.
     */
    platform?: Pick<ElasticPlatform, "now">;
}

/**
 * Protects one Durable Object of an `ElasticShardedDO` group.
 * Create one instance for each Durable Object instance. It keeps one counter in memory, and it uses no storage.
 *
 * **Gotcha: `run()` removes the `.overloaded` property from each error that your handler throws**, also when your own
 * code set it. To send the request to another shard, throw `ElasticRefusal`. See `run()` for the details.
 */
export class ElasticShard {
    #maxRps: number;
    #platform: Pick<ElasticPlatform, "now">;
    #second = 0;
    #requests = 0;

    constructor({ maxRps, platform = defaultElasticPlatform }: ElasticShardOptions) {
        assertPositiveInteger("maxRps", maxRps);
        this.#maxRps = maxRps;
        this.#platform = platform;
    }

    /**
     * Runs the handler, or refuses the request when this second of the clock already had `maxRps` requests.
     *
     * **Gotcha: do not use `.overloaded` on the errors of your handler.** `run()` deletes this property from the error, and
     * then throws the same error again. The caller of an `ElasticShardedDO` group reads `.overloaded` as "this shard is
     * overloaded, send the request to another one". But an error that comes out of the handler usually has the property
     * because another Durable Object that the handler called is overloaded, and the handler can have changed data already.
     *
     * - To refuse the request, so that it goes to another shard, throw `ElasticRefusal` before you change anything.
     * - To tell the caller about an overload of something else, use another property, or return it in the value.
     *
     * All the other properties of the error stay. The runtime decides which of them the caller gets over RPC.
     * @param handler The work of the request. It starts before `run()` yields.
     * @returns The reply to return to the caller.
     */
    async run<R>(handler: () => R | Promise<R>): Promise<ElasticReply<R>> {
        const second = currentSecond(this.#platform);
        if (second !== this.#second) {
            this.#second = second;
            this.#requests = 0;
        }
        if (this.#requests >= this.#maxRps) {
            return { ok: false };
        }
        this.#requests++;
        try {
            return { ok: true, value: await handler() };
        } catch (error) {
            if (error instanceof ElasticRefusal) {
                return { ok: false };
            }
            // The error can come from another Durable Object. It must not tell the caller that this shard is overloaded.
            delete (error as { overloaded?: boolean } | undefined)?.overloaded;
            throw error;
        }
    }
}

///////////////////////////////////////////////////////////////////////////////
// The caller side.

export interface ElasticShardedDOOptions {
    /**
     * The name of the group. A shard has the name `${shardGroupName}-${index}`.
     * Different groups in the same Durable Object namespace do not interfere with each other.
     */
    shardGroupName: string;

    /**
     * The requests per second that the callers of one Cloudflare location send to one shard, before they use another shard.
     * The group grows when its shards reach this rate.
     *
     * Start with the same number as `maxRps` of `ElasticShard`. The locations do not share their counts, so use a smaller
     * number when the requests come from many locations. For example, for shards with `maxRps: 400`:
     *
     * - Callers in one location: use 400.
     * - Callers in two locations with similar traffic: use 200. With 400, each location sends up to 400 requests per second
     *   to the same shard, which refuses about half of them. Each refusal costs a request to a Durable Object.
     *
     * The best number depends on where your traffic comes from. A smaller number uses more shards. A number that is too
     * large cannot overload a shard, because `ElasticShard` has the exact limit.
     */
    maxRpsPerShard: number;

    /**
     * The rate limiting binding that counts the requests of each shard. One binding can serve any number of groups.
     * All the Workers that call a group must use a binding with the same `namespace_id`.
     *
     * See https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/.
     */
    rateLimit: {
        binding: RateLimit;

        /**
         * The same value as `simple.limit` in the Wrangler configuration of the binding. Use 50,000.
         * The library cannot read that configuration, so it cannot find a difference.
         *
         * This is not the request rate of a shard. It is the number of units that the binding allows for one key in its
         * `period`. The library uses a new key for each second, and it converts `maxRpsPerShard` to units. So the `period`
         * can be 10 or 60.
         */
        limit: number;
    };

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
     * A question to the rate limiting binding is not a send. Use at least 2, because a refused request makes the group
     * grow only when it can go to another shard.
     */
    maxAttempts?: number;

    /**
     * Set it to `false` when a request must not run two times. Defaults to `true`.
     *
     * A shard that refuses a request did not apply it, so the request always goes to another shard. But after an
     * `.overloaded` error of the runtime, it is not certain that the shard did nothing. With `false`, the caller gets this
     * error, unless `shouldRetry` accepts it, and the error does not make the group grow. So set the `maxRps` of
     * `ElasticShard` below the rate that overloads the Durable Object.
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
     * The sources of time and randomness. Defaults to `defaultElasticPlatform`.
     */
    platform?: ElasticPlatform;
}

/**
 * Sends one request to one shard, and returns the reply of `ElasticShard.run()`.
 */
export type ElasticDoer<T extends Rpc.DurableObjectBranded | undefined, R> = (
    stub: DurableObjectStub<T>,
    shard: ShardId,
) => Promise<ElasticReply<R>>;

/**
 * The group is overloaded, and the request found no shard that can take it. The message has the number of sends.
 * It is 0 when the rate limiting binding stopped the request before the first send.
 * `cause` is the last error that a send threw, when there is one. It can be an error that `shouldRetry` accepted.
 */
export class ElasticOverloadedError extends Error {
    name = "ElasticOverloadedError";
    readonly overloaded = true;
}

/** The width doubles after this number of hot shards at one width. */
const HOT_PICKS_TO_GROW = 2;
/** At the largest width, the request fails after this number of hot shards. */
const MAX_HOT_PICKS = 4;

/**
 * The width that the requests of this isolate needed. It only decides where the next request starts to look for a shard,
 * so a wrong value costs time only. It halves in each second that has a request, while half of the shards are enough
 * and no shard refuses a request.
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
        if (second !== this.#second) {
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
 * Each request looks for a shard below `maxRpsPerShard`, and the rate limiting binding knows the rate of each shard.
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
    #binding: RateLimit;
    #delta: number;
    /** The ID of shard 0, which is unique for each namespace, jurisdiction, and group. */
    #groupId: string;

    constructor(doNamespace: DurableObjectNamespace<T>, options: ElasticShardedDOOptions) {
        const { maxRpsPerShard, rateLimit, minShards = 1, maxShards = 1_024, maxAttempts = 4 } = options;
        const shardGroupName = options.shardGroupName.trim();
        if (!shardGroupName) {
            throw new Error("Invalid shard group name, must not be empty or only whitespace");
        }
        for (const [name, value] of Object.entries({ maxRpsPerShard, minShards, maxShards, maxAttempts })) {
            assertPositiveInteger(name, value);
        }
        if (maxShards < minShards) {
            throw new Error(`Invalid maxShards [${maxShards}], must not be below minShards [${minShards}]`);
        }
        if (typeof rateLimit?.binding?.limit !== "function") {
            throw new Error("Invalid rateLimit.binding, must be a rate limiting binding");
        }
        if (!Number.isSafeInteger(rateLimit.limit) || rateLimit.limit < maxRpsPerShard) {
            throw new Error(
                `Invalid rateLimit.limit [${rateLimit.limit}], must be an integer of at least maxRpsPerShard`,
            );
        }

        this.#doNamespace = options.jurisdiction ? doNamespace.jurisdiction(options.jurisdiction) : doNamespace;
        this.#shardGroupName = shardGroupName;
        this.#groupId = this.#doNamespace.idFromName(`${shardGroupName}-0`).toString();
        this.#minShards = minShards;
        this.#maxShards = maxShards;
        this.#maxAttempts = maxAttempts;
        this.#idempotent = options.idempotent ?? true;
        this.#shardGetOptionsFn = options.shardGetOptionsFn;
        this.#platform = options.platform ?? defaultElasticPlatform;
        this.#binding = rateLimit.binding;
        // The `limit` of the binding is fixed. With this `delta`, a key is used up after `maxRpsPerShard` requests.
        // It is at least 1, because the `limit` is not below `maxRpsPerShard`.
        this.#delta = Math.floor(rateLimit.limit / maxRpsPerShard);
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
     * Send one request to one shard, and try other shards when the shard is overloaded.
     * @param doer The callback function that calls the Durable Object. It runs one time for each attempt.
     * @param options With `shouldRetry`, other errors can also send the request to another shard.
     * @returns The value that the handler returned. If the request fails, the error is thrown.
     */
    async one<R>(doer: ElasticDoer<T, R>, options?: TryOneOptions): Promise<R> {
        const response = await this.tryOne(doer, options);
        if (!response.ok) {
            throw response.error;
        }
        return response.result;
    }

    /**
     * Send one request to one shard, and try other shards when the shard is overloaded.
     * @param doer The callback function that calls the Durable Object. It runs one time for each attempt.
     * @param options With `shouldRetry`, other errors can also send the request to another shard.
     * @returns A `TryResult` object with the `ok` property indicating success or failure, and the last shard picked.
     */
    async tryOne<R>(doer: ElasticDoer<T, R>, options?: TryOneOptions): Promise<TryResult<R>> {
        const recent = this.#recentWidth();
        recent.startSecond(currentSecond(this.#platform));
        // Half of the recent width, so that the group shrinks when half of the shards are enough.
        let width = Math.max(this.#minShards, Math.ceil(recent.value / 2));
        recent.needed(width);

        // The request picks from the shards `first` to `width - 1`. It never picks the same shard again.
        let first = 0;
        const tried = new Set<ShardId>();
        let hotPicks = 0;
        let sends = 0;
        let cause: unknown;
        while (true) {
            const shard = pickShard(first, width, tried, this.#platform);
            tried.add(shard);

            let refused = false;
            let failed = false;
            if (await this.#isHot(shard)) {
                hotPicks++;
            } else {
                sends++;
                try {
                    const reply = await doer(this.stub(shard), shard);
                    if (reply?.ok === true) {
                        return { ok: true, shard, result: reply.value };
                    }
                    if (reply?.ok !== false) {
                        const error = new TypeError(
                            "Invalid reply, the shard must return the reply of ElasticShard.run()",
                        );
                        return { ok: false, shard, error };
                    }
                    refused = true;
                } catch (error) {
                    cause = error;
                    if (this.#idempotent && (error as { overloaded?: boolean } | undefined)?.overloaded) {
                        refused = true;
                    } else if (sends >= this.#maxAttempts || !options?.shouldRetry?.(error, sends + 1, shard)) {
                        return { ok: false, shard, error };
                    } else {
                        failed = true;
                    }
                }
            }

            const triedAll = tried.size >= width - first;
            const isLargest = width >= this.#maxShards;
            if (!isLargest && (refused || triedAll || hotPicks >= HOT_PICKS_TO_GROW)) {
                // The shards below the old width are hot or refuse, so only the new ones are useful.
                first = width;
                width = Math.min(width * 2, this.#maxShards);
                tried.clear();
                hotPicks = 0;
                recent.needed(width);
            }
            if (sends >= this.#maxAttempts || (isLargest && (triedAll || hotPicks >= MAX_HOT_PICKS))) {
                const message = `Shard group [${this.#shardGroupName}] is overloaded after ${sends} sends`;
                // With an error that `shouldRetry` accepted, no shard is left, but the group is not overloaded.
                return { ok: false, shard, error: failed ? cause : new ElasticOverloadedError(message, { cause }) };
            }
        }
    }

    /** The second is in the key, so each second starts a new count. The binding is a hint, so its errors are ignored. */
    async #isHot(shard: ShardId): Promise<boolean> {
        try {
            const key = `${this.#groupId}/${shard}/${currentSecond(this.#platform)}`;
            const { success } = await this.#binding.limit({ key, delta: this.#delta });
            return !success;
        } catch {
            return false;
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

/** Picks a random shard from `first` to `width - 1` that is not in `tried`. All these shards have the same probability. */
function pickShard(
    first: number,
    width: number,
    tried: ReadonlySet<ShardId>,
    platform: Pick<ElasticPlatform, "random">,
): ShardId {
    while (true) {
        const shard = first + Math.floor(platform.random() * (width - first));
        if (!tried.has(shard)) return shard;
    }
}

function currentSecond(platform: Pick<ElasticPlatform, "now">): number {
    return Math.floor(platform.now() / 1_000);
}

function assertPositiveInteger(name: string, value: number): void {
    if (!Number.isSafeInteger(value) || value <= 0) {
        throw new Error(`Invalid ${name} [${value}], must be a positive integer`);
    }
}
