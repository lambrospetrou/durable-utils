import { defaultPlatform, type Platform } from "./platform.js";
import { assertPositiveInteger, currentSecond, type RateLimitBindingOptions, UnitCounter } from "./unit-counter.js";

/**
 * The result of a request to a Durable Object that uses `WorkBudget`. The Durable Object returns it from its RPC method,
 * and `ElasticShardedDO.call()` and `RateLimiter.call()` return it to the caller. For another service, the callback of
 * `RateLimiter.call()` can make this result.
 *
 * With `ok: false`, the request was rejected, and no Durable Object applied it. So it is safe to send it again later.
 * A request that fails for another reason throws an error, as each RPC call does.
 *
 * A Durable Object that still runs version 0.3.9 of this library sends no `cost` and no `rejectedBy`.
 */
export type WorkResult<R> =
    | {
          ok: true;
          value: R;
          /** The units that the Durable Object counted for the request, for example for metrics or billing. At least 1. */
          cost: number;
      }
    | {
          ok: false;
          /**
           * - `limiter`: the rate limiting binding of the caller found no units left, so nothing was sent.
           *   An `ElasticShardedDO` group can have sent the request to other shards before, which rejected it.
           * - `budget`: the Durable Object used all its units, and did not start the handler.
           * - `handler`: the handler called `work.reject()`.
           */
          rejectedBy: "limiter" | "budget" | "handler";
          /** The text that the handler gave to `work.reject()`. */
          reason?: string;
          /** The units that the Durable Object counted before the rejection. It is 0 when no handler started. */
          cost: number;
      };

/**
 * The functions that a handler can use for its request.
 */
export interface WorkContext {
    /**
     * Adds units to the cost of this request. Give the full cost: `charge(10)` gives a request that costs 10 units.
     * When you call it more than one time, the units add up. A request costs at least 1 unit, also with no call.
     *
     * The units count immediately, so call this function as soon as you know the cost, and before you wait for I/O.
     * The caller gets the units with the result, when the handler returns or rejects the request. After an error, they still
     * count in this Durable Object, but the caller does not get them. The same is true for units that you add after the
     * handler ended.
     *
     * The clock of the Workers runtime does not advance while code uses the CPU, so you cannot measure the CPU time here.
     * Use a number that grows with the work, such as the rows that a query read, the bytes, or the messages.
     * @param units A number from 0 to `Number.MAX_SAFE_INTEGER`. It can have a fraction.
     */
    charge(units: number): void;

    /**
     * Stops the handler, and rejects the request, for example because too much work waits already.
     * Call it before you change anything: the caller can send the request again, and an `ElasticShardedDO` group sends it to
     * another shard. For a problem that another Durable Object cannot solve, such as an invalid argument, throw an error.
     *
     * It stops the handler with an exception, so do not call it inside a `try` block that ignores errors, or inside
     * `ctx.blockConcurrencyWhile()`, which resets the Durable Object after an exception.
     * Write `return work.reject()` when TypeScript must know that the code after it does not run.
     * @param reason A text for the caller. It is the `reason` of the result.
     */
    reject(reason?: string): never;
}

export interface WorkBudgetOptions {
    /**
     * The units of work that this Durable Object can do in one second. It rejects a request when they are used up.
     * A request costs 1 unit, unless the handler calls `work.charge()`. So without costs, this is the largest number of
     * requests that the Durable Object runs in one second.
     *
     * Set it to what the handler can take. This limit counts all the requests, wherever they come from. The last request of
     * a second can use more units than are left, and the next seconds then have fewer units.
     *
     * Start with the same number for the callers, which is `maxUnitsPerSecondPerShard` of `ElasticShardedDO`, or
     * `maxUnitsPerSecond` of `RateLimiter`. When the requests come from many Cloudflare locations, a smaller number is
     * better there, because each location counts its own requests only. The callers then stop earlier, and this Durable
     * Object rejects fewer requests. For example, for a handler that can take 400 units per second:
     *
     * - Callers in one location: 400 here, and 400 for the callers.
     * - Callers in two locations with similar traffic: 400 here, and 200 for the callers.
     */
    maxUnitsPerSecond: number;

    /**
     * A rate limiting binding that also counts the units of this Durable Object. It is optional. Without it, the count is
     * only in memory, and a restart sets it to 0. With it, a Durable Object that restarts still finds the units that it
     * used in this second. This works after a deployment, but probably not when the Durable Object moves to another machine,
     * because machines share their counts too slowly. So the count in memory stays the main limit.
     *
     * Most Durable Objects do not need it, because a restart gives at most `maxUnitsPerSecond` more units, one time. Use it
     * when the Durable Object restarts often. Each request that finds units left in memory then waits for the binding.
     *
     * The binding can be the one that the callers use, because the keys here have a prefix of their own.
     *
     * The binding does not know the units above the limit that this Durable Object carries into the next seconds.
     */
    rateLimit?: RateLimitBindingOptions & {
        /** A key that is unique for this Durable Object, such as `ctx.id.toString()`. */
        key: string;
    };

    /**
     * The source of time. Defaults to `defaultPlatform`.
     */
    platform?: Pick<Platform, "now">;
}

/**
 * Protects one Durable Object from too much work. Use it with `ElasticShardedDO` or `RateLimiter` in the caller.
 * Create one instance for each Durable Object instance. It keeps one counter in memory, and it uses no storage. With the
 * `rateLimit` option, it also counts with a rate limiting binding, which a restart does not change.
 */
export class WorkBudget {
    #maxUnits: number;
    #platform: Pick<Platform, "now">;
    #counter: UnitCounter | undefined;
    #target = "";
    #second = 0;
    /** The units of the current second, and the units above the limit that the seconds before it left. */
    #used = 0;

    constructor({ maxUnitsPerSecond, rateLimit, platform = defaultPlatform }: WorkBudgetOptions) {
        assertPositiveInteger("maxUnitsPerSecond", maxUnitsPerSecond);
        this.#maxUnits = maxUnitsPerSecond;
        this.#platform = platform;
        if (rateLimit) {
            if (typeof rateLimit.key !== "string" || !rateLimit.key) {
                throw new Error("Invalid rateLimit.key, must be a string that is not empty");
            }
            this.#counter = new UnitCounter(rateLimit, maxUnitsPerSecond, "maxUnitsPerSecond", platform);
            // The callers can use the ID of this Durable Object as their key, so the prefix keeps the counts apart.
            this.#target = `work-budget/${rateLimit.key}`;
        }
    }

    /**
     * Runs the handler, or rejects the request when no units are left in this second of the clock.
     *
     * The errors of the handler are thrown unchanged.
     *
     * **Gotcha: the caller reads `.overloaded` on an error as "this Durable Object is overloaded".** An `ElasticShardedDO`
     * group then grows, and sends the request to another shard, unless `idempotent` is `false`. An error of another Durable
     * Object that your handler calls can also have this property. When its overload is not an overload of this Durable
     * Object, throw a new error: `throw new Error("The other object is busy", { cause: error })`.
     * @param handler The work of the request. Without `rateLimit`, it starts before `run()` yields. It can call
     * `work.charge()` when the request costs more than 1 unit, and `work.reject()` to reject the request.
     * @returns The result to return to the caller, unchanged.
     */
    async run<R>(handler: (work: WorkContext) => R | Promise<R>): Promise<WorkResult<R>> {
        this.#startSecond();
        if (this.#used >= this.#maxUnits) {
            return { ok: false, rejectedBy: "budget", cost: 0 };
        }
        this.#used++;
        if (this.#counter) {
            const second = this.#second;
            if (!(await this.#counter.add(this.#target, 1))) {
                // An earlier instance used the units of this second, so the next requests do not need to ask.
                if (this.#second === second) {
                    this.#used = Math.max(this.#used, this.#maxUnits);
                }
                return { ok: false, rejectedBy: "budget", cost: 0 };
            }
        }
        let charged = 0;
        let cost = 1;
        let rejection: Error | undefined;
        let reason: string | undefined;
        const work: WorkContext = {
            charge: (units) => {
                if (!(units >= 0 && units <= Number.MAX_SAFE_INTEGER)) {
                    throw new Error(`Invalid units [${units}], must be from 0 to Number.MAX_SAFE_INTEGER`);
                }
                // The handler can run for more than one second.
                this.#startSecond();
                charged += units;
                // The 1 unit from the start of the request is a part of the cost.
                const newCost = Math.max(1, charged);
                this.#used += newCost - cost;
                if (newCost > cost) {
                    // `add()` never throws, and the handler does not wait for it.
                    void this.#counter?.add(this.#target, newCost - cost);
                }
                cost = newCost;
            },
            reject: (text) => {
                // Parallel parts of the handler can all reject the request. The first one counts.
                if (!rejection) {
                    reason = text;
                    rejection = new Error("The handler rejected the request with work.reject()");
                }
                throw rejection;
            },
        };
        try {
            const value = await handler(work);
            return { ok: true, value, cost };
        } catch (error) {
            if (rejection && error === rejection) {
                return reason === undefined
                    ? { ok: false, rejectedBy: "handler", cost }
                    : { ok: false, rejectedBy: "handler", reason, cost };
            }
            throw error;
        }
    }

    /** Each new second pays for `maxUnits` units. A clock that goes back starts a new count. */
    #startSecond(): void {
        const second = currentSecond(this.#platform);
        if (second !== this.#second) {
            const paid = (second - this.#second) * this.#maxUnits;
            this.#used = paid > 0 ? Math.max(0, this.#used - paid) : 0;
            this.#second = second;
        }
    }
}
