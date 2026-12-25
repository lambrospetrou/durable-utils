import { defaultPlatform, type Platform } from "./platform.js";
import { assertPositiveInteger, type RateLimitBindingOptions, UnitCounter } from "./unit-counter.js";
import type { WorkResult } from "./work-budget.js";

export interface RateLimiterOptions {
    /**
     * The units of work per second that the callers of one Cloudflare location can use for one key. Each key has its own
     * count. A request costs 1 unit, unless its result has a larger `cost`. So without costs, this is a number of requests
     * per second.
     *
     * For a Durable Object that uses `WorkBudget`, start with the same number as its `maxUnitsPerSecond`. The locations do
     * not share their counts, so use a smaller number when the requests for one key come from many locations.
     */
    maxUnitsPerSecond: number;

    /**
     * The rate limiting binding that counts the units of each key. It can be the binding that your `ElasticShardedDO`
     * groups use. All the Workers that share the limit of a key must use a binding with the same `namespace_id`.
     */
    rateLimit: RateLimitBindingOptions;

    /**
     * The source of time. Defaults to `defaultPlatform`.
     */
    platform?: Pick<Platform, "now">;
}

/**
 * Limits the rate of the requests for each key, by the cost of the requests. A key is for example a Durable Object, a
 * tenant, or another service.
 *
 * Use `ElasticShardedDO` when any Durable Object of a group can take the request.
 *
 * One instance can serve any number of keys. It keeps no state for them.
 */
export class RateLimiter {
    #counter: UnitCounter;

    constructor({ maxUnitsPerSecond, rateLimit, platform = defaultPlatform }: RateLimiterOptions) {
        assertPositiveInteger("maxUnitsPerSecond", maxUnitsPerSecond);
        this.#counter = new UnitCounter(rateLimit, maxUnitsPerSecond, "maxUnitsPerSecond", platform);
    }

    /**
     * Send one request, when its key has units left in this second. It never waits, and it never retries.
     *
     * The errors of `send` are thrown unchanged. After an error, the request can have been applied.
     * @param key The units count for this key. All the limiters with the same `namespace_id` share the count of a key, so
     *   use a prefix for each kind of key, such as `tenant:${tenantId}`. For a Durable Object, `stub.id.toString()` is
     *   unique in all its namespaces.
     * @param send Sends the request one time. It returns the result of `WorkBudget.run()` that a Durable Object gave, or its
     *   own `{ ok: true, value, cost }` for another service. It does not run when the limiter rejects the request.
     * @returns The value, or who rejected the request, and the cost.
     */
    async call<R>(key: string, send: () => Promise<WorkResult<R>>): Promise<WorkResult<R>> {
        if (typeof key !== "string" || !key) {
            throw new Error("Invalid key, must be a string that is not empty");
        }
        if (!(await this.#counter.add(key, 1))) {
            return { ok: false, rejectedBy: "limiter", cost: 0 };
        }
        const result = await send();
        await this.#counter.settle(key, result);
        return result;
    }
}
