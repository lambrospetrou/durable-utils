import type { Platform } from "./platform.js";
import type { WorkResult } from "./work-budget.js";

// This module is internal. `ElasticShardedDO` and `WorkBudget` share it, and the package does not export it.

/**
 * The rate limiting binding that counts the units of work.
 */
export interface RateLimitBindingOptions {
    binding: RateLimit;

    /**
     * The same value as `simple.limit` in the Wrangler configuration of the binding. Use 50,000.
     * The library cannot read that configuration, so it cannot find a difference.
     *
     * This is not the rate of a Durable Object. It is the count that the binding allows for one key in its `period`. The
     * library uses a new key for each second, and it converts your units per second to this count. So the `period` can be
     * 10 or 60.
     */
    limit: number;
}

/**
 * Counts the units that the callers of one Cloudflare location send to each Durable Object, with a rate limiting binding.
 */
export class UnitCounter {
    #binding: RateLimit;
    #limit: number;
    #maxUnits: number;
    #platform: Pick<Platform, "now">;

    /**
     * @param maxUnits The units for one Durable Object in one second.
     * @param maxUnitsName The name of the option that has `maxUnits`, for the error messages.
     */
    constructor(
        rateLimit: RateLimitBindingOptions,
        maxUnits: number,
        maxUnitsName: string,
        platform: Pick<Platform, "now">,
    ) {
        if (typeof rateLimit?.binding?.limit !== "function") {
            throw new Error("Invalid rateLimit.binding, must be a rate limiting binding");
        }
        if (!Number.isSafeInteger(rateLimit.limit) || rateLimit.limit < maxUnits) {
            throw new Error(
                `Invalid rateLimit.limit [${rateLimit.limit}], must be an integer of at least ${maxUnitsName}`,
            );
        }
        this.#binding = rateLimit.binding;
        this.#limit = rateLimit.limit;
        this.#maxUnits = maxUnits;
        this.#platform = platform;
    }

    /**
     * Adds units to the count of the target in the current second, and returns `false` when its units are used up. The
     * binding then adds nothing. The second is in the key, so each second starts a new count. The binding is a hint, so its
     * errors are ignored.
     */
    async add(target: string, units: number): Promise<boolean> {
        try {
            const key = `${target}/${currentSecond(this.#platform)}`;
            // The `limit` of the binding is fixed. With this `delta`, a key is used up after `maxUnits` units.
            const delta = Math.max(1, Math.floor((this.#limit * Math.min(units, this.#maxUnits)) / this.#maxUnits));
            const { success } = await this.#binding.limit({ key, delta });
            return success;
        } catch {
            return true;
        }
    }

    /**
     * Adds the units of the result, except for the 1 unit that `add()` counted before the send.
     * It throws when the result is not from `WorkBudget.run()`.
     */
    async settle(target: string, result: WorkResult<unknown>): Promise<void> {
        if (result?.ok !== true && result?.ok !== false) {
            throw new TypeError(
                "Invalid result, the Durable Object must return the result of WorkBudget.run() or ElasticShard.run()",
            );
        }
        if (result.cost > 1) {
            await this.add(target, result.cost - 1);
        }
    }
}

export function currentSecond(platform: Pick<Platform, "now">): number {
    return Math.floor(platform.now() / 1_000);
}

export function assertPositiveInteger(name: string, value: number | undefined): asserts value is number {
    if (value === undefined || !Number.isSafeInteger(value) || value <= 0) {
        throw new Error(`Invalid ${name} [${value}], must be a positive integer`);
    }
}
