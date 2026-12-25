import type { ShardId } from "./do-sharding.js";
import type { Platform } from "./platform.js";
import { assertPositiveInteger } from "./unit-counter.js";
import { WorkBudget } from "./work-budget.js";

// The names of version 0.3.9. `elastic-sharded-do.ts` exports them, so that existing code still compiles and behaves the
// same. Each one only adapts the new API.

/**
 * The answer of a shard. Return it unchanged from the RPC method of the Durable Object.
 * With `ok: false`, the shard is overloaded, and it did not apply the request.
 * @deprecated Use `WorkResult` of `durable-utils/rate-limit`.
 */
export type ElasticReply<R> = { ok: true; value: R } | { ok: false };

/**
 * Sends one request to one shard, and returns the reply of `ElasticShard.run()`.
 * @deprecated `ElasticShardedDO.call()` needs no type for its callback.
 */
export type ElasticDoer<T extends Rpc.DurableObjectBranded | undefined, R> = (
    stub: DurableObjectStub<T>,
    shard: ShardId,
) => Promise<ElasticReply<R>>;

/**
 * A handler of `ElasticShard` throws this error to refuse a request after it started. The handler must not have changed
 * anything, because the caller sends the request to another shard. A caller that uses `ElasticShardedDO.call()` gets the
 * message as `reason`.
 * @deprecated Use `WorkBudget`, and call `work.reject()`. `WorkBudget` does not know this error.
 */
export class ElasticRefusal extends Error {
    name = "ElasticRefusal";
}

/**
 * The group is overloaded, and `ElasticShardedDO.one()` or `tryOne()` found no shard that can take the request. The message
 * has the number of sends. `cause` is the last error that a send threw, when there is one.
 * @deprecated `ElasticShardedDO.call()` returns a result with `ok: false`.
 */
export class ElasticOverloadedError extends Error {
    name = "ElasticOverloadedError";
    readonly overloaded = true;
}

/**
 * @deprecated Use `WorkBudgetOptions` of `durable-utils/rate-limit`.
 */
export interface ElasticShardOptions {
    /**
     * The largest number of requests that this Durable Object runs in one second. It refuses the others.
     */
    maxRps: number;

    /**
     * The source of time. Defaults to `defaultPlatform`.
     */
    platform?: Pick<Platform, "now">;
}

/**
 * Protects one Durable Object of an `ElasticShardedDO` group.
 * @deprecated Use `WorkBudget` of `durable-utils/rate-limit`, which also has request costs and a reason for a rejection.
 */
export class ElasticShard {
    #budget: WorkBudget;

    constructor({ maxRps, platform }: ElasticShardOptions) {
        assertPositiveInteger("maxRps", maxRps);
        this.#budget = new WorkBudget({ maxUnitsPerSecond: maxRps, platform });
    }

    /**
     * Runs the handler, or refuses the request when this second of the clock already had `maxRps` requests.
     *
     * **Gotcha: `run()` deletes the `.overloaded` property of the errors that the handler throws.** `WorkBudget.run()` does
     * not change them.
     * @param handler The work of the request. It starts before `run()` yields.
     * @returns The reply to return to the caller.
     */
    async run<R>(handler: () => R | Promise<R>): Promise<ElasticReply<R>> {
        return this.#budget.run(async (work) => {
            try {
                return await handler();
            } catch (error) {
                if (error instanceof ElasticRefusal) {
                    work.reject(error.message || undefined);
                }
                delete (error as { overloaded?: boolean } | undefined)?.overloaded;
                throw error;
            }
        });
    }
}
