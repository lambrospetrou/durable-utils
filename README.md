# durable-utils

Utilities and abstractions for Cloudflare [Durable Objects](https://developers.cloudflare.com/durable-objects/) and Cloudflare [Workers](https://developers.cloudflare.com/workers/).

For changes between versions checkout the [CHANGELOG](./CHANGELOG.md).

**Table of contents**

-   [Install](#install)
-   [SQLite Schema migrations](#sqlite-schema-migrations)
-   [StaticShardedDO](#staticshardeddo)
-   [ShardedReducerDO](#shardedreducerdo)
-   [Durable Objects Utilities](#durable-objects-utilities)
-   [Retry Utilities](#retry-utilities)

## Install

```sh
npm install durable-utils
```

The package is ESM-only (`import`), and it does not support `require()`.
It depends on [`xxhash-wasm`](https://github.com/jungomi/xxhash-wasm), which your bundler (Wrangler or the Cloudflare Vite plugin) resolves to its Workers build that imports a precompiled `.wasm` module.

## SQLite Schema migrations

There is a class `SQLSchemaMigrations` that accepts your Durable Object's instance `.storage` property ([see docs](https://developers.cloudflare.com/durable-objects/api/state/#storage)) along with a list of SQL schema migrations, and you run its `.runAll()` or `.runAllSync()` method anywhere in your Durable Object class right before reading or writing from the local SQLite database.

The class `SQLSchemaMigrations` keeps track of executed migrations both in memory and in the Durable Object storage so it's safe to run it as many times as you want, and it early returns when there are no further migrations to execute.

The TypeScript types have extensive documentation on the specifics, so do read them either through your IDE, or directly the `sql-migrations.d.ts` types.

### Example

In your Durable Object class:

```javascript
import {
    SQLSchemaMigration,
    SQLSchemaMigrations,
} from 'durable-utils/sql-migrations';

// Example migrations.
const Migrations: SQLSchemaMigration[] = [
    {
        idMonotonicInc: 1,
        description: 'initial version',
        sql: `
            CREATE TABLE IF NOT EXISTS tenant_info(
                tenantId TEXT PRIMARY KEY,
                dataJson TEXT
            );
            CREATE TABLE IF NOT EXISTS wikis (
                wikiId TEXT PRIMARY KEY,
                tenantId TEXT,
                name TEXT,
                wikiType TEXT
            );
        `,
    },
    {
        idMonotonicInc: 2,
        description: 'add timestamp column to wikis',
        sql: `
            ALTER TABLE wikis
            ADD createdAtMs INTEGER;
        `,
    },
];

export class TenantDO extends DurableObject {
    env: CfEnv;
    sql: SqlStorage;

    _migrations: SQLSchemaMigrations;

    constructor(ctx: DurableObjectState, env: CfEnv) {
        super(ctx, env);
        this.env = env;
        this.sql = ctx.storage.sql;

        this._migrations = new SQLSchemaMigrations({
            doStorage: ctx.storage,
            migrations: Migrations,
        });

        // You can run your migrations in the constructor if you are certain
        // that all requests incoming to your Durable Object (DO) are legit.
        // If you want to avoid writing to storage and incurring charges when
        // any request is processed by your DO run them right before you need them
        // as seen inside the `operationThatNeedsSQLite()` function below.
        //
        // ctx.blockConcurrencyWhile(async () => {
        //     this._migrations.runAllSync();
        //     // or
        //     await this._migrations.runAll();
        // });
    }

    async operationThatNeedsSQLite() {
        // Always run your migrations before accessing SQLite.
        // If they already ran, it returns immediately without overhead.
        this._migrations.runAllSync();

        // Normal SQLite calls.
        return this.sql.exec("SELECT * FROM wikis;").toArray();
    }
}
```

## StaticShardedDO

> [!WARNING]
> Even though I will try not to do breaking changes to the `StaticShardedDO` API, this is still into design phase.
> Depending on feedback and using it over time, I might change its API.
> Please use it, and give me feedback on what you find hard to use.
>
> The underlying guarantee about the static number of shards **will not change to avoid data loss.**

`StaticShardedDO` is a helper making it easier to query `N` Durable Objects with the simplicity of single DO.

> [!IMPORTANT]
> Once you start using `StaticShardedDO` with a specific shard size, you should NEVER change its number of shards.
> At the moment, there is no re-sharding of the data stored by the Durable Objects, thus it's not safe to change the number of shards.

The TypeScript types have extensive documentation on the specifics, so do read them either through your IDE, or directly the `do-sharding.d.ts` types.

The methods `one(), some(), all()` return results as returned by the underlying DO call or throw the first error received, whereas their variations `tryOne(), trySome(), tryAll()` catch the errors within and return an object containing either the result or the error thrown.

### Example

In your Worker code (or elsewhere) when you want to call a method `actionA()` on a Durable Object of namespace `DO_ABC` you would have the following:

```javascript
import { StaticShardedDO } from "durable-utils/do-sharding";

const sdo = new StaticShardedDO(env.DO_ABC, { numShards: 11, concurrency: 6 });

// Query only the shard that handles the given partition key.
const partitionKey = "some-resource-ID-here"
const resultOfActionA = await sdo.one(partitionKey, async (stub, _shard) => {
    return await stub.actionA();
});

// Query all 11 shards.
// Get their results in an array, or fail with the first error thrown.
const resultsOfActionA = await sdo.all(async (stub, _shard) => {
    return await stub.actionA();
});

// Query all 11 shards.
// Get their results or their errors without throwing.
const resultsList = await sdo.tryAll(async (stub, shard) => {
    return await stub.actionA();
});
const failed = resultsList.filter(r => !r.ok);
const worked = resultsList.filter(r => r.ok);

// Query only the even shards out of the 11.
// Get their results or their errors without throwing.
const resultsList = await sdo.trySome(async (stub, shard) => {
    return await stub.actionA();
}, {
    filterFn: (shard) => shard % 2 === 0,
});

// Automatically retry failed shards up to a total of 3 attempts.
const resultsList = await sdo.trySome(async (stub, shard) => {
    return await stub.actionA();
}, {
    filterFn: (_shard) => true,
    shouldRetry: (_error, attempt, _shard) => attempt < 4;
});
```

You can create multiple independent groups of shards within the same Durable Object Namespace.

Provide a unique `shardGroupName` in the `StaticShardedDO` constructor options to use different Durable Objects.

The default shard group name if none is provided is `fixed-sharded-do`.

```javascript
describe("shardGroupName", async () => {
    it("default prefix should not conflict with shard group names", async () => {
        const sdo = new StaticShardedDO(env.SQLDO, { numShards: 3 });
        const result = await sdo.one("test", async (stub) => {
            return await stub.actorId();
        });

        const sdo2 = new StaticShardedDO(env.SQLDO, {
            numShards: 3,
            shardGroupName: "groupOfShards2",
        });
        const result2 = await sdo2.one("test", async (stub) => {
            return await stub.actorId();
        });

        const sdo3 = new StaticShardedDO(env.SQLDO, {
            numShards: 3,
            shardGroupName: "groupOfShards3",
        });
        const result3 = await sdo3.one("test", async (stub) => {
            return await stub.actorId();
        });

        // Even though we use the same partition key,
        // the actual DOs handling the request are different.
        expect(result).not.toEqual(result2);
        expect(result).not.toEqual(result3);
        expect(result2).not.toEqual(result3);
    });
});
```

## ShardedReducerDO

`ShardedReducerDO` and `ShardedReducerDOPeer` aggregate very high write throughput per key, while every key keeps one Durable Object that you can read to get its latest aggregated value.

A shard group uses `R + N` Durable Objects:

-   `N` (`numIngestShards`) ingest Durable Objects receive the writes, spread by hashing `hashKey`.
-   Each ingest Durable Object folds the writes into one delta per `reductionKey` for `flushIntervalMs`, then forwards its deltas towards the root of each key on a Durable Object alarm. Each root has a static tree over the ingest Durable Objects, in which a root receives from at most `fanIn` senders per flush interval, and intermediate hops merge the deltas further.
-   `R` (`numRootShards`) root Durable Objects store the reduced value of each `reductionKey` (`hash(reductionKey) % R`). They never receive raw writes, and a read is a single call to one of them.

Reads lag behind writes by about `hops * flushIntervalMs`, with `hops` about `log_fanIn(N)` (2 hops for `N = 100`, `fanIn = 10`).

Sizing:

-   Pick `N` so that each ingest Durable Object stays well below the [soft limit of about 1,000 requests per second](https://developers.cloudflare.com/durable-objects/platform/limits/) of a Durable Object, for example `N = 100` for 50,000 writes per second.
-   Keep `numRootShards <= floor(N / floor((N - 1) / fanIn))`, which is 11 for `N = 100` and `fanIn = 10`. Then no Durable Object receives from more than `fanIn` senders per flush interval. With more roots, the trees of the roots overlap and some ingest Durable Objects receive from more senders, and the `ShardedReducerDO` constructor logs a warning.
-   `flushIntervalMs` (default `100`) trades cost for lag. Every busy ingest Durable Object runs one alarm and makes one call per next hop in each interval, and Durable Objects bill both as requests. For one hot key with `N = 100`, that is 200 requests per interval: 2,000 per second at `100` ms, 200 per second at `1000` ms.
-   For keys with less than a few hundred writes per second, a single Durable Object per key is simpler and cheaper: a lone write takes up to `1 + hops` calls here.

> [!IMPORTANT]
>
> -   The reducer operators must be associative and commutative, and must not change their arguments (return new values).
> -   Delivery between Durable Objects is at-least-once. A failure after the receiver applied a batch makes the sender send it again, which applies it twice. Use idempotent operators (max, min, set union) if duplicates are not acceptable.
> -   A sender keeps the deltas that a hop failed to receive and retries them with exponential backoff (up to 10 seconds between attempts).
> -   `durability: "storage"` (default) persists each write until the next hop acknowledges it. `durability: "memory"` keeps writes only in memory until they reach their root.
> -   `ShardedReducerDOPeer` uses the Durable Object alarm and the synchronous `ctx.storage.kv` API (SQLite storage backend).
> -   Never change `numIngestShards`, `numRootShards`, or `fanIn` of a shard group that is in use.
> -   One alarm sends at most `maxBatchesPerFlush` (default `100`) calls of up to `maxKeysPerBatch` (default `500`) keys, and the next alarm sends the rest right after. Keep `maxBatchesPerFlush * maxFlushAttempts` below the [subrequest limit](https://developers.cloudflare.com/workers/platform/limits/#subrequests) of your plan.

### Example

In your Durable Object class, instantiate `ShardedReducerDOPeer` and delegate `reduceIngest`, `reduceMerge`, `reduceGet`, and `alarm`:

```typescript
import { DurableObject } from "cloudflare:workers";
import {
    ShardedReducerDOIngestMessage,
    ShardedReducerDOMergeMessage,
    ShardedReducerDOPeer,
    ShardedReducerDOTarget,
} from "durable-utils/do-reducer";

export class CounterReducerDO extends DurableObject<Env> implements ShardedReducerDOTarget<number> {
    #reducer: ShardedReducerDOPeer<number>;

    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
        this.#reducer = new ShardedReducerDOPeer<number>(ctx, env.COUNTER_REDUCER_DO, {
            reducer: (a, b) => a + b,
        });
    }

    async reduceIngest(msg: ShardedReducerDOIngestMessage<number>): Promise<void> {
        await this.#reducer.ingest(msg);
    }

    async reduceMerge(msg: ShardedReducerDOMergeMessage<number>): Promise<void> {
        await this.#reducer.merge(msg);
    }

    async reduceGet(reductionKey: string): Promise<number | undefined> {
        return this.#reducer.get(reductionKey);
    }

    async alarm(): Promise<void> {
        await this.#reducer.alarm();
    }
}
```

In your Worker (or another Durable Object), use `ShardedReducerDO` to write and read:

```typescript
import { ShardedReducerDO } from "durable-utils/do-reducer";

const reducer = new ShardedReducerDO(env.COUNTER_REDUCER_DO, {
    shardGroupName: "campaign-clicks",
    numIngestShards: 100,
    numRootShards: 10,
    fanIn: 10,
    flushIntervalMs: 100,
});

// Durable ingest buffering by default ("storage"), or "memory" for maximum throughput:
await reducer.send({ hashKey: userId, reductionKey: campaignId, payload: 1 }, { durability: "storage" });

// Many writes at once, with one call per ingest Durable Object instead of one call per write:
await reducer.sendMany(clicks.map((click) => ({ hashKey: click.userId, reductionKey: click.campaignId, payload: 1 })));

// Deterministic single-DO read from the root shard owning `campaignId`:
const total = await reducer.get(campaignId);
```

### Operators

The single merge function above works when the written value, the deltas, and the stored value have the same type. For anything else, pass the `{ ingest, combine, apply }` operators:

-   `ingest(currentDelta, input, reductionKey)` folds a written value into the pending delta of an ingest Durable Object. Return `undefined` to drop the value, for example to filter it out. A key whose values are all dropped is never stored. Throw to reject the write, and all the writes of the same `sendMany()` call to that ingest Durable Object.
-   `combine(deltaA, deltaB, reductionKey)` merges two deltas.
-   `apply(currentState, delta, reductionKey)` applies a delta to the stored value on the root, and can compute derived fields (averages, percentiles) once per batch instead of on every read.

See [`test/reducer-api-usage.ts`](./test/reducer-api-usage.ts) for per-customer API usage metering: it filters out health checks and aggregates request counts, a latency histogram with percentiles, a HyperLogLog estimate of unique clients, and the top paths.

## Durable Objects Utilities

Helper functions for working with Cloudflare Durable Objects.

### `stubByName<T>(doNamespace, name, options)`

Creates a [Durable Object stub](https://developers.cloudflare.com/durable-objects/api/stub/) from a string name in a single function call, combining the `DurableObjectNamespace` operations `idFromName` and `get`.

```javascript
import { stubByName } from "durable-utils/do-utils";

const stub = stubByName(env.MY_DURABLE_OBJECT, "instance-1");
```

**Parameters**

-   `doNamespace`: The [Durable Object namespace binding](https://developers.cloudflare.com/durable-objects/api/namespace/).
-   `name`: String identifier for the Durable Object instance to access.
-   `options`: Optional Durable Object configuration options, see <https://developers.cloudflare.com/durable-objects/api/namespace/#get>.

### `isErrorRetryable(err)`

Determines if a Durable Object error should be retried based on Cloudflare's error handling guidelines.

```javascript
import { isErrorRetryable } from "durable-utils/do-utils";

if (isErrorRetryable(error)) {
    // Safe to retry the operation
}
```

Returns `true` for retryable errors, excluding overloaded errors. This follows Cloudflare's official [error handling best practices](https://developers.cloudflare.com/durable-objects/best-practices/error-handling/).

## Retry Utilities

This package provides utilities for handling retries with exponential backoff and jitter.

### `tryN<T>(n, fn, options)`

Executes a function with retry logic, implementing exponential backoff with full jitter.

```javascript
import { tryN } from "durable-utils/retries";

await tryN(3, async (_attempt) => fetch(url));
```

**Parameters**

-   `n`: Maximum number of attempts.
-   `fn`: Async function to execute, receives current attempt number and returns a value `T`.
-   `options`: Optional configuration object
    -   `baseDelayMs`: Base delay for exponential backoff (default: 100ms).
    -   `maxDelayMs`: Maximum delay between retries (default: 3000ms).
    -   `isRetryable`: Function that determines if an error should trigger a retry.
    -   `verbose`: Enable logging of retry attempts.
    -   `platform`: Object that implements the `Platform` interface (default: `defaultPlatform`). See [Custom platform](#custom-platform).
    -   `signal`: `AbortSignal` that stops the retries when it aborts. See [Cancellation](#cancellation).

The retry delay is calculated using the "Full Jitter" approach, which helps prevent thundering herd problems, as described in Marc Brooker's AWS post [Exponential Backoff And Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/).

Each retry attempt uses a random delay equal to `random_between(0, min(2^attempt * baseDelayMs, maxDelayMs))`.

### `tryWhile<T>(fn, isRetryable, options)`

Executes a function with retry logic, implementing exponential backoff with full jitter.

```javascript
import { tryWhile } from "durable-utils/retries";
import { isErrorRetryable } from "durable-utils/do-utils";

await tryWhile(
    async (_attempt) => fetch(url),
    (err, nextAttempt) => nextAttempt < 5 && isErrorRetryable(err),
);
```

**Parameters**

-   `fn`: Async function to execute, receives current attempt number and returns a value `T`.
-   `isRetryable`: Function that determines if an error should trigger a retry.
-   `options`: Optional configuration object
    -   `baseDelayMs`: Base delay for exponential backoff (default: 100ms).
    -   `maxDelayMs`: Maximum delay between retries (default: 3000ms).
    -   `verbose`: Enable logging of retry attempts.
    -   `platform`: Object that implements the `Platform` interface (default: `defaultPlatform`). See [Custom platform](#custom-platform).
    -   `signal`: `AbortSignal` that stops the retries when it aborts. See [Cancellation](#cancellation).

The retry delay is calculated using the "Full Jitter" approach, which helps prevent thundering herd problems, as described in Marc Brooker's AWS post [Exponential Backoff And Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/).

Each retry attempt uses a random delay equal to `random_between(0, min(2^attempt * baseDelayMs, maxDelayMs))`.

### Custom platform

The retry utilities get randomness and time from a `Platform` object. The default is `defaultPlatform`, which uses `Math.random()` and `setTimeout()`. Give a custom `platform` to control these, for example to make tests deterministic.

```typescript
import { tryN, type Platform } from "durable-utils/retries";

const platform: Platform = {
    // Must return a number in the range [0, 1).
    random: () => 0.5,
    // Should stop early and reject with `options.signal.reason` when the signal aborts.
    wait: async (_ms, _options) => {},
};

await tryN(3, async (_attempt) => fetch(url), { platform });
```

`jitterBackoff(attempt, baseDelayMs, maxDelayMs, platform)` also accepts an optional object with a `random()` function.

### Cancellation

Give an `AbortSignal` as `signal` to stop the retries. When the signal aborts, no new attempt starts, the wait between attempts stops early, and the function rejects with `signal.reason`. An attempt that is in progress is not stopped, so use the same signal inside `fn` if necessary.

```javascript
import { tryN } from "durable-utils/retries";

const controller = new AbortController();
const signal = controller.signal;

await tryN(5, async (_attempt) => fetch(url, { signal }), { signal });
```

You can also use `AbortSignal.timeout(ms)` to stop the retries after a total time.
