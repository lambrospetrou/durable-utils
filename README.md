# durable-utils

Utilities and abstractions for Cloudflare [Durable Objects](https://developers.cloudflare.com/durable-objects/) and Cloudflare [Workers](https://developers.cloudflare.com/workers/).

For changes between versions checkout the [CHANGELOG](./CHANGELOG.md).

**Table of contents**

-   [Install](#install)
-   [SQLite Schema migrations](#sqlite-schema-migrations)
-   [StaticShardedDO](#staticshardeddo)
-   [ElasticShardedDO](#elasticshardeddo)
-   [Durable Objects Utilities](#durable-objects-utilities)
-   [Retry Utilities](#retry-utilities)

## Install

```sh
npm install durable-utils
```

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

## ElasticShardedDO

`ElasticShardedDO` spreads load over a group of Durable Objects that grows and shrinks with its traffic.
Use it when **any** Durable Object of the group can take **any** request, for example for ingest buffers, batchers, or gateways to another service.
When a key must always reach the same Durable Object, use [`StaticShardedDO`](#staticshardeddo).

It needs a [rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/), which counts the requests of each shard. There is no coordinator, no configuration store, and no storage.

### Example

Add the binding to your Wrangler configuration. One binding can serve all your groups. It needs Wrangler 4.157.0 or later:

```jsonc
"ratelimits": [
    { "name": "ELASTIC_RATE_LIMITER", "namespace_id": "1001", "simple": { "limit": 50000, "period": 10 } }
]
```

In your Durable Object, wrap the work of the RPC method with `ElasticShard.run()`:

```ts
import { DurableObject } from "cloudflare:workers";
import { ElasticRefusal, ElasticShard, type ElasticReply } from "durable-utils/elastic-sharded-do";

export class IngestDO extends DurableObject<Env> {
    // The largest number of requests that this Durable Object runs in one second. It refuses the others.
    #shard = new ElasticShard({ maxRps: 400 });
    #waiting: string[] = [];

    async add(events: string[]): Promise<ElasticReply<{ count: number }>> {
        return this.#shard.run(async () => {
            // Optional: refuse for a reason of your own. The request goes to another Durable Object of the group.
            // Do this before you change anything.
            if (this.#waiting.length + events.length > 10_000) {
                throw new ElasticRefusal("Too many events wait");
            }
            this.#waiting.push(...events);
            // Your code writes the waiting events, and removes them from the list.
            return { count: events.length };
        });
    }
}
```

In your Worker, or in another Durable Object:

```ts
import { ElasticShardedDO } from "durable-utils/elastic-sharded-do";

const ingest = new ElasticShardedDO(env.INGEST_DO, {
    shardGroupName: "events",
    // The same number as `maxRps` in the Durable Object, or less when the requests come from many locations.
    maxRpsPerShard: 400,
    // The same `limit` as in the Wrangler configuration.
    rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
});

const { count } = await ingest.one((stub) => stub.add(events));
```

`one()` throws the error when the request fails, and `tryOne()` returns it.
When the group has no shard that can take the request, the error is an `ElasticOverloadedError`.

### How it works

1.  The request picks a random shard, and asks the binding if this shard already has `maxRpsPerShard` requests in this second. This does not use the network.
2.  When it has, the shard is hot, and the request picks another one. After two hot shards, the request doubles the number of shards, and picks from the new ones.
3.  When the group is at `maxShards`, the request fails after four hot shards.
4.  Otherwise the request goes to the shard. When the shard refuses it, or the runtime throws an `.overloaded` error, the request doubles the number of shards, and goes to a new one. It is sent at most `maxAttempts` times.

The next request starts with half of the shards that were necessary in the last second, so the group shrinks when half of them are enough.
This start value is the only state in the isolate. A new isolate starts at `minShards`, and finds the right number with a few more questions to the binding.

### Rules

-   **Make each request idempotent, or set `idempotent` to `false`.** After an `.overloaded` error of the runtime, the request goes to another shard, and it is not certain that the first shard did nothing. With `false`, you get this error, and only a request that a shard refused goes to another shard. Only a refusal then makes the group grow, so set `maxRps` below the rate that overloads the Durable Object.
-   Other errors fail the request, unless your `shouldRetry` option accepts them: `ingest.one(doer, { shouldRetry })`. The next attempt goes to another shard.
-   **Start with the same number for `maxRps` of `ElasticShard` and for `maxRpsPerShard`:** the requests per second that your handler can take. The binding is not exact, so a shard can get more than `maxRpsPerShard`. The first request of each machine in a second can pass, and each Cloudflare location counts separately. `ElasticShard` is the exact limit, for the calls that use `run()`.
-   **When the requests come from many locations, use a smaller `maxRpsPerShard` than `maxRps`.** The callers then find a full shard earlier, and it refuses fewer requests. For example, with `maxRps: 400` and callers in two locations with similar traffic, use `maxRpsPerShard: 200`. The best number depends on where your traffic comes from, and a smaller number uses more shards.

-   **Use a `limit` of 50,000, and the same value in your code and in the Wrangler configuration.** It is not the request rate of a shard: the library converts `maxRpsPerShard` to units of `limit`. The library cannot read the Wrangler configuration, so it cannot find a difference.
-   **When more than one Worker calls the same group, give their bindings the same `namespace_id`.** They then share the counts.
-   When your callers are in many regions, use one group for each region. Cloudflare locations do not share the counts of the binding. A Durable Object is placed near the caller that uses it first. Use `shardGetOptionsFn` to give a `locationHint`, and `jurisdiction` to keep the group in a jurisdiction.
-   **A shard that stores data must drain itself**, for example with an alarm, because it can get no new requests after the group shrinks. To find all the shards, check the indexes below `maxShards`, or let each shard register itself. The callback of `one()` gets the index as its second argument.
-   The callback of `one()` runs one time for each attempt, so it must create a stream argument again each time.
-   A handler can throw `ElasticRefusal` to send the request to another shard, as in the example. It must not have changed anything before that.
-   **Do not set `.overloaded` on the errors of your handler.** `ElasticShard.run()` deletes this property from each error that the handler throws, because the caller would read it as an overload of this shard, and send the request again. Throw `ElasticRefusal` to refuse a request, and use another property for an overload of something else.
-   **To use an existing Durable Object class**, add a new RPC method that wraps the old one, and deploy it before the first caller. The other callers of the old method do not change.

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

### Cancellation

Give an `AbortSignal` as `signal` to stop the retries. When the signal aborts, no new attempt starts, the wait between attempts stops early, and the function rejects with `signal.reason`. An attempt that is in progress is not stopped, so use the same signal inside `fn` if necessary.

```javascript
import { tryN } from "durable-utils/retries";

const controller = new AbortController();
const signal = controller.signal;

await tryN(5, async (_attempt) => fetch(url, { signal }), { signal });
```

You can also use `AbortSignal.timeout(ms)` to stop the retries after a total time.

## Custom platform

The utilities get time and randomness from a `Platform` object. The default is `defaultPlatform`, which uses `Date.now()`, `Math.random()`, and `setTimeout()`. Give a custom `platform` to control these, for example to make tests deterministic.

One platform works with all the utilities:

```typescript
import { defaultPlatform, type Platform } from "durable-utils/platform";
import { tryN } from "durable-utils/retries";

const platform: Platform = {
    // Keeps this object valid when a later version adds a function to `Platform`.
    ...defaultPlatform,
    // The current time in milliseconds.
    now: () => 1_750_000_000_000,
    // Must return a number in the range [0, 1).
    random: () => 0.5,
    // Should stop early and reject with `options.signal.reason` when the signal aborts.
    wait: async (_ms, _options) => {},
};

await tryN(3, async (_attempt) => fetch(url), { platform });
```

Each utility accepts only the functions that it uses, so a smaller object is also valid:

| Utility            | Functions        |
| ------------------ | ---------------- |
| `tryN`, `tryWhile` | `random`, `wait` |
| `jitterBackoff`    | `random`         |
| `ElasticShardedDO` | `now`, `random`  |
| `ElasticShard`     | `now`            |
