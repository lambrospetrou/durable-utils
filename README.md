# durable-utils

Utilities and abstractions for Cloudflare [Durable Objects](https://developers.cloudflare.com/durable-objects/) and Cloudflare [Workers](https://developers.cloudflare.com/workers/).

For changes between versions checkout the [CHANGELOG](./CHANGELOG.md).

**Table of contents**

-   [Install](#install)
-   [SQLite Schema migrations](#sqlite-schema-migrations)
-   [StaticShardedDO](#staticshardeddo)
-   [ElasticShardedDO](#elasticshardeddo)
-   [RateLimiter](#ratelimiter)
-   [CASPaxosRegister (experimental)](#caspaxosregister-experimental)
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
When a key must always reach the same Durable Object, use [`StaticShardedDO`](#staticshardeddo). To limit the rate of specific Durable Objects or other services, use [`RateLimiter`](#ratelimiter).

It needs a [rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/), which counts the units of work of each shard. There is no coordinator, no configuration store, and no storage.

### Example

Add the binding to your Wrangler configuration. One binding can serve all your groups. It needs Wrangler 4.157.0 or later:

```jsonc
"ratelimits": [
    { "name": "ELASTIC_RATE_LIMITER", "namespace_id": "1001", "simple": { "limit": 50000, "period": 10 } }
]
```

In your Durable Object, wrap the work of the RPC method with `WorkBudget.run()`, and return its result:

```ts
import { DurableObject } from "cloudflare:workers";
import { WorkBudget, type WorkResult } from "durable-utils/rate-limit";

export class IngestDO extends DurableObject<Env> {
    // The units of work that this Durable Object can do in one second. It rejects the requests above it.
    // A request costs 1 unit by default, so this is 400 requests per second.
    #budget = new WorkBudget({ maxUnitsPerSecond: 400 });
    #waiting: string[] = [];

    async add(events: string[]): Promise<WorkResult<{ count: number }>> {
        return this.#budget.run(async (work) => {
            // Optional: reject for a reason of your own. The request goes to another Durable Object of the group.
            // Do this before you change anything.
            if (this.#waiting.length + events.length > 10_000) {
                work.reject("Too many events wait");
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
import { ElasticShardedDO } from "durable-utils/do-sharding";

const ingest = new ElasticShardedDO(env.INGEST_DO, {
    shardGroupName: "events",
    // The same number as `maxUnitsPerSecond` in the Durable Object, or less when the requests come from many locations.
    maxUnitsPerSecondPerShard: 400,
    // The same `limit` as in the Wrangler configuration.
    rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
});

const result = await ingest.call((stub) => stub.add(events));
if (!result.ok) {
    // No Durable Object applied the request.
    return new Response(result.reason ?? "Too many requests", { status: 429 });
}
console.log(result.value.count, result.cost);
```

### Results and errors

`call()` returns the `WorkResult` of the Durable Object. **A rejection is a value, and a failure is an error:**

| What happened                                      | `call()`                                             |
| -------------------------------------------------- | ---------------------------------------------------- |
| The handler returned                               | `{ ok: true, value, cost }`                          |
| The binding found no units left for the last shard | `{ ok: false, rejectedBy: "limiter", cost: 0 }`      |
| The Durable Object used all its units              | `{ ok: false, rejectedBy: "budget", cost: 0 }`       |
| The handler called `work.reject(reason)`           | `{ ok: false, rejectedBy: "handler", reason, cost }` |
| The handler threw an error, or the RPC call failed | It throws the error, as each RPC call does.          |

-   **After a rejection, no Durable Object applied the request**, so it is safe to send it again later. After an error, this is not certain.
-   **A group tries other shards after a rejection**, and the result has only the last one. It also has the `shard` that gave the result, and `attempts`, the number of sends to a Durable Object. When the runtime threw an `.overloaded` error for one attempt, and no other shard took the request, `call()` throws this error.
-   **Use `cost` and `rejectedBy` for your metrics.** `cost` is what the Durable Object counted, also when the handler called `work.reject()`. An error has no `cost`. For a group, `cost` belongs to the last shard that the request picked, so it is 0 when `rejectedBy` is `limiter`.

### How it works

1.  The request picks a random shard, and asks the binding if this shard already has `maxUnitsPerSecondPerShard` units of work in this second. This does not use the network.
2.  When it has, the shard is hot, and the request picks another one. After two hot shards, the request doubles the number of shards, and picks from the new ones.
3.  When the group is at `maxShards`, the binding rejects the request after four hot shards.
4.  Otherwise the request goes to the shard. When the shard rejects it, or the runtime throws an `.overloaded` error, the request doubles the number of shards, and goes to a new one. It is sent at most `maxAttempts` times.

The next request starts with half of the shards that were necessary in the last second, so the group shrinks when half of them are enough.
This start value is the only state in the isolate. A new isolate starts at `minShards`, and finds the right number with a few more questions to the binding.

### Requests with different costs

A request costs 1 unit by default. When some requests are more expensive, the handler can set its cost with `work.charge()`. Then fewer requests fit into `maxUnitsPerSecond`, and the group grows earlier:

```ts
async search(query: string): Promise<WorkResult<Row[]>> {
    return this.#budget.run((work) => {
        const cursor = this.ctx.storage.sql.exec<Row>("SELECT * FROM events WHERE name = ?", query);
        const rows = cursor.toArray();
        // A query that reads 1,000 rows costs 10 units. A request costs at least 1 unit.
        work.charge(cursor.rowsRead / 100);
        return rows;
    });
}
```

`WorkBudget` counts the units immediately. The result has the total cost, and `ElasticShardedDO` adds it to the count of the binding, so the caller does not need to know the cost. The request does not count two times: the binding counts 1 unit before the send, and the rest after the reply.

-   **Choose what 1 unit is**, for example 1 ms of work for your cheapest request. The clock of the Workers runtime does not advance while code uses the CPU, so you cannot measure this time in the handler. Use a number that grows with the work, such as rows, bytes, or messages.
-   **`charge()` takes the full cost**, so a request of 10 units calls `work.charge(10)`. When a request calls it more than one time, the units add up. A request costs at least 1 unit, also with no call.
-   **Call `charge()` early:** as soon as you know the cost, and before you wait for I/O.
-   **A request that fails with an error counts as 1 unit in the binding**, because its cost is lost. `WorkBudget` counts all the units that a failed handler charged.
-   **Keep the cost of one request below the units of one second.** A request with a larger cost runs, and the shard then rejects other requests until the next seconds paid for it. Each rejection makes the group grow, so split such a request.

### Rules

-   **Make each request idempotent, or set `idempotent` to `false`.** After an `.overloaded` error of the runtime, the request goes to another shard, and it is not certain that the first shard did nothing. With `false`, you get this error, and only a request that a shard rejected goes to another shard. Only a rejection then makes the group grow, so set `maxUnitsPerSecond` below the rate that overloads the Durable Object.
-   Other errors fail the request, unless your `shouldRetry` option accepts them: `ingest.call(send, { shouldRetry })`. The next attempt goes to another shard.
-   **Start with the same number for `maxUnitsPerSecond` of `WorkBudget` and for `maxUnitsPerSecondPerShard`:** the units per second that your handler can take, which are requests per second when you use no costs. The binding is not exact, so a shard can get more than `maxUnitsPerSecondPerShard`. Each Cloudflare location counts separately, and the machines of one location share their counts slowly. So when the callers run on many machines, each machine can pass up to this rate, and the Durable Object rejects the rest. `WorkBudget` counts all the calls that use `run()`.
-   **When the requests come from many locations, use a smaller `maxUnitsPerSecondPerShard` than `maxUnitsPerSecond`.** The callers then find a full shard earlier, and it rejects fewer requests. For example, with `maxUnitsPerSecond: 400` and callers in two locations with similar traffic, use `maxUnitsPerSecondPerShard: 200`. The best number depends on where your traffic comes from, and a smaller number uses more shards.
-   **Use a `limit` of 50,000, and the same value in your code and in the Wrangler configuration.** It is not the rate of a shard: the library converts `maxUnitsPerSecondPerShard` to it. The library cannot read the Wrangler configuration, so it cannot find a difference.
-   **When more than one Worker calls the same group, give their bindings the same `namespace_id`.** They then share the counts.
-   When your callers are in many regions, use one group for each region. Cloudflare locations do not share the counts of the binding. A Durable Object is placed near the caller that uses it first. Use `shardGetOptionsFn` to give a `locationHint`, and `jurisdiction` to keep the group in a jurisdiction.
-   **A shard that stores data must drain itself**, for example with an alarm, because it can get no new requests after the group shrinks. To find all the shards, check the indexes below `maxShards`, or let each shard register itself. The callback of `call()` gets the index as its second argument.
-   The callback of `call()` runs one time for each attempt, so it must create a stream argument again each time.
-   **Call `work.reject()` before you change anything**, because the request goes to another shard. When another shard cannot solve the problem, such as an invalid argument, throw an error. `reject()` stops the handler with an exception, so do not call it inside a `try` block that ignores errors, or inside `ctx.blockConcurrencyWhile()`, which resets the Durable Object after an exception.
-   **An `.overloaded` error that leaves your handler counts as an overload of this shard.** The group grows, and sends the request to another shard, unless `idempotent` is `false`. `WorkBudget` does not change the errors of the handler, and an error of another Durable Object that the handler calls can have this property. When only the other object is overloaded, more shards do not help, so catch the error and throw a new one: `throw new Error("The other object is busy", { cause: error })`.
-   **The API of version 0.3.9 still works, but it is deprecated:** `one()`, `tryOne()`, `ElasticShard`, and the types and errors of these. Import them, and the `ElasticShardedDO` that you use with them, from `durable-utils/elastic-sharded-do`. Only the `maxRpsPerShard` option has a new name, `maxUnitsPerSecondPerShard`. The two APIs work together, so you can change the callers and the Durable Objects one at a time. With TypeScript, change the type of the RPC method first, because `call()` does not accept `ElasticReply`. The changelog has the new name of each one.
-   **To use an existing Durable Object class**, add a new RPC method that wraps the old one, and deploy it before the first caller. The other callers of the old method do not change.

## RateLimiter

`RateLimiter` limits the rate of the requests for each key, by their cost. A key can be a Durable Object, a tenant, or another service that your Worker calls.
When any Durable Object of a group can take the request, use [`ElasticShardedDO`](#elasticshardeddo).

It uses the same [rate limiting binding](#elasticshardeddo) as `ElasticShardedDO`.

### Limit a Durable Object

The Durable Object uses the same `WorkBudget` as the shards of a group, also with [different costs](#requests-with-different-costs):

```ts
import { DurableObject } from "cloudflare:workers";
import { WorkBudget, type WorkResult } from "durable-utils/rate-limit";

export class TenantDO extends DurableObject<Env> {
    #budget = new WorkBudget({ maxUnitsPerSecond: 400 });

    async search(query: string): Promise<WorkResult<Row[]>> {
        return this.#budget.run((work) => {
            const cursor = this.ctx.storage.sql.exec<Row>("SELECT * FROM events WHERE name = ?", query);
            const rows = cursor.toArray();
            work.charge(cursor.rowsRead / 100);
            return rows;
        });
    }
}
```

Create one limiter in your Worker. For each request, give it a key, and a function that sends the request:

```ts
import { RateLimiter } from "durable-utils/rate-limit";

const limiter = new RateLimiter({
    maxUnitsPerSecond: 400,
    rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
});

const tenant = env.TENANT_DO.getByName(tenantId);
const result = await limiter.call(`tenant:${tenantId}`, () => tenant.search(query));
if (!result.ok) {
    console.log(result.rejectedBy);
    return new Response("Too many requests", { status: 429 });
}
console.log(result.value, result.cost);
```

### Limit another service

The function can call anything, such as a service binding or an external API. It returns its own result, with the cost that the service reports:

```ts
const result = await limiter.call("search-api", async () => {
    const { rows, tokens } = await env.SEARCH_SERVICE.search(query);
    return { ok: true, value: rows, cost: tokens };
});
```

Here only the binding limits the rate, so the limit is approximate, and each Cloudflare location counts separately. `WorkBudget` counts in memory. So it is exact in a Durable Object, but in a Worker each isolate has its own count.

### Rules

-   **The results and the errors are the same as for a group**, without `shard` and `attempts`. See [Results and errors](#results-and-errors).
-   **The limiter sends a request one time at most.** It never waits, and it never retries. It throws all errors unchanged.
-   **Each key has its own limit**, so one limiter can serve all your tenants. All the limiters that use the same `namespace_id` share the count of a key, also when they have a different `maxUnitsPerSecond`. So use a prefix for each kind of key, such as `tenant:` above. For a Durable Object, `stub.id.toString()` is always unique.
-   **To give one target independent limits**, use more than one key, for example `read:${tenantId}` and `write:${tenantId}`.
-   **The function must send one request.** Only the result that it returns has a cost.
-   **Do not use a stub again after an error.** [Many errors break a stub](https://developers.cloudflare.com/durable-objects/best-practices/error-handling/), and its later requests then fail.
-   **Start with the same `maxUnitsPerSecond` in the limiter and in `WorkBudget`.** Cloudflare locations do not share the counts of the binding, so use a smaller number in the limiter when the requests for one key come from many locations. `WorkBudget` counts all of them.
-   **A restart of the Durable Object sets the count of `WorkBudget` to 0**, so the Durable Object can use up to `maxUnitsPerSecond` more units in that second. Most Durable Objects can accept this. When yours restarts often, also give it a rate limiting binding: `new WorkBudget({ maxUnitsPerSecond: 400, rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000, key: ctx.id.toString() } })`. It can be the binding of the callers, because the keys are different. Each request that finds units left in memory then waits for one question to the binding, and each `work.charge()` that increases the cost asks one more time. This also works for the shards of an `ElasticShardedDO` group.

## CASPaxosRegister (experimental)

> [!WARNING]
> This utility is experimental. Its API and the data that it stores can change in a later version, and a later version can be unable to read the values of this one.

`CASPaxosRegister` keeps small values in a group of Durable Objects in different locations, and the values stay available while a majority of the group answers.
Use it for a value that must survive the loss of a region and that changes rarely, such as a configuration, a lease, or a routing table.

There is no leader and no coordinator. Each Worker or Durable Object can read and write, and all of them see the writes in one order (the operations are linearizable). It uses the [CASPaxos](https://arxiv.org/abs/1802.07000) protocol.

When the availability of one Durable Object is enough for you, use one Durable Object: it is faster and cheaper. Cloudflare already copies the storage of each Durable Object to other data centers near it.

### Example

In your Durable Object class, make a `CASPaxosAcceptor`, and give it each message. The class must use the [SQLite storage backend](https://developers.cloudflare.com/durable-objects/best-practices/access-durable-objects-storage/#create-sqlite-backed-durable-object-class):

```ts
import { DurableObject } from "cloudflare:workers";
import {
    CASPaxosAcceptor,
    type CASPaxosMessage,
    type CASPaxosNode,
    type CASPaxosReply,
} from "durable-utils/experimental/caspaxos";

export class RegisterDO extends DurableObject implements CASPaxosNode {
    #acceptor = new CASPaxosAcceptor(this.ctx.storage);

    caspaxos(message: CASPaxosMessage): CASPaxosReply {
        return this.#acceptor.handle(message);
    }
}
```

In your Worker, or in another Durable Object, make a `CASPaxosRegister` with the namespace, the name of the group, and the number of Durable Objects for each [location hint](https://developers.cloudflare.com/durable-objects/reference/data-location/#provide-a-location-hint):

```ts
import { CASPaxosRegister } from "durable-utils/experimental/caspaxos";

const register = new CASPaxosRegister(env.REGISTER_DO, {
    name: "settings",
    locations: { weur: 1, enam: 1, apac: 1 },
});

// A key that was never written has the value `null` and the version 0.
const { value, version } = await register.get<Limits>("limits");

// Writes only if the key still has this version.
const result = await register.compareAndSet("limits", version, { maxUsers: 10 });
if (!result.ok) {
    // Another caller wrote first. The result has the current value and its version.
}

// Changes the value with a function of the current value.
await register.update<Limits>("limits", (limits) => ({ ...limits, maxUsers: (limits?.maxUsers ?? 0) + 1 }));
```

The TypeScript types have the documentation of each option.

### Results and errors

| What happened                                                          | Result                                                                    |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| The read found the value                                               | `{ value, version }`                                                      |
| The write was applied                                                  | `{ value, version }`, and `ok: true` for `compareAndSet()`                |
| `compareAndSet()` found another version                                | `{ ok: false, value, version }` with the current value                    |
| No majority accepted the operation in any attempt                      | It throws `CASPaxosNoQuorumError`. **The value did not change.**          |
| Some Durable Objects got the write, and no attempt found what happened | It throws `CASPaxosUnknownOutcomeError`. **The write is applied or not.** |
| The function of `update()` threw an error                              | It throws this error. The value did not change.                           |

-   **A write is applied one time or not at all**, also when the register sends it more than one time.
-   **After a `CASPaxosNoQuorumError`, it is safe to do the operation again.** Either other callers wrote the same key at the same time, or too many Durable Objects did not answer. `cause` has the last error of a Durable Object.
-   **After a `CASPaxosUnknownOutcomeError`, read the key** to find if your write is there, for example with an ID that you put into the value. A write with an unknown outcome can also be applied later, when another caller finds it in a Durable Object. So do not send a write again that is not safe to apply two times.
-   The result of a write has the value that this write made. Another caller can have written a newer value already.

### How it works

1.  A read asks all the Durable Objects for their value. When a majority has the value of the same round, this is the result. This takes one round trip, and it writes nothing.
2.  A write, or a read that found different values, runs a round with a new ballot number. First a majority must promise to refuse older ballots, and each Durable Object returns its value. Then the caller applies the change to the newest of these values, and a majority must accept the result.
3.  When another caller used a newer ballot in the meantime, the round fails. The caller waits a random time, and starts a new round.
4.  Each value has the IDs of its last 8 writes. So a caller that does not know if a round wrote its value finds the answer in the next round, and does not write it again.

A write without a conflict takes two round trips to the Durable Objects. For a group of `N` Durable Objects, a read is `N` requests, and a write is `2 × N` requests and `2 × N` rows written.

### Rules

-   **All the callers of a group must use the same `name` and the same total of `locations`.** The total is a part of the identity of the group: for a group of 3, the Durable Objects have the names `${name}-3-0`, `${name}-3-1`, and `${name}-3-2`. A caller with another total uses other Durable Objects, and does not see the values of this group. This is necessary, because majorities of groups with different sizes can have no Durable Object in common. To change the size, make a new group, and copy the values.
-   **Spread the Durable Objects so that no location has a majority**, when the group must survive the loss of a location. For example, `{ weur: 1, enam: 1, apac: 1 }` works without one of its locations, and `{ weur: 2, enam: 1 }` does not work without `weur`. A location hint is not a guarantee, and it has an effect only when a Durable Object is created.
-   **Keep the values small, and write them rarely.** Each write sends the full value to each Durable Object, and a value must fit into the [limits of the key-value storage](https://developers.cloudflare.com/durable-objects/platform/limits/). Callers that write the same key at the same time make each other slower, and an operation fails after `maxAttempts` rounds. Different keys do not disturb each other.
-   **The function of `update()` must only compute the new value.** It can run more than one time, it can get a value that no caller sees later, and it must not wait. It gets a copy of the value, which it can change and return. When it throws an error, the register first commits the value that the function got, and then `update()` throws the error. So the error is the result for a value that all the callers see.
-   A value can be each type that the [structured clone algorithm](https://developer.mozilla.org/en-US/docs/Web/API/Web_Workers_API/Structured_clone_algorithm) supports. `undefined` becomes `null`. The register writes a copy of the value. A value that cannot be cloned, such as a function or a promise, makes the operation throw the error of `structuredClone()`, and the key does not change. A value that is too large for the storage fails in the Durable Objects, and the operation throws `CASPaxosUnknownOutcomeError` with the error of the storage as `cause`.
-   **A key cannot be deleted.** Write `null` to remove its value. The Durable Objects keep one small row for each key that was read with a round or written.
-   The acceptor uses only storage keys that start with `__caspaxos/`, so the Durable Object class can also store its own data. **Do not change or delete these keys, and do not restore an older state of the storage**: a group that loses the storage of a majority can return older values.
-   The clocks of the callers do not need to be correct. A caller with a clock that is behind only needs one more round trip for its first write.
-   To keep a group in a jurisdiction, give `env.REGISTER_DO.jurisdiction("eu")` as the namespace.
-   Each round waits at most `timeoutMs` for a Durable Object, which is 3 seconds by default. An operation tries at most `maxAttempts` rounds, which is 8 by default, and waits up to `maxDelayMs` between two rounds. So an operation can take more than one minute when most of the Durable Objects do not answer. Set smaller values when the caller cannot wait.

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
| `WorkBudget`       | `now`            |
| `RateLimiter`      | `now`            |
| `CASPaxosRegister` | all of them      |
