# Changelog

## Unreleased

-   Added the optional `rateLimit` option to `WorkBudget`. The Durable Object then also counts its units with a rate limiting binding, so a restart does not give it new units in the same second. It is for Durable Objects that restart often.
-   Added `durable-utils/do-reducer` with `ShardedReducerDO`, for a high rate of writes where each write is only a part of the result. It spreads the writes over an elastic group of Durable Objects, and brings the result of each key together in one of them, so a read is one call. A key can have one value or many rows, and the root can store the result in your own SQL tables. A root has a fixed number of senders, because merge shards take the rows of a large group. The `durable-utils` root import has it as `DOReducer`.
-   Fixed `isErrorRetryable()` to return `false` instead of `undefined` for errors without the `retryable` flag. Before, `tryN()` retried such errors when it used `isErrorRetryable` as `isRetryable`.
-   Fixed `tryN()` to stop when `isRetryable` returns a falsy value other than `false`.

## 0.4.0 (2026-12-25)

This version has a new API for `ElasticShardedDO`. The API of 0.3.9 still works, but it is deprecated, except for one option that has a new name.

-   Added `durable-utils/rate-limit`, the import path for the utilities that limit the work of Durable Objects and other services: `WorkBudget`, `RateLimiter`, and their types. The `durable-utils` root import has it as `RateLimiting`.
-   Added `ElasticShardedDO` to `durable-utils/do-sharding`, next to `StaticShardedDO`.
-   Added request costs. A handler gives the cost of a request with `work.charge(units)`, and an expensive request uses more of the rate of a Durable Object. A request costs at least 1 unit, which is the default. The caller gets the cost with the result.
-   Added `RateLimiter`, which limits the rate of the requests for each key by their cost. A key can be a Durable Object, a tenant, or another service.
-   Added `WorkBudget` and `WorkResult`, which the Durable Objects of `ElasticShardedDO` and `RateLimiter` use. It replaces `ElasticShard`.
-   Added `call()` to `ElasticShardedDO`. It replaces `one()` and `tryOne()`. A rejected request is a value and not an error: it returns `{ ok: true, value, cost, shard, attempts }` or `{ ok: false, rejectedBy, reason?, cost, shard, attempts }`, and it throws all the other errors.
-   **Breaking:** renamed the `maxRpsPerShard` option of `ElasticShardedDO` to `maxUnitsPerSecondPerShard`. The meaning is the same. Only the code that creates the group must change.
-   Deprecated `durable-utils/elastic-sharded-do` and the names in the table below. The deprecated names are only in this old path.
-   Fixed a group that rejected a request while it had free shards, when `maxShards` was just above the number of shards in use.
-   Fixed a group that shrank too fast when concurrent requests of one Worker isolate had different clocks.
-   Fixed an endless loop when `platform.random()` of a group always returned the same number.

Workers and Durable Objects with 0.3.9 and 0.4.0 can call each other, also when they use different APIs. So a gradual deployment needs no special order. The results of a Durable Object with 0.3.9 have no `cost` and no `rejectedBy`. The message of an `ElasticRefusal` now reaches the callers that use `call()`, as `reason`.

To move to the new API, change the Durable Object first. TypeScript does not accept a method that returns `ElasticReply` in `call()`, but `one()` and `tryOne()` accept a `WorkResult`.

| Deprecated                                                                   | New                                                                                                                                                                                                                                                                              |
| ---------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `durable-utils/elastic-sharded-do`, and `ElasticSharding` of the root import | `ElasticShardedDO` from `durable-utils/do-sharding`, and `WorkBudget` from `durable-utils/rate-limit`. Change the import of a caller together with its `one()` and `tryOne()` calls, because the classes of the two paths are different for `instanceof ElasticOverloadedError`. |
| `ElasticShard` and `ElasticReply`                                            | `WorkBudget` and `WorkResult`                                                                                                                                                                                                                                                    |
| `new ElasticShard({ maxRps })`                                               | `new WorkBudget({ maxUnitsPerSecond })`                                                                                                                                                                                                                                          |
| `ElasticShard.run()` deletes `.overloaded` of the errors of a handler        | `WorkBudget.run()` throws the errors unchanged. An `.overloaded` error of another Durable Object that the handler calls makes the group grow, and send the request again. To prevent this, catch the error in the handler and throw a new one.                                   |
| `throw new ElasticRefusal()`                                                 | `work.reject(reason)`, with the `work` argument of the handler                                                                                                                                                                                                                   |
| `const value = await group.one(doer)`                                        | `const result = await group.call(send)`, then check `result.ok`, and read `result.value`                                                                                                                                                                                         |
| `const result = await group.tryOne(doer)`                                    | `const result = await group.call(send)`. `result.result` is now `result.value`. A result has no `error`: `call()` throws it, so add a `try` block.                                                                                                                               |
| `ElasticOverloadedError`                                                     | `result.ok === false`, with `result.rejectedBy`. When the runtime threw an `.overloaded` error for one of the attempts, `call()` throws this error.                                                                                                                              |
| `ElasticDoer`, `ElasticShardOptions`                                         | No type for the callback, and `WorkBudgetOptions`                                                                                                                                                                                                                                |

## 0.3.9 (2026-12-25)

-   Added `ElasticShardedDO` and `ElasticShard`, a group of Durable Objects that grows and shrinks with its traffic. It uses a rate limiting binding, so that requests are not sent to an overloaded Durable Object. Import them from `durable-utils/elastic-sharded-do`.
-   Added `durable-utils/platform`, with one `Platform` interface and one `defaultPlatform` for all the utilities. Each utility accepts only the functions that it uses. `Platform` of `durable-utils/retries` still works and has the same functions, but it is deprecated.
-   The package has only ES modules now. `require()` works in Node.js 20.19, 22.12, and later. Before, `require()` gave an empty object or an error.
-   Fixed the types of the `durable-utils` root import for projects with the `nodenext` module resolution.

## 0.3.8 (2026-11-25)

-   Added the `Platform` interface and `defaultPlatform` to the retry utilities. `tryN`, `tryWhile` and `jitterBackoff` accept an optional `platform` to provide the source of randomness and time.
-   Added the `signal` option to `tryN` and `tryWhile` to stop the retries with an `AbortSignal`.

## 0.3.6 and 0.3.7 (2026-08-22)

-   Added `SQLSchemaMigrations.runAllSync()` to avoid requiring async functions to run migrations.
-   README updates.

## 0.3.5 (2025-05-05)

-   Fix the ESM module imports for each individual sub-module.

## 0.3.3 and 0.3.4 (2025-02-20)

-   README updates.

## 0.3.2 (2025-02-19)

-   Added `tryWhile` retry utility function.
-   Deprecated the `tryN` overload with required `isRetryable` argument and introduced a new overload with `isRetryable` being part of `options`.
-   Deprecated the `StaticShardedDOOptions.prefixName` option and introduced `StaticShardedDOOptions.shardGroupName` which is clearer and more descriptive.

## 0.3.1 (2025-02-16)

-   Added `prefixName` to the `StaticShardedDO` constructor options. This allows multiple shard groups within the same Durable Object Namespace.

## 0.3.0 (2025-02-16)

-   Renamed `FixedShardedDO` to `StaticShardedDO` to better signal the static shard number used.
-   Extended `StaticShardedDO` with more methods `some()` to only query specific shards, `tryOne()/trySome()/tryAll()` for non-throwing variations of querying the shards.
-   Added retry utilities `tryN()` and `jitterBackoff()`, and integrate them with the `StaticShardedDO` methods as well for automatic retries.
-   Added Durable Objects utilities `stubByName()` and `isErrorRetryable()`.

### Breaking changes

None.

## 0.2.3 (2025-01-30)

-   Added `FixedShardedDO` abstraction.

## 0.1.4 (2024-10-25)

-   Added SQL Schema migrations helpers (`SQLSchemaMigrations`) for [SQLite Durable Objects](https://developers.cloudflare.com/durable-objects/api/sql-storage/).
