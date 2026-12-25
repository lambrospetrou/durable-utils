# Changelog

## 0.4.0 (Unreleased)

-   Fixed a group that refused a request while it had free shards, when `maxShards` was just above the number of shards in use.
-   Fixed a group that shrank too fast when concurrent requests of one Worker isolate had different clocks.
-   Fixed an endless loop when `platform.random()` of a group always returned the same number.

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
