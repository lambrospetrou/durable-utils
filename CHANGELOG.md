# Changelog

## 0.4.0 (unreleased)

-   **BREAKING:** The package is ESM-only. The CommonJS build (`require("durable-utils")`) is removed, because the shared hash module uses top-level await to create its WebAssembly instance.
-   Switched the hash function of `StaticShardedDO` from `js-xxhash` to `xxhash-wasm`, which is about 10x faster. Both produce the same xxHash32 values, so keys stay in the same shards. `xxhash-wasm` is a runtime dependency, and the bundler of your Worker (Wrangler, the Cloudflare Vite plugin) selects its Workers build.
-   Fixed `isErrorRetryable()` to return `false` instead of `undefined` for errors without the `retryable` flag. Before, `tryN()` retried such errors when it used `isErrorRetryable` as `isRetryable`.
-   Fixed `tryN()` to stop retrying when `isRetryable` returns a falsy value other than `false`.
-   Added `ShardedReducerDO` and `ShardedReducerDOPeer` (`durable-utils/do-reducer`) for very high write throughput aggregations with a single Durable Object to read the aggregated value of each key. `sendMany()` sends many writes with one call per ingest Durable Object, and the `ingest` operator can drop a write by returning `undefined`. See the README for how to size a shard group.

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
