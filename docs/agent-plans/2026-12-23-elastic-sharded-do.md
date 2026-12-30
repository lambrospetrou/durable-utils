# RFC — ElasticShardedDO: a group of Durable Objects that sizes itself

-   **State:** In-progress. Milestone 1 is built. Section 9 has the results of milestone 2 with a synthetic load.
-   **Date:** 2026-12-23
-   **Author:** Lambros Petrou

## Table of contents

1. [Overview and context](#1-overview-and-context)
2. [Goals and requirements](#2-goals-and-requirements)
3. [Milestones](#3-milestones)
4. [Proposed solution](#4-proposed-solution)
5. [Alternative options](#5-alternative-options)
6. [Frequently asked questions](#6-frequently-asked-questions)
7. [References](#7-references)
8. [Appendix: simulation results](#8-appendix-simulation-results)
9. [Appendix: results on the Cloudflare platform](#9-appendix-results-on-the-cloudflare-platform)

## 1. Overview and context

One Durable Object has a
[soft limit of 1,000 requests per second](https://developers.cloudflare.com/durable-objects/platform/limits/), and the
real limit is lower when each request does storage or CPU work. An application above that rate must spread its load.

`StaticShardedDO` spreads load over a number of shards that must never change. The developer guesses the number before
there is traffic. A low guess limits the throughput. A high guess spreads little traffic over cold Durable Objects.

The number must stay fixed only when a key must always reach the same shard. Some work has no such key, so any shard can
take any request. Examples are ingest buffers, delay buckets, batchers, gateways to another service, and coordinators.
For this work, a wrong number of shards costs latency or money, and never correctness. So the number can follow the
load.

`ElasticShardedDO` is a client class for such groups. It needs a
[rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/), which counts the
units of each shard. `WorkBudget` is a helper for the Durable Object class.

### 1.1 Glossary

-   **Group** — the Durable Objects of one `shardGroupName` in one namespace.
-   **Shard** — one Durable Object of a group, with an index from 0.
-   **Width** — the number of shards that a request can use. The request picks from indexes below it.
-   **Caller** — one Worker isolate that uses a group.
-   **Unit** — the measure of work. A request costs 1 unit, unless its handler charges more.
-   **Cost** — the number of units that one request uses.
-   **Target rate** — `maxUnitsPerSecondPerShard`, the units per second at which the callers stop to use a shard for the
    current second.
-   **Shard limit** — `maxUnitsPerSecond` of `WorkBudget`, the units that a shard can do in one second.
-   **Hot shard** — a shard for which the binding says that it reached the target rate in this second.
-   **Rejection** — a result with `ok: false`. It says that no Durable Object applied the request.
-   **Failure** — an error that a request throws. A Durable Object can have applied the request.

## 2. Goals and requirements

### 2.1 In scope

1. A group must grow and shrink with its traffic, with no deploy and no operator.
2. No Durable Object, and no other component of the application, can be a coordinator of the group size.
3. A request must find another shard, or a larger width, without a send to a hot shard. The width that one request can
   reach must have no limit except `maxShards`.
4. The size of the group must not depend on the memory of an isolate, because an isolate can live for one request only.
5. When the group is at `maxShards`, most of the requests that it cannot serve must be rejected before a send. Section 4.2.4
   has the condition.
6. A rejection of a shard and a runtime error with `.overloaded === true` must be the same signal for the size of the
   group. The caller must be able to tell them apart.
7. A Durable Object must get no extra argument from the library, and must need no storage for it.
8. Requests can have different costs. An expensive request must use more of the rate of a shard than a cheap one, also
   when only the handler knows the cost.

### 2.2 Out of scope

-   **Work with a key that must reach one shard.** Use `StaticShardedDO`, or `RateLimiter` for a limit (section
    4.2.12).
-   **Use without a rate limiting binding.** An isolate alone cannot know the rate of a shard.
-   **Finding data that shards stored.** A shard above the width gets no new requests. When it holds data, the
    application must drain it, for example with an alarm (section 4.2.7).
-   **A global concurrency limit.** More shards do not help when the bottleneck is a service behind them.
-   **An elastic ingest layer for `ShardedReducerDO`.** It can use this class later.

## 3. Milestones

1. **The classes.** `ElasticShardedDO`, `RateLimiter`, and `WorkBudget`, in the entries of section 4.2.9.
2. **Production proof.** A deployed Worker shows that a group grows, shrinks, and protects its shards. Section 9 has the
   results of a synthetic load.

## 4. Proposed solution

### 4.1 High-level overview

```text
Worker isolate                                              Group "delay/orders"
  1. start with half of the width that was enough in the last second
  2. pick a random index below the width
  3. ask the rate limiting binding: is this shard hot?      (no network)
       hot                    -> pick again
       2 hot shards           -> double the width, and pick from the new indexes
       at maxShards, 4 hot    -> reject
       not hot                -> send ─────────────────────> shard 0   shard 1   shard 2   shard 3   (4..7 not used)
  4. reply: a value, or a rejection <─────────────────────── WorkBudget counts the request, and runs the handler
       rejection              -> double the width, and pick from the new indexes, at most `maxAttempts` sends
```

-   **Growth moves no data.** The width doubles, so the indexes of a smaller width stay in use.
-   **The binding is the shared knowledge.** All the isolates of one Cloudflare location see the same counts. So the
    first request of a new isolate finds the right width without a send.
-   **Shrink needs no signal.** Each request tries half of the recent width first. When half of the shards are enough,
    the requests stay there, and the width halves in each second that has a request.
-   **The reply has two facts for the scaling:** the shard took the request or rejected it, and the cost of the request.
-   **A shard protects itself.** The binding is not exact (section 4.2.4), so `WorkBudget` has its own limit.

#### 4.1.1 The API

In the Durable Object class:

```ts
import { DurableObject } from "cloudflare:workers";
import { WorkBudget, type WorkResult } from "durable-utils/rate-limit";

export class DelayBucketDO extends DurableObject<Env> {
    #budget = new WorkBudget({ maxUnitsPerSecond: 400 });

    async add(messages: Message[]): Promise<WorkResult<{ count: number }>> {
        return this.#budget.run(async () => {
            await this.#commit(messages);
            return { count: messages.length };
        });
    }
}
```

In the Worker, or in another Durable Object:

```ts
import { ElasticShardedDO } from "durable-utils/do-sharding";

const buckets = new ElasticShardedDO(env.DELAY_BUCKET_DO, {
    shardGroupName: `delay/${topic}/${region}`,
    maxUnitsPerSecondPerShard: 400,
    rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
});

const result = await buckets.call((stub) => stub.add(messages));
if (!result.ok) return new Response(result.reason ?? "Too many requests", { status: 429 });
```

The Wrangler configuration of the binding:

```jsonc
"ratelimits": [
    { "name": "ELASTIC_RATE_LIMITER", "namespace_id": "1001", "simple": { "limit": 50000, "period": 10 } }
]
```

### 4.2 Technical details

#### 4.2.1 Types

```ts
export interface ElasticShardedDOOptions {
    /** The name of the group. A shard has the name `${shardGroupName}-${index}`. */
    shardGroupName: string;
    /** The target rate of each shard and location. `maxUnitsPerSecond` of `WorkBudget`, or less with many locations. */
    maxUnitsPerSecondPerShard: number;
    /** `limit` must have the same value as `simple.limit` in the Wrangler configuration. */
    rateLimit: { binding: RateLimit; limit: number };
    /** The smallest width. Defaults to 1. */
    minShards?: number;
    /** The width never goes above this value. Defaults to 1,024. */
    maxShards?: number;
    /** The largest number of sends for one request. Defaults to 4. */
    maxAttempts?: number;
    /** With `false`, an `.overloaded` error of the runtime sends no second request. Defaults to `true`. */
    idempotent?: boolean;
    /** The jurisdiction of all the shards. It is a part of the ID of each shard. */
    jurisdiction?: DurableObjectJurisdiction;
    /** The options of `DurableObjectNamespace.get()` for one shard, such as `locationHint`. */
    shardGetOptionsFn?: (shard: ShardId) => DurableObjectNamespaceGetDurableObjectOptions | undefined;
    /** The sources of time and randomness, for tests. */
    platform?: ElasticPlatform;
}

export class ElasticShardedDO<T extends Rpc.DurableObjectBranded | undefined> {
    constructor(doNamespace: DurableObjectNamespace<T>, options: ElasticShardedDOOptions);
    /** Sends one request to one shard, and tries other shards after a rejection. */
    call<R>(
        send: (stub: DurableObjectStub<T>, shard: ShardId) => Promise<WorkResult<R>>,
        options?: TryOneOptions,
    ): Promise<ElasticResult<R>>;
    /** The stub of one shard, for a later request that must reach the same shard, such as an ack. */
    stub(shard: ShardId): DurableObjectStub<T>;
    /** The width that this isolate used last, for logs and metrics. */
    get width(): number;
}

/**
 * `shard` is the shard that gave the value, or the last one that rejected the request.
 * `attempts` is the number of sends.
 */
export type ElasticResult<R> = WorkResult<R> & { shard: ShardId; attempts: number };

/** The functions of the shared `Platform` that `ElasticShardedDO` uses. */
export type ElasticPlatform = Pick<Platform, "now" | "random">;

/** The result that the Durable Object returns over RPC, and that the caller gets. `cost` is 0 when no handler started. */
export type WorkResult<R> =
    | { ok: true; value: R; cost: number }
    | { ok: false; rejectedBy: "limiter" | "budget" | "handler"; reason?: string; cost: number };

export interface WorkContext {
    /** Adds units to the cost. The cost is the sum of all the calls, and at least 1. */
    charge(units: number): void;
    /** Stops the handler, and rejects the request. The handler must not have changed anything. */
    reject(reason?: string): never;
}

export class WorkBudget {
    constructor(options: { maxUnitsPerSecond: number; platform?: Pick<Platform, "now"> });
    run<R>(handler: (work: WorkContext) => R | Promise<R>): Promise<WorkResult<R>>;
}
```

**A rejection is a value, and a failure is an error:**

| What happened                                        | Result                                   |
| ---------------------------------------------------- | ---------------------------------------- |
| The handler returned                                 | `ok: true`, with the value and the cost  |
| The binding found no units left, so nothing was sent | `rejectedBy: "limiter"`                  |
| The Durable Object used all its units                | `rejectedBy: "budget"`                   |
| The handler called `work.reject()`                   | `rejectedBy: "handler"`, with the reason |
| Any other error of the handler, the RPC, or runtime  | The error is thrown                      |

So a caller has one place for each question: `ok` says if the work is done, `rejectedBy` and `cost` are for metrics, and
an exception is never a normal answer.

`TryOneOptions` and `ShardId` come from `do-sharding.ts`. A growth sets the width to
`min(2 × width, maxShards)`, so the group can use exactly `maxShards` shards.

The jurisdiction is not an option of `get()`, so it is an option of its own. `Platform` is the interface of
`durable-utils/platform`, which all the utilities share. Each utility accepts only the functions that it uses, so a new
function in `Platform` does not break the applications that give a smaller object.

The constructor must reject a number that is not a positive integer, a `maxShards` below `minShards`, a `limit` below
`maxUnitsPerSecondPerShard`, and a missing binding. It must also reject a missing rate.

#### 4.2.2 One request

```text
first = 0, width = max(minShards, ceil(recent width / 2)), tried = {}, sends = 0, hot = 0
loop:
  pick     a random index from `first` to `width - 1` that is not in `tried`, and add it to `tried`
  ask      the binding (no send)
             hot                                     -> hot = hot + 1
             not hot                                 -> send to the shard, sends = sends + 1
  send       value                                   -> return it
             rejection                               -> full
             `.overloaded` error, with `idempotent`  -> full
             any other error                         -> throw it, unless `shouldRetry` accepts it
  then     full, or hot = 2, or    all indexes tried -> when width < maxShards:
                                                        first = width, width = min(2 × width, maxShards),
                                                        hot = 0
           all new indexes tried at maxShards        -> first = 0
           hot = 4 at maxShards, or all indexes from 0 tried at maxShards, or sends = maxAttempts
                                                     -> throw the last error of a send, when there is one.
                                                        Otherwise return the last rejection
```

-   **After a growth, the request picks only from the new indexes.** Each second starts with half of the necessary
    width, so the lower half fills up first. A new pick from the lower half is then hot most of the time. It would
    double the width again with no need, or fail a request when the upper half has capacity (section 8).
-   **At `maxShards`, the request uses the lower indexes again** when it tried all the new ones, and sends are left.
    Otherwise, a group with a `maxShards` just above its width would reject a request while it has free shards.
-   **The pick is uniform** over the indexes that the request can use at that time.
-   **The load is not even.** The lower half of the width runs at about the target rate, and the upper half gets the
    rest.
-   **One hot shard can be an accident**, so the width doubles after two.
-   **A rejection of a shard doubles the width at once**, because a send has a real cost.
-   **A request never goes to the same shard again**, also when `shouldRetry` accepts an error. So one broken shard
    cannot fail a request that accepts a retry.
-   **`maxAttempts` limits the sends.** A question to the binding is not a send. From 1 to 1,024 shards, one request
    asks the binding at most 22 times before its first send.
-   **`maxAttempts` must be 2 or more in practice.** With 1, a rejected request cannot reach the larger width. When the
    binding sees no hot shard, the group then never grows.
-   **An error of one send wins over the rejections.** When one send failed and no other shard took the request, the
    first shard can have applied it. A rejection would say that this did not happen, so the group throws the error.
-   **The result has the last rejection only.** It can be `limiter` after a shard rejected the request.
-   **A reply that is not a `WorkResult` throws a `TypeError`**, and causes no retry. This can happen when the
    RPC method does not return the result of `run()`.

There is no wait between two attempts, because the next attempt goes to another shard.

**The recent width** is one number for each group in the memory of the isolate: the largest width that a request needed
in this second, or in the last second before it that had a request. It only decides where the next request starts. A
value that is too low costs questions to the binding. A value that is too high halves in each second in which this
isolate has a request, and no shard rejects one. So an isolate with few requests shrinks slowly. The numbers are in a
module-level map, because a Worker can create an `ElasticShardedDO` for each request. The map holds at most 1,000
groups, and it removes the group with the oldest last use.

**Requests must be idempotent.** A retry goes to another shard, so the second shard cannot know what the first one did.
A rejection shows that the handler changed nothing. An `.overloaded` error gives no such guarantee. The
[documented messages](https://developers.cloudflare.com/durable-objects/observability/troubleshooting/) all describe
queued requests, but the documentation does not say that the handler never started.

One request can therefore run on two shards. For example, the reader of the data can use a request ID to drop
duplicates. An application that cannot accept a second run must set `idempotent` to `false`. A rejection still sends the
request to another shard, because the first shard did not apply it. The caller gets the `.overloaded` errors.

After any other error, it is more likely that the handler ran. So the application must allow this retry with
`shouldRetry`. The
[runtime already retries](https://developers.cloudflare.com/durable-objects/best-practices/automatic-retries/) a call
that did not reach the Durable Object, and it never retries an `.overloaded` error.

#### 4.2.3 The units of the binding

The binding has one fixed allowance for each key: `limit` units in each `period`. The library changes the key and the
`delta`, so that this allowance becomes the target rate of one shard:

```text
key     = <ID of shard 0>/<shard>/<second>        a new key for each second
delta   = max(1, floor(limit × min(units, maxUnitsPerSecondPerShard) / maxUnitsPerSecondPerShard))
allowed = ceil(limit / delta)                      requests of these units for one shard and location in one second
```

The table has the values for requests of 1 unit:

| `limit` | `maxUnitsPerSecondPerShard` | `delta` | Allowed per second |
| ------- | --------------------------- | ------- | ------------------ |
| 50,000  | 50                          | 1,000   | 50                 |
| 50,000  | 400                         | 125     | 400                |
| 50,000  | 600                         | 83      | 603                |
| 10,000  | 600                         | 16      | 625                |

-   **One binding serves every group**, whatever its `maxUnitsPerSecondPerShard`, because the key has the group and the
    shard.
-   **The README must recommend a `limit` of 50,000.** `delta` rounds down, so a shard is never hot below the target
    rate. With 50,000, the error is at most 2% from 50 to 1,000 requests/s, and at most 1 request below 50.
-   **The `period` can be 10 or 60**, because the library uses each key for one second only.
-   **Workers that call the same group must use the same `namespace_id`**, because bindings share counts only inside one
    namespace.
-   **The library cannot read the configured `limit`.** An option above the configured value makes shards look hot too
    early. The group then uses more shards than necessary, and at `maxShards` it rejects requests that a shard can take.
    An option below it makes shards look hot too late.
-   **When `limit()` throws, the shard counts as not hot.** `WorkBudget` still protects it.

#### 4.2.4 What the binding does not see

Tests with a deployed Worker in one location (IAD) show how the binding works:

-   `limit()` answers from a local copy of the count on the machine, and updates this copy in the background.
-   The isolates of one machine share the copy. An isolate asked about a used-up key for the first time, after another
    isolate of its machine used the key. The binding refused 56 of these 63 calls.
-   The first call of a machine for a key can pass, because the machine has no count yet: 90 of 128 calls for a used-up
    key.
-   **Machines share their counts too slowly for a key of one second.** In a test with callers on more machines (section 9,
    "The count in the Durable Object"), the counts needed some seconds to become equal. So each machine counts almost
    alone.

So a shard can get more requests than the target rate:

-   **Up to the target rate for each machine in each second**, and at least one request, because the first call of a
    machine can pass. With more machines, the shards reject more requests, and a request needs more sends. In a full
    group, most of the requests then reach a shard before they are rejected. The model of section 8 shares the counts in
    2 ms, so its results are too good for callers on many machines.
-   **The cost of the requests that still run**, above 1 unit, because the caller learns it from the reply.
-   **The target rate for each location**, because locations do not share counts.

#### 4.2.5 `WorkBudget`

`run()` counts 1 unit in the current second. When the shard already used `maxUnitsPerSecond` units, it answers a
rejection. The second is a second of the clock, so up to `2 × maxUnitsPerSecond` units can run around its end. Otherwise
it calls the handler before it yields, and answers the value.

-   When the handler calls `work.reject()`, `run()` answers a rejection with the reason. A handler can use it for a
    limit of its own, for example the bytes that wait for a write. `reject()` throws a private error, which `run()`
    compares by identity. So a rejection of another budget cannot reject this request by accident.
-   When the handler throws another error, `run()` throws it unchanged.

**An `.overloaded` error counts as an overload of the shard, wherever it comes from.** The handler can call another
Durable Object, and that object can be overloaded. When the handler lets this error through, the group grows, and sends
the request again. This is safe for the data, because the requests are idempotent, or `idempotent` is `false`. But more
shards do not help an object that is not a shard, and one request can call it `maxAttempts` times. The library does not
decide this for the application, because a handler can remove the information easily, and nobody can add it again. The
JSDoc and the README must say how: throw a new error with the first one as its `cause`.

**The README must recommend one number for the shard limit and the target rate, when the callers are in one location.**
Two numbers with a fixed ratio are easy to set wrong. With one number, the shard rejects the few requests that the
binding lets pass above it, and each of them needs one more send. A shard limit above the target rate prevents these
sends, but no more requests succeed below the capacity of the group. Section 8 compares the values.

With callers in many locations, a target rate below the shard limit is better, because each location counts its own
requests only. For example, with a shard limit of 400 and two locations with similar traffic, a target rate of 200 keeps
the shard at about 400. The best value depends on the locations of the traffic. The JSDoc of both options and the README
must say this.

`WorkBudget` keeps one counter in memory. After a restart, the counter starts at 0. So the shard can use up to
`maxUnitsPerSecond` more units in that second, and it forgets the units that it carried over.

**The optional `rateLimit` option also counts the units with a rate limiting binding.** The key is
`work-budget/<key>/<second>`, with a `key` that is unique for the Durable Object. The prefix keeps it apart from the keys
of the callers.

-   The count in memory comes first. A request that it rejects does not ask the binding.
-   **Each other request asks the binding for 1 unit, and waits for the answer** before `run()` calls the handler. When
    the binding refuses it, the count in memory becomes full for this second, and the next requests do not ask.
-   `charge()` adds the increase of the cost, and the handler does not wait for it. The binding
    [compares the count before the call](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/) with
    its limit. So it also counts an increase that is more than what is left, and the second is then full.
-   The binding does not know the units that the shard carries into the next seconds, because each second has its own key.
    A restart still loses them.
-   The option is for a Durable Object that restarts often. Without it, a restart gives at most `maxUnitsPerSecond` more
    units one time, and the end of each second can already do this.

#### 4.2.6 The cost of a request

The cost has two counts, because the shard and the binding have different tasks: the shard protects itself, and the
binding sizes the group.

```text
caller   limit(1)
shard    used = used + 1          before the handler
         cost = max(1, sum of the units of all `work.charge(units)` calls)
         used = used + the increase of the cost, in each call
         result.cost = cost
caller   limit(result.cost - 1), when this is above 0
```

-   **The shard counts immediately.** `charge()` adds to the counter while the handler runs, so the shard rejects the
    next request at once. The units also count when the handler then throws an error.
-   **`charge()` takes the full cost.** So the 1 unit from the start of the request is a part of the cost, and the
    shard does not count it again.
-   **The caller counts only the difference.** If it added the full cost after the reply, a request of 1 unit would
    count as 2.
-   **The caller counts the difference in the second of the reply**, because no request asks about an older second.
-   **A rejected request also counts with its cost**, when the handler charged units before `work.reject()`. A failed
    request counts as 1 unit in the binding, because an error has no cost.
-   **The caller cannot give the cost.** It usually does not know it before the reply. Section 5 has the numbers.
-   **The shard carries the units above its limit into the next seconds.** A request of 1,000 units on a shard with a
    limit of 500 uses two seconds. Without this rule, the shard takes new requests while it has work for more than one
    second. The binding does not know these units in the next second, so the shard rejects the requests, and the group
    grows. An application should split a request that costs more than one second.
-   **The library does not measure the cost.** The
    [clock of the runtime](https://developers.cloudflare.com/workers/runtime-apis/performance/) does not advance while
    code uses the CPU.

#### 4.2.7 Rules for applications

The README must give these rules:

-   Make each request idempotent, or set `idempotent` to `false`.
-   Start with one number for `maxUnitsPerSecond` of `WorkBudget` and for `maxUnitsPerSecondPerShard`: the rate that
    the handler can take, from a measurement. Use a smaller `maxUnitsPerSecondPerShard` when the callers are in many
    locations.
-   Use one group for each region when callers are in many regions. Locations do not share counts, and a shard is placed
    near the caller that uses it first.
-   A shard that stores data must drain itself, for example with an alarm. A reader that must find all shards can check
    the indexes below `maxShards`, or each shard can register itself. The callback gets the index of the shard as its
    second argument.
-   Deploy the Durable Object class with `WorkBudget` before, or together with, the first caller. A new RPC method
    that wraps the old one keeps the other callers of the old method unchanged.

#### 4.2.8 Invariants

| Invariant                                                                        | Mechanism                                                      |
| -------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| A second run of a request does no harm.                                          | Requests are idempotent, or `idempotent` is `false`.           |
| A rejected request changed nothing.                                              | An error of any send is thrown, and not a rejection.           |
| A wrong width never changes a result.                                            | The class accepts no key. Any shard can take any request.      |
| A shard starts no request after it used `maxUnitsPerSecond` units.               | `WorkBudget` counts them, and carries the rest over.           |
| A width that is too large halves in each second with a request and no rejection. | Each request starts with half of the recent width.             |
| The isolate memory has a bound.                                                  | At most 1,000 groups, each with three numbers.                 |
| The name of a shard never changes.                                               | `${shardGroupName}-${index}`, the format of `StaticShardedDO`. |

#### 4.2.9 Code layout and compatibility

-   `src/elastic-sharded-do.ts` has `ElasticShardedDO`, `src/rate-limiter.ts` has `RateLimiter`, and
    `src/work-budget.ts` has `WorkBudget` and the types of the results. `src/unit-counter.ts` has the code that they
    share, and the package does not export it.
-   `durable-utils/do-sharding` exports `ElasticShardedDO`, next to `StaticShardedDO`. `src/rate-limit.ts` is the entry
    `durable-utils/rate-limit`, for `RateLimiter`, `WorkBudget`, and later utilities that limit work. A bundler
    removes the classes that an application does not import.
-   No class of the new API crosses an RPC, so no code needs `instanceof`.
-   The entry `durable-utils/elastic-sharded-do` of 0.3.9 stays, and it is the only one with the deprecated names. Each
    entry has its own copy of the classes. So `one()` throws an `ElasticOverloadedError` that is an instance of the class
    of the same entry only.
-   Version 0.4.0 keeps the API of 0.3.9 as deprecated. `src/elastic-deprecated.ts` has its names, and
    `elastic-sharded-do.ts` exports them. `one()` and `tryOne()` use the same private method as `call()`, and `ElasticShard`
    uses `WorkBudget`. `ElasticShard` still removes `.overloaded` from the errors of its handler, as in 0.3.9. To remove
    the old API, delete this file, its export, the old entry, and the two methods. Only `maxRpsPerShard` has no
    deprecated name, because it is an option of the caller, and it changes nothing in the RPC or in the keys of the
    binding.
-   The reply over RPC only gets more properties. So callers and Durable Objects with different versions, or with
    different APIs, work together during a gradual deployment. The result of a Durable Object with 0.3.9 has no `cost`
    and no `rejectedBy`.
-   The binding must accept `delta`: Wrangler 4.157.0 and `@cloudflare/workers-types` 5.20261106.1, or later versions.

#### 4.2.10 Testing

-   **Unit tests** with a binding that gives a fixed answer for each shard: each rule of section 4.2.2, each limit, and
    the return to `minShards`.
-   **Tests in the Workers runtime** with a real Durable Object: a rejection, an `.overloaded` error, a nested
    `.overloaded` error, and other errors. Some tests use the local rate limiting binding.
-   **A simulation test** with the real classes in virtual time, and a model of the binding. It asserts the behavior of
    section 8 at a smaller scale, with isolates that live, and with a new isolate for each request.

#### 4.2.11 Price

-   **The common path** is one `limit()` call and one RPC. A request that costs more than 1 unit needs one more
    `limit()` call. It writes nothing to storage.
-   **A steady group** asks the binding 1.3 to 1.9 times for each request in the simulation, from up to 200 machines. A
    new isolate asks about 9 times for 128 shards, and at most 16 times.
-   **A rejection of a shard** adds one Durable Object request, which is billed, and one round trip. In the simulation,
    2% to 9% of the requests needed one more send with 10 to 50 machines and a target rate of 400. With a target rate of
    50, it was 12% to 23%.

#### 4.2.12 `RateLimiter`

`RateLimiter` gives the same limit and the same costs to a request that must reach one target: one Durable Object, or
another service. It uses the binding, but not the group.

```ts
export class RateLimiter {
    constructor(options: {
        maxUnitsPerSecond: number;
        rateLimit: { binding: RateLimit; limit: number };
        platform?: Pick<Platform, "now">;
    });
    /** Sends one request, when `key` has units left. It never waits, and never retries. */
    call<R>(key: string, send: () => Promise<WorkResult<R>>): Promise<WorkResult<R>>;
}
```

-   **The caller gives the key for each request.** The class knows nothing about the target. So each way to create a stub
    works, one limiter can serve many targets, and one target can have independent limits with more than one key.
-   **The caller must make the key unique**, because all the limiters with one `namespace_id` share the count of a key.
    An empty key, or a value that is not a string, is an error. Otherwise all the requests with a missing key would share
    one count. The keys of a group start with the ID of a Durable Object, so they are different from normal keys.
-   **The callback has no argument**, because the caller already knows the target. For a Durable Object, it returns the
    result of `WorkBudget.run()`. For another service, it makes the result, with the cost that the service reported.
-   **Without `WorkBudget`, only the binding limits the rate**, so the limit is approximate. `WorkBudget` counts in the
    memory of one instance. It is exact in a Durable Object, and not in a Worker, which has many isolates.
-   **A request is sent one time at most.** After a rejection, the target did not apply it. All the errors come from the
    callback, unchanged.
-   **The class does not use `ElasticShardedDO`.** A group keeps its recent width in the isolate, for at most 1,000
    groups. One group for each tenant would remove the widths of the groups that need them.

### 4.3 Open questions

#### 4.3.1 How many machines run a Worker in one location?

Each machine counts almost alone, so the binding can let the target rate pass for each machine. Section 9 has
at most 69 isolates in one location. TODO: measure with the traffic of an application.

## 5. Alternative options

| Option                                                                    | Reason it is not chosen                                                                                                                                                                                                                                                      |
| ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A Durable Object or KV record that stores the width                       | It is one more part to deploy, and one object on the scaling path.                                                                                                                                                                                                           |
| Work without the binding, from rejections only                            | Each isolate must learn the width from failed sends. The Durable Object must also estimate the demand of the group, and the caller must send its width with each request.                                                                                                    |
| Each isolate keeps a width, and halves it after 30 s of low load          | Two hot shards by accident double the width for 30 s, so a burst used two times more shards in the simulation (section 8).                                                                                                                                                   |
| No memory in the isolate: each request starts at `minShards`              | Each request asks the binding about 9 times for 128 shards. With many machines, the first shards get one more request from each of them (section 8).                                                                                                                         |
| The shard sends its units to the binding in the background, every 10 ms   | It has the largest throughput, but it needs two times more code, a timer, and a special case for the first second of an instance. A question for each request uses about 1% of the time at 400 requests/s (section 9).                                                       |
| Pick from all the indexes after a growth                                  | The lower half is hot, so requests double the width by accident. The group used two to four times more shards, and failed requests below its capacity (section 8).                                                                                                           |
| A longer key than one second                                              | A shard that used its budget early does nothing until the key changes. With a full group and 5 s, a third of the capacity stayed in use on the platform.                                                                                                                     |
| A low `limit`, and more than one binding key for each shard               | Each key fills separately, so some keys are full before the budget is used. The first call of a machine can pass for each key. On the platform, 5 keys gave 37% more sends to a full group.                                                                                  |
| Only the binding, with no limit in the shard                              | The binding counts one location only, and each machine counts almost alone. It cannot protect a shard.                                                                                                                                                                       |
| The Durable Object throws an error for a rejection                        | The runtime keeps the properties of an error only with a compatibility date from 2026-04-21, or with a flag.                                                                                                                                                                 |
| Set `maxAttempts` to 1 for a request that is not idempotent               | Rejections then never make the group grow, although a rejected request is safe to send again.                                                                                                                                                                                |
| A second send at the same width before a rejection doubles it             | A bad request that all shards reject makes the group grow less, and the group uses fewer shards. But with 1% of the requests at 1,000 units, 1% to 3% of the requests failed in the simulation, and none without this rule. Each request also needed 2.0 sends, and not 1.4. |
| The caller gives an estimate of the cost before the send                  | The caller usually does not know it, and `cost` then has two meanings. In the simulation of section 8, an exact estimate changed the shards only with a round trip of 200 ms (32 and not 64), and removed about one question for each request.                               |
| Only the caller counts the cost, after the reply                          | The shard then accepts too much work. In a prototype, the p99 latency was 2.4 s, and 75 ms when the shard counts too (section 8).                                                                                                                                            |
| The shard forgets the units above its limit when the second ends          | With 1% of the requests at 1,000 units and a limit of 500, only 43.5% of the requests finished in the 11 s after the start of the measurement in a prototype.                                                                                                                |
| `ElasticShardedDO` with `maxShards` 1 for one Durable Object              | The object must have the name `${shardGroupName}-0`, and each one uses an entry of the recent widths.                                                                                                                                                                        |
| `RateLimiter` with a Durable Object ID, or a namespace and a name         | Then it cannot limit another service, and one Durable Object cannot have independent limits.                                                                                                                                                                                 |
| `RateLimiter` with a stub, and a callback that gets the stub              | The caller writes the stub two times, and it looks as if the callback could get another one.                                                                                                                                                                                 |
| An overload error for the caller, and two methods that throw or return it | The same rejection then has two forms, and the caller must know which method uses which one. An overload is a normal answer of a rate limiter.                                                                                                                               |
| A wrapper that has the methods of the stub                                | The types of generic RPC methods are lost, and TypeScript fails with "excessively deep" types.                                                                                                                                                                               |
| The name `maxComputeUnits`                                                | It does not say that the value is a rate, and a unit is not always CPU work.                                                                                                                                                                                                 |
| A shard limit of two times the target rate                                | The application must then know and keep a ratio between two numbers in two places.                                                                                                                                                                                           |
| A largest width of `minShards × 2^k`                                      | With a `maxShards` of 48, the group used only 32 shards, and failed 16% of the requests that 48 shards can take in the simulation.                                                                                                                                           |
| `run()` removes `.overloaded` from the errors of the handler              | The caller loses the information, and an error that then has only `.retryable` looks like one that it can retry.                                                                                                                                                             |
| Send to a hot shard when the width cannot grow                            | A full group then gets the full volume of an attack.                                                                                                                                                                                                                         |

## 6. Frequently asked questions

**Why does `call()` accept no partition key?** A key means that a request must reach one shard. A group that changes its
width cannot keep that promise.

**What happens when the group is at `maxShards`, and still overloaded?** `call()` returns a rejection for each request
that finds no shard, and the application can answer 429 or 503. It throws the error when the runtime threw an
`.overloaded` error for one of the sends. Most of these requests reach no shard, when the callers
run on few machines (section 4.2.4).

**What happens when the shards are slower than the target rate?** They reject, or the runtime throws `.overloaded`. Each
rejection doubles the width of the request, so the group uses more shards. With shards at half of the target rate, no
request failed in the simulation, and each request needed 1.27 sends. With `idempotent` set to `false`, only a rejection
makes the group grow. The shard limit must then be below the rate that overloads the runtime.

**What happens when one shard rejects all the time?** A rejected request goes to another shard (section 8). But a
rejection doubles the width, so a busy isolate does not shrink fully. So the group can stay larger than necessary. When
the shard throws another error, `shouldRetry` must accept it. Otherwise the request fails, also when each request picks
this shard first.

**Can an application change `minShards`, `maxShards`, `maxUnitsPerSecondPerShard`, or `maxUnitsPerSecond` later?** Yes,
because no shard stores them.

## 7. References

-   [Durable Objects: error handling](https://developers.cloudflare.com/durable-objects/best-practices/error-handling/)
-   [Durable Objects: automatic
    retries](https://developers.cloudflare.com/durable-objects/best-practices/automatic-retries/)
-   [Durable Objects: overload errors](https://developers.cloudflare.com/durable-objects/observability/troubleshooting/)
-   [Workers: rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)
-   [Workers RPC: error handling](https://developers.cloudflare.com/workers/runtime-apis/rpc/error-handling/)
-   [FokosDB PR 55: a Pub/Sub example with elastic tiers](https://github.com/lambrospetrou/fokosdb/pull/55)
-   [FokosDB: dynamic transaction coordinator pool](https://github.com/lambrospetrou/fokosdb/blob/main/docs/agent-plans/2026-08-31-dynamic-transaction-coordinator-pool.md)

## 8. Appendix: simulation results

The classes of the library ran in virtual time. The model of the binding has the properties of section 4.2.4, with a
delay of 2 ms. These results show how the width behaves. They do not show production latency.
In the tables of sections 8 and 9, a failed request is one that no shard took: `call()` rejected it, or threw an error.

If a table does not say otherwise, the target rate and the shard limit are 50 requests/s, the round trip is 20 ms,
`minShards` is 1, `maxShards` is 1,024, and 50 isolates run on 50 machines. A burst goes from 150 to 4,000 requests/s
for 10 s. It needs 80 shards, so 128 is the smallest sufficient width. A target rate of 50 is a difficult case, because
the requests that the binding lets pass are a large part of it. Each row is from 2 runs with different random values.

**Different conditions:**

| Scenario                                               | Failed | Sends for each request | Questions for each request | Shards used | Largest rate at one shard |
| ------------------------------------------------------ | ------ | ---------------------- | -------------------------- | ----------- | ------------------------- |
| Burst                                                  | 0%     | 1.23                   | 1.4                        | 128         | 106 requests/s            |
| Burst, a new isolate for each request                  | 0.01%  | 1.57                   | 9.2                        | 128         | 108 requests/s            |
| Burst, 10 machines                                     | 0%     | 1.12                   | 1.5                        | 128         | 64 requests/s             |
| Burst to 16,000 requests/s, target 400                 | 0%     | 1.09                   | 1.7                        | 64          | 474 requests/s            |
| Burst to 16,000 requests/s, target 400, 200 machines   | 0%     | 1.20                   | 1.7                        | 64          | 629 requests/s            |
| Burst to 16,000 requests/s, target 400, 1,000 machines | 0.1%   | 1.36                   | 1.6                        | 64          | 1,420 requests/s          |
| Burst from 5 locations                                 | 0.02%  | 1.30                   | 1.3                        | 128         | 300 requests/s            |
| Burst from 200 machines                                | 0.1%   | 1.30                   | 1.4                        | 128         | 252 requests/s            |
| Burst from 1,000 machines, 8 s                         | 2.4%   | 1.66                   | 1.8                        | 128         | 988 requests/s            |
| 500 requests/s from 1,000 machines, 30 s               | 1.1%   | 1.92                   | 2.0                        | 16          | 407 requests/s            |
| 1,000 requests/s, 30 s                                 | 0%     | 1.21                   | 1.3                        | 32          | 103 requests/s            |
| 20 requests/s, 60 s                                    | 0%     | 1.00                   | 1.0                        | 1           | 20 requests/s             |
| 1,000 requests/s, each shard rejects above 25          | 0%     | 1.27                   | 1.3                        | 64          | 97 requests/s             |
| 1,000 requests/s, shard 0 rejects each request         | 0%     | 1.28                   | 1.4                        | 32          | 102 requests/s            |

"Failed" is 0% below 0.01%. "Largest rate" counts the rejected requests too.

**The shard limit.** The values are the shard limit divided by the target rate. The columns have the sends for each
request:

| Shard limit | Target 50 | Target 50: shards used | Target 400 | Target 400, 200 machines |
| ----------- | --------- | ---------------------- | ---------- | ------------------------ |
| 1           | 1.23      | 128                    | 1.09       | 1.20                     |
| 1.5         | 1.15      | 64 to 83               | 1.00       | 1.00                     |
| 2           | 1.00      | 64                     | 1.00       | 1.00                     |

A higher limit needs fewer sends, and fewer shards, because each shard takes more than the target rate. No request
failed in any of these runs, except for less than 0.01%.

**Shrink.** After the burst, at 150 requests/s, the group used 76 to 107 shards in the first 5 s, 7 to 8 in the next 5
s, and then 4. With 200 machines and only 20 requests/s after the burst, it still used 23 to 33 shards after 15 to 20 s,
and 8 to 13 after 55 to 60 s, because each isolate has few requests.

**A slow binding.** A longer delay lets more requests pass before the machine knows the count:

| Delay  | Isolates                   | Sends for each request | Failed | Largest rate at one shard |
| ------ | -------------------------- | ---------------------- | ------ | ------------------------- |
| 2 ms   | 50                         | 1.23                   | 0%     | 106 requests/s            |
| 20 ms  | 50                         | 1.23                   | 0%     | 174 requests/s            |
| 100 ms | 50                         | 1.25                   | 0.03%  | 298 requests/s            |
| 100 ms | a new one for each request | 2.07                   | 1.8%   | 544 requests/s            |

**The pick after a growth.** This design picks from the new indexes only. The other rule picks from all the indexes that
the request did not try:

| Scenario                                      | Shards used: new | Shards used: all | Failed: new | Failed: all | Sends: new | Sends: all |
| --------------------------------------------- | ---------------- | ---------------- | ----------- | ----------- | ---------- | ---------- |
| Burst                                         | 128              | 325 to 353       | 0%          | 0.01%       | 1.23       | 1.10       |
| Burst, 10 machines                            | 128              | 298 to 430       | 0%          | 0%          | 1.12       | 1.03       |
| Burst to 16,000 requests/s, target 400        | 64               | 129 to 261       | 0%          | 0%          | 1.09       | 1.03       |
| 1,500 requests/s, 10 machines, `maxShards` 32 | 32               | 32               | 0%          | 1.5%        | 1.10       | 1.09       |
| Burst from 5 locations                        | 128              | 431 to 492       | 0.02%       | 0.2%        | 1.30       | 1.16       |
| Burst from 200 machines                       | 128              | 319 to 327       | 0.1%        | 0.4%        | 1.30       | 1.24       |

The new indexes need more sends, because the group has fewer shards.

**The memory of the isolate.** Without it, each request starts at `minShards`:

| Scenario                               | Questions: with | Questions: without | Sends: with | Sends: without | Failed: with | Failed: without |
| -------------------------------------- | --------------- | ------------------ | ----------- | -------------- | ------------ | --------------- |
| Burst                                  | 1.4             | 9.2                | 1.23        | 1.57           | 0%           | 0.01%           |
| Burst to 16,000 requests/s, target 400 | 1.7             | 7.5                | 1.09        | 1.10           | 0%           | 0%              |
| Burst from 5 locations                 | 1.3             | 8.1                | 1.30        | 2.75           | 0.02%        | 0.5%            |
| Burst from 1,000 machines              | 1.8             | 6.5                | 1.66        | 3.36           | 2.4%         | 28%             |

An isolate that keeps its width until 30 s of low load used 256 shards in the burst, and still more than 200 shards 10 s
after it. This run had a shard limit of two times the target rate.

**The cost of a request.** Each shard does one request at a time, and 1 unit is 1 ms of work. The load is 10,000 units/s
from 20 machines, and each request costs 10 units. The target rate and the shard limit are 500 units/s, so 20 shards are
necessary. The measurement starts after 4 s and has 8 s of requests.

| Who counts the cost | Round trip | Shards used | Sends for each request | Questions for each request | p99 latency         |
| ------------------- | ---------- | ----------- | ---------------------- | -------------------------- | ------------------- |
| Nobody              | 20 ms      | 2           | 1.00                   | 1.5                        | No request finished |
| Shard               | 20 ms      | 64          | 1.17                   | 1.2                        | 70 ms               |
| Shard and reply     | 20 ms      | 32          | 1.18                   | 2.3                        | 75 ms               |
| Shard               | 200 ms     | 64          | 1.20                   | 1.2                        | 426 ms              |
| Shard and reply     | 200 ms     | 64          | 1.21                   | 2.5                        | 429 ms              |

No request failed, but in the first row no request finished in time. The count of the shard protects it, and the count
of the binding keeps the group small. The model has no overload errors of the runtime. With 1% of the requests at 1,000
units and the others at 1 unit, each request finished when the shard and the reply counted the cost, but the group used
185 to 238 shards.

**A full group.** 4,000 requests/s for 8 s, which is 32,000 requests:

| `maxShards` | Machines | Capacity in 8 s | Successful | Failed with no send | Failed after a send | Sends for each request |
| ----------- | -------- | --------------- | ---------- | ------------------- | ------------------- | ---------------------- |
| 32          | 50       | 12,800          | 13,361     | 14,961              | 3,675               | 0.84                   |
| 8           | 50       | 3,200           | 3,343      | 27,159              | 1,497               | 0.24                   |
| 8           | 200      | 3,200           | 3,341      | 22,904              | 5,754               | 0.56                   |
| 8           | 1,000    | 3,200           | 3,340      | 6,979               | 21,609              | 1.84                   |

The group always serves its full capacity. With 1,000 machines and a target rate of 50, the binding cannot protect a
full group, and only the shard limit does.

## 9. Appendix: results on the Cloudflare platform

A deployed Worker ran the classes on 2026-12-25. A load generator sent the requests in groups of 20 over HTTP. Each
handler used 0.3 ms of CPU and wrote nothing to storage. If the text does not say otherwise, the callers were in one
location (IAD) in 5 to 69 isolates, and the target rate and the shard limit were 50 requests/s.

**Bursts.** From 150 to 4,000 requests/s for 10 s, with 40,000 requests. The values are the mean of 3 runs, except for
`maxShards` 100 with 1 run. The group needs 80 shards at a target rate of 50, and 10 at a target rate of 400.

| Scenario                                                     | Successful | Failed with no send | Failed after a send | Sends for each request | Questions for each request | Shards used |
| ------------------------------------------------------------ | ---------- | ------------------- | ------------------- | ---------------------- | -------------------------- | ----------- |
| Target rate 400                                              | 100%       | 0                   | 0                   | 1.10                   | 1.6                        | 16          |
| Target rate 50                                               | 99.98%     | 0                   | 6                   | 1.20                   | 1.6                        | 128         |
| The same, and a full shard gives only an `.overloaded` error | 99.99%     | 0                   | 2                   | 1.19                   | 1.5                        | 128         |
| The same, and no memory between requests                     | 99.9%      | 0                   | 47                  | 1.50                   | 9.3                        | 128         |
| Target rate 50, `maxShards` 100                              | 99.97%     | 0                   | 12                  | 1.24                   | 1.9                        | 100         |
| Target rate 50, `maxShards` 32                               | 42.3%      | 19,780              | 3,306               | 0.64                   | 4.4                        | 32          |
| Target rate 50, one group for callers in 3 regions           | 97.9%      | 0                   | 839                 | 1.75                   | 1.9                        | 156 to 256  |

-   **The shards were protected.** One shard got up to 455 requests in one second from one location at a target rate of
    50, and it never ran more than 50.
-   **A full group served its full capacity.** With `maxShards` 32, 16,914 requests succeeded, and the capacity in 10 s
    is 16,000. 86% of the failed requests reached no shard.
-   **The start of a burst is the slow part.** At a target rate of 400, the median latency was 126 to 167 ms in the
    first 500 ms, which includes the start of new Durable Objects. After 2 s, it was 18 to 53 ms, and 92% to 93% of the
    requests succeeded with the first send.
-   **Use one group for each region.** Each location counted its own requests, so the first shards got the target rate
    from each location, and they rejected them. In the first second of the burst, 13% to 17% of the requests failed.

**Growth and shrink.** 1,000, 4,000, and 1,000 requests/s for 10 to 15 s each: no request failed, and the group used 32,
128, and 58 shards at the end of each part. From 800 to 20 requests/s: 31 shards, then 13 in the first 3 s, 4 in the
next 3 s, and then 1. An isolate that had no request for some seconds used up to 12 shards for a short time after its
next request.

**The shard limit.** With a shard limit of two times the target rate, the same bursts at a target rate of 50 needed 1.01
sends for each request, and 1.09 with no memory between requests. No request failed.

**The count in the Durable Object.** On 2026-12-29, callers in IAD and LHR sent 400 requests/s from each location to one
Durable Object in IAD or EWR, through `RateLimiter`. The limit of the callers and of `WorkBudget` was 200 requests/s. Each
row has 33 s of requests from 3 runs: 26,400 requests, and a capacity of 6,600. "Restarts" are one `ctx.abort()` in each
second, at different times of the second. "Callers" are the caller Durable Objects in each location, which start one
Worker invocation for each request.

| `WorkBudget`       | Callers | Restarts | Rejected by the callers | Rejected by the Durable Object | Accepted | Above the limit for each restart: mean (largest) |
| ------------------ | ------- | -------- | ----------------------- | ------------------------------ | -------- | ------------------------------------------------ |
| Memory             | 8       | No       | 0                       | 19,757                         | 6,600    |                                                  |
| Memory and binding | 8       | No       | 1,529                   | 18,242                         | 6,600    |                                                  |
| Memory             | 1       | No       | 13,134                  | 6,666                          | 6,600    |                                                  |
| Memory and binding | 1       | No       | 13,134                  | 6,666                          | 6,600    |                                                  |
| Memory             | 8       | Yes      | 1,034                   | 14,536                         | 10,774   | 139 (200)                                        |
| Memory and binding | 8       | Yes      | 1,529                   | 18,179                         | 6,627    | 0.9 (1)                                          |
| Memory             | 1       | Yes      | 13,134                  | 5,037                          | 8,200    | 53 (179)                                         |
| Memory and binding | 1       | Yes      | 13,134                  | 6,635                          | 6,619    | 0.6 (1)                                          |

-   **Without a restart, the binding in the Durable Object changes nothing.** It refused 0 of 14,480 questions.
-   **With a restart, the binding keeps the limit.** This was also true when a deployment restarted the Durable Object: with
    a limit of 100, the mean above the limit was 1.0 in 24 restarts with the binding, and 39 in 35 restarts without it.
    No test moved a Durable Object to another machine. There, the binding probably does not know the count in time.
-   **The callers of one location did not share their counts in one second.** 8 caller Durable Objects with 50 requests/s
    each passed 400 requests/s at a limit of 200, in both locations. With one key for 20 s, they passed 608 and 808
    requests before the key was used up.

**Units in the background.** The same test, with 8 callers in each location, compared the library with a prototype that
sends the units in the background. The library asks for each request. "Questions" are for one run of 12 s without a
restart, with 2,400 requests that the Durable Object accepts.

| The Durable Object asks the binding | Questions | Above the limit for each restart: mean (largest) | Restarts |
| ----------------------------------- | --------- | ------------------------------------------------ | -------- |
| Never                               | 0         | 126 to 144 (200)                                 | 90       |
| For each request, and waits         | 2,425     | 0.9 (1)                                          | 30       |
| In the background, no timer         | 2,435     | 0.9 (1)                                          | 30       |
| In the background, 0 ms             | 1,952     | 1.1 (5)                                          | 30       |
| In the background, 10 ms            | 455       | 2.3 (10)                                         | 60       |
| In the background, 50 ms            | 261       | 6.6 (34)                                         | 30       |

All of them accepted exactly the limit without a restart.

**The largest throughput of one Durable Object.** 8 Durable Objects in the same location sent 256 requests at the same
time, to a handler that does nothing, with a limit that they did not reach. The values are the median of 3 runs of 3 s.

| The Durable Object asks the binding | IAD              | LHR              | Time of one `run()` |
| ----------------------------------- | ---------------- | ---------------- | ------------------- |
| Never                               | 3,840 requests/s | 3,499 requests/s | 1 to 2 µs           |
| For each request, and waits         | 2,987 requests/s | 3,157 requests/s | 19 to 34 µs         |
| In the background, 10 ms            | 4,024 requests/s | 3,755 requests/s | 1 to 2 µs           |

The runs of one row differ by up to 25%, so the first and the last row are equal. At 400 requests/s, a question for each
request uses about 1% of the time of the Durable Object.

**The jurisdiction.** With `jurisdiction` set to `"eu"`, `ctx.id.jurisdiction` in the shard was `"eu"`.

**The time of a question.** In one measurement, 400 `limit()` calls one after the other, and one call to a Durable
Object, took 12 ms in total. The Durable Object call alone took 3 to 4 ms. So one `limit()` call takes about 0.02 ms.
