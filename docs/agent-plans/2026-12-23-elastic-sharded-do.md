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
requests of each shard. `ElasticShard` is a helper for the Durable Object class.

### 1.1 Glossary

-   **Group** — the Durable Objects of one `shardGroupName` in one namespace.
-   **Shard** — one Durable Object of a group, with an index from 0.
-   **Width** — the number of shards that a request can use. The request picks from indexes below it.
-   **Caller** — one Worker isolate that uses a group.
-   **Target rate** — `maxRpsPerShard`, the rate at which the callers stop to use a shard for the current second.
-   **Shard limit** — `maxRps` of `ElasticShard`, the requests that a shard runs in one second at most.
-   **Hot shard** — a shard for which the binding says that it reached the target rate in this second.
-   **Refusal** — an answer that says that the shard is overloaded and did not apply the request.

## 2. Goals and requirements

### 2.1 In scope

1. A group must grow and shrink with its traffic, with no deploy and no operator.
2. No Durable Object, and no other component of the application, can be a coordinator of the group size.
3. A request must find another shard, or a larger width, without a send to a hot shard. The width that one request can
   reach must have no limit except `maxShards`.
4. The size of the group must not depend on the memory of an isolate, because an isolate can live for one request only.
5. When the group is at `maxShards`, most of the requests that it cannot serve must fail before a send. Section 4.2.4
   has the condition.
6. A refusal and a runtime error with `.overloaded === true` must be the same signal.
7. A Durable Object must get no extra argument from the library, and must need no storage for it.

### 2.2 Out of scope

-   **Work with a key that must reach one shard.** Use `StaticShardedDO`.
-   **Use without a rate limiting binding.** An isolate alone cannot know the rate of a shard.
-   **Finding data that shards stored.** A shard above the width gets no new requests. When it holds data, the
    application must drain it, for example with an alarm (section 4.2.6).
-   **A global concurrency limit.** More shards do not help when the bottleneck is a service behind them.
-   **An elastic ingest layer for `ShardedReducerDO`.** It can use this class later.

## 3. Milestones

1. **The classes.** `ElasticShardedDO` and `ElasticShard`, exported from `durable-utils/elastic-sharded-do`.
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
       at maxShards, 4 hot    -> fail
       not hot                -> send ─────────────────────> shard 0   shard 1   shard 2   shard 3   (4..7 not used)
  4. reply: a value, or a refusal <───────────────────────── ElasticShard counts the request, and runs the handler
       refusal                -> double the width, and pick from the new indexes, at most `maxAttempts` sends
```

-   **Growth moves no data.** The width doubles, so the indexes of a smaller width stay in use.
-   **The binding is the shared knowledge.** All the isolates of one Cloudflare location see the same counts. So the
    first request of a new isolate finds the right width without a send.
-   **Shrink needs no signal.** Each request tries half of the recent width first. When half of the shards are enough,
    the requests stay there, and the width halves in each second that has a request.
-   **The reply has one fact for the scaling:** the shard took the request, or it refused it.
-   **A shard protects itself.** The binding is not exact (section 4.2.4), so `ElasticShard` has the exact limit.

#### 4.1.1 The API

In the Durable Object class:

```ts
import { DurableObject } from "cloudflare:workers";
import { ElasticShard, type ElasticReply } from "durable-utils/elastic-sharded-do";

export class DelayBucketDO extends DurableObject<Env> {
    #shard = new ElasticShard({ maxRps: 400 });

    async add(messages: Message[]): Promise<ElasticReply<{ count: number }>> {
        return this.#shard.run(async () => {
            await this.#commit(messages);
            return { count: messages.length };
        });
    }
}
```

In the Worker, or in another Durable Object:

```ts
import { ElasticShardedDO } from "durable-utils/elastic-sharded-do";

const buckets = new ElasticShardedDO(env.DELAY_BUCKET_DO, {
    shardGroupName: `delay/${topic}/${region}`,
    maxRpsPerShard: 400,
    rateLimit: { binding: env.ELASTIC_RATE_LIMITER, limit: 50_000 },
});

const { count } = await buckets.one((stub) => stub.add(messages));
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
    /** The target rate of each shard, for each location. `maxRps` of `ElasticShard`, or less with many locations. */
    maxRpsPerShard: number;
    /** `limit` must have the same value as `simple.limit` in the Wrangler configuration. */
    rateLimit: { binding: RateLimit; limit: number };
    /** The smallest width. Defaults to 1. */
    minShards?: number;
    /** The width never goes above this value. Defaults to 1,024. */
    maxShards?: number;
    /** The largest number of sends for one request. Defaults to 4. */
    maxAttempts?: number;
    /** With `false`, an `.overloaded` error of the runtime is not a refusal. Defaults to `true`. */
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
    /** Sends one request to one shard, and tries other shards after a refusal. */
    one<R>(doer: ElasticDoer<T, R>, options?: TryOneOptions): Promise<R>;
    /** The same as `one()`, but it returns the error. */
    tryOne<R>(doer: ElasticDoer<T, R>, options?: TryOneOptions): Promise<TryResult<R>>;
    /** The stub of one shard, for a later request that must reach the same shard, such as an ack. */
    stub(shard: ShardId): DurableObjectStub<T>;
    /** The width that this isolate used last, for logs and metrics. */
    get width(): number;
}

export type ElasticDoer<T, R> = (stub: DurableObjectStub<T>, shard: ShardId) => Promise<ElasticReply<R>>;

/** The functions of the shared `Platform` that `ElasticShardedDO` uses. */
export type ElasticPlatform = Pick<Platform, "now" | "random">;

/** The only type that crosses the RPC. With `ok: false`, the shard did not apply the request. */
export type ElasticReply<R> = { ok: true; value: R } | { ok: false };

export class ElasticShard {
    constructor(options: { maxRps: number; platform?: Pick<ElasticPlatform, "now"> });
    run<R>(handler: () => R | Promise<R>): Promise<ElasticReply<R>>;
}

/** A handler throws this to refuse a request after it started. The handler must not have changed anything. */
export class ElasticRefusal extends Error {}

/** The request found no shard that can take it. `overloaded` is `true`. */
export class ElasticOverloadedError extends Error {}
```

`TryOneOptions`, `TryResult`, and `ShardId` come from `do-sharding.ts`. A growth sets the width to
`min(2 × width, maxShards)`, so the group can use exactly `maxShards` shards.

The jurisdiction is not an option of `get()`, so it is an option of its own. `Platform` is the interface of
`durable-utils/platform`, which all the utilities share. Each utility accepts only the functions that it uses, so a new
function in `Platform` does not break the applications that give a smaller object.

The constructor must reject a number that is not a positive integer, a `maxShards` below `minShards`, a `limit` below
`maxRpsPerShard`, and a missing binding.

#### 4.2.2 One request

```text
first = 0, width = max(minShards, ceil(recent width / 2)), tried = {}, sends = 0, hot = 0
loop:
  pick     a random index from `first` to `width - 1` that is not in `tried`, and add it to `tried`
  ask      the binding (no send)
             hot                                     -> hot = hot + 1
             not hot                                 -> send to the shard, sends = sends + 1
  send       value                                   -> return it
             refusal                                 -> refused
             `.overloaded` error, with `idempotent`  -> refused
             any other error                         -> throw it, unless `shouldRetry` accepts it
  then     refused, or hot = 2, or all indexes tried -> when width < maxShards:
                                                        first = width, width = min(2 × width, maxShards),
                                                        hot = 0
           all new indexes tried at maxShards        -> first = 0
           hot = 4 at maxShards, or all indexes from 0 tried at maxShards, or sends = maxAttempts
                                                     -> throw ElasticOverloadedError, or the error of this
                                                        send that `shouldRetry` accepted
```

-   **After a growth, the request picks only from the new indexes.** Each second starts with half of the necessary
    width, so the lower half fills up first. A new pick from the lower half is then hot most of the time. It would
    double the width again with no need, or fail a request when the upper half has capacity (section 8).
-   **At `maxShards`, the request uses the lower indexes again** when it tried all the new ones, and sends are left.
    Otherwise, a group with a `maxShards` just above its width would refuse a request while it has free shards.
-   **The pick is uniform** over the indexes that the request can use at that time.
-   **The load is not even.** The lower half of the width runs at about the target rate, and the upper half gets the
    rest.
-   **One hot shard can be an accident**, so the width doubles after two.
-   **A refusal doubles the width at once**, because a send has a real cost.
-   **A request never goes to the same shard again**, also when `shouldRetry` accepts an error. So one broken shard
    cannot fail a request that accepts a retry.
-   **`maxAttempts` limits the sends.** A question to the binding is not a send. From 1 to 1,024 shards, one request
    asks the binding at most 22 times before its first send.
-   **`maxAttempts` must be 2 or more in practice.** With 1, a refused request cannot reach the larger width. When the
    binding sees no hot shard, the group then never grows.
-   **`ElasticOverloadedError`** has `overloaded` set to `true`. Its `cause` is the last error that a send threw, when
    there is one. Its message has the number of sends. After 0 sends, the request reached no shard.
-   **A reply that is not an `ElasticReply` returns a `TypeError`**, and causes no retry. This can happen when a new
    Worker calls a Durable Object that still runs the old code.

There is no wait between two attempts, because the next attempt goes to another shard.

**The recent width** is one number for each group in the memory of the isolate: the largest width that a request needed
in this second, or in the last second before it that had a request. It only decides where the next request starts. A
value that is too low costs questions to the binding. A value that is too high halves in each second in which this
isolate has a request, and no shard refuses one. So an isolate with few requests shrinks slowly. The numbers are in a
module-level map, because a Worker can create an `ElasticShardedDO` for each request. The map holds at most 1,000
groups, and it removes the group with the oldest last use.

**Requests must be idempotent.** A retry goes to another shard, so the second shard cannot know what the first one did.
A refusal shows that the handler changed nothing. An `.overloaded` error gives no such guarantee. The
[documented messages](https://developers.cloudflare.com/durable-objects/observability/troubleshooting/) all describe
queued requests, but the documentation does not say that the handler never started.

One request can therefore run on two shards. For example, the reader of the data can use a request ID to drop
duplicates. An application that cannot accept a second run must set `idempotent` to `false`. A refusal still sends the
request to another shard, because the first shard did not apply it. The caller gets the `.overloaded` errors, and
`ElasticOverloadedError` then shows that no shard applied the request, unless `shouldRetry` accepted an error.

After any other error, it is more likely that the handler ran. So the application must allow this retry with
`shouldRetry`. The
[runtime already retries](https://developers.cloudflare.com/durable-objects/best-practices/automatic-retries/) a call
that did not reach the Durable Object, and it never retries an `.overloaded` error.

#### 4.2.3 The units of the binding

The binding has one fixed allowance for each key: `limit` units in each `period`. The library changes the key and the
`delta`, so that this allowance becomes the target rate of one shard:

```text
key     = <ID of shard 0>/<shard>/<second>        a new key for each second
delta   = floor(limit / maxRpsPerShard)
allowed = ceil(limit / delta)                      requests for one shard and one location in one second
```

| `limit` | `maxRpsPerShard` | `delta` | Allowed per second |
| ------- | ---------------- | ------- | ------------------ |
| 50,000  | 50               | 1,000   | 50                 |
| 50,000  | 400              | 125     | 400                |
| 50,000  | 600              | 83      | 603                |
| 10,000  | 600              | 16      | 625                |

-   **One binding serves every group**, whatever its `maxRpsPerShard`, because the key has the group and the shard.
-   **The README must recommend a `limit` of 50,000.** `delta` rounds down, so a shard is never hot below the target
    rate. With 50,000, the error is at most 2% from 50 to 1,000 requests/s, and at most 1 request below 50.
-   **The `period` can be 10 or 60**, because the library uses each key for one second only.
-   **Workers that call the same group must use the same `namespace_id`**, because bindings share counts only inside one
    namespace.
-   **The library cannot read the configured `limit`.** An option above the configured value makes shards look hot too
    early. The group then uses more shards than necessary, and at `maxShards` it fails requests that a shard can take.
    An option below it makes shards look hot too late.
-   **When `limit()` throws, the shard counts as not hot.** `ElasticShard` still protects it.

#### 4.2.4 What the binding does not see

Tests with a deployed Worker in one location (IAD) show how the binding works:

-   `limit()` answers from a local copy of the count on the machine, and updates this copy in the background. The update
    takes about 2 ms at a low load.
-   The isolates of one machine share the copy. An isolate asked about a used-up key for the first time, after another
    isolate of its machine used the key. The binding refused 56 of these 63 calls.
-   The first call of a machine for a key can pass, because the machine has no count yet: 90 of 128 calls for a used-up
    key.

So a shard can get more requests than the target rate:

-   **About one more for each machine in each second.** With more machines than `maxRpsPerShard` in one location, the
    shards refuse more requests, and a request needs more sends. In a full group, most of the requests then reach a
    shard before they fail (section 8).
-   **The target rate for each location**, because locations do not share counts.

#### 4.2.5 `ElasticShard`

`run()` counts the request in the current second. When the shard already ran `maxRps` requests in this second, it
answers a refusal. The second is a second of the clock, so up to `2 × maxRps` requests can run around its end. Otherwise
it calls the handler before it yields, and answers the value.

-   When the handler throws `ElasticRefusal`, `run()` answers a refusal. A handler can use it for a limit of its own,
    for example the bytes that wait for a write.
-   When the handler throws another error, `run()` removes its `.overloaded` property, and throws it again.

**The second rule is necessary for correctness.** The handler can call another Durable Object, and that object can be
overloaded. Its error then reaches the caller with the same `.overloaded` property. Without the rule, the caller sends a
request again that already ran, and grows a group that is not the bottleneck.

**The README must recommend one number for the shard limit and the target rate, when the callers are in one location.**
Two numbers with a fixed ratio are easy to set wrong. With one number, the shard refuses the few requests that the
binding lets pass above it, and each of them needs one more send. A shard limit above the target rate prevents these
sends, but no more requests succeed below the capacity of the group. Section 8 compares the values.

With callers in many locations, a target rate below the shard limit is better, because each location counts its own
requests only. For example, with a shard limit of 400 and two locations with similar traffic, a target rate of 200 keeps
the shard at about 400. The best value depends on the locations of the traffic. The JSDoc of both options and the README
must say this.

`ElasticShard` keeps one counter in memory. After a restart, the counter starts at 0.

The property is also removed when the application set it on its own error. The JSDoc of `ElasticShard` and `run()`, and
the README, must say this. A handler refuses a request with `ElasticRefusal` only.

#### 4.2.6 Rules for applications

The README must give these rules:

-   Make each request idempotent, or set `idempotent` to `false`.
-   Start with one number for `maxRps` of `ElasticShard` and for `maxRpsPerShard`: the rate that the handler can take,
    from a measurement. Use a smaller `maxRpsPerShard` when the callers are in many locations.
-   Use one group for each region when callers are in many regions. Locations do not share counts, and a shard is placed
    near the caller that uses it first.
-   A shard that stores data must drain itself, for example with an alarm. A reader that must find all shards can check
    the indexes below `maxShards`, or each shard can register itself. The callback gets the index of the shard as its
    second argument.
-   Deploy the Durable Object class with `ElasticShard` before, or together with, the first caller. A new RPC method
    that wraps the old one keeps the other callers of the old method unchanged.

#### 4.2.7 Invariants

| Invariant                                                                      | Mechanism                                                      |
| ------------------------------------------------------------------------------ | -------------------------------------------------------------- |
| A second run of a request does no harm.                                        | Requests are idempotent, or `idempotent` is `false`.           |
| `.overloaded` at the caller means that this shard is overloaded.               | `run()` removes the property from handler errors.              |
| A wrong width never changes a result.                                          | The class accepts no key. Any shard can take any request.      |
| A shard never runs more than `maxRps` requests in one second of the clock.     | `ElasticShard` counts them.                                    |
| A width that is too large halves in each second with a request and no refusal. | Each request starts with half of the recent width.             |
| The isolate memory has a bound.                                                | At most 1,000 groups, each with three numbers.                 |
| The name of a shard never changes.                                             | `${shardGroupName}-${index}`, the format of `StaticShardedDO`. |

#### 4.2.8 Code layout and compatibility

-   `src/elastic-sharded-do.ts` has all the code. `package.json`, `tools/build.mjs`, and `src/index.ts` get the entry.
-   The change adds only new exports, so it needs no migration. A rollback removes the exports.
-   The binding must accept `delta`: Wrangler 4.157.0 and `@cloudflare/workers-types` 5.20261106.1, or later versions.

#### 4.2.9 Testing

-   **Unit tests** with a binding that gives a fixed answer for each shard: each rule of section 4.2.2, each limit, and
    the return to `minShards`.
-   **Tests in the Workers runtime** with a real Durable Object: a refusal, an `.overloaded` error, a nested
    `.overloaded` error, and other errors. One test uses the local rate limiting binding.
-   **A simulation test** with the real classes in virtual time, and a model of the binding. It asserts the behavior of
    section 8 at a smaller scale, with isolates that live, and with a new isolate for each request.

#### 4.2.10 Cost

-   **The common path** is one `limit()` call and one RPC. It writes nothing to storage.
-   **A steady group** asks the binding 1.3 to 1.9 times for each request in the simulation, from up to 200 machines. A
    new isolate asks about 9 times for 128 shards, and at most 16 times.
-   **A refusal** adds one Durable Object request, which is billed, and one round trip. In the simulation, 2% to 9% of
    the requests needed one more send with 10 to 50 machines and a target rate of 400. With a target rate of 50, it was
    12% to 23%.

### 4.3 Open questions

#### 4.3.1 How many machines run a Worker in one location?

The binding lets about one more request pass for each machine. Section 9 has at most 69 isolates in one location. TODO:
measure with the traffic of an application.

## 5. Alternative options

| Option                                                           | Reason it is not chosen                                                                                                                                                                     |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A Durable Object or KV record that stores the width              | It is one more part to deploy, and one object on the scaling path.                                                                                                                          |
| Work without the binding, from refusals only                     | Each isolate must learn the width from failed sends. The Durable Object must also estimate the demand of the group, and the caller must send its width with each request.                   |
| Each isolate keeps a width, and halves it after 30 s of low load | Two hot shards by accident double the width for 30 s, so a burst used two times more shards in the simulation (section 8).                                                                  |
| No memory in the isolate: each request starts at `minShards`     | Each request asks the binding about 9 times for 128 shards. With many machines, the first shards get one more request from each of them (section 8).                                        |
| Pick from all the indexes after a growth                         | The lower half is hot, so requests double the width by accident. The group used two to four times more shards, and failed requests below its capacity (section 8).                          |
| A longer key than one second                                     | A shard that used its budget early does nothing until the key changes. With a full group and 5 s, a third of the capacity stayed in use on the platform.                                    |
| A low `limit`, and more than one binding key for each shard      | Each key fills separately, so some keys are full before the budget is used. The first call of a machine can pass for each key. On the platform, 5 keys gave 37% more sends to a full group. |
| Only the binding, with no limit in the shard                     | The binding counts one location only, and each machine can pass one more request. It cannot protect a shard.                                                                                |
| The Durable Object throws an error for a refusal                 | The runtime keeps the properties of an error only with a compatibility date from 2026-04-21, or with a flag.                                                                                |
| Set `maxAttempts` to 1 for a request that is not idempotent      | Refusals then never make the group grow, although a refused request is safe to send again.                                                                                                  |
| A shard limit of two times the target rate                       | The application must then know and keep a ratio between two numbers in two places.                                                                                                          |
| A largest width of `minShards × 2^k`                             | With a `maxShards` of 48, the group used only 32 shards, and failed 16% of the requests that 48 shards can take in the simulation.                                                          |
| Send to a hot shard when the width cannot grow                   | A full group then gets the full volume of an attack.                                                                                                                                        |

## 6. Frequently asked questions

**Why does `one()` accept no partition key?** A key means that a request must reach one shard. A group that changes its
width cannot keep that promise.

**What happens when the group is at `maxShards`, and still overloaded?** `one()` throws `ElasticOverloadedError` for
each request that finds no shard, and the application can answer 503. Most of these requests reach no shard, when the
location has fewer machines than `maxRpsPerShard`.

**What happens when the shards are slower than the target rate?** They refuse, or the runtime throws `.overloaded`. Each
refusal doubles the width of the request, so the group uses more shards. With shards at half of the target rate, no
request failed in the simulation, and each request needed 1.27 sends. With `idempotent` set to `false`, only a refusal
makes the group grow. The shard limit must then be below the rate that overloads the runtime.

**What happens when one shard refuses all the time?** A refused request goes to another shard (section 8). But a refusal
doubles the width, so a busy isolate does not shrink fully. So the group can stay larger than necessary. When the shard
throws another error, `shouldRetry` must accept it. Otherwise the request fails, also when each request picks this shard
first.

**Can an application change `minShards`, `maxShards`, `maxRpsPerShard`, or `maxRps` later?** Yes, because no shard
stores them.

## 7. References

-   [Durable Objects: error handling](https://developers.cloudflare.com/durable-objects/best-practices/error-handling/)
-   [Durable Objects: automatic retries](https://developers.cloudflare.com/durable-objects/best-practices/automatic-retries/)
-   [Durable Objects: overload errors](https://developers.cloudflare.com/durable-objects/observability/troubleshooting/)
-   [Workers: rate limiting binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)
-   [Workers RPC: error handling](https://developers.cloudflare.com/workers/runtime-apis/rpc/error-handling/)
-   [FokosDB PR 55: a Pub/Sub example with elastic tiers](https://github.com/lambrospetrou/fokosdb/pull/55)
-   [FokosDB: dynamic transaction coordinator pool](https://github.com/lambrospetrou/fokosdb/blob/main/docs/agent-plans/2026-08-31-dynamic-transaction-coordinator-pool.md)

## 8. Appendix: simulation results

The classes of the library ran in virtual time. The model of the binding has the properties of section 4.2.4, with a
delay of 2 ms. These results show how the width behaves. They do not show production latency.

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
| 1,000 requests/s, each shard refuses above 25          | 0%     | 1.27                   | 1.3                        | 64          | 97 requests/s             |
| 1,000 requests/s, shard 0 refuses each request         | 0%     | 1.28                   | 1.4                        | 32          | 102 requests/s            |

"Failed" is 0% below 0.01%. "Largest rate" counts the refused requests too.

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
    from each location, and they refused. In the first second of the burst, 13% to 17% of the requests failed.

**Growth and shrink.** 1,000, 4,000, and 1,000 requests/s for 10 to 15 s each: no request failed, and the group used 32,
128, and 58 shards at the end of each part. From 800 to 20 requests/s: 31 shards, then 13 in the first 3 s, 4 in the
next 3 s, and then 1. An isolate that had no request for some seconds used up to 12 shards for a short time after its
next request.

**The shard limit.** With a shard limit of two times the target rate, the same bursts at a target rate of 50 needed 1.01
sends for each request, and 1.09 with no memory between requests. No request failed.

**The jurisdiction.** With `jurisdiction` set to `"eu"`, `ctx.id.jurisdiction` in the shard was `"eu"`.

**The time of a question.** In one measurement, 400 `limit()` calls one after the other, and one call to a Durable
Object, took 12 ms in total. The Durable Object call alone took 3 to 4 ms. So one `limit()` call takes about 0.02 ms.
