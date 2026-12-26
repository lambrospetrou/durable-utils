# Benchmark of the `ShardedReducerDO` layouts

This Worker compares the experimental `layout` option on the Cloudflare platform. It uses no Durable Object storage: the
ingest shards, the merge shards, and the roots keep all the data in memory. So it does not test `durability: "storage"`.

Each write has the time of its `send()`. The root gets the delay of each write, and the number of writes that arrived.

```bash
npx wrangler deploy
openssl rand -hex 24 | tee token.local | npx wrangler secret put BENCH_TOKEN
BENCH_URL=https://<your Worker> BENCH_TOKEN=$(cat token.local) node run.mjs 200000 100 15
```

The arguments are the writes per second, the writes in one `send()`, the seconds, the largest number of ingest shards, and
the layouts with a comma between them. `MIN_SHARDS` sets `minShards` of the ingest group. Use `MIN_SHARDS=16` to compare the
layouts, because a new group that gets thousands of requests in its first second returns overload errors with all of them.

`npx wrangler delete` removes the Worker and its Durable Objects.
