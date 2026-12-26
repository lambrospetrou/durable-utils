# Benchmark of `ShardedReducerDO`

This Worker measures a group on the Cloudflare platform. It uses no Durable Object storage: the ingest shards, the merge
shards, and the roots keep all the data in memory. So it does not test `durability: "storage"`.

Each write has the time of its `send()`. The root gets the delay of each write, and the number of writes that arrived.

```bash
npx wrangler deploy
openssl rand -hex 24 | tee token.local | npx wrangler secret put BENCH_TOKEN
BENCH_URL=https://<your Worker> BENCH_TOKEN=$(cat token.local) node run.mjs 200000 100 15
```

The arguments are the writes per second, the writes in one `send()`, the seconds, and the largest number of ingest shards.
`MIN_SHARDS` sets `minShards` of the ingest group. A new group that gets thousands of requests in its first second returns
overload errors, and `MIN_SHARDS=16` prevents them.

`BURN` and `ROOT_BURN` add CPU time to each merge in a merge shard and in the root: 14 is about 30 ms. Do one run at a time,
because the Durable Objects of different runs can share an isolate.

`npx wrangler delete` removes the Worker and its Durable Objects.
