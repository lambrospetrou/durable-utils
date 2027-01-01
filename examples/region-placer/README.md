# Experimental RegionPlacer

This is WIP, not working well yet, do not use it in production.

The `durable-utils` package does not have `RegionPlacer`. This example imports it from the source of this repository, `src/experimental/region-placer.ts`.

## Run region-placer locally

```sh
cd examples/region-placer
npm install
npm run dev
```

Visit:

-   http://localhost:8787/region-placer/autoinfer?hint=eeur to use the auto target inference based on the binding used.
-   http://localhost:8787/region-placer/auxiliary?hint=eeur to use the explicit `RegionPlacer` WorkerEntrypoint that accepts the target worker to run by a name argument.
