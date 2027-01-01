import { readFileSync } from "fs";
import { build } from "esbuild";

const { dependencies, peerDependencies } = readFileSync("./package.json", "utf-8");

build({
    entryPoints: [
        "src/index.ts",
        "src/sql-migrations.ts",
        "src/do-sharding.ts",
        "src/do-utils.ts",
        "src/platform.ts",
        "src/retries.ts",
        "src/experimental/region-placer.ts",
        "src/elastic-sharded-do.ts",
        "src/rate-limit.ts",
        "src/experimental/consensus/caspaxos.ts",
    ],
    bundle: true,
    // minify: true,
    external: [
        "cloudflare:workers",
        ...Object.keys(dependencies ?? {}),
        ...Object.keys(peerDependencies ?? {}),
    ],
    outdir: "dist/",
    outExtension: {
        ".js": ".esm.js",
    },
    platform: "neutral",
    format: "esm",
});

// Adapted from https://janessagarrow.com/blog/typescript-and-esbuild/
