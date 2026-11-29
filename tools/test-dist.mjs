// Verifies that the built package in `dist/` works in a Worker, the way an application uses it from npm.
//
// The tests in `test/` import `src/` directly, and they do not catch problems of the build itself, for example a
// dependency bundled with a build that Workers reject at runtime. This script installs `dist/` into a temporary
// application, bundles it with Wrangler, runs it in workerd, and checks the shards against pinned hash values.
//
// Run `npm run build` first.

import { cpSync, existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { unstable_dev } from "wrangler";

const repoDir = resolve(import.meta.dirname, "..");
const distDir = join(repoDir, "dist");
if (!existsSync(join(distDir, "index.js"))) {
    console.error("dist/ is missing, run `npm run build` first");
    process.exit(1);
}

// Shard ids with `numShards = 2^32 - 1` are the raw xxHash32 values (pinned in `test/internal/xxhash.test.ts`).
const pinned = { test: 2848015416, "campaign:42": 3850138463, λάμπρος: 777724318 };

const appDir = mkdtempSync(join(tmpdir(), "durable-utils-dist-"));

// A Worker that fails to load (for example a module that throws at startup) makes its requests wait forever, with
// the error in the log above, therefore the whole verification has a deadline.
setTimeout(() => {
    console.error("dist/ verification failed: the Worker did not respond, see the errors above");
    rmSync(appDir, { recursive: true, force: true });
    process.exit(1);
}, 60_000).unref();
try {
    // Same layout as the published package (see the `npm:publish` script), with the runtime dependencies next to it.
    const pkgDir = join(appDir, "node_modules", "durable-utils");
    mkdirSync(pkgDir, { recursive: true });
    cpSync(distDir, pkgDir, { recursive: true });
    cpSync(join(repoDir, "package.json"), join(pkgDir, "package.json"));
    symlinkSync(join(repoDir, "node_modules", "xxhash-wasm"), join(appDir, "node_modules", "xxhash-wasm"), "dir");

    writeFileSync(
        join(appDir, "index.js"),
        `
import * as root from "durable-utils";
import { StaticShardedDO } from "durable-utils/do-sharding";
import { ShardedReducerDO } from "durable-utils/do-reducer";
import { tryN } from "durable-utils/retries";
import { stubByName } from "durable-utils/do-utils";
import { SQLSchemaMigrations } from "durable-utils/sql-migrations";

const fakeNamespace = { idFromName: (name) => name, get: (id) => ({ id }) };

export default {
    async fetch() {
        const sharded = new StaticShardedDO(fakeNamespace, { numShards: 0xffffffff });
        const reducer = new ShardedReducerDO(fakeNamespace, { numIngestShards: 0xffffffff, numRootShards: 0xffffffff });
        const result = { exports: Object.keys(root).sort(), shards: {} };
        for (const key of ${JSON.stringify(Object.keys(pinned))}) {
            const one = await sharded.tryOne(key, async (_stub, shard) => shard);
            result.shards[key] = [one.result, reducer.ingestShardForKey(key), reducer.rootShardForKey(key)];
        }
        result.functions = [tryN, stubByName, SQLSchemaMigrations].map((f) => typeof f);
        return Response.json(result);
    },
};
`,
    );

    // Wrangler writes its state in `.wrangler/` of the working directory, which is the temporary application.
    process.chdir(appDir);
    const worker = await unstable_dev(join(appDir, "index.js"), {
        config: undefined,
        compatibilityDate: "2026-08-22",
        logLevel: "warn",
        experimental: { disableExperimentalWarning: true },
    });
    let result;
    try {
        const response = await worker.fetch("http://localhost/");
        const text = await response.text();
        if (!response.ok) {
            throw new Error(`Worker failed with ${response.status}: ${text}`);
        }
        result = JSON.parse(text);
    } finally {
        await worker.stop();
    }

    const errors = [];
    const expectedExports = ["DOReducer", "DOSharding", "DOUtils", "Retries", "SQLMigrations"];
    if (JSON.stringify(result.exports) !== JSON.stringify(expectedExports)) {
        errors.push(`root exports: expected ${expectedExports}, got ${result.exports}`);
    }
    for (const [key, hash] of Object.entries(pinned)) {
        if (result.shards[key].some((shard) => shard !== hash)) {
            errors.push(`shards of '${key}': expected ${hash}, got ${result.shards[key]}`);
        }
    }
    if (result.functions.some((t) => t !== "function")) {
        errors.push(`entry point exports: expected functions, got ${result.functions}`);
    }
    if (errors.length > 0) {
        throw new Error(errors.join("; "));
    }
    console.log("dist/ verification passed: the built package loads in workerd and keeps the pinned shards.");
} catch (err) {
    console.error(`dist/ verification failed: ${err?.message ?? err}`);
    process.exitCode = 1;
} finally {
    rmSync(appDir, { recursive: true, force: true });
}
// Exit explicitly, since a Worker that failed to start can keep the process alive.
process.exit();
