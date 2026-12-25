// Checks the built package in the way that an application uses it. Run it after `npm run build` and `npm run gen:types`.
// Each entry of `exports` must load with `import` and with `require()`, and its types must resolve in Node.js projects.
import { execFileSync } from "child_process";
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "fs";
import { createRequire } from "module";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { pathToFileURL } from "url";

const app = mkdtempSync(join(tmpdir(), "check-package-"));
try {
    const installed = join(app, "node_modules/durable-utils");
    mkdirSync(installed, { recursive: true });
    cpSync("package.json", join(installed, "package.json"));
    cpSync("dist", installed, { recursive: true });

    const { name, exports } = JSON.parse(readFileSync("package.json", "utf-8"));
    const entries = Object.keys(exports).map((path) => name + path.slice(1));

    // A module inside `app`, so that Node.js finds the installed package.
    const loader = join(app, "loader.mjs");
    writeFileSync(loader, "export const load = (entry) => import(entry);");
    const { load } = await import(pathToFileURL(loader).href);
    const require = createRequire(loader);
    for (const entry of entries) {
        const imported = Object.keys(await load(entry)).join();
        const required = Object.keys(require(entry)).join();
        if (!imported || imported !== required) {
            throw new Error(`${entry}: import gives [${imported}], and require() gives [${required}]`);
        }
    }

    // Without `skipLibCheck`, an import that does not resolve in the `.d.ts` files is an error.
    const types = join(app, "types.mts");
    writeFileSync(types, entries.map((entry, i) => `import type * as entry${i} from "${entry}";\n`).join(""));
    const options =
        "--ignoreConfig --noEmit --strict --target esnext --lib esnext --module nodenext --skipLibCheck false";
    const workersTypes = resolve("node_modules/@cloudflare/workers-types");
    execFileSync("npx", ["tsc", ...options.split(" "), "--types", workersTypes, types], { stdio: "inherit" });

    console.log(`The package is correct: ${entries.join(", ")}`);
} finally {
    rmSync(app, { recursive: true, force: true });
}
