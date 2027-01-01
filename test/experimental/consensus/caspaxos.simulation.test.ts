import { describe, expect, it } from "vitest";
import {
    CASPaxosAcceptor,
    CASPaxosNoQuorumError,
    CASPaxosRegister,
    CASPaxosUnknownOutcomeError,
    type CASPaxosMessage,
} from "../../../src/experimental/consensus/caspaxos";

// Runs many callers against a group of acceptors in memory. A random scheduler decides the order of all the messages and
// timers, and it loses messages. Each write adds its own ID to the list of a key, so the results of all the operations
// show if they were linearizable: the lists must be one chain, a write must be in the chain one time or not at all, and
// an operation must see each operation that ended before it started. Some updates have a function that throws an error
// for some values: the value that it rejected is the result of a read, and its write must never be in the chain.
//
// A run is a function of its seed, except for the order of two ballots with the same counter, which random IDs decide.

type Config = {
    /** The number of acceptors. */
    nodes: number;
    /** The chance that a message is lost. A lost request does not reach the acceptor, and a lost reply does. */
    loss: number;
    /**
     * - `unique`: each call gives a newer time, so no ballots have the same counter.
     * - `stopped`: the time is always 0, so the counters come only from the replies of the acceptors.
     * - `skewed`: each caller has its own clock, and some are behind.
     */
    clock: "unique" | "stopped" | "skewed";
    /** With `true`, each operation uses a new register, as a Worker does for each request. */
    newRegisters: boolean;
    /**
     * With `true`, there is only one key, and the callers 0 and 1 wait a long time before each next attempt. So many
     * writes of the other callers are between two of their attempts, more than a value has IDs for.
     */
    slowCallers?: boolean;
};

type Result = {
    kind: "get" | "update" | "cas";
    key: string;
    id: string;
    start: number;
    end: number;
    list: string[];
    version: number;
    /** Only for `cas`: the result, and the version that it expected. */
    ok?: boolean;
    expected?: number;
};

const TIMEOUT_MS = 1_000;

/** The error of an update function that rejects the current value. */
class Rejected extends Error {}

/** The mulberry32 generator. */
function makeRandom(seed: number): () => number {
    return () => {
        seed = (seed + 0x6d2b79f5) | 0;
        let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

const isPrefix = (a: string[], b: string[]) => a.length <= b.length && a.every((id, index) => id === b[index]);

async function simulate(seed: number, config: Config) {
    const random = makeRandom(seed);
    let lossy = true;

    // The scheduler. Each step of a message or a timer waits here until the scheduler picks it.
    const waiting: { resume: () => void; weight: number }[] = [];
    const step = (weight: number, signal?: AbortSignal) =>
        new Promise<void>((resolve, reject) => {
            const entry = { resume: resolve, weight };
            waiting.push(entry);
            signal?.addEventListener("abort", () => {
                const index = waiting.indexOf(entry);
                if (index >= 0) {
                    waiting.splice(index, 1);
                    reject(signal.reason);
                }
            });
        });
    async function run(tasks: Promise<unknown>[]) {
        let running = tasks.length;
        const all = Promise.all(tasks.map((task) => task.finally(() => running--)));
        all.catch(() => {});
        for (let steps = 0; running > 0; steps++) {
            // Lets the code run until each task waits for the scheduler.
            for (let i = 0; i < 100; i++) await Promise.resolve();
            if (running === 0) break;
            if (waiting.length === 0 || steps > 100_000) throw new Error("The simulation does not end");
            let pick = random() * waiting.reduce((sum, entry) => sum + entry.weight, 0);
            const index = waiting.findIndex((entry) => (pick -= entry.weight) < 0);
            waiting.splice(Math.max(index, 0), 1)[0].resume();
        }
        await all;
    }

    // The acceptors, each with its own storage, which copies the values as a real storage does.
    const storages = Array.from({ length: config.nodes }, () => new Map<string, unknown>());
    const makeAcceptor = (index: number) =>
        new CASPaxosAcceptor({
            kv: {
                get: <T>(key: string) => structuredClone(storages[index].get(key)) as T | undefined,
                put: (key, value) => void storages[index].set(key, structuredClone(value)),
            },
        });
    const acceptors = storages.map((_, index) => makeAcceptor(index));
    const namespace = {
        idFromName: (name: string) => name,
        get: (name: string) => ({
            async caspaxos(message: CASPaxosMessage) {
                const index = Number(name.slice(name.lastIndexOf("-") + 1));
                const sent = structuredClone(message);
                await step(1);
                if (lossy && random() < config.loss) throw new Error("lost request");
                // A Durable Object can restart at any time, and it then has only its storage.
                if (random() < 0.05) acceptors[index] = makeAcceptor(index);
                const reply = structuredClone(acceptors[index].handle(sent));
                await step(1);
                if (lossy && random() < config.loss) throw new Error("lost reply");
                return reply;
            },
        }),
    } as unknown as DurableObjectNamespace;

    const keys = config.slowCallers ? ["a"] : ["a", "b"];
    let time = 0;
    const makeRegister = (index: number) =>
        new CASPaxosRegister(namespace, {
            name: "group",
            locations: { weur: config.nodes },
            maxAttempts: 4,
            baseDelayMs: 1,
            maxDelayMs: 8,
            timeoutMs: TIMEOUT_MS,
            platform: {
                now: () => (config.clock === "stopped" ? 0 : config.clock === "unique" ? ++time : ++time - index * 40),
                random,
                // A timeout ends before the reply only in a few cases, and the message then still reaches the acceptor.
                wait: (ms, options) =>
                    step(ms === TIMEOUT_MS || (config.slowCallers && index < 2) ? 0.02 : 0.5, options?.signal),
            },
        });

    const results: Result[] = [];
    const notApplied = new Set<string>();
    const stats = { applied: 0, notApplied: 0, unknown: 0, unknownAfterManyWrites: 0, thrown: 0 };
    let tick = 0;
    const shared = [0, 1, 2].map(makeRegister);
    async function caller(index: number) {
        // Two callers use each register, as two requests in one Worker do.
        let register = shared[index % 3];
        for (let operation = 0; operation < 4; operation++) {
            if (config.newRegisters) register = makeRegister(index);
            const key = keys[Math.floor(random() * keys.length)];
            const id = `${index}.${operation}`;
            const pick = random();
            const kind = pick < 0.2 ? "get" : pick < 0.55 ? "update" : pick < 0.75 ? "guarded update" : "cas";
            const get = async (): Promise<Result> => {
                const start = ++tick;
                const { value, version } = await register.get<string[]>(key);
                return { kind: "get", key, id, start, end: ++tick, list: value ?? [], version };
            };
            try {
                if (kind === "get") {
                    results.push(await get());
                } else if (kind !== "cas") {
                    const start = ++tick;
                    let rejected: string[] = [];
                    try {
                        const { value, version } = await register.update<string[]>(key, (list) => {
                            rejected = list ?? [];
                            if (kind === "guarded update" && rejected.length % 2 === 1) throw new Rejected();
                            return [...rejected, id];
                        });
                        results.push({ kind: "update", key, id, start, end: ++tick, list: value!, version });
                        stats.applied++;
                    } catch (error) {
                        if (!(error instanceof Rejected)) throw error;
                        // The function saw this value, as a read does, and its write was not applied.
                        results.push({
                            kind: "get",
                            key,
                            id,
                            start,
                            end: ++tick,
                            list: rejected,
                            version: rejected.length,
                        });
                        notApplied.add(id);
                        stats.thrown++;
                    }
                } else {
                    const read = await get();
                    results.push(read);
                    const start = ++tick;
                    const { ok, value, version } = await register.compareAndSet(key, read.version, [...read.list, id]);
                    results.push({
                        kind,
                        key,
                        id,
                        start,
                        end: ++tick,
                        list: value ?? [],
                        version,
                        ok,
                        expected: read.version,
                    });
                    if (ok) stats.applied++;
                    else notApplied.add(id);
                }
            } catch (error) {
                if (error instanceof CASPaxosNoQuorumError) {
                    notApplied.add(id);
                    stats.notApplied++;
                } else if (error instanceof CASPaxosUnknownOutcomeError) {
                    stats.unknown++;
                    if (error.message.includes("times after it")) stats.unknownAfterManyWrites++;
                } else {
                    throw error;
                }
            }
        }
    }

    await run([0, 1, 2, 3, 4, 5].map(caller));

    // The end state of each key, which a group without lost messages must always give.
    lossy = false;
    const final = makeRegister(0);
    const ends: Result[] = [];
    await run(
        keys.map(async (key) => {
            const start = ++tick;
            const { value, version } = await final.get<string[]>(key);
            ends.push({ kind: "get", key, id: "end", start, end: ++tick, list: value ?? [], version });
        }),
    );

    const violations: string[] = [];
    const check = (isCorrect: boolean, rule: string, ...what: Result[]) => {
        if (!isCorrect) violations.push(`${rule}: ${JSON.stringify(what)}`);
    };
    const all = [...results, ...ends];
    for (const a of all) {
        check(new Set(a.list).size === a.list.length, "a write is in the list two times", a);
        check(a.version === a.list.length, "the version is not the number of writes", a);
        if (a.kind === "update") check(a.list.at(-1) === a.id, "an update does not return its write", a);
        if (a.kind === "cas" && a.ok) {
            check(
                a.list.at(-1) === a.id && a.version === a.expected! + 1,
                "a compare-and-set does not return its write",
                a,
            );
        }
        if (a.kind === "cas" && !a.ok)
            check(a.version !== a.expected, "a compare-and-set failed with the right version", a);
        for (const id of a.list)
            check(!notApplied.has(id), `the write ${id} was applied, and its caller got the opposite`, a);
        for (const b of all) {
            if (a.key !== b.key) continue;
            check(isPrefix(a.list, b.list) || isPrefix(b.list, a.list), "two results are not in one chain", a, b);
            if (a.end < b.start) check(isPrefix(a.list, b.list), "an operation does not see an earlier one", a, b);
        }
    }
    return { violations, stats };
}

describe("CASPaxos simulation", { timeout: 120_000 }, () => {
    const SEEDS = 150;
    it.each<Config>([
        { nodes: 3, loss: 0, clock: "unique", newRegisters: false },
        { nodes: 3, loss: 0, clock: "stopped", newRegisters: true },
        { nodes: 3, loss: 0.1, clock: "unique", newRegisters: false },
        { nodes: 3, loss: 0.1, clock: "skewed", newRegisters: true },
        { nodes: 3, loss: 0.3, clock: "stopped", newRegisters: false },
        { nodes: 5, loss: 0.1, clock: "unique", newRegisters: true },
        { nodes: 5, loss: 0.3, clock: "skewed", newRegisters: false },
        { nodes: 3, loss: 0.1, clock: "unique", newRegisters: false, slowCallers: true },
    ])("should be linearizable: %j", async (config) => {
        const total = { applied: 0, notApplied: 0, unknown: 0, unknownAfterManyWrites: 0, thrown: 0 };
        for (let seed = 1; seed <= SEEDS; seed++) {
            const { violations, stats } = await simulate(seed, config);
            expect(violations, `seed ${seed}`).toEqual([]);
            for (const name of Object.keys(total) as (keyof typeof total)[]) total[name] += stats[name];
        }
        // The runs must have writes of each outcome, or they test nothing.
        expect(total.applied).toBeGreaterThan(SEEDS * 2);
        expect(total.thrown).toBeGreaterThan(SEEDS / 10);
        if (config.loss > 0) {
            expect(total.notApplied).toBeGreaterThan(0);
            expect(total.unknown).toBeGreaterThan(0);
        }
        if (config.slowCallers) expect(total.unknownAfterManyWrites).toBeGreaterThan(0);
    });
});
