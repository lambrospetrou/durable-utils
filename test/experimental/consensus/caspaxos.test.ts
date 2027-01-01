import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import {
    CASPaxosAcceptor,
    CASPaxosNoQuorumError,
    CASPaxosRegister,
    CASPaxosUnknownOutcomeError,
    type CASPaxosMessage,
    type CASPaxosRegisterOptions,
    type CASPaxosStorage,
} from "../../../src/experimental/consensus/caspaxos";
import { defaultPlatform } from "../../../src/platform";
import type { CASPaxosDO } from "../../workers-test";

type Locations = CASPaxosRegisterOptions["locations"];
const THREE: Locations = { eeur: 1, weur: 1, wnam: 1 };

/** Short waits, because the Durable Objects are local. */
const FAST = { baseDelayMs: 1, maxDelayMs: 20, timeoutMs: 2_000 };

const newName = () => `group-${crypto.randomUUID()}`;

type Sent = { name: string; hint?: string; type: CASPaxosMessage["type"] };

/** How the messages to a Durable Object fail. The two last ones are only for the `accept` messages. */
type Fault = "down" | "slow" | "rejectAccept" | "loseAcceptReply";
const faults = new Map<string, { fault: Fault; times: number }>();

/** Makes the next `times` messages to these Durable Objects fail. Without a fault, all their messages work again. */
function setFault(name: string, indexes: number[], fault?: Fault, times = Infinity) {
    for (const index of indexes) {
        if (fault) faults.set(`${name}-3-${index}`, { fault, times });
        else faults.delete(`${name}-3-${index}`);
    }
}

/** The namespace of the tests: it applies the faults, and it keeps each message in `sent`. */
function makeNamespace(sent: Sent[] = []) {
    const names = new Map<string, string>();
    return {
        idFromName(name: string) {
            const id = env.CASPaxosDO.idFromName(name);
            names.set(id.toString(), name);
            return id;
        },
        get(id: DurableObjectId, options?: DurableObjectNamespaceGetDurableObjectOptions) {
            const stub = env.CASPaxosDO.get(id, options);
            const name = names.get(id.toString())!;
            return {
                async caspaxos(message: CASPaxosMessage) {
                    sent.push({ name, hint: options?.locationHint, type: message.type });
                    const active = faults.get(name);
                    const isForAccept = active?.fault === "rejectAccept" || active?.fault === "loseAcceptReply";
                    const isActive = active && active.times > 0 && (!isForAccept || message.type === "accept");
                    const fault = isActive ? active.fault : undefined;
                    if (isActive) active.times--;

                    if (fault === "down" || fault === "rejectAccept") throw new Error(`node failed: ${fault}`);
                    if (fault === "slow") await scheduler.wait(1_000);
                    const reply = await stub.caspaxos(message);
                    if (fault === "loseAcceptReply") throw new Error(`node failed: ${fault}`);
                    return reply;
                },
            };
        },
    } as unknown as DurableObjectNamespace<CASPaxosDO>;
}

function makeRegister(name: string, options?: Partial<CASPaxosRegisterOptions>, namespace = makeNamespace()) {
    return new CASPaxosRegister(namespace, { name, locations: THREE, ...FAST, ...options });
}

/** A register that keeps each message that it sends. */
function makeSpy(name: string, options?: Partial<CASPaxosRegisterOptions>) {
    const sent: Sent[] = [];
    const count = (type: Sent["type"]) => sent.filter((message) => message.type === type).length;
    return { register: makeRegister(name, options, makeNamespace(sent)), sent, count };
}

const node = (name: string, index: number) => env.CASPaxosDO.getByName(`${name}-3-${index}`);

async function entries(name: string, index: number) {
    return (await node(name, index).entries()) as unknown as [string, any][];
}

/** A register that runs `between` in place of the wait before its next attempt. */
function makeRegisterWithPause(name: string, between: () => Promise<unknown>) {
    return makeRegister(name, {
        platform: {
            ...defaultPlatform,
            wait: async (ms, options) => {
                if (ms === FAST.timeoutMs) return defaultPlatform.wait(ms, options);
                await between();
            },
        },
    });
}

describe("CASPaxosRegister", { timeout: 30_000 }, () => {
    it("should reject invalid options", () => {
        const make = (options: Partial<CASPaxosRegisterOptions>) => () => makeRegister("name", options);
        expect(make({ name: "" })).toThrowError("Invalid name");
        expect(make({ name: undefined! })).toThrowError("Invalid name");
        for (const locations of [{}, { weur: 1 }, { weur: 2 }, { weur: 2, eeur: 2 }, { weur: 1, eeur: 1 }]) {
            expect(make({ locations })).toThrowError("the total must be an odd number of at least 3");
        }
        for (const count of [0, -1, 1.5, NaN]) {
            expect(make({ locations: { weur: count, eeur: 3 } })).toThrowError("Invalid locations.weur");
        }
        for (const name of ["maxAttempts", "baseDelayMs", "maxDelayMs", "timeoutMs"] as const) {
            for (const value of [0, -1, 1.5, NaN]) {
                expect(make({ [name]: value })).toThrowError(`Invalid ${name}`);
            }
        }
    });

    it("should reject invalid arguments", async () => {
        const register = makeRegister(newName());
        await expect(register.get(1 as unknown as string)).rejects.toThrowError("Invalid key");
        await expect(register.update(undefined!, () => 1)).rejects.toThrowError("Invalid key");
        for (const version of [-1, 1.5, NaN, undefined!]) {
            await expect(register.compareAndSet("key", version, 1)).rejects.toThrowError("Invalid version");
        }
    });

    it("should read, update, and compare-and-set a key", async () => {
        // With the namespace of the binding, and without the namespace of the tests.
        const register = new CASPaxosRegister(env.CASPaxosDO, { name: newName(), locations: THREE });

        expect(await register.get("key")).toEqual({ value: null, version: 0 });
        expect(await register.update<number>("key", (value) => (value ?? 100) + 1)).toEqual({ value: 101, version: 1 });
        expect(await register.get("key")).toEqual({ value: 101, version: 1 });

        expect(await register.compareAndSet("key", 1, 7)).toEqual({ ok: true, value: 7, version: 2 });
        expect(await register.compareAndSet("key", 1, 8)).toEqual({ ok: false, value: 7, version: 2 });
        expect(await register.get("key")).toEqual({ value: 7, version: 2 });

        expect(await register.update("key", () => null)).toEqual({ value: null, version: 3 });
        expect(await register.get("key")).toEqual({ value: null, version: 3 });
        expect(await register.get("other key")).toEqual({ value: null, version: 0 });
    });

    it("should give the function of update() the current value and version", async () => {
        const register = makeRegister(newName());
        await register.update("key", () => "a");
        const seen: unknown[] = [];
        await register.update<string>("key", (value, version) => {
            seen.push([value, version]);
            return value + "b";
        });
        expect(seen).toEqual([["a", 1]]);
    });

    it("should give each caller the values that other callers wrote", async () => {
        const name = newName();
        await makeRegister(name).update("key", () => ({ a: [1, "two", null], b: new Date(5) }));
        expect(await makeRegister(name).get("key")).toEqual({
            value: { a: [1, "two", null], b: new Date(5) },
            version: 1,
        });

        expect(
            (await makeRegister(name).update<{ a: unknown[] }>("key", (value) => ({ a: value!.a.slice(1) }))).version,
        ).toBe(2);
        expect(await makeRegister(name).get("key")).toEqual({ value: { a: ["two", null] }, version: 2 });
        expect(await makeRegister(name).compareAndSet("key", 2, "c")).toEqual({ ok: true, value: "c", version: 3 });
        expect(await makeRegister(name).compareAndSet("key", 2, "d")).toEqual({ ok: false, value: "c", version: 3 });
    });

    it("should let only one caller win a compare-and-set of the same version", async () => {
        const name = newName();
        for (const version of [0, 1]) {
            const results = await Promise.all(
                Array.from({ length: 6 }, (_, caller) => makeRegister(name).compareAndSet("lock", version, caller)),
            );
            const winners = results.filter((result) => result.ok);
            expect(winners).toHaveLength(1);
            for (const result of results) {
                expect(result.version).toBe(version + 1);
                expect(result.value).toBe(winners[0].value);
            }
            expect(await makeRegister(name).get("lock")).toEqual({ value: winners[0].value, version: version + 1 });
        }
    });

    it("should apply each concurrent update one time", async () => {
        const name = newName();
        const shared = makeRegister(name);
        const results = await Promise.allSettled(
            Array.from({ length: 12 }, (_, caller) =>
                (caller % 2 ? shared : makeRegister(name)).update<number[]>("list", (value) => [
                    ...(value ?? []),
                    caller,
                ]),
            ),
        );
        const applied = results.flatMap((result, caller) => (result.status === "fulfilled" ? [caller] : []));
        const unknown = results.flatMap((result, caller) =>
            result.status === "rejected" && result.reason instanceof CASPaxosUnknownOutcomeError ? [caller] : [],
        );
        // Each other result is a write that was not applied.
        for (const result of results) {
            if (result.status === "rejected" && !(result.reason instanceof CASPaxosUnknownOutcomeError)) {
                expect(result.reason).toBeInstanceOf(CASPaxosNoQuorumError);
            }
        }

        const { value, version } = await makeRegister(name).get<number[]>("list");
        expect(new Set(value).size).toBe(value!.length);
        expect(version).toBe(value!.length);
        expect(value).toEqual(expect.arrayContaining(applied));
        expect([...applied, ...unknown]).toEqual(expect.arrayContaining(value!));
        expect(applied.length).toBeGreaterThan(0);
    });

    it("should not change the value when the function of update() throws", async () => {
        const name = newName();
        const register = makeRegister(name);
        await register.update("key", () => ({ count: 1 }));

        const failure = new Error("stop");
        await expect(
            register.update<{ count: number }>("key", (value) => {
                value!.count = 2;
                throw failure;
            }),
        ).rejects.toBe(failure);

        expect(await register.get("key")).toEqual({ value: { count: 1 }, version: 1 });
        expect(await makeRegister(name).get("key")).toEqual({ value: { count: 1 }, version: 1 });
    });

    it("should not change the value when the caller changes a result", async () => {
        const name = newName();
        const register = makeRegister(name);
        const written = await register.update("key", () => ({ count: 1 }));
        written.value!.count = 5;
        const read = await register.get<{ count: number }>("key");
        read.value!.count = 6;

        expect(await register.get("key")).toEqual({ value: { count: 1 }, version: 1 });
        expect(await makeRegister(name).get("key")).toEqual({ value: { count: 1 }, version: 1 });
    });

    it.each<[string, Locations, string[]]>([
        ["3 locations", { wnam: 1, eeur: 1, weur: 1 }, ["eeur", "weur", "wnam"]],
        ["2 locations", { weur: 2, eeur: 1 }, ["eeur", "weur", "weur"]],
        ["1 location", { eeur: 5 }, ["eeur", "eeur", "eeur", "eeur", "eeur"]],
        ["a large group", { eeur: 4, apac: 3 }, ["apac", "apac", "apac", "eeur", "eeur", "eeur", "eeur"]],
    ])("should give each Durable Object a name and a location hint: %s", async (_name, locations, hints) => {
        const name = newName();
        const spy = makeSpy(name, { locations });
        const register = spy.register;

        expect(await register.update("key", () => "value")).toEqual({ value: "value", version: 1 });
        expect(await makeRegister(name, { locations }).get("key")).toEqual({ value: "value", version: 1 });

        const nodes = [...new Set(spy.sent.map((message) => `${message.name} ${message.hint}`))].sort();
        expect(nodes).toEqual(hints.map((hint, index) => `${name}-${hints.length}-${index} ${hint}`));
        // A prepare and an accept for each Durable Object.
        expect(spy.sent).toHaveLength(2 * hints.length);
    });

    it("should read in one round trip, and write nothing, when the Durable Objects have the same value", async () => {
        const name = newName();
        await makeRegister(name).update("key", () => "value");
        const before = await entries(name, 0);

        const spy = makeSpy(name, {});
        const register = spy.register;
        expect(await register.get("key")).toEqual({ value: "value", version: 1 });
        expect(await register.get("missing")).toEqual({ value: null, version: 0 });

        expect(spy.sent.map((message) => message.type)).toEqual(Array(6).fill("read"));
        expect(await entries(name, 0)).toEqual(before);
    });

    it("should write in two round trips, also from a new caller", async () => {
        const name = newName();
        const now = Date.now();
        await makeRegister(name, { platform: { ...defaultPlatform, now: () => now } }).update("key", () => 1);

        const spy = makeSpy(name, { platform: { ...defaultPlatform, now: () => now + 1 } });
        const later = spy.register;
        expect(await later.update<number>("key", (value) => value! + 1)).toEqual({ value: 2, version: 2 });
        expect(await later.compareAndSet("key", 2, 3)).toEqual({ ok: true, value: 3, version: 3 });
        expect([spy.count("prepare"), spy.count("accept"), spy.count("read")]).toEqual([6, 6, 0]);
    });

    it("should write when the clock of the caller is behind", async () => {
        const name = newName();
        const now = Date.now();
        await makeRegister(name, { platform: { ...defaultPlatform, now: () => now } }).update("key", () => 1);

        const spy = makeSpy(name, { platform: { ...defaultPlatform, now: () => now - 60_000 } });
        const behind = spy.register;
        expect(await behind.update<number>("key", (value) => value! + 1)).toEqual({ value: 2, version: 2 });
        // The Durable Objects reject the first prepare, and their replies give the counter for the second one.
        expect([spy.count("prepare"), spy.count("accept")]).toEqual([6, 3]);
        expect(await behind.update<number>("key", (value) => value! + 1)).toEqual({ value: 3, version: 3 });
        expect([spy.count("prepare"), spy.count("accept")]).toEqual([9, 6]);
    });

    describe("with failed Durable Objects", () => {
        it.each<Fault>(["down", "slow"])("should work while one Durable Object is %s", async (fault) => {
            const name = newName();
            const register = makeRegister(name, { timeoutMs: 100 });
            await register.update("key", () => 1);
            for (const index of [0, 1, 2]) {
                setFault(name, [index], fault);
                expect(await register.update<number>("key", (value) => value! + 1)).toEqual({
                    value: index + 2,
                    version: index + 2,
                });
                expect(await makeRegister(name, { timeoutMs: 100 }).get("key")).toEqual({
                    value: index + 2,
                    version: index + 2,
                });
                expect(await register.compareAndSet("key", 0, 0)).toMatchObject({ ok: false, version: index + 2 });
                setFault(name, [index]);
            }
        });

        it("should give the newest value after a Durable Object missed writes", async () => {
            const name = newName();
            const register = makeRegister(name);
            await register.update("key", () => "old");
            setFault(name, [0], "down");
            await register.update("key", () => "new");
            setFault(name, [0]);
            setFault(name, [1], "down");

            // The Durable Object 0 has the old value, and the Durable Object 2 has the new one.
            expect(await makeRegister(name).get("key")).toEqual({ value: "new", version: 2 });
            setFault(name, [1]);
            // The read repaired the Durable Object 0.
            setFault(name, [2], "down");
            expect(await makeRegister(name).get("key")).toEqual({ value: "new", version: 2 });
        });

        it.each<Fault>(["down", "slow"])(
            "should fail, and change nothing, while two Durable Objects are %s",
            async (fault) => {
                const name = newName();
                const spy = makeSpy(name, { timeoutMs: 50, maxAttempts: 3 });
                const register = spy.register;
                await register.update("key", () => 1);
                setFault(name, [0, 2], fault);
                spy.sent.length = 0;

                const read = await register.get("key").catch((error) => error);
                expect(read).toBeInstanceOf(CASPaxosNoQuorumError);
                expect(read.message).toContain('the operation on the key "key" did nothing');
                expect(String(read.cause)).toContain(fault === "down" ? "node failed: down" : "did not reply in 50 ms");
                // One fast read, and 3 attempts.
                expect([spy.count("read"), spy.count("prepare"), spy.count("accept")]).toEqual([3, 9, 0]);

                await expect(register.update("key", () => 2)).rejects.toBeInstanceOf(CASPaxosNoQuorumError);
                await expect(register.compareAndSet("key", 1, 2)).rejects.toBeInstanceOf(CASPaxosNoQuorumError);

                setFault(name, [0, 2]);
                expect(await register.get("key")).toEqual({ value: 1, version: 1 });
                expect(await register.update("key", () => 2)).toEqual({ value: 2, version: 2 });
            },
        );

        it.each<Fault>(["rejectAccept", "loseAcceptReply"])(
            "should apply a write one time when the first attempt has an unknown outcome: %s",
            async (fault) => {
                const name = newName();
                const register = makeRegister(name);
                await register.update("list", () => ["first"]);
                setFault(name, [0, 1], fault, 1);

                let calls = 0;
                const result = await register.update<string[]>("list", (value) => {
                    calls++;
                    return [...value!, "second"];
                });
                expect(result).toEqual({ value: ["first", "second"], version: 2 });
                // When each Durable Object has the write, the second attempt finds it, and does not apply the function
                // again. When only one has it, the second attempt can get a majority without it.
                expect(calls).toBeLessThanOrEqual(fault === "loseAcceptReply" ? 1 : 2);
                expect(await makeRegister(name).get("list")).toEqual(result);

                setFault(name, [1, 2], fault, 1);
                expect(await register.compareAndSet("list", 2, ["third"])).toEqual({
                    ok: true,
                    value: ["third"],
                    version: 3,
                });
                expect(await makeRegister(name).get("list")).toEqual({ value: ["third"], version: 3 });
            },
        );

        it("should apply a write again when another caller wrote after an attempt that was not applied", async () => {
            const name = newName();
            const other = makeRegister(name);
            await other.update("list", () => ["first"]);
            // No Durable Object gets the value of the first attempt, and another caller writes before the second one.
            setFault(name, [0, 1, 2], "rejectAccept", 1);
            const register = makeRegisterWithPause(name, () =>
                other.update<string[]>("list", (value) => [...value!, "other"]),
            );

            const seen: unknown[] = [];
            const result = await register.update<string[]>("list", (value, version) => {
                seen.push(version);
                return [...value!, "mine"];
            });
            expect(result).toEqual({ value: ["first", "other", "mine"], version: 3 });
            expect(seen).toEqual([1, 2]);
            expect(await makeRegister(name).get("list")).toEqual(result);

            // For a compare-and-set, the write of the other caller is a newer version.
            setFault(name, [0, 1, 2], "rejectAccept", 1);
            expect(await register.compareAndSet("list", 3, ["mine"])).toEqual({
                ok: false,
                value: ["first", "other", "mine", "other"],
                version: 4,
            });
        });

        it("should not apply a write later, after its function threw an error", async () => {
            const name = newName();
            await makeRegister(name).update("lock", () => ({ owner: null }));
            // Only the Durable Object 2 gets the write of the first attempt. The second attempt does not reach it,
            // and another caller took the lock before.
            setFault(name, [0, 1], "rejectAccept", 1);
            const register = makeRegisterWithPause(name, async () => {
                setFault(name, [2], "down");
                await makeRegister(name).update("lock", () => ({ owner: "other" }));
            });

            const result = await register
                .update<{ owner: string | null }>("lock", (lock) => {
                    if (lock!.owner !== null) throw new Error(`locked by ${lock!.owner}`);
                    return { owner: "me" };
                })
                .catch((error) => error);
            expect(String(result)).toContain("locked by other");

            // A caller that gets the write of the first attempt from the Durable Object 2 must not apply it.
            setFault(name, [2]);
            for (const down of [0, 1]) {
                setFault(name, [down], "down");
                expect(await makeRegister(name).get("lock")).toEqual({ value: { owner: "other" }, version: 2 });
                setFault(name, [down]);
            }
        });

        it("should commit the value that its function rejected, before it throws the error of the function", async () => {
            const name = newName();
            await makeRegister(name).update("lock", () => ({ owner: null }));
            // Only the Durable Object 0 gets the write of the caller "never". It is not committed.
            setFault(name, [1, 2], "rejectAccept");
            await expect(
                makeRegister(name, { maxAttempts: 1 }).update("lock", () => ({ owner: "never" })),
            ).rejects.toThrow(CASPaxosUnknownOutcomeError);
            setFault(name, [1, 2]);

            const spy = makeSpy(name);
            const result = await spy.register
                .update<{ owner: string | null }>("lock", (lock) => {
                    if (lock!.owner !== null) throw new Error(`locked by ${lock!.owner}`);
                    return { owner: "me" };
                })
                .catch((error) => error);
            if (String(result).includes("locked by never")) {
                // The round committed the value that the function got, so each later caller gets it too.
                expect(spy.count("accept")).toBe(3);
                setFault(name, [0], "down");
                expect(await makeRegister(name).get("lock")).toEqual({ value: { owner: "never" }, version: 2 });
            } else {
                // The majority of the round did not have the write of "never".
                expect(result).toEqual({ value: { owner: "me" }, version: 2 });
            }
        });

        it("should throw an unknown outcome when no attempt finds the outcome of a write", async () => {
            const name = newName();
            const register = makeRegister(name, { maxAttempts: 3 });
            await register.update("key", () => "old");

            setFault(name, [0, 1], "rejectAccept");
            const rejected = await register.update("key", () => "new").catch((error) => error);
            expect(rejected).toBeInstanceOf(CASPaxosUnknownOutcomeError);
            expect(rejected.message).toContain('it is not known if the write of the key "key" was applied');
            expect(String(rejected.cause)).toContain("node failed: rejectAccept");
            setFault(name, [0, 1]);

            // Only the Durable Object 2 has the write, so it is not applied yet: a majority has the old value.
            expect(await makeRegister(name).get("key")).toEqual({ value: "old", version: 1 });
            // A caller that gets the write from a majority applies it.
            setFault(name, [0], "down");
            expect(await makeRegister(name).get("key")).toEqual({ value: "new", version: 2 });
            setFault(name, [0]);
            expect(await makeRegister(name).get("key")).toEqual({ value: "new", version: 2 });

            setFault(name, [0, 1, 2], "loseAcceptReply");
            await expect(register.compareAndSet("key", 2, "newer")).rejects.toBeInstanceOf(CASPaxosUnknownOutcomeError);
            setFault(name, [0, 1, 2]);
            expect(await makeRegister(name).get("key")).toEqual({ value: "newer", version: 3 });
        });

        it.each([
            [7, "find its write"],
            [8, "throw an unknown outcome"],
        ])("should, when another caller wrote %i times after a write with an unknown outcome, %s", async (others) => {
            const name = newName();
            const other = makeRegister(name);
            await other.update("list", () => ["first"]);
            // The first attempt is applied, but the caller does not get the replies. Another caller then writes before
            // the second attempt. A value has the IDs of its last 8 writes.
            setFault(name, [0, 1], "loseAcceptReply", 1);
            const register = makeRegisterWithPause(name, async () => {
                for (let i = 1; i <= others; i++) {
                    await other.update<string[]>("list", (value) => [...value!, `other ${i}`]);
                }
            });

            let calls = 0;
            const result = await register
                .update<string[]>("list", (value) => {
                    calls++;
                    return [...value!, "mine"];
                })
                .catch((error) => error);

            expect(calls).toBe(1);
            if (others === 7) {
                // The result is the value of the write, and not the current value.
                expect(result).toEqual({ value: ["first", "mine"], version: 2 });
            } else {
                expect(result).toBeInstanceOf(CASPaxosUnknownOutcomeError);
                expect(result.message).toContain("because other callers wrote the key at least 8 times after it");
            }
            const current = await makeRegister(name).get<string[]>("list");
            expect(current.value!.slice(0, 3)).toEqual(["first", "mine", "other 1"]);
            expect(current.version).toBe(2 + others);
        });

        it.each([
            [8, "apply the write"],
            [9, "throw an unknown outcome"],
        ])("should, when another caller wrote %i times after a write that was not applied, %s", async (others) => {
            const name = newName();
            const other = makeRegister(name);
            await other.update("list", () => ["first"]);
            setFault(name, [0, 1, 2], "rejectAccept", 1);
            const register = makeRegisterWithPause(name, async () => {
                for (let i = 1; i <= others; i++) {
                    await other.update<string[]>("list", (value) => [...value!, `other ${i}`]);
                }
            });

            const result = await register.compareAndSet("list", 1, ["mine"]).catch((error) => error);
            if (others === 8) {
                expect(result).toMatchObject({ ok: false, version: 9 });
            } else {
                expect(result).toBeInstanceOf(CASPaxosUnknownOutcomeError);
            }
            expect((await makeRegister(name).get<string[]>("list")).value).not.toContain("mine");
        });
    });

    it("should keep the groups with different totals apart", async () => {
        const name = newName();
        await makeRegister(name).update("key", () => "group of 3");

        // The total is a part of the names of the Durable Objects, so this caller has its own group.
        const larger = makeRegister(name, { locations: { eeur: 3, weur: 2 } });
        expect(await larger.get("key")).toEqual({ value: null, version: 0 });
        expect(await larger.compareAndSet("key", 0, "group of 5")).toEqual({
            ok: true,
            value: "group of 5",
            version: 1,
        });

        expect(await makeRegister(name).get("key")).toEqual({ value: "group of 3", version: 1 });
        // The same total with other location hints is the same group.
        expect(await makeRegister(name, { locations: { apac: 3 } }).get("key")).toEqual({
            value: "group of 3",
            version: 1,
        });
    });

    it("should not write a value that the storage cannot keep", async () => {
        const name = newName();
        const spy = makeSpy(name);
        const register = spy.register;
        await register.update("key", () => "old");
        spy.sent.length = 0;

        await expect(register.update<unknown>("key", () => () => {})).rejects.toThrowError("could not be cloned");
        // A function that waits returns a promise.
        await expect(register.update<unknown>("key", async () => "new")).rejects.toThrowError("could not be cloned");
        await expect(register.compareAndSet<unknown>("key", 1, Symbol("new"))).rejects.toThrowError(
            "could not be cloned",
        );
        // One round for each operation, which commits the current value.
        expect([spy.count("prepare"), spy.count("accept")]).toEqual([9, 9]);
        expect(await makeRegister(name).get("key")).toEqual({ value: "old", version: 1 });
    });

    it("should write a copy of the value", async () => {
        const name = newName();
        const register = makeRegister(name);
        const given = { list: [1] };
        const written = await register.compareAndSet("key", 0, given);
        expect(written).toEqual({ ok: true, value: { list: [1] }, version: 1 });
        expect(written.value).not.toBe(given);

        // The function of update() can change the value that it gets.
        const updated = await register.update<{ list: number[] }>("key", (value) => {
            value!.list.push(2);
            return value;
        });
        expect(updated).toEqual({ value: { list: [1, 2] }, version: 2 });
        expect(await makeRegister(name).get("key")).toEqual({ value: { list: [1, 2] }, version: 2 });
    });

    it.each([NaN, Infinity, -Infinity, -5, 0.5, 2 ** 60, Date.now() + 0.25])(
        "should work when the clock of the platform gives %d",
        async (now) => {
            const name = newName();
            const register = makeRegister(name, { platform: { ...defaultPlatform, now: () => now } });
            expect(await register.update("key", () => 1)).toEqual({ value: 1, version: 1 });
            expect(await register.update<number>("key", (value) => value! + 1)).toEqual({ value: 2, version: 2 });
            expect(await makeRegister(name).update<number>("key", (value) => value! + 1)).toEqual({
                value: 3,
                version: 3,
            });
            expect(await register.get("key")).toEqual({ value: 3, version: 3 });
        },
    );

    it("should count a Durable Object that gives no reply as failed", async () => {
        const name = newName();
        const real = makeNamespace();
        let broken = [0];
        const namespace = {
            idFromName: (id: string) => id,
            get: (id: string) => ({
                caspaxos: async (message: CASPaxosMessage) =>
                    broken.some((index) => id.endsWith(`-${index}`))
                        ? undefined
                        : real.get(real.idFromName(id)).caspaxos(message),
            }),
        } as unknown as DurableObjectNamespace<CASPaxosDO>;
        const register = makeRegister(name, { maxAttempts: 2 }, namespace);

        expect(await register.update("key", () => "value")).toEqual({ value: "value", version: 1 });
        expect(await register.get("key")).toEqual({ value: "value", version: 1 });

        broken = [0, 1];
        const failure = await register.update("key", () => "other").catch((error) => error);
        expect(failure).toBeInstanceOf(CASPaxosNoQuorumError);
        expect(String(failure.cause)).toContain(
            "gave no reply. Its caspaxos() method must return the result of handle()",
        );
        await expect(register.get("key")).rejects.toBeInstanceOf(CASPaxosNoQuorumError);
    });

    it("should keep its data apart from the other data of the Durable Object", async () => {
        const name = newName();
        const register = makeRegister(name);
        for (const index of [0, 1, 2]) {
            await node(name, index).putOwn("key", "own");
        }
        await register.update("key", () => "value");
        await register.update("__caspaxos/key", () => "a key with the prefix");
        await register.update("", () => "an empty key");

        for (const index of [0, 1, 2]) {
            const stored = await entries(name, index);
            expect(stored.map(([key]) => key)).toEqual([
                "__caspaxos/",
                "__caspaxos/__caspaxos/key",
                "__caspaxos/key",
                "key",
            ]);
            expect(stored[2][1]).toMatchObject({ entry: { version: 1, value: "value" } });
            expect(stored[3][1]).toBe("own");
        }
        expect(await makeRegister(name).get("key")).toEqual({ value: "value", version: 1 });
        expect(await makeRegister(name).get("__caspaxos/key")).toEqual({ value: "a key with the prefix", version: 1 });
        expect(await makeRegister(name).get("")).toEqual({ value: "an empty key", version: 1 });
    });
});

describe("CASPaxosAcceptor", () => {
    function makeAcceptor(map = new Map<string, unknown>()) {
        const puts: string[] = [];
        const storage: CASPaxosStorage = {
            kv: {
                get: <T>(key: string) => structuredClone(map.get(key)) as T | undefined,
                put: (key, value) => {
                    puts.push(key);
                    map.set(key, structuredClone(value));
                },
            },
        };
        return { acceptor: new CASPaxosAcceptor(storage), map, puts };
    }
    const ballot = (counter: number, id = "a") => ({ counter, id });
    const entry = (value: unknown, version = 1) => ({ version, writes: [`write ${value}`], value });
    const base = { key: "key" };
    const ZERO = ballot(0, "");

    it("should promise only a ballot that is newer than each earlier one", () => {
        const { acceptor } = makeAcceptor();
        const state = { type: "state", accepted: ZERO, entry: null };
        expect(acceptor.handle({ ...base, type: "prepare", ballot: ballot(5, "b") })).toEqual(state);
        for (const older of [ballot(5, "b"), ballot(5, "a"), ballot(4, "z"), ballot(0, "")]) {
            expect(acceptor.handle({ ...base, type: "prepare", ballot: older })).toEqual({
                type: "conflict",
                promised: ballot(5, "b"),
            });
        }
        expect(acceptor.handle({ ...base, type: "prepare", ballot: ballot(5, "c") })).toEqual(state);
        expect(acceptor.handle({ ...base, type: "prepare", ballot: ballot(6, "a") })).toEqual(state);
        // Another key has its own ballots.
        expect(acceptor.handle({ ...base, key: "other", type: "prepare", ballot: ballot(1) })).toEqual(state);
    });

    it("should accept a value only when it promised no newer ballot", () => {
        const { acceptor } = makeAcceptor();
        acceptor.handle({ ...base, type: "prepare", ballot: ballot(5) });
        expect(acceptor.handle({ ...base, type: "accept", ballot: ballot(4), entry: entry("old") })).toEqual({
            type: "conflict",
            promised: ballot(5),
        });
        expect(acceptor.handle({ ...base, type: "read" })).toEqual({ type: "state", accepted: ZERO, entry: null });

        // The ballot of its own prepare, also when the message comes two times.
        for (let i = 0; i < 2; i++) {
            expect(acceptor.handle({ ...base, type: "accept", ballot: ballot(5), entry: entry("five") })).toEqual({
                type: "accepted",
            });
        }
        expect(acceptor.handle({ ...base, type: "read" })).toEqual({
            type: "state",
            accepted: ballot(5),
            entry: entry("five"),
        });

        // A newer ballot without a prepare, for example when the prepare went to the other Durable Objects.
        expect(acceptor.handle({ ...base, type: "accept", ballot: ballot(7), entry: entry("seven", 2) })).toEqual({
            type: "accepted",
        });
        // An accept is also a promise.
        expect(acceptor.handle({ ...base, type: "prepare", ballot: ballot(6) })).toEqual({
            type: "conflict",
            promised: ballot(7),
        });
        expect(acceptor.handle({ ...base, type: "accept", ballot: ballot(6), entry: entry("six") })).toEqual({
            type: "conflict",
            promised: ballot(7),
        });
        expect(acceptor.handle({ ...base, type: "prepare", ballot: ballot(8) })).toEqual({
            type: "state",
            accepted: ballot(7),
            entry: entry("seven", 2),
        });
        // A promise keeps the accepted value.
        expect(acceptor.handle({ ...base, type: "read" })).toEqual({
            type: "state",
            accepted: ballot(7),
            entry: entry("seven", 2),
        });
    });

    it("should write to the storage only when its state changes", () => {
        const { acceptor, puts } = makeAcceptor();
        acceptor.handle({ ...base, type: "read" });
        expect(puts).toEqual([]);
        acceptor.handle({ ...base, type: "prepare", ballot: ballot(2) });
        acceptor.handle({ ...base, type: "accept", ballot: ballot(2), entry: entry("two") });
        expect(puts).toEqual(["__caspaxos/key", "__caspaxos/key"]);

        acceptor.handle({ ...base, type: "read" });
        acceptor.handle({ ...base, type: "prepare", ballot: ballot(1) });
        acceptor.handle({ ...base, type: "accept", ballot: ballot(1), entry: entry("one") });
        expect(puts).toHaveLength(2);
    });

    it("should keep its state after a restart", () => {
        const { acceptor, map } = makeAcceptor();
        acceptor.handle({ ...base, type: "prepare", ballot: ballot(3) });
        acceptor.handle({ ...base, type: "accept", ballot: ballot(3), entry: entry("three") });
        acceptor.handle({ ...base, type: "prepare", ballot: ballot(9) });

        for (const restarted of [acceptor, makeAcceptor(map).acceptor]) {
            expect(restarted.handle({ ...base, type: "prepare", ballot: ballot(8) })).toEqual({
                type: "conflict",
                promised: ballot(9),
            });
            expect(restarted.handle({ ...base, type: "read" })).toEqual({
                type: "state",
                accepted: ballot(3),
                entry: entry("three"),
            });
        }
    });

    it("should reject a ballot with a counter that is not a safe integer", () => {
        const { acceptor, puts } = makeAcceptor();
        for (const counter of [NaN, Infinity, -Infinity, 0.5, 2 ** 53]) {
            expect(() => acceptor.handle({ ...base, type: "prepare", ballot: ballot(counter) })).toThrowError(
                "the counter of a ballot must be a safe integer",
            );
            expect(() =>
                acceptor.handle({ ...base, type: "accept", ballot: ballot(counter), entry: entry("no") }),
            ).toThrowError("the counter of a ballot must be a safe integer");
        }
        expect(puts).toEqual([]);
        expect(acceptor.handle({ ...base, type: "read" })).toEqual({ type: "state", accepted: ZERO, entry: null });
    });
});
