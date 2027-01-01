import { stubByName } from "../../do-utils.js";
import { defaultPlatform, type Platform } from "../../platform.js";
import { jitterBackoff } from "../../retries.js";

///////////////////////////////////////////////////////////////////////////
// CASPaxos: a replicated register without a log and without a leader.
// Read [CASPaxos: Replicated State Machines without logs](https://arxiv.org/abs/1802.07000).
//
// - An acceptor is a Durable Object. It stores, for each key, the newest ballot that it promised, and the newest value
//   that it accepted. `CASPaxosAcceptor` has this role.
// - A proposer is the caller, which can be a Worker or a Durable Object. It has no stored state. To change a key, it runs
//   one round: `prepare` gets the newest value from a majority, and `accept` gives the changed value to a majority.
//   `CASPaxosRegister` has this role.
//
// The rules that keep the values correct:
// - The ballot of each round is new, and a round sends only one value with it.
// - An acceptor changes its state only through `step()`, and each change is one synchronous storage write.
// - A proposer applies a write on top of the newest value of a majority. So the values of a key are one chain, and the
//   version of a value is its position in this chain.
// - Each attempt to write has its own ID, and a value has the IDs of the last writes of its chain. So a proposer that
//   does not know the outcome of an attempt can find it later, and a write is in the chain one time or not at all.
///////////////////////////////////////////////////////////////////////////

/** Orders the rounds. The counter decides, and the ID decides between equal counters. */
type Ballot = { readonly counter: number; readonly id: string };

/**
 * What a key holds. `writes` has the IDs of the last writes of the chain, the newest first, and at most `HISTORY` of
 * them: `writes[i]` is the ID of the write that made the version `version - i`.
 */
type Entry = { readonly version: number; readonly writes: readonly string[]; readonly value: unknown };

/**
 * A proposer can find the outcome of an attempt while the key got fewer than this number of writes after it.
 * Each ID adds 36 bytes to each stored value and to each message that has the value.
 */
const HISTORY = 8;

/** What an acceptor stores for one key. `promised` is never smaller than `accepted`. */
type AcceptorState = { readonly promised: Ballot; readonly accepted: Ballot; readonly entry: Entry | null };

const ZERO: Ballot = { counter: 0, id: "" };
const EMPTY: Entry = { version: 0, writes: [], value: null };
const NEW: AcceptorState = { promised: ZERO, accepted: ZERO, entry: null };

function compare(a: Ballot, b: Ballot): number {
    return a.counter - b.counter || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
}

/**
 * A message from a `CASPaxosRegister` to one Durable Object of its group. Give it to `CASPaxosAcceptor.handle()` unchanged.
 * Its content is internal, and it can change between versions.
 */
export type CASPaxosMessage = { key: string } & (
    | { type: "read" }
    | { type: "prepare"; ballot: Ballot }
    | { type: "accept"; ballot: Ballot; entry: Entry }
);

/**
 * The reply of `CASPaxosAcceptor.handle()`. Return it to the caller unchanged.
 * Its content is internal, and it can change between versions.
 */
export type CASPaxosReply =
    | { type: "state"; accepted: Ballot; entry: Entry | null }
    | { type: "accepted" }
    | { type: "conflict"; promised: Ballot };

/** The rules of an acceptor. It has no I/O: it returns the next state, which is the same object when nothing changed. */
function step(state: AcceptorState, message: CASPaxosMessage): { state: AcceptorState; reply: CASPaxosReply } {
    if (message.type === "read") {
        return { state, reply: { type: "state", accepted: state.accepted, entry: state.entry } };
    }
    const order = compare(message.ballot, state.promised);
    // A prepare needs a ballot that is newer than each earlier one. An accept can have the ballot of its own prepare.
    if (message.type === "prepare" ? order <= 0 : order < 0) {
        return { state, reply: { type: "conflict", promised: state.promised } };
    }
    if (message.type === "prepare") {
        return {
            state: { ...state, promised: message.ballot },
            reply: { type: "state", accepted: state.accepted, entry: state.entry },
        };
    }
    return {
        state: { promised: message.ballot, accepted: message.ballot, entry: message.entry },
        reply: { type: "accepted" },
    };
}

/**
 * The part of the storage of a Durable Object that `CASPaxosAcceptor` uses: the synchronous key-value API of
 * `ctx.storage`, which only a SQLite-backed Durable Object has.
 */
export interface CASPaxosStorage {
    kv: {
        get<T>(key: string): T | undefined;
        put<T>(key: string, value: T): void;
    };
}

/**
 * The RPC method that each Durable Object of a `CASPaxosRegister` group must have.
 */
export interface CASPaxosNode {
    caspaxos(message: CASPaxosMessage): CASPaxosReply | Promise<CASPaxosReply>;
}

/** The acceptor keeps all its keys below this prefix, so it does not touch the other keys of the Durable Object. */
const STORAGE_PREFIX = "__caspaxos/";

/**
 * The part of a `CASPaxosRegister` group that runs in each of its Durable Objects. It stores the values.
 *
 * Make one in your Durable Object class, and give each message to `handle()`:
 *
 * ```ts
 * export class RegisterDO extends DurableObject implements CASPaxosNode {
 *     #acceptor = new CASPaxosAcceptor(this.ctx.storage);
 *
 *     caspaxos(message: CASPaxosMessage): CASPaxosReply {
 *         return this.#acceptor.handle(message);
 *     }
 * }
 * ```
 *
 * The class must use the SQLite storage backend. The acceptor uses only storage keys that start with `__caspaxos/`, so
 * the class can also store its own data. Do not write to these keys, do not delete them, and do not restore an older
 * state of the storage: a group that loses the storage of a majority of its Durable Objects can return older values.
 */
export class CASPaxosAcceptor {
    #kv: CASPaxosStorage["kv"];

    /**
     * @param storage The `ctx.storage` of the Durable Object.
     */
    constructor(storage: CASPaxosStorage) {
        this.#kv = storage.kv;
    }

    /**
     * Applies one message. It is synchronous, so the Durable Object handles one message at a time, and the reply leaves
     * the Durable Object only after the storage has the change.
     * @param message The argument of the `caspaxos()` RPC method.
     * @returns The reply for the caller.
     */
    handle(message: CASPaxosMessage): CASPaxosReply {
        // The order of the ballots is only correct for these counters. Another number, such as `NaN`, must never get
        // into the storage.
        if (message.type !== "read" && !Number.isSafeInteger(message.ballot.counter)) {
            throw new Error("CASPaxos: the counter of a ballot must be a safe integer");
        }
        const storageKey = STORAGE_PREFIX + message.key;
        const before = this.#kv.get<AcceptorState>(storageKey) ?? NEW;
        const { state, reply } = step(before, message);
        if (state !== before) {
            this.#kv.put(storageKey, state);
        }
        return reply;
    }
}

/**
 * The operation did nothing, because no majority of the Durable Objects accepted a round in any of the attempts.
 * Either other callers changed the same key at the same time, or too many Durable Objects did not answer.
 * It is safe to do the operation again. `cause` has the last error of a Durable Object, if there was one.
 */
export class CASPaxosNoQuorumError extends Error {
    constructor(message: string, options?: ErrorOptions) {
        super(message, options);
        this.name = "CASPaxosNoQuorumError";
    }
}

/**
 * It is not known if the write was applied: some Durable Objects can have it, and the attempts to find the outcome
 * failed. The write was applied one time or not at all. Read the key to decide what to do.
 * `cause` has the last error of a Durable Object, if there was one.
 */
export class CASPaxosUnknownOutcomeError extends Error {
    constructor(message: string, options?: ErrorOptions) {
        super(message, options);
        this.name = "CASPaxosUnknownOutcomeError";
    }
}

/**
 * The value of a key. A key that was never written has the value `null` and the version 0.
 * Each write adds 1 to the version, so two reads with the same version saw the same write.
 */
export type CASPaxosValue<V> = { value: V | null; version: number };

export interface CASPaxosRegisterOptions {
    /**
     * The name of the group. For a group of 3, the Durable Objects have the names `${name}-3-0`, `${name}-3-1`, and
     * `${name}-3-2`. Groups with different names in one namespace are independent.
     */
    name: string;

    /**
     * The number of Durable Objects for each location hint, for example `{ weur: 1, enam: 1, apac: 1 }`.
     * The total must be 3, 5, or another odd number. A group of 3 works while 2 of its Durable Objects answer, and a group
     * of 5 works while 3 answer.
     *
     * **The total is a part of the identity of the group.** A caller with another total uses other Durable Objects, so it
     * does not see the values of this group. A location hint has an effect only when a Durable Object is created, so a
     * different hint later changes nothing.
     */
    locations: Partial<Record<DurableObjectLocationHint, number>>;

    /**
     * How many rounds one operation tries, before it throws `CASPaxosNoQuorumError` or `CASPaxosUnknownOutcomeError`.
     * Defaults to 8.
     */
    maxAttempts?: number;

    /**
     * The wait before the next attempt is a random time that grows with each attempt, as `jitterBackoff()` gives it.
     * This is its multiplier in milliseconds. Defaults to 100.
     */
    baseDelayMs?: number;

    /**
     * The longest wait before the next attempt, in milliseconds. Defaults to 3000.
     */
    maxDelayMs?: number;

    /**
     * How long a caller waits for the reply of one Durable Object, in milliseconds. After this time, this Durable Object
     * counts as failed for the current round. Defaults to 3000.
     */
    timeoutMs?: number;

    /**
     * The sources of time and randomness. Defaults to `defaultPlatform`.
     */
    platform?: Platform;
}

/**
 * What a caller gets: the value after its write with `applied`, and the current value without it.
 * With `thrown`, the function that decides the write threw this error, and the caller gets it after the round.
 */
type Outcome = { entry: Entry; applied: boolean; thrown?: { error: unknown } };

/**
 * The result of one round. A round that is `unknown` gave its value to the Durable Objects, but no majority confirmed it.
 */
type Round = { type: "committed" | "unknown"; entry: Entry; outcome: Outcome } | { type: "notApplied" };

/** What one operation remembers between its attempts. */
type Operation = { cause?: unknown };

/**
 * Keeps small values in a group of Durable Objects, and stays available while a majority of them answers.
 * There is no leader: each Worker or Durable Object that makes a `CASPaxosRegister` with the same options can read and
 * write, and all of them see one order of the writes (the operations are linearizable).
 *
 * Use it for a value that must survive the loss of a region and that changes rarely, such as a configuration, a lease,
 * or a routing table. Each write sends the full value to each Durable Object, and writers of the same key at the same
 * time make each other slower. One Durable Object is faster and cheaper when its availability is enough.
 *
 * ```ts
 * const register = new CASPaxosRegister(env.REGISTER_DO, { name: "settings", locations: { weur: 1, enam: 1, apac: 1 } });
 * const { value, version } = await register.get<Settings>("limits");
 * const result = await register.compareAndSet("limits", version, { ...value, maxUsers: 10 });
 * ```
 */
export class CASPaxosRegister<T extends Rpc.DurableObjectBranded | undefined = undefined> {
    #namespace: DurableObjectNamespace<T>;
    #name: string;
    #hints: DurableObjectLocationHint[];
    #quorum: number;
    #maxAttempts: number;
    #baseDelayMs: number;
    #maxDelayMs: number;
    #timeoutMs: number;
    #platform: Platform;
    /** The counter of the newest ballot that this object made or saw. It only saves round trips. */
    #counter = 0;

    /**
     * @param namespace The namespace of a Durable Object class that has the `caspaxos()` method of `CASPaxosNode`.
     *                  For a group in one jurisdiction, give `namespace.jurisdiction(...)`.
     * @param options The group and the retry strategy. All the callers of one group must give the same `name` and the
     *                same total of `locations`.
     */
    constructor(namespace: DurableObjectNamespace<T>, options: CASPaxosRegisterOptions) {
        if (typeof options.name !== "string" || options.name === "") {
            throw new Error("Invalid name: must be a string that is not empty");
        }
        const counts = Object.entries(options.locations ?? {}) as [DurableObjectLocationHint, number][];
        for (const [hint, count] of counts) {
            if (!Number.isInteger(count) || count < 1) {
                throw new Error(`Invalid locations.${hint}: must be an integer of at least 1`);
            }
        }
        // The order of the hints must not depend on the order of the properties, because the index of a Durable Object
        // is a part of its name.
        this.#hints = counts
            .sort((a, b) => (a[0] < b[0] ? -1 : 1))
            .flatMap(([hint, count]) => Array.from({ length: count }, () => hint));
        if (this.#hints.length < 3 || this.#hints.length % 2 === 0) {
            throw new Error("Invalid locations: the total must be an odd number of at least 3, such as 3, 5, or 7");
        }
        this.#maxAttempts = options.maxAttempts ?? 8;
        this.#baseDelayMs = options.baseDelayMs ?? 100;
        this.#maxDelayMs = options.maxDelayMs ?? 3000;
        this.#timeoutMs = options.timeoutMs ?? 3000;
        for (const name of ["maxAttempts", "baseDelayMs", "maxDelayMs", "timeoutMs"] as const) {
            const value = options[name];
            if (value !== undefined && (!Number.isInteger(value) || value < 1)) {
                throw new Error(`Invalid ${name}: must be an integer of at least 1`);
            }
        }
        this.#namespace = namespace;
        this.#name = options.name;
        this.#quorum = Math.floor(this.#hints.length / 2) + 1;
        this.#platform = options.platform ?? defaultPlatform;
    }

    /**
     * Reads the value of a key. It returns a value that is at least as new as each write that ended before the read
     * started.
     *
     * Most reads take one round trip to the Durable Objects and write nothing. A read takes longer when the Durable
     * Objects do not have the same value, for example during a write or after a failed one.
     * @param key The key to read.
     * @returns The value and its version. A key that was never written has the value `null` and the version 0.
     * @throws CASPaxosNoQuorumError when no majority answered in any attempt.
     */
    async get<V>(key: string): Promise<CASPaxosValue<V>> {
        assertKey(key);
        const operation: Operation = {};
        // When a majority has the value of the same round, this value was committed, and no newer one was committed
        // before the read started: a newer committed value would be in at least one Durable Object of each majority.
        const replies = await this.#ask<"state">({ key, type: "read" }, operation, (reply) =>
            reply.type === "state" ? `${reply.accepted.counter},${reply.accepted.id}` : undefined,
        );
        const entry = replies
            ? (replies[0].entry ?? EMPTY)
            : (await this.#change(key, () => undefined, operation)).entry;
        return { value: entry.value as V | null, version: entry.version };
    }

    /**
     * Changes the value of a key with a function of its current value. The write is applied one time or not at all.
     *
     * The function can run more than one time, when another caller changes the key at the same moment, and it can get a
     * value that no caller sees later. So it must only compute the new value, and it must not wait. It gets a copy of
     * the value, which it can change and return. When it throws an error, the value does not change, and `update()`
     * throws this error.
     * @param key The key to change.
     * @param fn Gets the current value and its version, and returns the new value. `null` is a valid new value.
     * @returns The value that this write made, and its version. Other callers can have written a newer value already.
     * @throws CASPaxosNoQuorumError when the write was not applied.
     * @throws CASPaxosUnknownOutcomeError when it is not known if the write was applied.
     */
    async update<V>(key: string, fn: (value: V | null, version: number) => V | null): Promise<CASPaxosValue<V>> {
        assertKey(key);
        const { entry } = await this.#change(
            key,
            (current) => ({ value: fn(structuredClone(current.value) as V | null, current.version) }),
            {},
        );
        return { value: entry.value as V | null, version: entry.version };
    }

    /**
     * Writes a value only if the key still has the given version. The write is applied one time or not at all.
     * @param key The key to change.
     * @param version The version that a `get()`, an `update()`, or a `compareAndSet()` returned. Use 0 to write only if
     *                the key was never written.
     * @param value The new value. `null` is a valid value. The register writes a copy of it.
     * @returns With `ok: true`, the write was applied, and the result has the value of this write and its version.
     *          With `ok: false`, the key has another version, and the result has the current value and its version.
     * @throws CASPaxosNoQuorumError when the write was not applied.
     * @throws CASPaxosUnknownOutcomeError when it is not known if the write was applied.
     */
    async compareAndSet<V>(key: string, version: number, value: V | null): Promise<CASPaxosValue<V> & { ok: boolean }> {
        assertKey(key);
        if (!Number.isInteger(version) || version < 0) {
            throw new Error("Invalid version: must be an integer of at least 0");
        }
        const { entry, applied } = await this.#change(
            key,
            (current) => (current.version === version ? { value } : undefined),
            {},
        );
        return { ok: applied, value: entry.value as V | null, version: entry.version };
    }

    /**
     * Runs rounds until one of them commits. Each round applies `decide` to the newest value: it returns the value to
     * write, or `undefined` to keep the current value. A round that keeps the value is a read.
     */
    async #change(
        key: string,
        decide: (current: Entry) => { value: unknown } | undefined,
        operation: Operation,
    ): Promise<Outcome> {
        // The writes of the attempts that do not know their outcome, by their IDs. At most one of them is in the chain.
        const sent = new Map<string, Entry>();
        for (let attempt = 1; ; attempt++) {
            const round = await this.#round(
                key,
                (current) => {
                    const found = current.writes.find((id) => sent.has(id));
                    if (found !== undefined) {
                        // The write of an earlier attempt is in the chain. This round commits the newest value.
                        return { entry: current, outcome: { entry: sent.get(found)!, applied: true } };
                    }
                    const firstSent = Math.min(...[...sent.values()].map((entry) => entry.version));
                    if (current.version - current.writes.length >= firstSent) {
                        // The newest value does not have the IDs of all the writes after the earlier attempts.
                        throw new CASPaxosUnknownOutcomeError(
                            `CASPaxos: it is not known if the write of the key "${key}" was applied, because other callers wrote the key at least ${HISTORY} times after it`,
                            { cause: operation.cause },
                        );
                    }
                    // No earlier attempt is in the chain, and none of them can get there later: a majority promised
                    // the ballot of this round, and this round gives the Durable Objects a value without their IDs.
                    let value: unknown;
                    try {
                        const write = decide(current);
                        if (!write) {
                            return { entry: current, outcome: { entry: current, applied: false } };
                        }
                        // A copy, so that each attempt sends what the caller gave, and a value that the storage
                        // cannot keep fails here, before a Durable Object gets it.
                        value = structuredClone(write.value ?? null);
                    } catch (error) {
                        // The round commits the current value before the caller gets the error. So the error is the
                        // result for a value that all the callers see, and no earlier attempt can be applied later.
                        return { entry: current, outcome: { entry: current, applied: false, thrown: { error } } };
                    }
                    const entry: Entry = {
                        version: current.version + 1,
                        writes: [crypto.randomUUID(), ...current.writes.slice(0, HISTORY - 1)],
                        value,
                    };
                    return { entry, outcome: { entry, applied: true } };
                },
                operation,
            );
            if (round.type === "committed") {
                if (round.outcome.thrown) {
                    throw round.outcome.thrown.error;
                }
                return round.outcome;
            }
            if (round.type === "unknown" && round.outcome.applied && round.outcome.entry === round.entry) {
                sent.set(round.entry.writes[0], round.entry);
            }
            if (attempt >= this.#maxAttempts) {
                const reason = `no majority of the Durable Objects accepted a round in ${attempt} attempts`;
                throw sent.size === 0
                    ? new CASPaxosNoQuorumError(
                          `CASPaxos: the operation on the key "${key}" did nothing, because ${reason}`,
                          {
                              cause: operation.cause,
                          },
                      )
                    : new CASPaxosUnknownOutcomeError(
                          `CASPaxos: it is not known if the write of the key "${key}" was applied, because ${reason}`,
                          { cause: operation.cause },
                      );
            }
            await this.#platform.wait(jitterBackoff(attempt, this.#baseDelayMs, this.#maxDelayMs, this.#platform));
        }
    }

    /**
     * One round of the protocol. Its ballot is new, and the round sends only one value with it, so two different values
     * never have the same ballot.
     */
    async #round(
        key: string,
        change: (current: Entry) => { entry: Entry; outcome: Outcome },
        operation: Operation,
    ): Promise<Round> {
        // The clock gives a counter that is newer than the ballots of the other callers in most cases, so a new caller
        // needs no failed round to learn them. Only the speed depends on the clocks: an acceptor rejects a ballot that
        // is not new, and the next round then starts after the counter of that acceptor.
        const now = Math.floor(this.#platform.now());
        this.#counter = Math.max(Number.isSafeInteger(now) ? now : 0, this.#counter + 1);
        const ballot: Ballot = { counter: this.#counter, id: crypto.randomUUID() };

        const promises = await this.#ask<"state">({ key, type: "prepare", ballot }, operation, (reply) =>
            reply.type === "state" ? "" : undefined,
        );
        if (!promises) {
            return { type: "notApplied" };
        }
        // The value of the newest round that a majority knows has each committed write.
        const newest = promises.reduce((a, b) => (compare(b.accepted, a.accepted) > 0 ? b : a));
        const { entry, outcome } = change(newest.entry ?? EMPTY);

        const accepts = await this.#ask<"accepted">({ key, type: "accept", ballot, entry }, operation, (reply) =>
            reply.type === "accepted" ? "" : undefined,
        );
        return { type: accepts ? "committed" : "unknown", entry, outcome };
    }

    /**
     * Sends a message to all the Durable Objects of the group.
     * @param groupOf Gives the group of a reply, or `undefined` for a reply that does not count.
     * @returns The replies of the first group that has a majority, or `undefined` when no group can get one.
     */
    #ask<R extends CASPaxosReply["type"]>(
        message: CASPaxosMessage,
        operation: Operation,
        groupOf: (reply: CASPaxosReply) => string | undefined,
    ): Promise<Extract<CASPaxosReply, { type: R }>[] | undefined> {
        return new Promise((resolve) => {
            const groups = new Map<string, CASPaxosReply[]>();
            let waiting = this.#hints.length;
            let largest = 0;
            const settle = (replies?: CASPaxosReply[]) => {
                waiting--;
                if (replies?.length === this.#quorum) {
                    resolve(replies as Extract<CASPaxosReply, { type: R }>[]);
                } else if (largest + waiting < this.#quorum) {
                    resolve(undefined);
                }
            };
            this.#hints.forEach((locationHint, index) => {
                this.#send(index, locationHint, message).then(
                    (reply) => {
                        if (reply.type === "conflict") {
                            this.#counter = Math.max(this.#counter, reply.promised.counter);
                        }
                        const group = groupOf(reply);
                        if (group === undefined) {
                            settle();
                            return;
                        }
                        const replies = groups.get(group) ?? [];
                        groups.set(group, replies);
                        replies.push(reply);
                        largest = Math.max(largest, replies.length);
                        settle(replies);
                    },
                    (error) => {
                        operation.cause = error;
                        settle();
                    },
                );
            });
        });
    }

    /** Sends a message to one Durable Object, and fails when the reply does not come in time. */
    async #send(
        index: number,
        locationHint: DurableObjectLocationHint,
        message: CASPaxosMessage,
    ): Promise<CASPaxosReply> {
        const replied = new AbortController();
        const timeout = this.#platform.wait(this.#timeoutMs, { signal: replied.signal }).then(() => {
            throw new Error(`CASPaxos: the Durable Object ${index} did not reply in ${this.#timeoutMs} ms`);
        });
        // The wait rejects when the reply stops it. Nothing must report this rejection.
        timeout.catch(() => {});
        try {
            // ATTENTION: The name is the address of the data. Never change how it is made.
            // It has the size of the group, so callers with different sizes never use the same Durable Object:
            // majorities of groups with different sizes can have no Durable Object in common.
            const name = `${this.#name}-${this.#hints.length}-${index}`;
            const stub = stubByName(this.#namespace, name, { locationHint });
            const reply = await Promise.race([(stub as unknown as CASPaxosNode).caspaxos(message), timeout]);
            if (typeof reply?.type !== "string") {
                throw new Error(
                    `CASPaxos: the Durable Object ${index} gave no reply. Its caspaxos() method must return the result of handle().`,
                );
            }
            return reply;
        } finally {
            replied.abort();
        }
    }
}

function assertKey(key: string): void {
    if (typeof key !== "string") {
        throw new Error("Invalid key: must be a string");
    }
}
