import type { WorkResult } from "./work-budget.js";

// This module is internal, and the package does not export it.

/** The longest wait before the next send to a target that fails. */
const MAX_BACKOFF_MS = 10_000;
/** The alarm is this much later than the flush. While there is traffic, the Durable Object runs one alarm in this time. */
const FALLBACK_ALARM_MS = 5_000;
/** A batch gets no more rows after this size. One RPC call can have 32 MiB, and one row 8 MB. */
const MAX_BATCH_BYTES = 8_000_000;
/** No other call starts while the running ones have this size, because the rows are in memory, and an isolate has 128 MB. */
const MAX_BYTES_IN_CALLS = 24_000_000;

export type ReducerRow<Row> = [id: string, row: Row];

/** A key with rows that the target did not take, for example because they are too large for its storage. */
export type RefusedKey = [key: string, error: string];

/**
 * The rows of one key in this Durable Object. A row is plain data, such as an object, an array, a `Map`, or a typed array. It
 * cannot be `undefined`. Do not change a row that you get: put a new one.
 *
 * A typed array keeps the full buffer behind it, also in the storage. So put `bytes.slice()`, and not `bytes.subarray()`.
 *
 * In an ingest shard and in a merge shard, these are the rows that wait for the next send. The rows that the Durable Object
 * sends at this moment are not here. A `put` with the ID of such a row makes a new row, which the next send has.
 */
export interface ReducerRows<Row> {
    get(id: string): Row | undefined;
    put(id: string, row: Row): void;
    /** Puts a row with a new unique ID, and returns the ID. */
    add(row: Row): string;
    delete(id: string): void;
    /** Reads some rows at a time from the storage. The loop can change the rows, and it does not get the rows that it adds. */
    list(): Iterable<ReducerRow<Row>>;
}

/** The changes of a reducer to the rows of a key. They are in memory, so a row that changes often is one write. */
export class RowsView<Row> implements ReducerRows<Row> {
    /** `undefined` is a deleted row. */
    readonly changes = new Map<string, Row | undefined>();
    #stored: Pick<ReducerRows<Row>, "get" | "list">;

    constructor(stored: Pick<ReducerRows<Row>, "get" | "list">) {
        this.#stored = stored;
    }

    get(id: string): Row | undefined {
        return this.changes.has(id) ? this.changes.get(id) : this.#stored.get(id);
    }

    put(id: string, row: Row): void {
        this.changes.set(id, row);
    }

    add(row: Row): string {
        const id = crypto.randomUUID();
        this.put(id, row);
        return id;
    }

    delete(id: string): void {
        this.changes.set(id, undefined);
    }

    *list(): Iterable<ReducerRow<Row>> {
        const changedBefore = new Set(this.changes.keys());
        for (const [id, stored] of this.#stored.list()) {
            const row = this.changes.has(id) ? this.changes.get(id) : stored;
            if (row !== undefined && !changedBefore.has(id)) {
                yield [id, row];
            }
        }
        for (const id of changedBefore) {
            const row = this.changes.get(id);
            if (row !== undefined) {
                yield [id, row];
            }
        }
    }

    save(storage: Pick<SyncKvStorage, "put" | "delete">, storageKey: (id: string) => string): void {
        for (const [id, row] of this.changes) {
            const name = storageKey(id);
            // For example, one half of an emoji. The storage changes such a string, so nothing finds the row again.
            if (!name.isWellFormed()) {
                throw new Error("A key or the ID of a row is not valid Unicode");
            }
            if (row === undefined) {
                storage.delete(name);
            } else {
                storage.put(name, row);
            }
        }
    }
}

interface RowSet {
    /** It is in the storage key, so that the same row can be in two sets. */
    id: number;
    rows: Set<string>;
    /** A call that did not return yet has some of these rows. */
    isInCall?: boolean;
}

/** The waiting rows of a key. A change goes to the open set. The sent set stays the same until the target has it. */
interface RowSets {
    sent?: RowSet;
    open?: RowSet;
}

/** The rows in one call. */
interface Batch<Row> {
    target: string;
    keys: Map<string, ReducerRow<Row>[]>;
    numRows: number;
    size: number;
    /** More rows of the same lane wait for the end of the call. */
    isMoreWaiting: boolean;
}

/** It is there until the next success. */
interface Failure {
    failures: number;
    retryAt: number;
    maxRows?: number;
}

/** An estimate of the bytes of a row in an RPC message. A value can have a reference to itself, so `seen` stops the recursion. */
function sizeOf(value: unknown, seen = new Set<unknown>()): number {
    if (typeof value === "string") {
        return value.length;
    }
    if (typeof value !== "object" || value === null || seen.has(value)) {
        return 8;
    }
    if (ArrayBuffer.isView(value)) {
        // The message has the full buffer, also when the view is a small part of it.
        return sizeOf(value.buffer, seen);
    }
    seen.add(value);
    if (value instanceof ArrayBuffer) {
        return value.byteLength;
    }
    const isList = value instanceof Map || value instanceof Set || Array.isArray(value);
    let size = 8;
    for (const item of isList ? value : Object.entries(value)) {
        // The entries of a map and an object are arrays.
        size += sizeOf(item, seen);
    }
    return size;
}

/** The same functions as `ctx.storage.kv`, but in memory. */
function memoryRows(): Pick<SyncKvStorage, "get" | "put" | "delete"> {
    const rows = new Map<string, unknown>();
    return {
        get: <T>(key: string) => rows.get(key) as T | undefined,
        put: (key, value) => void rows.set(key, value),
        delete: (key) => rows.delete(key),
    };
}

export interface RowBufferOptions<Row> {
    /** The prefix of the storage keys. */
    prefix: string;
    /** The rows wait in storage, and not only in memory. */
    durable: boolean;
    maxRowsPerBatch: number;
    /** The time from a change to its flush. */
    flushIntervalMs: () => number;
    /** The rows of the keys with the same target go in one call, and try again together. */
    targetOf: (key: string) => string;
    /** Returns the keys that the target refused. They try again in a call without the other keys. */
    send: (target: string, keys: [key: string, rows: ReducerRow<Row>[]][]) => Promise<WorkResult<RefusedKey[]>>;
}

/**
 * The rows that wait in a Durable Object until another one has them. It uses the alarm of the Durable Object.
 *
 * - A timer in memory starts each flush, because an alarm costs a request and a row. The alarm is only for the rows in storage
 *   of a Durable Object that stopped before its timer.
 * - A target can get a row two times, when a call fails after the target took it.
 * - A target that is slow or fails does not delay the other targets, and a key that its target refuses does not delay the other keys.
 *   They wait, and try again until the target takes them. Only slow calls with a total of 24 MB delay all the targets.
 */
export class RowBuffer<Row> {
    #storage: DurableObjectStorage;
    #options: RowBufferOptions<Row>;
    #isLoaded = false;
    /** This instance set an alarm that did not run yet. */
    #hasAlarm = false;
    #timer?: ReturnType<typeof setTimeout>;
    #timerAt = Infinity;
    /**
     * The running calls, at most one for each lane. So a slow target does not delay the others. A lane is a target, or
     * `<target>/refused` for the keys that it refused.
     */
    #calls = new Map<string, Batch<Row>>();
    #bytesInCalls = 0;
    /** The IDs of the waiting rows of each key. The rows are in `#rows`. */
    #keys = new Map<string, RowSets>();
    #numRows = 0;
    #nextSetId = 0;
    /** Where the rows wait: in storage, or in memory. */
    #rows: Pick<SyncKvStorage, "get" | "put" | "delete">;
    /** The lanes that failed or rejected the last call. */
    #failing = new Map<string, Failure>();
    /** The keys that their target refused. */
    #refused = new Map<string, Failure>();

    constructor(storage: DurableObjectStorage, options: RowBufferOptions<Row>) {
        this.#storage = storage;
        this.#options = options;
        this.#rows = options.durable ? storage.kv : memoryRows();
    }

    get numRows(): number {
        this.#load();
        return this.#numRows;
    }

    /** Changes the open rows of the keys in one transaction. Call `ensureAlarm()` before it. */
    change<E extends { key: string }>(entries: E[], change: (rows: ReducerRows<Row>, entry: E) => void): void {
        this.#load();
        const views = new Map<string, { set: RowSet; view: RowsView<Row> }>();
        this.#storage.transactionSync(() => {
            for (const entry of entries) {
                const { key } = entry;
                if (!views.has(key)) {
                    const set = this.#keys.get(key)?.open ?? { id: this.#nextSetId++, rows: new Set() };
                    views.set(key, { set, view: this.#viewOf(key, set) });
                }
                change(views.get(key)!.view, entry);
            }
            for (const [key, { set, view }] of views) {
                view.save(this.#rows, (id) => this.#rowKey(key, set, id));
            }
        });
        // The transaction cannot fail now, so the IDs are the same as in the storage.
        for (const [key, { set, view }] of views) {
            this.#numRows -= set.rows.size;
            view.changes.forEach((row, id) => (row === undefined ? set.rows.delete(id) : set.rows.add(id)));
            this.#numRows += set.rows.size;
            const sent = this.#keys.get(key)?.sent;
            const open = set.rows.size > 0 ? set : undefined;
            if (sent || open) {
                this.#keys.set(key, { sent, open });
            } else {
                this.#keys.delete(key);
            }
            if (open) {
                this.#setTimer(Date.now() + this.#options.flushIntervalMs());
            }
        }
    }

    /** Sets the fallback alarm. It comes before the rows, so that a row in storage never waits without an alarm. */
    async ensureAlarm(): Promise<void> {
        if (!this.#options.durable || this.#hasAlarm) {
            return;
        }
        this.#hasAlarm = true;
        try {
            await this.#storage.setAlarm(Date.now() + this.#options.flushIntervalMs() + FALLBACK_ALARM_MS);
        } catch (error) {
            this.#hasAlarm = false;
            throw error;
        }
    }

    /** Sends the rows that the instance before this one left in storage. */
    async alarm(): Promise<void> {
        this.#hasAlarm = false;
        this.#load();
        await this.#flush();
        if (this.#keys.size > 0) {
            await this.ensureAlarm();
        }
    }

    /** Starts one call for each lane that has no call. */
    async #flush(): Promise<void> {
        const now = Date.now();
        const batches = new Map<string, Batch<Row>>();
        for (const [key, sets] of this.#keys) {
            if (sets.sent?.isInCall) {
                continue;
            }
            const target = this.#options.targetOf(key);
            // The keys that the target refused have a lane of their own, so that they cannot delay the other keys.
            const refused = this.#refused.get(key);
            const lane = refused ? `${target}/refused` : target;
            if (this.#calls.has(lane) || this.#bytesInCalls >= MAX_BYTES_IN_CALLS) {
                // Not at the end of the call, because a flush also sends the new rows of all the other targets.
                this.#setTimer(now + this.#stepMs());
                continue;
            }
            const failing = this.#failing.get(lane);
            const retryAt = Math.max(failing?.retryAt ?? 0, refused?.retryAt ?? 0);
            if (retryAt > now) {
                this.#setTimer(retryAt);
                continue;
            }
            const batch = batches.get(lane) ?? { target, keys: new Map(), numRows: 0, size: 0, isMoreWaiting: false };
            batches.set(lane, batch);
            const maxRows = failing?.maxRows ?? this.#options.maxRowsPerBatch;
            const isFull = () =>
                batch.numRows >= maxRows || batch.size >= MAX_BATCH_BYTES || this.#bytesInCalls >= MAX_BYTES_IN_CALLS;
            if (isFull()) {
                batch.isMoreWaiting = true;
                continue;
            }
            // A change that arrives during the call changes the open rows, and never the sent ones.
            if (!sets.sent) {
                sets.sent = sets.open;
                sets.open = undefined;
            }
            const sent = sets.sent!;
            const rows: ReducerRow<Row>[] = [];
            for (const id of sent.rows) {
                if (isFull() || rows.length === refused?.maxRows) {
                    batch.isMoreWaiting = true;
                    break;
                }
                const row = this.#rows.get<Row>(this.#rowKey(key, sent, id))!;
                const size = sizeOf(row);
                rows.push([id, row]);
                batch.numRows++;
                batch.size += size;
                this.#bytesInCalls += size;
            }
            sent.isInCall = true;
            batch.keys.set(key, rows);
        }
        await Promise.all(
            Array.from(batches, async ([lane, batch]) => {
                this.#calls.set(lane, batch);
                await this.#send(lane, batch);
                this.#calls.delete(lane);
                this.#bytesInCalls -= batch.size;
                if (batch.isMoreWaiting) {
                    // Not immediately, so that a sender with many rows does not call its target more often than the others.
                    this.#setTimer(Date.now() + this.#stepMs());
                }
            }),
        );
    }

    /** Sends one batch. The rows that the target does not take stay in the sent set of their key. */
    async #send(lane: string, { target, keys, numRows }: Batch<Row>): Promise<void> {
        let delivered: string[] = [];
        const logError = (error: unknown, numRefusedKeys?: number) =>
            console.error({
                message: "ShardedReducerDO: a flush failed",
                target: lane,
                numRefusedKeys,
                error: String(error),
            });
        try {
            const result = await this.#options.send(target, [...keys]);
            if (result.ok) {
                const refused = new Map(result.value);
                delivered = [...keys.keys()].filter((key) => !refused.has(key));
                this.#storage.transactionSync(() => {
                    for (const key of delivered) {
                        const { sent } = this.#keys.get(key)!;
                        keys.get(key)!.forEach(([id]) => this.#rows.delete(this.#rowKey(key, sent!, id)));
                    }
                });
                this.#failing.delete(lane);
                refused.forEach((_, key) => this.#waitAfterFailure(this.#refused, key, keys.get(key)!.length / 2));
                if (refused.size > 0) {
                    logError(result.value[0]![1], refused.size);
                }
            } else {
                this.#waitAfterFailure(this.#failing, lane, this.#failing.get(lane)?.maxRows);
            }
        } catch (error) {
            // After an error of the storage, the rows are still there. So send them again.
            delivered = [];
            // Fewer rows in the next call, because all of them can be too large for one call.
            this.#waitAfterFailure(this.#failing, lane, numRows / 2);
            logError(error);
        }
        const isDelivered = new Set(delivered);
        for (const [key, rows] of keys) {
            const sets = this.#keys.get(key)!;
            sets.sent!.isInCall = false;
            // To the end, so that the other keys are first in the next flush.
            this.#keys.delete(key);
            if (isDelivered.has(key)) {
                this.#refused.delete(key);
                rows.forEach(([id]) => sets.sent!.rows.delete(id));
                this.#numRows -= rows.length;
                if (sets.sent!.rows.size === 0) {
                    sets.sent = undefined;
                }
            }
            if (sets.sent || sets.open) {
                this.#keys.set(key, sets);
            }
            // The timer of these rows can be over, because they waited behind the sent ones.
            if (sets.open && !sets.sent) {
                this.#setTimer(Date.now() + this.#options.flushIntervalMs());
            }
        }
    }

    #waitAfterFailure(waits: Map<string, Failure>, name: string, maxRows?: number): void {
        const failures = (waits.get(name)?.failures ?? 0) + 1;
        const backoffMs = Math.min(this.#options.flushIntervalMs() * 2 ** failures, MAX_BACKOFF_MS);
        // The same time for many keys, so that they share a flush.
        const stepMs = this.#stepMs();
        const retryAt = Math.ceil((Date.now() + backoffMs * (0.5 + Math.random() / 2)) / stepMs) * stepMs;
        waits.set(name, { failures, retryAt, maxRows: maxRows && Math.max(1, Math.floor(maxRows)) });
        this.#setTimer(retryAt);
    }

    /** The time between two flushes for rows that could not go. Each flush looks at all the keys, so it cannot run too often. */
    #stepMs(): number {
        return Math.min(this.#options.flushIntervalMs(), 100);
    }

    #load(): void {
        if (this.#isLoaded) {
            return;
        }
        const { kv } = this.#storage;
        const { prefix, durable } = this.#options;
        for (const [storageKey, row] of kv.list<Row>({ prefix })) {
            const [, setId, keyLength, keyAndRow] = /^(\d+):(\d+):([^]*)$/.exec(storageKey.slice(prefix.length))!;
            const key = keyAndRow!.slice(0, Number(keyLength));
            const id = Number(setId);
            let { sent, open } = this.#keys.get(key) ?? {};
            // The list is in the order of the sets, so when a key has two sets, the first one was sent.
            if (open && open.id !== id) {
                sent = open;
                open = undefined;
            }
            open ??= { id, rows: new Set() };
            open.rows.add(keyAndRow!.slice(key.length));
            this.#keys.set(key, { sent, open });
            this.#numRows++;
            this.#nextSetId = Math.max(this.#nextSetId, id + 1);
            if (!durable) {
                this.#rows.put(storageKey, row);
            }
        }
        // The buffer was durable before. Nothing deletes these rows later.
        if (!durable) {
            for (const [key, sets] of this.#keys) {
                for (const set of [sets.sent, sets.open]) {
                    set?.rows.forEach((id) => kv.delete(this.#rowKey(key, set, id)));
                }
            }
        }
        this.#isLoaded = true;
    }

    /** Starts a flush at this time, or earlier when a timer exists. */
    #setTimer(at: number): void {
        if (this.#timerAt <= at) {
            return;
        }
        clearTimeout(this.#timer);
        this.#timerAt = at;
        this.#timer = setTimeout(() => {
            this.#timerAt = Infinity;
            void this.#flush();
        }, at - Date.now());
    }

    #viewOf(key: string, set: RowSet): RowsView<Row> {
        const get = (id: string) => (set.rows.has(id) ? this.#rows.get<Row>(this.#rowKey(key, set, id)) : undefined);
        return new RowsView({
            get,
            list: () =>
                Array.from(set.rows)
                    .values()
                    .map((id) => [id, get(id)!]),
        });
    }

    /** The ID of the set has a fixed length, for the order of the list. The length of the key separates it from the ID of the row. */
    #rowKey(key: string, set: RowSet, id: string): string {
        return `${this.#options.prefix}${String(set.id).padStart(16, "0")}:${key.length}:${key}${id}`;
    }
}
