import type { WorkResult } from "./work-budget.js";

// This module is internal, and the package does not export it.

/** The longest wait before the next send to a target that fails. */
const MAX_BACKOFF_MS = 10_000;
/** The alarm is this much later than the flush. While there is traffic, the Durable Object runs one alarm in this time. */
const FALLBACK_ALARM_MS = 5_000;
/** A batch gets no more rows after this size. One RPC call can have 32 MiB, and one row 8 MB. */
const MAX_BATCH_BYTES = 8_000_000;

export type ReducerRow<Row> = [id: string, row: Row];

/** A key with rows that the target did not take, for example because they are too large for its storage. */
export type RefusedKey = [key: string, error: string];

/**
 * The rows of one key in this Durable Object. A row can be anything that `ctx.storage.kv` can store, but not `undefined`.
 * Do not change a row that you get: put a new one.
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
    /** Reads one row at a time from the storage. The loop can change the rows, and it does not get the rows that it adds. */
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
            if (row === undefined) {
                storage.delete(storageKey(id));
            } else {
                storage.put(storageKey(id), row);
            }
        }
    }
}

interface RowSet {
    /** It is in the storage key, so that the same row can be in two sets. */
    id: number;
    rows: Set<string>;
}

/** The waiting rows of a key. A change goes to the open set. The sent set stays the same until the target has it. */
interface RowSets {
    sent?: RowSet;
    open?: RowSet;
}

/** An estimate of the bytes of a row in an RPC message. A value can have a reference to itself, so `seen` stops the recursion. */
function sizeOf(value: unknown, seen = new Set<unknown>()): number {
    if (typeof value === "string") {
        return value.length;
    }
    if (typeof value !== "object" || value === null || seen.has(value)) {
        return 8;
    }
    if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) {
        return value.byteLength;
    }
    seen.add(value);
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
    /** Returns the keys that the target refused. Each of them tries again alone. */
    send: (target: string, keys: [key: string, rows: ReducerRow<Row>[]][]) => Promise<WorkResult<RefusedKey[]>>;
}

/**
 * The rows that wait in a Durable Object until another one has them. It uses the alarm of the Durable Object.
 *
 * - A timer in memory starts each flush, because an alarm costs a request and a row. The alarm is only for the rows in storage
 *   of a Durable Object that stopped before its timer.
 * - A target can get a row two times, when a call fails after the target took it.
 * - A target that fails does not delay the other targets, and a key that its target refuses does not delay the other keys.
 *   They wait, and try again until the target takes them.
 */
export class RowBuffer<Row> {
    #storage: DurableObjectStorage;
    #options: RowBufferOptions<Row>;
    #isLoaded = false;
    /** This instance set an alarm that did not run yet. */
    #hasAlarm = false;
    #timer?: ReturnType<typeof setTimeout>;
    #timerAt = Infinity;
    /** The last flush. The next one waits for it. */
    #flushing: Promise<void> = Promise.resolve();
    /** The IDs of the waiting rows of each key. The rows are in `#rows`. */
    #keys = new Map<string, RowSets>();
    #numRows = 0;
    #nextSetId = 0;
    /** Where the rows wait: in storage, or in memory. */
    #rows: Pick<SyncKvStorage, "get" | "put" | "delete">;
    /** The targets that failed or rejected the last call, and `<target>/<key>` for each key that its target refused. */
    #failing = new Map<string, { failures: number; retryAt: number; maxRows?: number }>();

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

    #flush(): Promise<void> {
        const send = () => this.#sendPending();
        this.#flushing = this.#flushing.then(send, send);
        return this.#flushing;
    }

    /** Sends one batch to each target. */
    async #sendPending(): Promise<void> {
        // A change that arrives during the flush changes the open rows, and never the sent ones.
        const now = Date.now();
        const batches = new Map<
            string,
            { target: string; size: number; numRows: number; keys: Map<string, ReducerRow<Row>[]> }
        >();
        let isBatchFull = false;
        for (const [key, sets] of this.#keys) {
            const target = this.#options.targetOf(key);
            // A key that its target refused goes alone, so that it cannot delay the other keys.
            const keyLane = `${target}/${key}`;
            const lane = this.#failing.has(keyLane) ? keyLane : target;
            const { maxRows = this.#options.maxRowsPerBatch, retryAt = 0 } = this.#failing.get(lane) ?? {};
            if (retryAt > now) {
                continue;
            }
            const batch = batches.get(lane) ?? {
                target,
                size: 0,
                numRows: 0,
                keys: new Map<string, ReducerRow<Row>[]>(),
            };
            batches.set(lane, batch);
            if (batch.numRows >= maxRows || batch.size >= MAX_BATCH_BYTES) {
                isBatchFull = true;
                continue;
            }
            if (!sets.sent) {
                sets.sent = sets.open;
                sets.open = undefined;
            }
            const rows: ReducerRow<Row>[] = [];
            for (const id of sets.sent!.rows) {
                if (batch.numRows >= maxRows || batch.size >= MAX_BATCH_BYTES) {
                    isBatchFull = true;
                    break;
                }
                const row = this.#rows.get<Row>(this.#rowKey(key, sets.sent!, id))!;
                rows.push([id, row]);
                batch.numRows++;
                batch.size += sizeOf(row);
            }
            batch.keys.set(key, rows);
        }
        // No row goes there now, for example because the targets of the keys changed. Its time in the past must not start a flush.
        for (const [lane, { retryAt }] of this.#failing) {
            if (retryAt <= now && !batches.has(lane)) {
                this.#failing.delete(lane);
            }
        }

        await Promise.all(Array.from(batches, ([lane, { target, keys }]) => this.#send(lane, target, keys)));

        // The changes that arrived during the flush have set a timer. The rest of the rows need one here.
        const retryAt = Math.min(...Array.from(this.#failing.values(), (failing) => failing.retryAt));
        const nextAt = isBatchFull ? Date.now() : retryAt;
        if (nextAt < Infinity) {
            this.#setTimer(nextAt);
        }
    }

    /** Sends one batch. The rows that the target does not take stay in the sent set of their key. */
    async #send(lane: string, target: string, batch: Map<string, ReducerRow<Row>[]>): Promise<void> {
        const flushIntervalMs = this.#options.flushIntervalMs();
        const failed = (failedLane: string, error: unknown) => {
            const failures = (this.#failing.get(failedLane)?.failures ?? 0) + 1;
            const backoffMs = Math.min(flushIntervalMs * 2 ** failures, MAX_BACKOFF_MS);
            this.#failing.set(failedLane, {
                failures,
                retryAt: Date.now() + backoffMs * (0.5 + Math.random() / 2),
                // Fewer rows in the next call, because all of them can be too large for one call.
                maxRows: Math.max(1, Math.floor([...batch.values()].reduce((n, rows) => n + rows.length, 0) / 2)),
            });
            console.error({
                message: "ShardedReducerDO: a flush failed",
                target: failedLane,
                failures,
                error: String(error),
            });
        };
        let delivered: string[] = [];
        try {
            const result = await this.#options.send(target, [...batch]);
            if (result.ok) {
                const refused = new Map(result.value);
                delivered = [...batch.keys()].filter((key) => !refused.has(key));
                if (lane === target || refused.size === 0) {
                    this.#failing.delete(lane);
                }
                refused.forEach((error, key) => failed(`${target}/${key}`, error));
            } else {
                const maxRows = this.#failing.get(lane)?.maxRows;
                this.#failing.set(lane, { failures: 0, retryAt: Date.now() + flushIntervalMs, maxRows });
            }
        } catch (error) {
            failed(lane, error);
        }
        const isDelivered = new Set(delivered);
        try {
            this.#storage.transactionSync(() => {
                for (const key of delivered) {
                    for (const [id] of batch.get(key)!) {
                        this.#rows.delete(this.#rowKey(key, this.#keys.get(key)!.sent!, id));
                    }
                }
            });
        } catch (error) {
            // The rows stay in storage, so the next instance sends them again.
            console.error({ message: "ShardedReducerDO: a cleanup failed", target, error: String(error) });
        }
        for (const [key, rows] of batch) {
            const sets = this.#keys.get(key)!;
            // To the end, so that the other keys are first in the next flush.
            this.#keys.delete(key);
            if (isDelivered.has(key)) {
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
                this.#setTimer(Date.now() + flushIntervalMs);
            }
        }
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
