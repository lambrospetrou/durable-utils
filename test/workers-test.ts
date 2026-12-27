import { DurableObject } from "cloudflare:workers";
import { RegionPlaceableTarget, RegionPlaceableWorkerEntrypoint } from "../src/experimental/region-placer";
import {
    AcceptorClient,
    PrepareNode,
    AcceptNode,
    PrepareResult,
    AcceptResult,
    BallotNumber,
} from "../src/experimental/consensus/caspaxos";
import { WorkBudget, type WorkResult } from "../src/work-budget";
import {
    type ReducerIngestMessage,
    type ReducerMergeMessage,
    ShardedReducerDOPeer,
    type ShardedReducerDOTarget,
} from "../src/do-reducer";
import { apiUsageOperators, type RequestLog, type UsageDelta, type UsageSummary } from "./reducer-api-usage";
export { RegionPlacer, RegionPlacerDO } from "../src/experimental/region-placer";

export class SQLiteDO extends DurableObject {
    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
    }

    async actorId() {
        return String(this.ctx.id);
    }

    async echo(s: string) {
        return s;
    }

    async sql(query: string) {
        return this.ctx.storage.sql.exec(query).toArray();
    }
}

export class CASPaxosDO extends DurableObject implements PrepareNode, AcceptNode {
    private acceptorClient: AcceptorClient;
    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
        this.acceptorClient = new AcceptorClient(ctx.storage);
    }

    async actorId() {
        return String(this.ctx.id);
    }

    async prepare(key: string, tick: BallotNumber, extra?: any): Promise<PrepareResult> {
        return await this.acceptorClient.prepare(key, tick, extra);
    }

    async accept(
        key: string,
        ballot: BallotNumber,
        value: any,
        promise: BallotNumber,
        extra?: any,
    ): Promise<AcceptResult> {
        return await this.acceptorClient.accept(key, ballot, value, promise, extra);
    }
}

/** The fields that let a test make the reducer fail, and count its calls. */
abstract class ReducerDO<Input, Delta, State>
    extends DurableObject<Env>
    implements ShardedReducerDOTarget<Input, Delta, State>
{
    protected abstract peer: ShardedReducerDOPeer<Input, Delta, State>;

    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
        this.#hold.resolve();
    }

    #failMerges = false;
    /** The merges wait for it. */
    #hold = Promise.withResolvers<void>();
    #calls = { ingest: 0, merge: 0, alarm: 0 };
    #isLimiterFull = false;
    #limiterKeys: string[] = [];
    protected rateLimit = {
        binding: {
            limit: async (options: RateLimitOptions) => {
                this.#limiterKeys.push(options.key);
                return this.#isLimiterFull ? { success: false } : this.env.ELASTIC_RATE_LIMITER.limit(options);
            },
        },
        limit: 50_000,
    };

    configure(options: { failMerges?: boolean; holdMerges?: boolean; isLimiterFull?: boolean }) {
        this.#failMerges = options.failMerges ?? false;
        this.#isLimiterFull = options.isLimiterFull ?? false;
        this.#hold.resolve();
        this.#hold = Promise.withResolvers<void>();
        if (!options.holdMerges) this.#hold.resolve();
    }

    calls() {
        return this.#calls;
    }

    /** The keys of the rate limiting binding that this Durable Object used. */
    limiterKeys() {
        return this.#limiterKeys;
    }

    /** The deltas in storage. */
    storedDeltas(): [key: string, delta: unknown][] {
        const prefix = "__du_reducer:p:";
        return [...this.ctx.storage.kv.list<{ v: unknown }>({ prefix })].map(([key, { v }]) => [
            key.slice(prefix.length),
            v,
        ]);
    }

    /** The keys of the deltas in storage. */
    waitingKeys(): string[] {
        return this.storedDeltas().map(([key]) => key);
    }

    /** The number of keys in storage. */
    storageSize(): number {
        return [...this.ctx.storage.kv.list()].length;
    }

    /** Removes the instance from memory, with its timers. */
    crash() {
        this.ctx.abort("simulated crash");
    }

    alarmTime() {
        return this.ctx.storage.getAlarm();
    }

    async reduceIngest(msg: ReducerIngestMessage<Input>) {
        this.#calls.ingest++;
        return this.peer.ingest(msg);
    }

    async reduceMerge(msg: ReducerMergeMessage<Delta>) {
        this.#calls.merge++;
        await this.#hold.promise;
        if (this.#failMerges) throw new Error("simulated merge error");
        return this.peer.merge(msg);
    }

    async reduceDelete(key: string) {
        return this.peer.delete(key);
    }

    async reduceGet(key: string) {
        return this.peer.get(key);
    }

    async alarm() {
        this.#calls.alarm++;
        await this.peer.alarm();
    }
}

export class CounterReducerDO extends ReducerDO<number, number, number> {
    protected peer = new ShardedReducerDOPeer<number>(this.ctx, this.env.CounterReducerDO, {
        reducer: (a, b) => a + b,
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
        maxPendingKeys: 100,
        maxKeysPerBatch: 10,
    });
}

export class MemoryCounterReducerDO extends ReducerDO<number, number, number> {
    protected peer = new ShardedReducerDOPeer<number>(this.ctx, this.env.MemoryCounterReducerDO, {
        reducer: (a, b) => a + b,
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
        durability: "memory",
    });
}

export class ApiUsageReducerDO extends ReducerDO<RequestLog, UsageDelta, UsageSummary> {
    protected peer = new ShardedReducerDOPeer<RequestLog, UsageDelta, UsageSummary>(
        this.ctx,
        this.env.ApiUsageReducerDO,
        {
            reducer: apiUsageOperators,
            maxUnitsPerSecond: 1_000,
            rateLimit: this.rateLimit,
        },
    );
}

/** The set of all the cities. Each write is a batch of names, and the root has one row for each city. */
export class CitiesReducerDO extends ReducerDO<string[], Set<string>, never> {
    protected peer = new ShardedReducerDOPeer<string[], Set<string>, never>(this.ctx, this.env.CitiesReducerDO, {
        reducer: {
            ingest: (delta, cities) => new Set([...(delta ?? []), ...cities]),
            combine: (a, b) => new Set([...a, ...b]),
            apply: (_state: undefined, delta: Set<string>) => {
                const sql = this.#sql();
                for (const city of delta) {
                    sql.exec("INSERT OR IGNORE INTO cities VALUES (?)", city);
                }
                return undefined;
            },
        },
        maxUnitsPerSecond: 1_000,
        rateLimit: this.rateLimit,
    });

    /** Only a root needs the table, and the ingest shards have the same class. */
    #sql() {
        const { sql } = this.ctx.storage;
        sql.exec("CREATE TABLE IF NOT EXISTS cities (name TEXT PRIMARY KEY) WITHOUT ROWID");
        return sql;
    }

    /** The next cities in alphabetical order. */
    page(after: string, limit: number): string[] {
        return this.#sql()
            .exec<{ name: string }>("SELECT name FROM cities WHERE name > ? ORDER BY name LIMIT ?", after, limit)
            .toArray()
            .map(({ name }) => name);
    }
}

export class ElasticDO extends DurableObject<Env> {
    #busy = false;
    #handled = 0;
    #budget = new WorkBudget({ maxUnitsPerSecond: 1_000 });

    setBusy(busy: boolean) {
        this.#busy = busy;
    }

    handled() {
        return this.#handled;
    }

    async echo(value: string): Promise<WorkResult<string>> {
        return this.#budget.run((work) => {
            if (this.#busy) work.reject("not now");
            this.#handled++;
            return value;
        });
    }

    async work(units: number): Promise<WorkResult<number>> {
        return this.#budget.run((work) => {
            this.#handled++;
            work.charge(units);
            return units;
        });
    }

    async fail(): Promise<WorkResult<string>> {
        return this.#budget.run(async () => {
            this.#handled++;
            throw new Error("handler failed");
        });
    }

    /** The handler calls another Durable Object, and that one is overloaded. */
    async callOverloaded(): Promise<WorkResult<string>> {
        return this.#budget.run(async () => {
            this.#handled++;
            return await this.env.ElasticDO.getByName("nested").throwOverloaded();
        });
    }

    /** Fails in the same way as a call that the runtime rejects: an error with `.overloaded`, and no reply. */
    async throwOverloaded(): Promise<string> {
        throw Object.assign(new Error("Durable Object is overloaded."), { overloaded: true });
    }
}

export default {
    async fetch(request: Request, env: Env, ctx: ExecutionContext) {
        const { pathname, searchParams } = new URL(request.url);

        console.log("FETCH", pathname, searchParams.get("hint"));

        if (pathname === "/region-placer/autoinfer" || pathname === "/region-placer/auxiliary") {
            const locationHint = searchParams.get("hint") ?? "eeur";

            // console.log("LOCATION HINT", locationHint);

            // FIXME SUPER WEIRD that removing ALL the console.log below makes the tests hang.
            // Keeping at least one console.log everything works fine. Vitest setup is buggy...
            let stubToDipose: Disposable | null = null;
            try {
                if (pathname === "/region-placer/autoinfer") {
                    // console.log("AUTOINFER", locationHint);
                    stubToDipose = await env.TargetWorker.regionPlace(locationHint as DurableObjectLocationHint);
                    // console.log("AUTOINFER TARGET PLACED", locationHint);
                } else {
                    // console.log("AUXILIARY", locationHint);
                    stubToDipose = await env.RegionPlacer.place(
                        locationHint as DurableObjectLocationHint,
                        "TargetWorker",
                    );
                }
                const workerTarget = stubToDipose as unknown as ITargetWorker;
                // console.log("TARGET LOCATION", locationHint);
                const targetLocationHint = await workerTarget.targetLocationHint();
                // console.log("TARGET PINGING", locationHint);
                const result = await workerTarget.ping("boomer");
                // console.log("RESPONDING", locationHint);
                return new Response(`${result} @ ${targetLocationHint}`);
            } finally {
                // DO NOT REMOVE FOR NOW.
                console.log("DISPOSING", locationHint);
                if (stubToDipose) {
                    stubToDipose[Symbol.dispose]();
                }
            }
        }

        return new Response("-_-", { status: 404 });
    },
};

interface ITargetWorker extends RegionPlaceableTarget {
    ping(v: string): Promise<string>;
}

export class TargetWorker extends RegionPlaceableWorkerEntrypoint {
    async ping(v: string) {
        console.log("TargetWorker: hello from ping...", v);
        // console.log("ping: BEFORE timeout...");
        // await new Promise(function (resolve: (value: unknown) => void) {
        //     setTimeout(() => resolve(undefined), 5_000);
        // });
        // console.log("ping: AFTER timeout...");
        return "ping:" + v;
    }
}
