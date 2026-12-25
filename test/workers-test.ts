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
