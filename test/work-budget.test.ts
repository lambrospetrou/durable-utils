import { describe, expect, it, vi } from "vitest";
import { WorkBudget } from "../src/work-budget";

const T0 = 1_750_000_000_000;

/** A platform with a clock that only the test moves. */
function makePlatform(ms = T0) {
    return {
        ms,
        now: function () {
            return this.ms;
        },
    };
}

describe("WorkBudget", () => {
    it("should reject an invalid maxUnitsPerSecond", () => {
        for (const maxUnitsPerSecond of [0, -1, 1.5, NaN, Infinity]) {
            expect(() => new WorkBudget({ maxUnitsPerSecond })).toThrowError("Invalid maxUnitsPerSecond");
        }
    });

    it("should reject the requests of a second above maxUnitsPerSecond, and run the others", async () => {
        const platform = makePlatform();
        const budget = new WorkBudget({ maxUnitsPerSecond: 3, platform });
        const handler = vi.fn(() => "done");
        const replies = await Promise.all([1, 2, 3, 4, 5].map(() => budget.run(handler)));
        expect(replies.map((r) => r.ok)).toEqual([true, true, true, false, false]);
        expect(replies[0]).toEqual({ ok: true, value: "done", cost: 1 });
        expect(replies[4]).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
        expect(handler).toHaveBeenCalledTimes(3);

        platform.ms = T0 + 999;
        expect((await budget.run(handler)).ok).toBe(false);
        platform.ms = T0 + 1_000;
        expect((await budget.run(handler)).ok).toBe(true);
    });

    it("should not reject requests when the clock goes back", async () => {
        const platform = makePlatform();
        const budget = new WorkBudget({ maxUnitsPerSecond: 1, platform });
        await budget.run(() => 0);
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
        platform.ms = T0 - 10_000;
        expect(await budget.run(() => 0)).toEqual({ ok: true, value: 0, cost: 1 });
    });

    it("should count the units that the handler charges, and reply with the cost", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 10, platform: makePlatform() });
        const reply = await budget.run((work) => {
            work.charge(3);
            work.charge(0.5);
            return "a";
        });
        expect(reply).toEqual({ ok: true, value: "a", cost: 3.5 });
        // 6.5 units are left, so this request can start, and it uses more than that.
        expect(await budget.run((work) => work.charge(7))).toMatchObject({ ok: true, cost: 7 });
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
    });

    it("should count at least 1 unit for each request, and count it one time", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 5, platform: makePlatform() });
        for (const charges of [[], [0], [1], [0.25, 0.5], [0.5, 0.5]]) {
            const reply = await budget.run((work) => charges.forEach((units) => work.charge(units)));
            expect(reply).toEqual({ ok: true, value: undefined, cost: 1 });
        }
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
    });

    it("should count the units immediately, also when the handler still runs or fails", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 10, platform: makePlatform() });
        const running = budget.run(async (work) => {
            work.charge(5);
            await Promise.resolve();
        });
        const failing = budget.run((work) => {
            work.charge(5);
            throw new Error("broken");
        });
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
        await expect(failing).rejects.toThrowError("broken");
        expect(await running).toMatchObject({ ok: true, cost: 5 });
    });

    it("should pay for the units above the limit in the next seconds", async () => {
        const platform = makePlatform();
        const budget = new WorkBudget({ maxUnitsPerSecond: 10, platform });
        await budget.run((work) => work.charge(25));
        // 25 units are 2.5 seconds of work.
        for (const [second, ok] of [
            [0, false],
            [1, false],
            [2, true],
        ] as const) {
            platform.ms = T0 + second * 1_000;
            expect((await budget.run(() => 0)).ok).toBe(ok);
        }
        // The third second has 5 units from before, and 1 from the last request.
        expect(await Promise.all([1, 2, 3, 4, 5].map(async () => (await budget.run(() => 0)).ok))).toEqual([
            true,
            true,
            true,
            true,
            false,
        ]);
        platform.ms = T0 + 3_000;
        expect(await budget.run((work) => work.charge(1_000))).toMatchObject({ ok: true });
        platform.ms = T0 + 103_000;
        expect((await budget.run(() => 0)).ok).toBe(true);
    });

    it("should charge the second in which the handler calls charge()", async () => {
        const platform = makePlatform();
        const budget = new WorkBudget({ maxUnitsPerSecond: 10, platform });
        await budget.run((work) => {
            platform.ms = T0 + 5_000;
            // The first unit counts in the second in which the request started.
            work.charge(11);
        });
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
    });

    it("should reject invalid units, and not count them", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 6, platform: makePlatform() });
        for (const units of [-1, NaN, Infinity, Number.MAX_VALUE]) {
            await expect(budget.run((work) => work.charge(units))).rejects.toThrowError("Invalid units");
        }
        expect(await budget.run((work) => work.charge(0))).toEqual({ ok: true, value: undefined, cost: 1 });
        expect((await budget.run(() => 0)).ok).toBe(true);
        expect((await budget.run(() => 0)).ok).toBe(false);
    });

    it("should start the handler before it yields", () => {
        let started = false;
        void new WorkBudget({ maxUnitsPerSecond: 1 }).run(() => {
            started = true;
        });
        expect(started).toBe(true);
    });

    it("should reject the request when the handler calls reject(), with its reason", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 3, platform: makePlatform() });
        const after = vi.fn();
        const result = await budget.run((work) => {
            work.reject("queue full");
            after();
        });
        expect(result).toEqual({ ok: false, rejectedBy: "handler", reason: "queue full", cost: 1 });
        expect(after).not.toHaveBeenCalled();
        const noReason = await budget.run(async (work) => {
            await Promise.resolve();
            work.reject();
        });
        expect(noReason).toStrictEqual({ ok: false, rejectedBy: "handler", cost: 1 });
        // A rejected request also costs 1 unit.
        expect((await budget.run(() => 0)).ok).toBe(true);
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
    });

    it("should reject the request when parallel parts of the handler reject it", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 5 });
        const result = await budget.run(async (work) => {
            await Promise.all([1, 2, 3].map(async (part) => work.reject(`part ${part}`)));
        });
        expect(result).toEqual({ ok: false, rejectedBy: "handler", reason: "part 1", cost: 1 });
    });

    it("should count the units of a request that the handler rejects or fails", async () => {
        const budget = new WorkBudget({ maxUnitsPerSecond: 10, platform: makePlatform() });
        const rejected = await budget.run((work) => {
            work.charge(5);
            work.reject("late");
        });
        expect(rejected).toEqual({ ok: false, rejectedBy: "handler", reason: "late", cost: 5 });
        const failed = budget.run((work) => {
            work.charge(5);
            throw new Error("failed");
        });
        await expect(failed).rejects.toThrowError("failed");
        expect(await budget.run(() => 0)).toEqual({ ok: false, rejectedBy: "budget", cost: 0 });
    });

    it("should reject only with the reject() of its own handler", async () => {
        const outer = new WorkBudget({ maxUnitsPerSecond: 5 });
        const inner = new WorkBudget({ maxUnitsPerSecond: 5 });
        // A rejection of another budget is a value.
        const nested = await outer.run(() => inner.run((work) => work.reject("inner")));
        expect(nested).toEqual({
            ok: true,
            value: { ok: false, rejectedBy: "handler", reason: "inner", cost: 1 },
            cost: 1,
        });
        // The inner handler rejects the outer request, so it is an error for the inner budget.
        const through = await outer.run((work) => inner.run(() => work.reject("outer")));
        expect(through).toEqual({ ok: false, rejectedBy: "handler", reason: "outer", cost: 1 });
    });

    it("should throw the errors of the handler unchanged", async () => {
        const overloaded = Object.freeze(Object.assign(new TypeError("busy"), { overloaded: true, retryable: true }));
        for (const error of [overloaded, new Error("failed"), "text", undefined, null]) {
            const budget = new WorkBudget({ maxUnitsPerSecond: 1 });
            const failed = budget.run(async () => {
                throw error;
            });
            await expect(failed).rejects.toBe(error);
        }
        expect(overloaded).toMatchObject({ overloaded: true, retryable: true });
    });
});
