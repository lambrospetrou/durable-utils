/**
 * Provides the time and the randomness that the utilities of this package use.
 * Give a custom implementation to control these, for example to make tests deterministic.
 *
 * Each utility accepts only the functions that it uses, so one full `Platform` works with all of them.
 * This interface can get more functions in a later version. To keep a full custom platform valid then, start from
 * `defaultPlatform`: `const platform: Platform = { ...defaultPlatform, now: () => 0 }`.
 */
export interface Platform {
    /**
     * @returns The current time in milliseconds, with the same contract as `Date.now()`.
     */
    now(): number;

    /**
     * @returns A number in the range [0, 1), with the same contract as `Math.random()`.
     */
    random(): number;

    /**
     * @param ms Number of milliseconds to wait.
     * @param options.signal If given, the wait should stop early and reject with `signal.reason` when the signal aborts.
     * @returns A promise that resolves after `ms` milliseconds.
     */
    wait(ms: number, options?: { signal?: AbortSignal }): Promise<void>;
}

/**
 * The default `Platform` that uses `Date.now()`, `Math.random()`, and `setTimeout()`.
 */
export const defaultPlatform: Platform = {
    now: () => Date.now(),
    random: () => Math.random(),
    wait: (ms: number, options?: { signal?: AbortSignal }) =>
        new Promise<void>((resolve, reject) => {
            const signal = options?.signal;
            if (signal?.aborted) {
                reject(signal.reason);
                return;
            }
            const onAbort = () => {
                clearTimeout(timer);
                reject(signal!.reason);
            };
            const timer = setTimeout(() => {
                signal?.removeEventListener("abort", onAbort);
                resolve();
            }, ms);
            signal?.addEventListener("abort", onAbort, { once: true });
        }),
};
