/** The `period` of the binding in `wrangler.toml`. */
const PERIOD_MS = 10_000;
/** More than the time that one test needs. */
const NEEDED_MS = 2_000;

/**
 * The local rate limiting binding starts all its counts from 0 when a new period of the clock starts. A test that uses the
 * exact counts calls this first, so that no new period starts during the test.
 */
export async function waitForRateLimitWindow(): Promise<void> {
    const leftMs = PERIOD_MS - (Date.now() % PERIOD_MS);
    if (leftMs < NEEDED_MS) {
        await scheduler.wait(leftMs + 10);
    }
}
