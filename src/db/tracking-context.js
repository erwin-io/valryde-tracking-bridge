import { ApiError } from '../lib/api-error.js';
// Stage 13b MVP constants (design Amendment 1 §13.2, approved with PR #17).
export const maxAffectedJeepneys = 250;
export const mutationLockTimeout = '2s';
export const mutationRetries = 3;
const transientCodes = new Set(['55P03', '40P01', '40001']);
const keySql = `hashtextextended('valryde:tracking-context:' || id::text, 0)`;
// Two-int advisory locks occupy a separate key space from the bigint jeepney locks. The global
// acquisition order is group -> route -> direction -> jeepney; each tier sorts its hashed keys.
// A route/direction edit holds its anchor while it discovers and bumps members. Every mutation
// that can introduce a new assignment to that anchor must take it before its jeepney keys.
const anchorNamespaces = { group: 1, route: 2, direction: 3 };
export async function lockTrackingAnchors(executor, kind, ids) {
    if (ids.length === 0)
        return;
    await executor.query(`SELECT pg_advisory_xact_lock($1::int, key)
     FROM (SELECT DISTINCT hashtext(id::text) AS key FROM unnest($2::uuid[]) AS id) anchors
     ORDER BY key`, [anchorNamespaces[kind], ids]);
}
/**
 * Takes the shared jeepney advisory keys for this transaction: computed, de-duplicated and
 * acquired in bigint key order (X3), so a hash collision can serialize but never deadlock.
 * Returns the acquired keys as decimal strings.
 */
export async function lockTrackingContexts(executor, jeepneyIds) {
    const result = await executor.query(`SELECT k::text AS key, pg_advisory_xact_lock(k)
     FROM (SELECT DISTINCT ${keySql} AS k FROM unnest($1::uuid[]) AS id) keys
     ORDER BY k`, [jeepneyIds]);
    return new Set(result.rows.map((row) => row.key));
}
export async function trackingContextKeys(executor, jeepneyIds) {
    const result = await executor.query(`SELECT DISTINCT ${keySql}::text AS key FROM unnest($1::uuid[]) AS id`, [jeepneyIds]);
    return new Set(result.rows.map((row) => row.key));
}
/** Bumps the context version; the cutover instant is read after the locks were taken (X4). */
export async function bumpTrackingContexts(executor, jeepneyIds) {
    if (jeepneyIds.length === 0)
        return;
    await executor.query(`UPDATE jeepneys SET
       tracking_context_version = tracking_context_version + 1,
       tracking_context_changed_at = clock_timestamp()
     WHERE id = ANY($1::uuid[])`, [jeepneyIds]);
}
/**
 * The Agent A side of the shared Stage 13b protocol (§4.2, X1, X3, X7): discover, cap, lock in key
 * order, revalidate the key set, apply, bump, commit. Transient lock failures retry the whole
 * transaction; once exhausted the caller gets 503 TRACKING_CONTEXT_BUSY with nothing committed.
 */
export async function runContextMutation(pool, mutation) {
    for (let attempt = 0;; attempt += 1) {
        const discovered = unique(await mutation.affected(pool));
        assertWithinCap(discovered);
        const client = await pool.connect();
        let outcome;
        try {
            await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
            await client.query(`SET LOCAL lock_timeout = '${mutationLockTimeout}'`);
            await mutation.lockAnchors?.(client);
            // An assignment may have committed while an anchor was queued. Discover again after taking
            // it, then lock the complete current set before the final key-set recheck.
            const anchored = unique(await mutation.affected(client));
            assertWithinCap(anchored);
            const locked = await lockTrackingContexts(client, anchored);
            const current = unique(await mutation.affected(client));
            assertWithinCap(current);
            const currentKeys = await trackingContextKeys(client, current);
            if ([...currentKeys].every((key) => locked.has(key))) {
                const value = await mutation.apply(client, current);
                await bumpTrackingContexts(client, current);
                await client.query('COMMIT');
                outcome = { done: true, value };
            }
            else {
                // The committed affected set grew after discovery: start again with the complete set.
                await client.query('ROLLBACK');
                outcome = { done: false };
            }
        }
        catch (error) {
            await client.query('ROLLBACK').catch(() => undefined);
            if (!isTransient(error))
                throw error;
            outcome = { done: false };
        }
        finally {
            client.release();
        }
        if (outcome.done)
            return outcome.value;
        if (attempt >= mutationRetries) {
            throw new ApiError(503, 'TRACKING_CONTEXT_BUSY', 'Vehicle tracking context is busy; retry the request');
        }
    }
}
function assertWithinCap(jeepneyIds) {
    if (jeepneyIds.length > maxAffectedJeepneys) {
        throw new ApiError(422, 'TRACKING_CONTEXT_MUTATION_TOO_LARGE', `This change affects more than ${maxAffectedJeepneys} jeepneys`, { affectedJeepneyCount: jeepneyIds.length, maxAffectedJeepneys });
    }
}
function unique(ids) {
    return [...new Set(ids)];
}
function isTransient(error) {
    return (typeof error === 'object' && error !== null && 'code' in error &&
        typeof error.code === 'string' && transientCodes.has(error.code));
}
