import { LeaseLostError, leaseHeartbeatMs } from './tracking-lease.js';
/**
 * B4 durable mode for the Tracking Bridge: holds the fenced writer lease (heartbeat, reacquire with a
 * new fence after loss), turns each batch into ordered writer calls and runs the expiry/context sweep.
 * Only constructed when persistence is explicitly enabled; the default Bridge stays log-only.
 * A sink error (lease lost, DB outage, exhausted retries) propagates so the Bridge reconnects and
 * redelivers; nothing uncommitted is acknowledged.
 */
export class TrackingPersistence {
    #writer;
    #leases;
    #options;
    #now;
    #log;
    #counts = new Map();
    #lease = null;
    #timers = [];
    #tick = Promise.resolve();
    #lastCommitAt;
    #lastError;
    /** Status ingress order; strictly increasing for the life of the process (epoch = lease fence). */
    #statusSequence = 0n;
    constructor(writer, leases, options) {
        this.#writer = writer;
        this.#leases = leases;
        this.#options = options;
        this.#now = options.now ?? Date.now;
        this.#log = options.log ?? (() => undefined);
    }
    /** Tries to take the lease now and starts heartbeat/sweep ticks either way. */
    async start() {
        await this.#maintain();
        this.#timers = [
            setInterval(() => this.#serial(() => this.#maintain()), this.#options.heartbeatMs ?? leaseHeartbeatMs),
            setInterval(() => this.#serial(() => this.#sweep()), this.#options.sweepMs ?? 1_000),
        ];
        return this.#lease !== null;
    }
    sink = async (batch) => {
        const lease = this.#lease;
        if (lease === null)
            throw new LeaseLostError();
        const receivedAt = new Date(this.#now()).toISOString();
        // Recover bounded authenticated Traccar raw tail before an adaptive
        // replacement lease exposes its latest position. Default writer unchanged.
        if(batch.reconciliation&&this.#options.recoverAdaptive){
            for(const device of batch.devices){
                const recovery=await this.#writer.adaptiveRecoveryRequest(device.uniqueId,lease);
                if(recovery===null)continue;
                const latest=[...batch.positions,...batch.invalidPositions].find(position=>position.uniqueId===device.uniqueId);
                if(!latest||String(recovery.deviceId)!==String(device.id))throw new Error('Adaptive latest provider position unavailable');
                try {
                    const raw=await this.#options.recoverAdaptive(recovery,device);
                    await this.#writer.recoverAdaptiveRoutine(device.uniqueId,lease,{...raw,
                        latestPositionId:latest.positionId,deviceStatus:device.status.toUpperCase()});
                } catch(error) {
                    this.#log('Adaptive checkpoint reconciliation unavailable',
                        {reason:error instanceof Error && /^(Adaptive|Checkpoint|Traccar|Gap|Unverified|Ambiguous)/.test(error.message) ? error.message : 'RECOVERY_FAILED'});
                    throw error;
                }
            }
        }
        // Connectivity first, in arrival order; ordered in the DB by Traccar lastUpdate, never by fixes.
        for (const device of batch.devices) {
            this.#statusSequence += 1n;
            await this.#write(() => this.#writer.applyStatus({
                deviceId: String(device.id), uniqueId: device.uniqueId, status: device.status,
                lastUpdate: device.lastUpdate ?? null,
                source: batch.reconciliation ? 'REST_RECONCILIATION' : 'DEVICE',
                sequence: String(this.#statusSequence),
            }, lease));
        }
        // Fix-time order inside a batch, so an invalid fix never makes an earlier valid one look old.
        const items = [
            ...batch.positions.map((position) => observation(position, true, receivedAt)),
            ...batch.invalidPositions.map((position) => observation(position, false, receivedAt)),
        ].sort((left, right) => Date.parse(left.fixTime) - Date.parse(right.fixTime));
        const lanes = this.#options.lanes ?? 1;
        if (!Number.isInteger(lanes) || lanes < 1 || lanes > 4)
            throw new RangeError('Writer lanes must be an integer from 1 to 4');
        // Only consecutive groups of distinct tracker identities may run in parallel.
        // Await all in-flight transactions before returning an error to the socket handler.
        const limit = lanes * 16;
        for (let start = 0; start < items.length;) {
            const seen = new Set();
            let end = start;
            while (end < items.length && end - start < limit && !seen.has(items[end].uniqueId)) {
                seen.add(items[end++].uniqueId);
            }
            const parts = [];
            for (let at = start; at < end; at += 16) parts.push(items.slice(at, Math.min(at + 16, end)));
            const writes = parts.map(async part => {
                if (this.#writer.applyBatch === undefined) {
                    for (const item of part) await this.#write(() => this.#writer.apply(item, lease));
                } else {
                    await this.#write(() => this.#writer.applyBatch(part, lease));
                }
            });
            const results = await Promise.allSettled(writes);
            const failed = results.find(result => result.status === 'rejected');
            if (failed) throw failed.reason;
            if (this.#lease?.fence !== lease.fence || this.#lease.ownerId !== lease.ownerId)
                throw new LeaseLostError();
            start = end;
        }
    };
    async #write(run) {
        try {
            const applied = await run();
            const results = Array.isArray(applied) ? applied : [applied];
            for (const result of results) {
                this.#counts.set(result.disposition, (this.#counts.get(result.disposition) ?? 0) + 1);
                if (result.materializedChange) this.#lastCommitAt = this.#now();
            }
        }
        catch (error) {
            // A failed database call cannot prove the old fence is still live.
            this.#lease = null;
            this.#lastError = error instanceof LeaseLostError ? 'LEASE_LOST' : 'WRITE_FAILED';
            throw error;
        }
    }
    /** Idempotent: stops ticks, waits for the running one, then releases only a still-matching lease. */
    async stop() {
        for (const timer of this.#timers)
            clearInterval(timer);
        this.#timers = [];
        await this.#tick;
        const lease = this.#lease;
        this.#lease = null;
        if (lease !== null)
            await this.#leases.release(lease).catch(() => false);
    }
    // Health fields exclude coordinates, provider identities and credentials.
    health() {
        return {
            leaseHeld: this.#lease !== null,
            fence: this.#lease?.fence ?? null,
            lastCommitAt: this.#lastCommitAt === undefined ? null : new Date(this.#lastCommitAt).toISOString(),
            lastError: this.#lastError ?? null,
            dispositions: Object.fromEntries(this.#counts),
        };
    }
    #serial(task) {
        this.#tick = this.#tick.then(task).catch(() => undefined);
    }
    async #maintain() {
        try {
            if (this.#lease !== null && await this.#leases.heartbeat(this.#lease, this.#options.phase?.()))
                return;
            if (this.#lease !== null)
                this.#log('Tracking writer lease lost', { fence: this.#lease.fence });
            this.#lease = await this.#leases.acquire(this.#options.ownerId);
            if (this.#lease !== null)
                this.#log('Tracking writer lease acquired', { fence: this.#lease.fence });
        }
        catch {
            // A heartbeat exception leaves ownership uncertain until a new acquisition succeeds.
            this.#lease = null;
            this.#lastError = 'LEASE_UNAVAILABLE';
        }
    }
    async #sweep() {
        const lease = this.#lease;
        if (lease === null)
            return;
        try {
            if (await this.#writer.sweep(lease, this.#options.sweepBatch ?? 100) > 0)
                this.#lastCommitAt = this.#now();
        }
        catch {
            // A failed sweep also makes the cached lease unsafe for subsequent writes.
            this.#lease = null;
            this.#lastError = 'SWEEP_FAILED';
        }
    }
}
function observation(position, valid, receivedAt) {
    return {
        deviceId: String(position.deviceId), uniqueId: position.uniqueId, positionId: String(position.positionId), valid,
        latitude: position.latitude, longitude: position.longitude,
        fixTime: position.fixTime, deviceTime: position.deviceTime, serverTime: position.serverTime,
        speedKph: position.speedKph, heading: position.heading, motion: position.motion, receivedAt,
    };
}
