import { LeaseLostError, leaseHeartbeatMs } from './tracking-lease.js';
import { AdaptiveRecoveryUnavailableError } from './checkpoint-tail.js';
import { TraccarError } from './traccar-client.js';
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
    #reconciledFence = null;
    #recoveryGaps = 0;
    #checkpointCommits = 0;
    #acknowledgedStates = 0;
    #timers = [];
    #heartbeatTick = null;
    #sweepTick = null;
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
            setInterval(() => this.#scheduleHeartbeat(), this.#options.heartbeatMs ?? leaseHeartbeatMs),
            setInterval(() => this.#scheduleSweep(), this.#options.sweepMs ?? 1_000),
        ];
        return this.#lease !== null;
    }
    sink = async (batch) => {
        const lease = this.#lease;
        if (lease === null)
            throw new LeaseLostError();
        const receivedAt = new Date(this.#now()).toISOString();
        // A newly acquired fence may not become RUNNING until authenticated
        // provider reconciliation finishes; this forces a socket reconnect if
        // the lease was replaced while the socket was otherwise healthy.
        if(this.#options.recoverAdaptive&&!batch.reconciliation&&this.#reconciledFence!==lease.fence)
            throw new LeaseLostError();
        if(batch.reconciliation&&this.#options.recoverAdaptive){
            try {
                for(const device of batch.devices){
                    const recovery=await this.#writer.adaptiveRecoveryRequest(device.uniqueId,lease);
                    if(recovery===null)continue;
                    const latest=[...batch.positions,...batch.invalidPositions].find(position=>position.uniqueId===device.uniqueId);
                    let reason= recovery.reset ? 'STALE_CHECKPOINT' : !latest||String(recovery.deviceId)!==String(device.id) ? 'MISSING_PROVIDER_POSITION' : null;
                    if(reason===null){
                        try {
                            const raw=await this.#options.recoverAdaptive(recovery,device);
                            const recovered=await this.#writer.recoverAdaptiveRoutine(device.uniqueId,lease,{...raw,
                                latestPositionId:latest.positionId,deviceStatus:device.status.toUpperCase()});
                            this.#record(recovered);
                        } catch(error) {
                            // Only validation/provider evidence failures become a
                            // per-device gap. DB, fence and Redis failures still
                            // fail the whole batch and require a new fence.
                            if(!(error instanceof AdaptiveRecoveryUnavailableError||error instanceof TraccarError))throw error;
                            reason='UNVERIFIED_PROVIDER_TAIL';
                        }
                    }
                    if(reason!==null){
                        await this.#write(lease,()=>this.#writer.resetAdaptiveForReconciliation(device.uniqueId,lease));
                        this.#recoveryGaps++;
                        this.#log('Adaptive checkpoint recovery gap',{reason});
                    }
                }
            } catch (error) {
                this.#invalidate(lease,error instanceof LeaseLostError ? "LEASE_LOST" : "RECOVERY_FAILED");
                throw error;
            }
        }
        // Connectivity first, in arrival order; ordered in the DB by Traccar lastUpdate, never by fixes.
        for (const device of batch.devices) {
            this.#statusSequence += 1n;
            await this.#write(lease,() => this.#writer.applyStatus({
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
                    for (const item of part) await this.#write(lease,() => this.#writer.apply(item, lease));
                } else {
                    await this.#write(lease,() => this.#writer.applyBatch(part, lease));
                }
            });
            const results = await Promise.allSettled(writes);
            const failed = results.find(result => result.status === 'rejected');
            if (failed) throw failed.reason;
            if (this.#lease?.fence !== lease.fence || this.#lease.ownerId !== lease.ownerId)
                throw new LeaseLostError();
            start = end;
        }
        if (batch.reconciliation && this.#options.recoverAdaptive) {
            if (this.#lease?.fence !== lease.fence || this.#lease.ownerId !== lease.ownerId) throw new LeaseLostError();
            this.#reconciledFence=lease.fence;
        }
    };
    async #write(lease,run) {
        try {
            const applied = await run();
            const results = Array.isArray(applied) ? applied : [applied];
            for (const result of results) this.#record(result);
        }
        catch (error) {
            // A failed database call cannot prove the old fence is still live.
            this.#invalidate(lease,error instanceof LeaseLostError ? 'LEASE_LOST' : 'WRITE_FAILED');
            throw error;
        }
    }
    #record(result) {
        this.#counts.set(result.disposition, (this.#counts.get(result.disposition) ?? 0) + 1);
        if (result.materializedChange) {
            this.#lastCommitAt = this.#now();
            if(this.#options.recoverAdaptive){
                this.#acknowledgedStates++;
                if(result.durableCheckpoint===true)this.#checkpointCommits++;
            }
        }
    }
    /** Idempotent: stops ticks, waits for the running one, then releases only a still-matching lease. */
    async stop() {
        for (const timer of this.#timers)
            clearInterval(timer);
        this.#timers = [];
        await Promise.all([this.#heartbeatTick,this.#sweepTick]);
        const lease = this.#lease;
        this.#lease = null;
        if (lease !== null)
            await this.#leases.release(lease).catch(() => false);
    }
    // Health fields exclude coordinates, provider identities and credentials.
    health() {
        return {
            leaseHeld: this.#lease !== null,
            ...(this.#options.recoverAdaptive ? {checkpointMode:'adaptive', recoveryReady:this.#lease!==null&&this.#reconciledFence===this.#lease.fence,
                recoveryGaps:this.#recoveryGaps, checkpointCommits:this.#checkpointCommits, acknowledgedStates:this.#acknowledgedStates} : {checkpointMode:'every-fix'}),
            fence: this.#lease?.fence ?? null,
            lastCommitAt: this.#lastCommitAt === undefined ? null : new Date(this.#lastCommitAt).toISOString(),
            lastError: this.#lastError ?? null,
            dispositions: Object.fromEntries(this.#counts),
        };
    }
    #invalidate(lease,error) {
        // A late failure from an old operation cannot clear a newly acquired fence.
        if(this.#lease!==lease)return;
        this.#lease=null;
        this.#lastError=error;
        this.#log('Tracking persistence invalidated lease',{reason:error,fence:lease?.fence??null});
    }
    #scheduleHeartbeat() {
        // Renewal cannot wait behind a slow/queued sweep. PostgreSQL's lease
        // row locks and expiry predicates remain the authoritative fence.
        if(this.#heartbeatTick!==null)return;
        this.#heartbeatTick=(this.#writer.withLeaseRenewal===undefined?this.#maintain():
            this.#writer.withLeaseRenewal(()=>this.#maintain())).finally(()=>{this.#heartbeatTick=null;});
    }
    #scheduleSweep() {
        // Coalesce missed ticks instead of accumulating an unbounded promise queue.
        // Prefer an already-running renewal when the timer deadlines coincide.
        if(this.#sweepTick!==null||this.#heartbeatTick!==null)return;
        this.#sweepTick=this.#sweep().finally(()=>{this.#sweepTick=null;});
    }
    async #maintain() {
        const lease=this.#lease;
        try {
            const phase=this.#options.phase?.();
            const visiblePhase=this.#options.recoverAdaptive&&phase==='RUNNING'&&this.#reconciledFence!==lease?.fence?'RECONCILING':phase;
            if (lease !== null && await this.#leases.heartbeat(lease, visiblePhase))
                return;
            // An overlapping write/sweep may already have invalidated this lease.
            if (this.#lease !== lease) return;
            if (lease !== null)
                this.#log('Tracking writer lease lost', { fence: lease.fence });
            this.#lease = await this.#leases.acquire(this.#options.ownerId);
            if (this.#lease !== null)
                this.#log('Tracking writer lease acquired', { fence: this.#lease.fence });
        }
        catch {
            // A heartbeat exception leaves ownership uncertain until a new acquisition succeeds.
            this.#invalidate(lease,'LEASE_UNAVAILABLE');
        }
    }
    async #sweep() {
        const lease = this.#lease;
        if (lease === null || (this.#options.recoverAdaptive&&this.#reconciledFence!==lease.fence))
            return;
        try {
            const changed=await this.#writer.sweep(lease, this.#options.sweepBatch ?? 100);
            if(changed>0){
                this.#lastCommitAt=this.#now();
                if(this.#options.recoverAdaptive){this.#checkpointCommits+=changed;this.#acknowledgedStates+=changed;}
            }
        }
        catch {
            // A failed sweep also makes the cached lease unsafe for subsequent writes.
            this.#invalidate(lease,'SWEEP_FAILED');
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
