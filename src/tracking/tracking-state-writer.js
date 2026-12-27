import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { lockTrackingContexts } from '../db/tracking-context.js';
import { applyQualifyingFix, expireCompliance, resetCompliance, } from './route-compliance.js';
import { AdaptiveRecoveryUnavailableError, replayValidatedTail, selectCheckpointTail } from './checkpoint-tail.js';
import { checkpointRequired } from './checkpoint-policy.js';
import { resolveObservedDirection } from './direction-resolver.js';
import { projectionOf } from './live-projection.js';
import { LeaseLostError } from './tracking-lease.js';
// Frozen Stage 13b values (B0 matrix M2, Amendment 1 X7); deliberately not configuration.
const freshnessMs = 30_000;
const maxSpeedKph = 300;
// Conservative extra margin for unresolved direction GPS evidence.
const routeWideOutsideMarginM = 12;
const maxAttempts = 3;
const deadlineMs = 10_000;
const transientCodes = new Set(['40P01', '40001', '55P03']);
const columns = [
    'writer_fence',
    'mapping_id', 'gps_device_id', 'mapping_mapped_at', 'mapping_fingerprint', 'traccar_device_id',
    'traccar_position_id', 'fix_time', 'device_time', 'server_time', 'latitude', 'longitude', 'speed_kph', 'heading',
    'last_successful_update_at', 'fresh_until',
    'observed_at', 'received_at', 'location_status', 'location_reason',
    'tracker_status', 'status_source_time', 'status_observed_at', 'status_source', 'status_epoch', 'status_sequence',
    'motion_status',
    'route_id', 'route_direction_id', 'route_assignment_id', 'route_resolution', 'context_version', 'context_cutover_at',
    'context_fingerprint',
    'route_compliance', 'distance_m', 'outside_since', 'consecutive_outside', 'consecutive_inside', 'reentry_required',
    'compliance_changed_at',
];
/**
 * Durable, fenced latest-state writer (Stage 13b B2). One jeepney per READ COMMITTED transaction:
 * lease FOR SHARE → shared advisory key → Agent A context on the same client → state FOR UPDATE →
 * DB-clock normalization → classification → compare-and-set revision → COMMIT. No network I/O
 * happens while locks are held. Route compliance (B3) and its transition event commit in the same
 * transaction as the state revision.
 */
export class TrackingStateWriter {
    pool;
    contexts;
    #now;
    #random;
    #sleep;
    #databaseNow;
    #afterCommit;
    #projectionFailure;
    #pending = new WeakMap();
    #adaptive;
    #adaptiveQueue = Promise.resolve();
    #adaptiveVehicles = new Map();
    #activeSql = new Set();
    #renewalGate = null;
    #hot = new Map();
    #adaptivePending = new WeakMap();
    #recoveryRequired = new Set();
    constructor(pool, contexts, dependencies = {}) {
        this.pool = pool;
        this.contexts = contexts;
        this.#now = dependencies.now ?? Date.now;
        this.#random = dependencies.random ?? Math.random;
        this.#sleep = dependencies.sleep ?? delay;
        this.#databaseNow = dependencies.databaseNow;
        this.#afterCommit = dependencies.afterCommit;
        this.#projectionFailure = dependencies.projectionFailure;
        // Explicit reduced-checkpoint mode requires an acknowledged Redis projection.
        this.#adaptive = dependencies.adaptiveCheckpoint === true;
        if (this.#adaptive && !this.#afterCommit) throw new Error('Adaptive checkpoint mode requires acknowledged live store writes');
    }
    async apply(observation, lease) {
        const parsed = parse(observation);
        if (parsed === null)
            return outcome('REJECTED', 'MALFORMED');
        // Unlocked discovery only chooses the advisory key; the mapping is revalidated under it.
        const found = await this.pool.query('SELECT jeepney_id FROM traccar_device_mappings WHERE traccar_unique_id = $1', [observation.uniqueId]);
        const jeepneyId = found.rows[0]?.jeepney_id;
        if (jeepneyId === undefined)
            return outcome('UNMAPPED');
        return this.transaction((client) => this.applyLocked(client, jeepneyId, lease, { kind: 'POSITION', observation, parsed }),jeepneyId);
    }
    async adaptiveRecoveryRequest(uniqueId,lease) {
        if(!this.#adaptive)return null;
        const result=await this.pool.query(`SELECT s.jeepney_id,s.revision,s.writer_fence,s.fix_time,s.observed_at,
          s.traccar_device_id,s.traccar_position_id,s.updated_at FROM vehicle_latest_states s
          JOIN traccar_device_mappings m ON m.jeepney_id=s.jeepney_id WHERE m.traccar_unique_id=$1`,[uniqueId]);
        const row=result.rows[0];
        if(row===undefined)return null;
        const hot=this.#hot.get(row.jeepney_id);
        if(!this.#recoveryRequired.has(row.jeepney_id)&&hot?.writer_fence===lease.fence&&hot.durableRevision===row.revision)return null;
        const now=Date.now();
        if(!(row.fix_time instanceof Date)||now-row.fix_time.getTime()>120_000||row.fix_time>new Date(now))
            return {reset:true};
        return {deviceId:row.traccar_device_id,anchorAt:row.updated_at.toISOString(),
            range:{from:new Date(+row.fix_time-1000).toISOString(),to:new Date(now).toISOString()}};
    }
    /**
     * Anchored recovery of a routine, unambiguous Traccar tail.
     * The caller must retrieve complete raw history and current device status
     * from the authenticated provider while the new lease is RECONCILING.
     * If a historical transition or missing anchor is found, fail closed;
     * audited full event replay has not yet been activated.
     */
    async recoverAdaptiveRoutine(uniqueId, lease, { history, latestPositionId, deviceStatus, providerEvents, allowHistoricalEvents=false }) {
        if (!this.#adaptive) throw new Error('Adaptive recovery only exists in the isolated candidate');
        if (!Array.isArray(providerEvents) || providerEvents.length !== 0) {
            throw new AdaptiveRecoveryUnavailableError('Adaptive tail contains unverified provider events');
        }
        const found=await this.pool.query('SELECT jeepney_id FROM traccar_device_mappings WHERE traccar_unique_id=$1',[uniqueId]);
        const jeepneyId=found.rows[0]?.jeepney_id;
        if(jeepneyId===undefined)throw new AdaptiveRecoveryUnavailableError('Adaptive mapping no longer exists');
        return this.transaction(async client=>{
            await this.requireLease(client,lease);
            await lockTrackingContexts(client,[jeepneyId]);
            const context=await this.contexts.resolve(jeepneyId,client), mapping=context.mapping;
            const directions=context.effectiveRouteDirection?.directions ?? [];
            if(!mapping||mapping.traccarUniqueId!==uniqueId||!context.telemetryEligible||
               context.routeUsability!=='USABLE'||!directions.length)throw new AdaptiveRecoveryUnavailableError('Adaptive recovery context changed');
            const saved=await client.query(`SELECT ${columns.join(', ')},revision,updated_at
              FROM vehicle_latest_states WHERE jeepney_id=$1 FOR UPDATE`,[jeepneyId]);
            const durable=saved.rows[0];
            const direction=directions.find(d=>d.id===durable?.route_direction_id);
            if(!durable||durable.tracker_status!==deviceStatus||deviceStatus!=='ONLINE'||
               (durable.route_direction_id!==null&&durable.route_direction_id!==direction?.id)||durable.route_id!==context.effectiveRouteDirection.routeId)throw new AdaptiveRecoveryUnavailableError('Adaptive recovery status or route changed');
            const mappingFingerprint=sha256([mapping.mappingId,mapping.mappedAt.toISOString(),mapping.gpsDeviceId,
                mapping.gpsSetupRequestId,mapping.traccarUniqueId]);
            const contextFingerprint=sha256(contextIdentity(context,mappingFingerprint));
            if(durable.context_fingerprint!==contextFingerprint||durable.mapping_fingerprint!==mappingFingerprint)
                throw new AdaptiveRecoveryUnavailableError('Adaptive recovery generation changed');
            const tail=selectCheckpointTail(durable,history,{deviceId:durable.traccar_device_id,
                contextVersion:context.contextVersion,mappingFingerprint});
            if(String(tail.at(-1)?.id??durable.traccar_position_id)!==String(latestPositionId))
                throw new AdaptiveRecoveryUnavailableError('Adaptive tail does not cover provider latest position');
            let previous=durable;
            const replay=await replayValidatedTail(durable,tail,async position=>{
                const observed=resolveObservedDirection(directions,{latitude:position.latitude,longitude:position.longitude,
                    speedKph:position.speed*1.852,heading:position.course,motion:position.motion},previous);
                if((observed?.id??null)!==(direction?.id??null))throw new AdaptiveRecoveryUnavailableError('Observed direction changed in adaptive tail');
                previous={latitude:position.latitude,longitude:position.longitude,route_direction_id:direction?.id??null};
                const result=await client.query(`SELECT rd.id,ST_Distance(point.g,rd.geometry::geography,true) AS distance_m,
                  ST_DWithin(point.g,rd.geometry::geography,rd.corridor_m,true) AS inside,rd.corridor_m
                  FROM route_directions rd,(SELECT ST_SetSRID(ST_MakePoint($2::float8,$3::float8),4326)::geography AS g) point
                  WHERE rd.route_id=$1 AND rd.status='ACTIVE' ORDER BY distance_m,rd.id`,[context.effectiveRouteDirection.routeId,position.longitude,position.latitude]);
                const chosen=direction?result.rows.find(row=>row.id===direction.id):
                    result.rows.every(row=>!row.inside&&row.distance_m>row.corridor_m+routeWideOutsideMarginM)?result.rows[0]:undefined;
                if(!chosen||result.rows.length!==directions.length)throw new AdaptiveRecoveryUnavailableError('Ambiguous route-wide tail evidence');
                return {distanceM:chosen.distance_m,inside:chosen.inside,corridorM:chosen.corridor_m};
            },{allowHistoricalEvents});
            const recovered=replay.next;
            await this.requireLease(client,lease);
            const now=(await client.query('SELECT clock_timestamp() AS now')).rows[0].now;
            if(recovered.fix_time>now)throw new AdaptiveRecoveryUnavailableError('Adaptive replay returned future fix');
            const next=pick(recovered);
            next.writer_fence=lease.fence;
            // The retrieval is now, not an invented historical bridge receipt.
            if(tail.length)Object.assign(next,{received_at:now,last_successful_update_at:now});
            if(next.fresh_until<now){
                Object.assign(next,{location_status:'STALE',location_reason:'EXPIRED',motion_status:'UNKNOWN'});
                expireCompliance(next,now);
            }
            const revision=String(BigInt(durable.revision)+BigInt(tail.length)+1n);
            const values=columns.map(column=>next[column]);
            const committed=await client.query(`UPDATE vehicle_latest_states
              SET ${columns.map((column,index)=>column+' = $'+(index+4)).join(', ')},
                revision=$${columns.length+4},updated_at=clock_timestamp()
              WHERE jeepney_id=$1 AND revision=$2 AND writer_fence<=$3 RETURNING revision`,
              [jeepneyId,durable.revision,lease.fence,...values,revision]);
            if(committed.rows[0]?.revision!==revision)throw new LeaseLostError();
            for(const event of replay.events){
                const eventRevision=String(BigInt(durable.revision)+BigInt(event.sequence));
                // Final recovered checkpoint and every verified historical transition
                // are one transaction. An already committed event implies a newer
                // checkpoint anchor; a conflicting revision is not silently ignored.
                await client.query(`INSERT INTO route_compliance_events(jeepney_id,route_id,route_direction_id,mapping_id,context_version,
                  context_fingerprint,state_revision,event_type,from_state,to_state,fix_time,traccar_position_id,
                  distance_m,corridor_m,operator_id_at_event)
                  VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
                  [jeepneyId,context.effectiveRouteDirection.routeId,direction?.id??null,mapping.mappingId,context.contextVersion,contextFingerprint,eventRevision,
                    event.eventType,event.fromState,event.toState,event.fixTime,event.positionId,event.distanceM,event.corridorM,context.operatorId]);
            }
            const finalized={...outcome('RECONCILED',null,true,revision),durableCheckpoint:true};
            this.#pending.set(finalized,projectionOf(jeepneyId,next,lease,revision,direction?.corridorM));
            this.#adaptivePending.set(finalized,{jeepneyId,state:{...next,revision,durableRevision:revision},recovered:true});
            return finalized;
        },jeepneyId);
    }
    /**
     * Bounded recovery may be impossible for one tracker (offline, stale, missing
     * anchor, changed context or provider outage). Preserve committed events;
     * invalidate only that tracker's current location/compliance under the new
     * fence and keep its watermark/latch when identity did not change. The next
     * genuine fix rebuilds evidence; never infer positions or missed events.
     */
    async resetAdaptiveForReconciliation(uniqueId, lease) {
        if(!this.#adaptive) throw new Error('Adaptive recovery is not enabled');
        const found=await this.pool.query('SELECT jeepney_id FROM traccar_device_mappings WHERE traccar_unique_id=$1',[uniqueId]);
        const jeepneyId=found.rows[0]?.jeepney_id;
        if(jeepneyId===undefined)return outcome('UNMAPPED');
        return this.transaction(async client=>{
            await this.requireLease(client,lease);
            await lockTrackingContexts(client,[jeepneyId]);
            const context=await this.contexts.resolve(jeepneyId,client), mapping=context.mapping;
            if(!mapping||mapping.traccarUniqueId!==uniqueId)return outcome('UNMAPPED');
            const stored=await client.query('SELECT '+columns.join(', ')+', revision, updated_at FROM vehicle_latest_states WHERE jeepney_id=$1 FOR UPDATE',[jeepneyId]);
            const durable=stored.rows[0];
            if(!durable)return outcome('RECONCILED');
            const now=(await client.query('SELECT clock_timestamp() AS now')).rows[0].now;
            const mappingFingerprint=sha256([mapping.mappingId,mapping.mappedAt.toISOString(),mapping.gpsDeviceId,mapping.gpsSetupRequestId,mapping.traccarUniqueId]);
            const sameIdentity=durable.mapping_fingerprint===mappingFingerprint&&
                durable.context_fingerprint===sha256(contextIdentity(context,mappingFingerprint));
            const next=pick(durable);
            if(!sameIdentity){
                clear(next,'CONTEXT_CHANGED',now);
                Object.assign(next,{route_id:context.effectiveRouteDirection?.routeId??null,route_direction_id:null,
                    route_assignment_id:context.effectiveRouteDirection?.assignmentId??null,
                    route_resolution:resolution[context.routeUsability],context_version:context.contextVersion,
                    context_cutover_at:context.contextChangedAt,context_fingerprint:sha256(contextIdentity(context,mappingFingerprint))});
            }
            else {
                Object.assign(next,{location_status:'UNKNOWN',location_reason:'LEASE_LOST',motion_status:'UNKNOWN'});
                resetCompliance(next,true,now);
            }
            // The REST status is applied separately by the ordinary writer.
            // Keep its previous time watermark for same identity to prevent a
            // stale/conflicting status from resurrecting the vehicle.
            const result=await this.persist(client,jeepneyId,durable,next,lease,'RECONCILED','RECOVERY_GAP',
                context.effectiveRouteDirection?.directions.find(d=>d.id===next.route_direction_id)?.corridorM,durable,now,true);
            const pending=this.#adaptivePending.get(result);
            if(pending)pending.recovered=true;
            return result;
        },jeepneyId);
    }
    /** Tracker connectivity (B4-1): same lease, key, context revalidation and CAS as positions. */
    /**
     * Batch only positions. Preserve input order, recheck mappings under the shared locks,
     * and acknowledge the results only after COMMIT. Status and compliance rules are unchanged.
     */
    async applyBatch(observations, lease) {
        if (observations.length === 0 || observations.length > 16)
            throw new RangeError('Position batch must contain 1–16 items');
        if (observations.length === 1)
            return [await this.apply(observations[0], lease)];
        if (this.#adaptive && new Set(observations.map(item=>item.uniqueId)).size !== observations.length)
            throw new Error('Adaptive checkpoint batches require distinct devices');
        const items = observations.map((observation) => ({ observation, parsed: parse(observation) }));
        return this.transaction(async (client) => {
            // Lock order is lease first, then all advisory keys in canonical order.
            await this.requireLease(client, lease);
            const keys = [...new Set(items.filter(item => item.parsed !== null).map(item => item.observation.uniqueId))];
            const { rows } = await client.query(
                'SELECT traccar_unique_id, jeepney_id FROM traccar_device_mappings WHERE traccar_unique_id = ANY($1::text[])',
                [keys],
            );
            const mappings = new Map(rows.map(row => [row.traccar_unique_id, row.jeepney_id]));
            await lockTrackingContexts(client, [...new Set(mappings.values())]);
            const results = [];
            for (const { observation, parsed } of items) {
                const jeepneyId = mappings.get(observation.uniqueId);
                results.push(parsed === null ? outcome('REJECTED', 'MALFORMED')
                    : jeepneyId === undefined ? outcome('UNMAPPED')
                    : await this.applyLocked(client, jeepneyId, lease, { kind: 'POSITION', observation, parsed }, true));
            }
            return results;
        });
    }
    async applyStatus(observation, lease) {
        const status = parseStatus(observation);
        if (status === null)
            return outcome('REJECTED', 'MALFORMED');
        const found = await this.pool.query('SELECT jeepney_id FROM traccar_device_mappings WHERE traccar_unique_id = $1', [observation.uniqueId]);
        const jeepneyId = found.rows[0]?.jeepney_id;
        if (jeepneyId === undefined)
            return outcome('UNMAPPED');
        return this.transaction((client) => this.applyLocked(client, jeepneyId, lease, { kind: 'STATUS', observation, status }),jeepneyId);
    }
    /**
     * B4: materializes expiry, mapping removal or change, eligibility loss and A006 context changes for
     * one jeepney without an observation, under the same lock protocol and CAS as apply.
     */
    async reconcile(jeepneyId, lease) {
        return this.transaction((client) => this.applyLocked(client, jeepneyId, lease, null),jeepneyId);
    }
    /**
     * B4 sweep: one transaction per jeepney (X6), sequential, at most `limit` candidates per call.
     * Candidates are rechecked under the locks, so a concurrent newer fix always wins.
     * Returns how many rows gained a new revision.
     */
    async sweep(lease, limit = 100) {
        let candidates;
        if(this.#adaptive){
            const current=[], expired=[];
            const now=+(this.#databaseNow?.()??new Date(this.#now()));
            for(const [id,hot] of this.#hot){
                if(hot.writer_fence!==lease.fence||this.#recoveryRequired.has(id))continue;
                current.push(id);
                if(hot.location_status==='FRESH'&&hot.fresh_until instanceof Date&&+hot.fresh_until<now)expired.push(id);
            }
            if(current.length===0)return 0;
            // Use the hot freshness deadline, not the older SQL checkpoint.
            // Filtering before LIMIT avoids starving expired trackers behind
            // hundreds of fresh/absent SQL rows.
            candidates=await this.pool.query(`SELECT s.jeepney_id FROM vehicle_latest_states s
              JOIN jeepneys j ON j.id=s.jeepney_id
              LEFT JOIN traccar_device_mappings m ON m.jeepney_id=s.jeepney_id
              WHERE s.jeepney_id=ANY($2::uuid[]) AND (s.jeepney_id=ANY($3::uuid[])
                  OR s.context_version IS DISTINCT FROM j.tracking_context_version
                  OR (s.mapping_id IS NOT NULL AND m.id IS DISTINCT FROM s.mapping_id))
              ORDER BY s.jeepney_id LIMIT $1`,[limit,current,expired]);
        } else candidates = await this.pool.query(`SELECT s.jeepney_id FROM vehicle_latest_states s
       JOIN jeepneys j ON j.id = s.jeepney_id
       LEFT JOIN traccar_device_mappings m ON m.jeepney_id = s.jeepney_id
       WHERE (s.location_status = 'FRESH' AND s.fresh_until < clock_timestamp())
          OR s.context_version IS DISTINCT FROM j.tracking_context_version
          OR (s.mapping_id IS NOT NULL AND m.id IS DISTINCT FROM s.mapping_id)
       ORDER BY s.jeepney_id
       LIMIT $1`, [limit]);
        let changed = 0;
        for (const { jeepney_id: jeepneyId } of candidates.rows) {
            if ((await this.reconcile(jeepneyId, lease)).materializedChange)
                changed += 1;
        }
        return changed;
    }
    async requireLease(client, lease) {
        const held = await client.query(`SELECT 1 FROM tracking_bridge_leases
       WHERE deployment_key = 'primary' AND owner_id = $1 AND fence = $2 AND expires_at > clock_timestamp()
       FOR SHARE`, [lease.ownerId, lease.fence]);
        if (held.rowCount !== 1)
            throw new LeaseLostError();
    }
    async applyLocked(client, jeepneyId, lease, item, locksHeld = false) {
        if (!locksHeld) {
            await this.requireLease(client, lease);
            await lockTrackingContexts(client, [jeepneyId]);
        }
        const context = await this.contexts.resolve(jeepneyId, client,
            item?.kind==='POSITION'&&item.parsed.qualifies?item.observation:null);
        const mapping = context.mapping;
        if (item !== null && (mapping === null || mapping.traccarUniqueId !== item.observation.uniqueId)) {
            return outcome('UNMAPPED');
        }
        const stored = await client.query(`SELECT ${columns.join(', ')}, revision, updated_at FROM vehicle_latest_states WHERE jeepney_id = $1 FOR UPDATE`, [jeepneyId]);
        const durable = stored.rows[0];
        let current = durable;
        if (this.#adaptive) {
            if (this.#recoveryRequired.has(jeepneyId)) throw new Error('Adaptive checkpoint tail recovery required');
            const hot = this.#hot.get(jeepneyId);
            if (hot && hot.writer_fence === lease.fence && hot.durableRevision === durable?.revision) current = hot;
            else if (durable !== undefined) {
                // Existing/fenced durable state might lack uncheckpointed fixes.
                // Never silently resume compliance from it before tail replay.
                this.#recoveryRequired.add(jeepneyId);
                throw new Error('Adaptive checkpoint tail recovery required');
            }
        }
        // One DB clock reading after every lock (X4); all boundary comparisons stay in microsecond SQL time.
        const clockRow = await client.query(`WITH c AS (SELECT COALESCE($6::timestamptz, clock_timestamp()) AS now)
       SELECT c.now,
         EXISTS (SELECT 1 FROM tracking_bridge_leases WHERE deployment_key = 'primary'
           AND owner_id = $1 AND fence = $2 AND expires_at > c.now) AS lease_live,
         COALESCE(c.now > s.fresh_until, false) AS expired,
         $5::timestamptz < m.mapped_at AS pre_mapping,
         $5::timestamptz < j.tracking_context_changed_at AS pre_cutover,
         $5::timestamptz > c.now + interval '5 seconds' AS ahead,
         $5::timestamptz > c.now AS fix_ahead,
         c.now > $5::timestamptz + interval '30 seconds' AS arrived_stale
       FROM c
       JOIN jeepneys j ON j.id = $3
       LEFT JOIN traccar_device_mappings m ON m.id = $4
       LEFT JOIN vehicle_latest_states s ON s.jeepney_id = j.id`, [lease.ownerId, lease.fence, jeepneyId, mapping?.mappingId ?? null,
            item?.kind === 'POSITION' ? item.parsed.fix : null,
            this.#databaseNow?.() ?? null]);
        const clock = clockRow.rows[0];
        if (clock === undefined)
            throw new Error('Tracking context disappeared under its advisory key');
        // A lock wait may outlast the lease; an expired token must not write anything.
        if (!clock.lease_live)
            throw new LeaseLostError();
        const next = current === undefined ? blankState() : pick(current);
        const compliance = next;
        let durableEvent = false;
        const write = (disposition, reason = null) => this.persist(client, jeepneyId, current, next, lease, disposition, reason,
            context.effectiveRouteDirection?.directions.find(d=>d.id===next.route_direction_id)?.corridorM, durable, clock.now, durableEvent,
            next.route_resolution==='AMBIGUOUS'&&context.effectiveRouteDirection?.directions.length?
                Math.min(...context.effectiveRouteDirection.directions.map(d=>d.corridorM)):undefined);
        if (mapping === null) {
            // Reconcile only: the mapping is gone, so no provider identity or point may remain.
            if (current !== undefined && next.mapping_id !== null) {
                clear(next, 'UNMAPPED', clock.now);
                Object.assign(next, {
                    mapping_id: null, gps_device_id: null, mapping_mapped_at: null, mapping_fingerprint: null,
                    traccar_device_id: null,
                });
            }
            if(current!==undefined)Object.assign(next,{route_id:context.effectiveRouteDirection?.routeId??null,
                route_assignment_id:context.effectiveRouteDirection?.assignmentId??null,route_direction_id:null,
                route_resolution:resolution[context.routeUsability],context_version:context.contextVersion,context_cutover_at:context.contextChangedAt,context_fingerprint:null});
            return write('RECONCILED');
        }
        const deviceId = item?.observation.deviceId ?? next.traccar_device_id;
        const mappingFingerprint = sha256([
            mapping.mappingId, mapping.mappedAt.toISOString(), mapping.gpsDeviceId, mapping.gpsSetupRequestId,
            mapping.traccarUniqueId,
        ]);
        const contextFingerprint = sha256(contextIdentity(context, mappingFingerprint));
        if (current !== undefined) {
            if (next.mapping_id !== mapping.mappingId || next.traccar_device_id !== deviceId ||
                next.mapping_fingerprint !== mappingFingerprint) {
                clear(next, 'MAPPING_CHANGED', clock.now);
            }
            else if (next.context_fingerprint !== null && next.context_fingerprint !== contextFingerprint) {
                // Fail closed: no retained point or debounce run may carry into a new ownership/route context.
                clear(next, 'CONTEXT_CHANGED', clock.now);
            }
        }
        const effective = context.effectiveRouteDirection;
        // Without a provider device ID (reconciling an unmapped row) the mapping fields stay empty.
        if (deviceId !== null) {
            Object.assign(next, {
                mapping_id: mapping.mappingId,
                gps_device_id: mapping.gpsDeviceId,
                mapping_mapped_at: mapping.mappedAt,
                mapping_fingerprint: mappingFingerprint,
                traccar_device_id: deviceId,
            });
        }
        Object.assign(next, {
            route_id: effective?.routeId ?? null,
            route_direction_id: context.routeUsability === 'USABLE' && next.context_fingerprint===contextFingerprint &&
                effective?.directions.some(d=>d.id===next.route_direction_id)
                ? next.route_direction_id : null,
            route_assignment_id: effective?.assignmentId ?? null,
            route_resolution: context.routeUsability==='USABLE' && next.context_fingerprint===contextFingerprint && effective?.directions.some(d=>d.id===next.route_direction_id) ? 'RESOLVED' : resolution[context.routeUsability],
            context_version: context.contextVersion,
            context_cutover_at: context.contextChangedAt,
            context_fingerprint: contextFingerprint,
        });
        if(next.route_resolution!=='RESOLVED' && next.route_resolution!=='AMBIGUOUS')resetCompliance(next,false,clock.now);
        if (!context.telemetryEligible) {
            if (next.location_reason !== 'INELIGIBLE')
                clear(next, 'INELIGIBLE', clock.now);
            return item === null ? write('RECONCILED') : write('REJECTED', 'INELIGIBLE');
        }
        // Expiry is strictly DB now > fresh_until, normalized before the observation is classified.
        if (next.location_status === 'FRESH' && (this.#adaptive && next.fresh_until instanceof Date ? clock.now > next.fresh_until : clock.expired)) {
            Object.assign(next, { location_status: 'STALE', location_reason: 'EXPIRED', motion_status: 'UNKNOWN' });
            expireCompliance(compliance, clock.now);
        }
        if (item === null)
            return write('RECONCILED');
        if (item.kind === 'STATUS') {
            const [disposition, reason] = applyTrackerStatus(next, item.observation, item.status, lease.fence, clock.now);
            return write(disposition, reason);
        }
        const { observation, parsed } = item;
        // X5: the cutover fences use the GPS fix time only.
        if (clock.pre_mapping)
            return write('INVALIDATED', 'PRE_MAPPING');
        if (clock.pre_cutover)
            return write('INVALIDATED', 'PRE_CUTOVER');
        if (clock.ahead)
            return write('REJECTED', 'CLOCK_AHEAD');
        if (next.traccar_position_id === observation.positionId)
            return write('DUPLICATE');
        if (next.observed_at instanceof Date) {
            // Equal fix times with different position IDs: first committed wins.
            if (parsed.fix.getTime() === next.observed_at.getTime())
                return write('DUPLICATE');
            if (parsed.fix.getTime() < next.observed_at.getTime())
                return write('OUT_OF_ORDER');
        }
        const priorDirection=next.route_direction_id;
        const priorPosition={latitude:next.latitude,longitude:next.longitude,route_direction_id:priorDirection};
        const priorFix = next.fix_time instanceof Date ? next.fix_time : null;
        const continuous = priorFix !== null && next.observed_at instanceof Date &&
            next.observed_at.getTime() === priorFix.getTime() &&
            parsed.fix.getTime() - priorFix.getTime() <= freshnessMs;
        if (parsed.qualifies) {
            Object.assign(next, {
                traccar_position_id: observation.positionId,
                fix_time: parsed.fix,
                device_time: parsed.device,
                server_time: parsed.server,
                latitude: observation.latitude,
                longitude: observation.longitude,
                speed_kph: observation.speedKph,
                heading: observation.heading,
                last_successful_update_at: clock.now,
                fresh_until: new Date(parsed.fix.getTime() + freshnessMs),
                location_status: clock.arrived_stale ? 'STALE' : 'FRESH',
                location_reason: clock.arrived_stale ? 'EXPIRED' : 'VALID_FIX',
            });
        }
        else {
            // An invalid fix advances the watermark but keeps the last valid point private and unchanged.
            Object.assign(next, { location_status: 'INVALID', location_reason: 'INVALID_FIX' });
        }
        Object.assign(next, {
            observed_at: parsed.fix,
            received_at: parsed.received,
            // Movement is the provider's report on a fresh valid fix; never derived from speed or connectivity.
            motion_status: parsed.qualifies && !clock.arrived_stale && typeof observation.motion === 'boolean'
                ? (observation.motion ? 'MOVING' : 'STOPPED') : 'UNKNOWN',
        });
        // Only a newly accepted, fresh, not-ahead fix on a usable route counts toward compliance.
        let transition = null;
        let corridor;
        const direction=parsed.qualifies&&!clock.arrived_stale&&!clock.fix_ahead&&context.routeUsability==='USABLE'
            ? resolveObservedDirection(effective.directions,observation,continuous?priorPosition:null):null;
        const directionId=direction?.id ?? (!parsed.qualifies ? priorDirection : null);
        if(directionId!==priorDirection)resetCompliance(compliance,true,clock.now);
        next.route_direction_id=directionId??null;
        next.route_resolution=directionId?'RESOLVED':resolution[context.routeUsability];
        if (parsed.qualifies && !clock.arrived_stale && !clock.fix_ahead && context.routeUsability==='USABLE') {
            // Spatial verdicts were calculated with the assigned-plan context read.
            // Sorting only the active directions selects minimum distance evidence;
            // no extra per-fix database round trip.
            const evidence=effective.evidence.slice().sort((a,b)=>a.distance_m-b.distance_m||a.id.localeCompare(b.id));
            if(evidence.length!==effective.directions.length||evidence.some(row=>!Number.isFinite(row.distance_m)||typeof row.inside!=='boolean'))
                throw new Error('Invalid assigned route geometry evidence');
            corridor=directionId!=null?evidence.find(row=>row.id===directionId):
                evidence.every(row=>!row.inside&&row.distance_m>row.corridor_m+routeWideOutsideMarginM)?evidence[0]:undefined;
            if(corridor!==undefined) transition=applyQualifyingFix(compliance,{inside:corridor.inside,
                distanceM:corridor.distance_m,fixTime:parsed.fix,continuous,now:clock.now});
            else {
                resetCompliance(compliance,true,clock.now);
                // Positive measured route-wide evidence, not a fabricated direction.
                // For differing corridors, the projection uses the conservative
                // minimum active width; unknown/outside evidence stays null.
                if(evidence.some(row=>row.inside))compliance.distance_m=evidence[0].distance_m;
            }
        } else resetCompliance(compliance,true,clock.now);
        durableEvent = transition !== null;
        const result = await write('APPLIED');
        if (transition !== null && corridor !== undefined) {
            // Same transaction as the revision; UNIQUE(jeepney_id, state_revision) makes a replay a no-op.
            await client.query(`INSERT INTO route_compliance_events(jeepney_id, route_id, route_direction_id, mapping_id, context_version,
           context_fingerprint, state_revision, event_type, from_state, to_state, fix_time, traccar_position_id,
           distance_m, corridor_m, operator_id_at_event)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
         ON CONFLICT (jeepney_id, state_revision) DO NOTHING`, [jeepneyId, effective.routeId, directionId, mapping.mappingId, context.contextVersion, contextFingerprint, result.revision,
                transition.eventType, transition.fromState, transition.toState, parsed.fix, observation.positionId,
                corridor.distance_m, corridor.corridor_m, context.operatorId]);
        }
        return result;
    }
    async persist(client, jeepneyId, current, next, lease, disposition, reason, corridorM, durable, now, durableEvent, routeCorridorM=corridorM) {
        const changed = current === undefined
            ? disposition === 'APPLIED'
            : columns.some((column) => column !== 'writer_fence' && !same(current[column], next[column])) ||
                (this.#adaptive && (durableEvent || current.writer_fence!==lease.fence));
        if (!changed)
            return outcome(disposition, reason, false, current?.revision ?? null);
        if (this.#adaptive) {
            next.writer_fence = lease.fence;
            const revision = String(BigInt(current?.revision ?? '0') + 1n);
            const checkpoint = checkpointRequired(durable === undefined ? null :
                {state: durable, acknowledgedAt: new Date(durable.updated_at).getTime()}, next, now.getTime(),
                {hasDurableEvent: durableEvent});
            if (!checkpoint) {
                const tentative = {...outcome(disposition, reason, true, revision),durableCheckpoint:false};
                this.#pending.set(tentative, projectionOf(jeepneyId, next, lease, revision, corridorM,routeCorridorM));
                this.#adaptivePending.set(tentative, {jeepneyId, state:{...next,revision,durableRevision:durable.revision}});
                return tentative;
            }
        }
        const values = columns.map((column) => (column === 'writer_fence' ? lease.fence : next[column]));
        const expected = this.#adaptive ? durable : current;
        const adaptiveRevision = this.#adaptive ? String(BigInt(current?.revision ?? '0') + 1n) : null;
        const result = expected === undefined
            ? await client.query(`INSERT INTO vehicle_latest_states(jeepney_id, ${columns.join(', ')}${this.#adaptive ? ', updated_at' : ''})
         VALUES ($1, ${columns.map((_, index) => `$${index + 2}`).join(', ')}${this.#adaptive ? ', $' + (columns.length + 2) : ''})
         ON CONFLICT (jeepney_id) DO NOTHING RETURNING revision`, [jeepneyId, ...values, ...(this.#adaptive ? [now] : [])])
            : await client.query(`UPDATE vehicle_latest_states
         SET ${columns.map((column, index) => `${column} = $${index + 4}`).join(', ')},
           revision = ${this.#adaptive ? '$' + (columns.length + 4) : 'revision + 1'}, updated_at = ${this.#adaptive ? '$' + (columns.length + 5) : 'clock_timestamp()'}
         WHERE jeepney_id = $1 AND revision = $2 AND writer_fence <= $3 RETURNING revision`,
                [jeepneyId, expected.revision, lease.fence, ...values, ...(this.#adaptive ? [adaptiveRevision, now] : [])]);
        const revision = result.rows[0]?.revision;
        if (revision === undefined) {
            // Under the advisory key and row lock only a newer fence can have moved an existing row.
            if (expected !== undefined)
                throw new LeaseLostError();
            throw new Error('Tracking state row was inserted outside the shared advisory key');
        }
        const finalized = this.#adaptive ? {...outcome(disposition, reason, true, revision),durableCheckpoint:true} : outcome(disposition, reason, true, revision);
        if (this.#afterCommit) this.#pending.set(finalized, projectionOf(jeepneyId, next, lease, revision, corridorM,routeCorridorM));
        if (this.#adaptive) this.#adaptivePending.set(finalized, {jeepneyId,state:{...next,revision,durableRevision:revision}});
        return finalized;
    }
    /** Retries the whole transaction, never a statement, and acknowledges only after COMMIT. */
    async transaction(work,jeepneyId) {
        if (!this.#adaptive) return this.#transaction(work);
        // Strict post-COMMIT Redis acknowledgement order is per jeepney. The
        // fenced SQL transaction maintains the shared advisory key. Independent
        // vehicles may progress concurrently; a multi-vehicle batch remains a
        // global barrier so its lock and projection ordering stay unchanged.
        if(jeepneyId===undefined){
            const run=Promise.all([this.#adaptiveQueue,...this.#adaptiveVehicles.values()]).then(()=>this.#transaction(work));
            this.#adaptiveQueue=run.catch(()=>undefined);
            return run;
        }
        const run=Promise.all([this.#adaptiveQueue,this.#adaptiveVehicles.get(jeepneyId)]).then(()=>this.#transaction(work));
        const tail=run.catch(()=>undefined);
        this.#adaptiveVehicles.set(jeepneyId,tail);
        void tail.then(()=>{if(this.#adaptiveVehicles.get(jeepneyId)===tail)this.#adaptiveVehicles.delete(jeepneyId);});
        return run;
    }
    /** Give the lease row UPDATE priority over continuous FOR SHARE writers.
     * Count only admitted SQL attempts (not queued observations or Redis I/O).
     * The database still enforces owner, fence, expiry, and transaction locks.
     */
    async withLeaseRenewal(work){
        if(this.#renewalGate!==null)throw Error('Lease renewal already in progress');
        let unblock;
        this.#renewalGate=new Promise(resolve=>{unblock=resolve;});
        try{await Promise.all([...this.#activeSql]);return await work();}
        finally{this.#renewalGate=null;unblock();}
    }
    async #admitSql(){
        while(this.#renewalGate!==null)await this.#renewalGate;
        let finished;
        const active=new Promise(resolve=>{finished=resolve;});
        this.#activeSql.add(active);
        return ()=>{this.#activeSql.delete(active);finished();};
    }
    async #transaction(work) {
        const deadline = this.#now() + deadlineMs;
        for (let attempt = 1;; attempt += 1) {
            let failure, value, committed = false;
            const releaseAdmission=await this.#admitSql();
            let client;
            try{client=await this.pool.connect();}catch(error){releaseAdmission();throw error;}
            try {
                // Static simple-query batch: one round trip, no interpolation.
                await client.query("BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout = '1s'; SET LOCAL statement_timeout = '5s'");
                value = await work(client);
                await client.query('COMMIT');
                committed = true;
            }
            catch (error) {
                await client.query('ROLLBACK').catch(() => undefined);
                failure = error;
            }
            finally {
                client.release();
                releaseAdmission();
            }
            if (committed) {
                // Never emit uncommitted state or hold a DB connection across Redis I/O.
                // A projection outage cannot roll back an already committed transition.
                let adaptiveFailure = false;
                const publishResult = async result => {
                    const projection = this.#pending.get(result);
                    if (!projection) return;
                    this.#pending.delete(result);
                    const adaptive = this.#adaptivePending.get(result);
                    this.#adaptivePending.delete(result);
                    try {
                        const ack = await Promise.race([this.#afterCommit(projection), delay(2500, undefined, { ref: false }).then(() => { throw new Error('Projection timeout'); })]);
                        if (adaptive) {
                            if (ack !== 1) throw new Error('Adaptive live projection not acknowledged');
                            this.#hot.set(adaptive.jeepneyId,adaptive.state);
                            if(adaptive.recovered)this.#recoveryRequired.delete(adaptive.jeepneyId);
                        }
                    } catch {
                        try { this.#projectionFailure?.(); } catch { /* logging cannot change committed result */ }
                        if (adaptive) {
                            this.#recoveryRequired.add(adaptive.jeepneyId);
                            this.#hot.delete(adaptive.jeepneyId);
                            adaptiveFailure = true;
                        }
                    }
                };
                // Adaptive batches are explicitly distinct vehicle IDs. Publish their
                // committed independent version fences together (Redis auto-pipelining),
                // while retaining strict serial ordering across whole transactions.
                if(this.#adaptive&&Array.isArray(value))await Promise.all(value.map(publishResult));
                else for(const result of Array.isArray(value)?value:[value])await publishResult(result);
                if (adaptiveFailure) throw new Error('Adaptive checkpoint tail recovery required');
                return value;
            }
            const wait = 50 + Math.floor(this.#random() * 150);
            if (!isTransient(failure) || attempt >= maxAttempts || this.#now() + wait >= deadline)
                throw failure;
            await this.#sleep(wait);
        }
    }
}
const resolution = { USABLE: 'AMBIGUOUS', UNASSIGNED: 'UNASSIGNED', INACTIVE: 'INACTIVE', CONFLICT: 'CONFLICT' };
function contextIdentity(context, mappingFingerprint) {
    const effective = context.effectiveRouteDirection;
    return [
        context.contextVersion, mappingFingerprint, context.operatorId, context.routeUsability,
        effective?.assignmentId ?? null, effective?.routeId ?? null, effective?.routeStatus ?? null,
        effective?.directions ?? [],
    ];
}
function blankState() {
    const state = Object.fromEntries(columns.map((column) => [column, null]));
    Object.assign(state, {
        location_status: 'UNKNOWN', location_reason: 'NO_FIX', tracker_status: 'UNKNOWN', status_source: 'NONE',
        motion_status: 'UNKNOWN', route_resolution: 'UNASSIGNED', route_compliance: 'UNKNOWN',
        consecutive_outside: 0, consecutive_inside: 0, reentry_required: false,
    });
    return state;
}
function pick(row) {
    return Object.fromEntries(columns.map((column) => [column, row[column]]));
}
/** Drops every fix, observation, tracker status and compliance value; the revision keeps increasing. */
function clear(state, reason, now) {
    const blank = blankState();
    for (const column of [
        'traccar_position_id', 'fix_time', 'device_time', 'server_time', 'latitude', 'longitude', 'speed_kph', 'heading',
        'last_successful_update_at', 'fresh_until', 'observed_at', 'received_at',
        'tracker_status', 'status_source_time', 'status_observed_at', 'status_source', 'status_epoch', 'status_sequence',
        'motion_status',
    ])
        state[column] = blank[column];
    Object.assign(state, { location_status: 'UNKNOWN', location_reason: reason, route_direction_id:null, route_resolution:state.route_id?'AMBIGUOUS':'UNASSIGNED' });
    resetCompliance(state, false, now);
}
function parse(observation) {
    if (!isBigint(observation.deviceId) || !isBigint(observation.positionId))
        return null;
    if (typeof observation.uniqueId !== 'string' || observation.uniqueId === '')
        return null;
    const fix = time(observation.fixTime);
    const received = time(observation.receivedAt);
    if (fix === null || received === null)
        return null;
    const device = time(observation.deviceTime);
    const server = time(observation.serverTime);
    const qualifies = observation.valid === true && device !== null && server !== null &&
        within(observation.latitude, -90, 90) && within(observation.longitude, -180, 180) &&
        within(observation.speedKph, 0, maxSpeedKph) && within(observation.heading, 0, 360) && observation.heading < 360;
    return { fix, received, device, server, qualifies };
}
const statusFutureToleranceMs = 5_000;
function parseStatus(observation) {
    if (!isBigint(observation.deviceId) || typeof observation.uniqueId !== 'string' || observation.uniqueId === '') {
        return null;
    }
    if (typeof observation.sequence !== 'string' || !/^(0|[1-9][0-9]{0,17})$/.test(observation.sequence))
        return null;
    if (observation.source !== 'DEVICE' && observation.source !== 'REST_RECONCILIATION')
        return null;
    const sourceTime = observation.lastUpdate === null ? null : time(observation.lastUpdate);
    if (observation.lastUpdate !== null && sourceTime === null)
        return null;
    const reported = observation.status === 'online' ? 'ONLINE' : observation.status === 'offline' ? 'OFFLINE' : 'UNKNOWN';
    // Without a communication time there is no evidence to confirm either ONLINE or OFFLINE.
    return { tracker: sourceTime === null ? 'UNKNOWN' : reported, sourceTime };
}
/**
 * Orders connectivity by Traccar `lastUpdate`: older -> OUT_OF_ORDER; equal and same -> DUPLICATE;
 * equal but different -> UNKNOWN (conflict). An untimed observation never overrides a timed one and
 * only advances within the current epoch (lease fence) by ingress sequence.
 */
function applyTrackerStatus(state, observation, status, fence, now) {
    const prior = state.status_source_time instanceof Date ? state.status_source_time : null;
    const priorSequence = state.status_epoch === fence && typeof state.status_sequence === 'string'
        ? BigInt(state.status_sequence) : null;
    if (priorSequence !== null && BigInt(observation.sequence) <= priorSequence)
        return ['DUPLICATE', null];
    let tracker = status.tracker;
    let reason = null;
    if (status.sourceTime !== null) {
        if (status.sourceTime.getTime() > now.getTime() + statusFutureToleranceMs)
            return ['REJECTED', 'CLOCK_AHEAD'];
        if (prior !== null && status.sourceTime.getTime() < prior.getTime())
            return ['OUT_OF_ORDER', null];
        if (prior !== null && status.sourceTime.getTime() === prior.getTime()) {
            if (state.tracker_status === tracker)
                return ['DUPLICATE', null];
            tracker = 'UNKNOWN';
            reason = 'STATUS_CONFLICT';
        }
    }
    else if (prior !== null) {
        return ['OUT_OF_ORDER', null];
    }
    Object.assign(state, {
        tracker_status: tracker,
        status_source_time: status.sourceTime,
        status_observed_at: now,
        status_source: observation.source,
        status_epoch: fence,
        status_sequence: observation.sequence,
    });
    return ['APPLIED', reason];
}
function isBigint(value) {
    return typeof value === 'string' && /^[1-9][0-9]{0,18}$/.test(value) && BigInt(value) <= 9223372036854775807n;
}
function time(value) {
    if (typeof value !== 'string')
        return null;
    const ms = Date.parse(value);
    return Number.isFinite(ms) ? new Date(ms) : null;
}
function within(value, min, max) {
    return typeof value === 'number' && Number.isFinite(value) && value >= min && value <= max;
}
function same(left, right) {
    if (left instanceof Date && right instanceof Date)
        return left.getTime() === right.getTime();
    return left === right;
}
function sha256(parts) {
    return createHash('sha256').update(JSON.stringify(parts)).digest('hex');
}
function outcome(disposition, reason = null, materializedChange = false, revision = null) {
    return { disposition, reason, materializedChange, revision };
}
function isTransient(error) {
    return typeof error === 'object' && error !== null && 'code' in error &&
        typeof error.code === 'string' && transientCodes.has(error.code);
}
