import { performance } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { TrackingContextService } from '../src/services/tracking-context-service.js';
import { TransitService } from '../src/services/transit-service.js';
import { TrackingLeaseService } from '../src/tracking/tracking-lease.js';
import { TrackingStateWriter } from '../src/tracking/tracking-state-writer.js';

// Uses the real production SQL writer against a disposable DB; not a network/Traccar or viewer benchmark.
const url = new URL(process.env.TEST_DATABASE_URL ?? 'invalid:');
if (!['127.0.0.1','localhost','[::1]'].includes(url.hostname) || url.pathname !== '/valryde_test'
    || process.env.CONFIRM_DISPOSABLE_REPLAY !== 'yes')
    throw new Error('Use a fresh loopback DB named valryde_test and set CONFIRM_DISPOSABLE_REPLAY=yes; fixture rows persist until the DB is discarded');
const pool = new pg.Pool({ connectionString:url.href, options:'-c search_path=dbo,public', max:6 });
const writer = new TrackingStateWriter(pool, new TrackingContextService(new TransitService(pool)));
const leases = new TrackingLeaseService(pool);
const lanes = Number(process.env.REPLAY_WRITE_LANES ?? '1');
if (!Number.isInteger(lanes) || lanes < 1 || lanes > 4) throw new Error('REPLAY_WRITE_LANES must be 1–4');
const n = 5000, rate = 1000, size = 16 * lanes;
let lease;
const counters = {};
const latencies = [];
const startRun = async () => {
    const marker = randomUUID().slice(0,8);
    const { rows: [user] } = await pool.query(`INSERT INTO users(email,display_name) VALUES ($1,'Replay fixture') RETURNING id`, [marker+'@replay.example.test']);
    const { rows: [route] } = await pool.query(`INSERT INTO transit_routes(route_code,public_name,route_color_hex,status) VALUES ($1,'Replay route','#445566','ACTIVE') RETURNING id`, ['REPLAY-'+marker]);
    const { rows:[direction] } = await pool.query(`INSERT INTO route_directions(route_id,direction_label,origin_name,destination_name,geometry,status)
      VALUES ($1,'OUTBOUND','A','B',ST_GeomFromText('LINESTRING(123.88 10.29,123.88 10.31)',4326),'ACTIVE') RETURNING id`, [route.id]);
    const { rows: vehicles } = await pool.query(`WITH j AS (
      INSERT INTO jeepneys(created_by_user_id,plate_no,color_hex,status,tracking_context_changed_at)
      SELECT $1, $2||'-'||i, '#112233', 'ACTIVE', clock_timestamp()-interval '1 minute' FROM generate_series(1,$3::int) i RETURNING id,plate_no
    ), a AS (
      INSERT INTO vehicle_applications(jeepney_id,submitted_by_user_id,status,reviewed_by_user_id,reviewed_at)
      SELECT id,$1,'APPROVED',$1,now() FROM j RETURNING id,jeepney_id
    ), g AS (
      INSERT INTO gps_setup_requests(vehicle_application_id,jeepney_id,requested_by_user_id,status,scheduled_at,installed_at,verification_status,verified_by_user_id,verified_at)
      SELECT id,jeepney_id,$1,'INSTALLED',now(),now(),'VERIFIED',$1,now() FROM a RETURNING id,jeepney_id
    ), d AS (
      INSERT INTO gps_devices(imei,serial_number)
      SELECT (100000000000000+i)::text,$2||'-'||i FROM generate_series(1,$3::int) i RETURNING id,serial_number
    ), ra AS (
      INSERT INTO vehicle_route_assignments(jeepney_id,route_direction_id,assigned_by_user_id)
      SELECT id,$4,$1 FROM j
    )
    INSERT INTO traccar_device_mappings(gps_setup_request_id,gps_device_id,jeepney_id,traccar_unique_id,mapped_by_user_id,mapped_at)
    SELECT g.id,d.id,j.id,j.plate_no,$1,clock_timestamp()-interval '1 minute' FROM j JOIN g ON g.jeepney_id=j.id JOIN d ON j.plate_no=d.serial_number
    RETURNING traccar_unique_id`,[user.id,marker,n,direction.id]);
    if (vehicles.length !== n) throw new Error('Fixture count mismatch');
    lease = await leases.acquire(randomUUID());
    if (lease === null) throw new Error('Replay writer lease unavailable');
    const start=performance.now(), epoch=Date.now();
    let lastHeartbeat=start;
    for (let i=0; i<n; i+=size) {
        const due = start + i/rate*1000;
        if (due>performance.now()) await sleep(due-performance.now());
        if (performance.now()-lastHeartbeat >= 5000) {
            if (!await leases.heartbeat(lease)) throw new Error('Replay writer lease lost');
            lastHeartbeat=performance.now();
        }
        const batch = vehicles.slice(i,i+size).map(({traccar_unique_id},j) => {
            const fixTime = new Date(epoch + (i+j)/rate*1000 - 1000).toISOString();
            return { deviceId:String(i+j+1), positionId:String(i+j+1), uniqueId:traccar_unique_id,
                fixTime, deviceTime:fixTime, serverTime:fixTime, receivedAt:new Date().toISOString(),
                valid:true, latitude:10.30, longitude:123.88, speedKph:20, heading:90 };
        });
        const parts = Array.from({length:Math.ceil(batch.length/16)}, (_,j)=>batch.slice(j*16,(j+1)*16));
        const results=(await Promise.all(parts.map(part=>writer.applyBatch(part,lease)))).flat();
        latencies.push(performance.now()-due);
        for (const r of results) counters[r.disposition]=(counters[r.disposition]??0)+1;
    }
    const elapsed=performance.now()-start;
    const ordered=[...latencies].sort((a,b)=>a-b);
    const p95=ordered[Math.ceil(ordered.length*0.95)-1]??0;
    console.log(JSON.stringify({fixtureVehicles:n,lanes,offeredFixesPerSecond:rate,elapsedSeconds:+(elapsed/1000).toFixed(2),
        completedFixesPerSecond:Math.round(n*1000/elapsed),p95FromScheduledBatchToCommitMs:Math.round(p95),
        finalBatchScheduleLagMs:Math.round(latencies.at(-1)),dispositions:counters},null,2));
    if (counters.APPLIED !== n) process.exitCode=1;
};
try { await startRun(); }
finally { if(lease) await leases.release(lease); await pool.end(); }
