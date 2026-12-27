import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { loadBridgeConfig as configForMode } from '../src/tracking/bridge-config.js';
const loadBridgeConfig = source => configForMode(source, { diagnostic: true });
import { TrackingBridge } from '../src/tracking/tracking-bridge.js';
import { TraccarClient } from '../src/tracking/traccar-client.js';
import { TrackingPersistence } from '../src/tracking/tracking-persistence.js';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { createClient } from 'redis';
import { createLiveProjection } from '../src/tracking/live-projection.js';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { bumpTrackingContexts, lockTrackingContexts } from '../src/db/tracking-context.js';
import { TrackingContextService } from '../src/services/tracking-context-service.js';
import { TransitService } from '../src/services/transit-service.js';
import { LeaseLostError, TrackingLeaseService } from '../src/tracking/tracking-lease.js';
import { TrackingStateWriter } from '../src/tracking/tracking-state-writer.js';
const databaseUrl = process.env.TEST_DATABASE_URL;
if (databaseUrl !== undefined) {
    const u = new URL(databaseUrl);
    if (!['localhost', '127.0.0.1', '[::1]'].includes(u.hostname) || u.pathname !== '/valryde_test')
        throw new Error('PostGIS tests require a disposable loopback database named valryde_test');
}
const describeDatabase = databaseUrl === undefined ? describe.skip : describe;
const schema = process.env.TEST_DATABASE_SCHEMA ?? 'dbo';
const testRedis = process.env.TEST_REDIS_URL;
if(testRedis && new URL(testRedis).hostname!=='127.0.0.1')throw Error('Disposable loopback Redis required');
// Session lock shared with the schema test: the primary lease row is a singleton.
const leaseTestMutex = 8_642_100_013;
// Stage 13b B2 evidence on real PostgreSQL/PostGIS with Agent A's A006 context (not a stub).
describeDatabase('Stage 13b B2 durable tracking writer', () => {
    const pool = new pg.Pool({ connectionString: databaseUrl, options: `-c search_path=${schema},public`, max: 12 });
    const contexts = new TrackingContextService(new TransitService(pool));
    const leases = new TrackingLeaseService(pool);
    const writer = new TrackingStateWriter(pool, contexts);
    const suffix = randomUUID().slice(0, 8);
    const jeepneyIds = [];
    let mutex;
    let userId;
    let directionId;
    let wideDirectionId;
    let oppositeDirectionId;
    let routeId;
    let wideRouteId;
    let lease;
    let positionSequence = 1_000;
    beforeAll(async () => {
        mutex = await pool.connect();
        await mutex.query('SELECT pg_advisory_lock($1)', [leaseTestMutex]);
        await releaseLease();
        userId = randomUUID();
        await pool.query('INSERT INTO users(id, email, display_name) VALUES ($1, $2, $3)', [userId, `${userId}@writer.example.test`, 'Writer fixture']);
        const route = await pool.query(`INSERT INTO transit_routes(route_code, public_name, route_color_hex, status)
       VALUES ($1, 'Writer route', '#445566', 'ACTIVE') RETURNING id`, [`B2-${suffix}`]);
        routeId = route.rows[0].id;
        const wideRoute = await pool.query(`INSERT INTO transit_routes(route_code,public_name,route_color_hex,status) VALUES ($1,'Wide fixture','#445566','ACTIVE') RETURNING id`, [`WIDE-${suffix}`]);
        wideRouteId=wideRoute.rows[0].id;
        const direction = await pool.query(`INSERT INTO route_directions(route_id, direction_label, origin_name, destination_name, geometry, status)
       VALUES ($1, 'OUTBOUND', 'A', 'B', ST_GeomFromText('LINESTRING(123.88 10.29,123.88 10.31)', 4326), 'ACTIVE')
       RETURNING id`, [route.rows[0]?.id]);
        directionId = direction.rows[0]?.id ?? '';
        const wide = await pool.query(`INSERT INTO route_directions(route_id, direction_label, origin_name, destination_name, geometry, corridor_m, status)
       VALUES ($1, 'INBOUND', 'A', 'B', ST_GeomFromText('LINESTRING(123.88 10.29,123.88 10.31)', 4326), 150, 'ACTIVE')
       RETURNING id`, [wideRouteId]);
        wideDirectionId = wide.rows[0]?.id ?? '';
        lease = await acquired(randomUUID());
    });
    afterAll(async () => {
        try {
            await releaseLease();
            if((await pool.query("SELECT to_regclass('vehicle_tracking_history_samples') IS NOT NULL AS present")).rows[0].present)
                await pool.query('DELETE FROM vehicle_tracking_history_samples WHERE jeepney_id = ANY($1::uuid[])',[jeepneyIds]);
            await pool.query('DELETE FROM route_compliance_events WHERE jeepney_id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM vehicle_latest_states WHERE jeepney_id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM traccar_device_mappings WHERE jeepney_id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM gps_devices WHERE id NOT IN (SELECT gps_device_id FROM traccar_device_mappings) AND serial_number LIKE $1', [`B2-${suffix}-%`]);
            await pool.query('DELETE FROM gps_setup_requests WHERE jeepney_id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM vehicle_applications WHERE jeepney_id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM vehicle_route_assignments WHERE jeepney_id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM jeepneys WHERE id = ANY($1::uuid[])', [jeepneyIds]);
            await pool.query('DELETE FROM route_directions WHERE id = ANY($1::uuid[])', [[directionId, wideDirectionId, oppositeDirectionId].filter(Boolean)]);
            await pool.query('DELETE FROM transit_routes WHERE id = ANY($1::uuid[])', [[routeId,wideRouteId]]);
            await pool.query('DELETE FROM users WHERE id = $1', [userId]);
            await mutex.query('SELECT pg_advisory_unlock($1)', [leaseTestMutex]);
        }
        finally {
            mutex.release();
            await pool.end();
        }
    });
    it('fences the lease: one live owner, heartbeat, release, and a new fence on every acquisition', async () => {
        const other = randomUUID();
        expect(await leases.acquire(other)).toBeNull();
        expect(await leases.heartbeat(lease)).toBe(true);
        expect(await leases.release({ ownerId: other, fence: lease.fence })).toBe(false);
        expect(await leases.release(lease)).toBe(true);
        expect(await leases.heartbeat(lease)).toBe(false);
        const takeover = await acquired(other);
        expect(BigInt(takeover.fence)).toBe(BigInt(lease.fence) + 1n);
        // Expiry is judged on the DB clock: an expired owner cannot heartbeat and a new owner takes over.
        await pool.query(`UPDATE tracking_bridge_leases SET expires_at = clock_timestamp() - interval '1 second'
      WHERE deployment_key = 'primary'`);
        expect(await leases.heartbeat(takeover)).toBe(false);
        lease = await acquired(randomUUID());
        expect(BigInt(lease.fence)).toBe(BigInt(takeover.fence) + 1n);
    });
    it('applies a valid eligible fix once, privately, and bootstraps ON_ROUTE on the corridor', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-2_000);
        const result = await writer.apply(observation(vehicle, fix), lease);
        expect(result).toEqual({ disposition: 'APPLIED', reason: null, materializedChange: true, revision: '1' });
        const row = await state(vehicle.jeepneyId);
        expect(row).toMatchObject({
            revision: '1', writer_fence: lease.fence, location_status: 'FRESH', location_reason: 'VALID_FIX',
            route_resolution: 'RESOLVED', route_direction_id: directionId, context_version: '1',
            route_compliance: 'ON_ROUTE', traccar_device_id: vehicle.deviceId, speed_kph: 30, point: 'POINT(123.88 10.3)',
        });
        expect(row.fresh_until.getTime()).toBe(fix + 30_000);
        expect(row.mapping_fingerprint).toMatch(/^[0-9a-f]{64}$/);
    });
    it('publishes private projection only after durable commit and ignores projection outages', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-2000);
        const observations = [];
        let logged = false;
        const shadow = new TrackingStateWriter(pool, contexts, {
            afterCommit: async record => {
                const row = await state(record.jeepneyId);
                expect(row.revision).toBe(record.revision);
                observations.push(record);
                throw new Error('fixture shadow outage');
            },
            projectionFailure: () => { logged = true; },
        });
        const result = await shadow.apply(observation(vehicle, fix), lease);
        expect(result.disposition).toBe('APPLIED');
        expect(observations).toHaveLength(1);
        expect(observations[0].jeepneyId).toBe(vehicle.jeepneyId);
        expect(observations[0].traccar_position_id).toBeUndefined();
        expect(logged).toBe(true);
        await expect(shadow.apply(observation(vehicle, fix + 1000), { ...lease, ownerId:randomUUID() })).rejects.toBeInstanceOf(LeaseLostError);
        expect(observations).toHaveLength(1);
    });
    it('independent adaptive jeepneys proceed through acknowledged hot state without reordering one jeepney',async()=>{
        const a=await eligibleVehicle(),b=await eligibleVehicle();
        const start=await dbNow(-4000);let release,entered;
        const firstEntered=new Promise(resolve=>{entered=resolve;});
        const paused=new Promise(resolve=>{release=resolve;});
        const seen=[];let aSecondDone=false;
        const concurrent=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async record=>{
            seen.push([record.jeepneyId,record.revision]);
            if(record.jeepneyId===a.jeepneyId&&record.revision==='1'){entered();await paused;}
            return 1;
        }});
        const first=concurrent.apply(observation(a,start),lease);await firstEntered;
        const second=concurrent.apply(observation(a,start+1000),lease).then(result=>{aSecondDone=true;return result;});
        try{
            const other=await Promise.race([concurrent.apply(observation(b,start),lease),delay(1000).then(()=>{throw Error('Independent tracker blocked behind Redis acknowledgement');})]);
            expect(other.revision).toBe('1');expect(aSecondDone).toBe(false);
            // Redis publication is outside SQL admission: renewal does not wait for it.
            expect(await Promise.race([concurrent.withLeaseRenewal(()=>leases.heartbeat(lease)),delay(1000).then(()=>{throw Error('Renewal blocked by Redis I/O');})])).toBe(true);
            expect(seen).toEqual([[a.jeepneyId,'1'],[b.jeepneyId,'1']]);
        }finally{release();await Promise.allSettled([first,second]);}
        expect((await first).revision).toBe('1');expect((await second).revision).toBe('2');
        expect(seen).toEqual([[a.jeepneyId,'1'],[b.jeepneyId,'1'],[a.jeepneyId,'2']]);
        expect((await state(a.jeepneyId)).writer_fence).toBe(lease.fence);
    });
    it('blocks new writer SQL until priority lease renewal releases the admission gate',async()=>{
        const vehicle=await eligibleVehicle();const start=await dbNow(-2000);let resume,entered;
        const started=new Promise(resolve=>{entered=resolve;});const hold=new Promise(resolve=>{resume=resolve;});
        const concurrent=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>1});
        const renewal=concurrent.withLeaseRenewal(async()=>{entered();await hold;return leases.heartbeat(lease);});
        await started;
        let done=false;const pending=concurrent.apply(observation(vehicle,start),lease).then(result=>{done=true;return result;});
        try{await delay(100);expect(done).toBe(false);await expect(state(vehicle.jeepneyId)).rejects.toThrow('No tracking state row');}
        finally{resume();await Promise.allSettled([renewal,pending]);}
        expect(await renewal).toBe(true);expect((await pending).revision).toBe('1');
    });
    it('priority lease renewal drains four real SQL readers and prevents a fifth from starving it',async()=>{
        const vehicles=[];for(let i=0;i<5;i++)vehicles.push(await eligibleVehicle());
        const start=await dbNow(-4000);let resume,allEntered,renewed=false;const entered=[];
        const four=new Promise(resolve=>{allEntered=resolve;});const hold=new Promise(resolve=>{resume=resolve;});
        const wrapped={resolve:async(id,client,point)=>{
            entered.push(id);
            if(entered.length===4)allEntered();
            if(entered.length<=4)await hold;
            else expect(renewed).toBe(true);
            return contexts.resolve(id,client,point);
        }};
        const concurrent=new TrackingStateWriter(pool,wrapped,{adaptiveCheckpoint:true,afterCommit:async()=>1});
        const first=vehicles.slice(0,4).map(vehicle=>concurrent.apply(observation(vehicle,start),lease));
        await four;
        const renewal=concurrent.withLeaseRenewal(async()=>{const result=await leases.heartbeat(lease);renewed=true;return result;});
        const fifth=concurrent.apply(observation(vehicles[4],start),lease);
        try{await delay(50);expect(entered).toHaveLength(4);expect(renewed).toBe(false);}
        finally{resume();await Promise.allSettled([...first,renewal,fifth]);}
        expect(await renewal).toBe(true);expect(entered).toHaveLength(5);
        expect((await fifth).revision).toBe('1');expect((await Promise.all(first)).every(r=>r.revision==='1')).toBe(true);
    });
    it('adaptive candidate reduces SQL checkpoints while every fix still drives deviation/re-entry and revisions', async () => {
        const vehicle = await eligibleVehicle();
        const start = await dbNow(0);
        await pool.query("UPDATE tracking_bridge_leases SET expires_at=clock_timestamp()+interval '2 minutes' WHERE deployment_key='primary'");
        let now = start, records = [];
        const shadow = new TrackingStateWriter(pool, contexts, {
            adaptiveCheckpoint:true, databaseNow:()=>new Date(now),
            afterCommit:async record=>{records.push(record);return 1;},
        });
        const send = async (seconds, outside=false) => {
            now = start+seconds*1000;
            return shadow.apply(observation(vehicle,now-100,{longitude:outside?123.89:123.88}),lease);
        };
        try {
            expect((await send(0)).revision).toBe('1');
            expect((await send(10)).revision).toBe('2');
            expect((await state(vehicle.jeepneyId)).revision).toBe('1');
            expect((await send(20,true)).revision).toBe('3');
            expect((await send(30,true)).revision).toBe('4');
            expect((await state(vehicle.jeepneyId)).revision).toBe('1');
            expect((await send(40,true)).revision).toBe('5');
            expect((await state(vehicle.jeepneyId)).revision).toBe('5');
            expect((await state(vehicle.jeepneyId)).route_compliance).toBe('OFF_ROUTE');
            expect((await send(50)).revision).toBe('6');
            expect((await state(vehicle.jeepneyId)).revision).toBe('5');
            expect((await send(60)).revision).toBe('7');
            expect((await state(vehicle.jeepneyId)).revision).toBe('7');
            expect((await state(vehicle.jeepneyId)).route_compliance).toBe('ON_ROUTE');
            const events=await pool.query('SELECT event_type,state_revision::text FROM route_compliance_events WHERE jeepney_id=$1 ORDER BY state_revision',[vehicle.jeepneyId]);
            expect(events.rows).toEqual([{event_type:'ROUTE_DEVIATION',state_revision:'5'},{event_type:'ROUTE_REENTRY',state_revision:'7'}]);
            expect(records.map(record=>record.revision)).toEqual(['1','2','3','4','5','6','7']);
            const restarted=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>1,databaseNow:()=>new Date(now)});
            await expect(restarted.apply(observation(vehicle,now-50),lease)).rejects.toThrow('tail recovery required');
        } finally { await leases.heartbeat(lease); }
    });
    it('adaptive uninterrupted routine fixes produce only first and periodic durable checkpoints', async () => {
        const vehicle=await eligibleVehicle();
        const start=await dbNow(0);
        await pool.query("UPDATE tracking_bridge_leases SET expires_at=clock_timestamp()+interval '2 minutes' WHERE deployment_key='primary'");
        let now=start, delivered=0;
        const shadow=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,databaseNow:()=>new Date(now),
            afterCommit:async()=>{delivered++;return 1;}});
        try {
            const checkpoints=[];
            for(const seconds of [0,10,20,30,40,50,61]){
                now=start+seconds*1000;
                const result=await shadow.apply(observation(vehicle,now-100,{latitude:10.3+seconds/100000}),lease);
                const row=await state(vehicle.jeepneyId);
                if(row.revision===result.revision)checkpoints.push(seconds);
            }
            expect(checkpoints).toEqual([0,61]);expect(delivered).toBe(7);
            expect((await state(vehicle.jeepneyId)).revision).toBe('7');
        } finally { await leases.heartbeat(lease); }
    });
    async function adaptiveFleetScenario(size) {
        const fleet=[];
        for(let i=0;i<size;i++)fleet.push(await eligibleVehicle());
        const redis=createClient({url:testRedis,disableOfflineQueue:true});
        await redis.connect();
        const publish=createLiveProjection(redis), delivered=new Map(), perVehicle=new Map(), last=new Map();
        const keys=fleet.map(v=>'valryde:tracking:v1:vehicle:{'+v.jeepneyId+'}');
        let start=await dbNow(size===1000?0:60_000);
        let now=start, checkpoints=0, accepted=0, expiryCount=0;
        await pool.query("UPDATE tracking_bridge_leases SET expires_at=clock_timestamp()+interval '20 minutes' WHERE deployment_key='primary'");
        const metrics=new Map();
        const observe=async (client,args)=>{
            const sql=typeof args[0]==='string'?args[0]:args[0]?.text??'';
            const key=sql.includes('WITH direct AS')?'assigned-route+geometry':
                sql.includes('SELECT j.operator_id')?'eligibility-context':
                sql.includes('FROM vehicle_latest_states WHERE jeepney_id')?'latest-state-lock':
                sql.includes('WITH c AS')?'clock-fences':
                sql.includes('INSERT INTO vehicle_latest_states')||sql.includes('UPDATE vehicle_latest_states')?'checkpoint-write':
                sql.split(/\s+/)[0];
            const tick=performance.now();
            try{return await client.query(...args);}
            finally {
                const stat=metrics.get(key)??{count:0,ms:0};
                stat.count++;stat.ms+=performance.now()-tick;metrics.set(key,stat);
            }
        };
        const monitoredPool=size===1000?{
            query:(...args)=>observe(pool,args),
            connect:async()=>{
                const client=await pool.connect();
                return {query:(...args)=>observe(client,args),release:()=>client.release()};
            },
        }:pool;
        let redisMs=0;
        const shadow=new TrackingStateWriter(monitoredPool,contexts,{adaptiveCheckpoint:true,databaseNow:()=>new Date(now),
          afterCommit:async record=>{
              const tick=performance.now();
              const ack=await publish(record);redisMs+=performance.now()-tick;
              if(ack===1&&record.position){delivered.set(record.jeepneyId,record.position.fixTime);}
              return ack;
          }});
        const scheduled=(i,t)=>{
            if(size===5)return i<3||t<60||t>=120;
            if(i<200)return true;
            if(i<700)return t<60||t>=120+Math.floor((i-200)/100)*10;
            if(i<900)return t<90||t>=170+Math.floor((i-700)/100)*10;
            return t<110||t>=210;
        };
        try {
            for(const v of fleet)await shadow.applyStatus({deviceId:v.deviceId,uniqueId:v.uniqueId,status:'online',
                lastUpdate:new Date(now-1000).toISOString(),source:'REST_RECONCILIATION',sequence:'1'},lease);
            // Real 1000-tracker schedule: Redis TTL follows wall time, so run
            // actual 10-second waves rather than synthetic clock acceleration.
            // The small five-tracker deterministic regression stays virtual.
            if(size===1000)start=await dbNow(1000);
            for(let t=0;t<300;t+=10){
                if(size===1000)await delay(Math.max(0,start+t*1000-Date.now()));
                const waveStart=Date.now();
                metrics.clear();redisMs=0;const batchTimes=[];
                now=start+t*1000;
                let expired;
                do{expired=await shadow.sweep(lease,100);expiryCount+=expired;}while(expired===100);
                const due=fleet.filter((_,i)=>scheduled(i,t));
                for(let at=0;at<due.length;at+=16){
                    const chunk=due.slice(at,at+16), obs=chunk.map(v=>observation(v,now-100,{latitude:10.30+t/1000000,motion:true}));
                    const tick=performance.now();
                    const results=await shadow.applyBatch(obs,lease);batchTimes.push(performance.now()-tick);
                    for(let i=0;i<chunk.length;i++){
                        const id=chunk[i].jeepneyId;
                        expect(results[i].disposition).toBe('APPLIED');
                        expect(delivered.get(id)).toBe(obs[i].fixTime);
                        accepted++;
                        last.set(id,{t,fix:obs[i]});
                    }
                }
                const rows=(await pool.query('SELECT jeepney_id,fix_time FROM vehicle_latest_states WHERE jeepney_id=ANY($1::uuid[])',[fleet.map(v=>v.jeepneyId)])).rows;
                for(const row of rows){
                    if(+row.fix_time===now-100){
                        checkpoints++;
                        const list=perVehicle.get(row.jeepney_id)??[];
                        list.push(t);perVehicle.set(row.jeepney_id,list);
                    }
                }
                const live=await redis.mGet(keys.map(k=>k+':latest'));
                for(let i=0;i<fleet.length;i++){
                    const point=last.get(fleet[i].jeepneyId);
                    const expected=point!==undefined&&t-point.t<30;
                    expect(live[i]!==null,`size=${size} wave=${t} elapsed=${Date.now()-waveStart}ms wall-vs-logical=${Date.now()-now}ms last=${point?.t}`).toBe(expected);
                    if(expected)expect(JSON.parse(live[i]).position.fixTime).toBe(point.fix.fixTime);
                }
                if(size===1000){
                    const ms=Date.now()-waveStart;
                    const ordered=batchTimes.slice().sort((a,b)=>a-b);
                    const report=JSON.stringify({wave:t,fixes:due.length,elapsedMs:ms,fixesPerSecond:Math.round(due.length*1000/ms),
                        batchP95Ms:Math.round(ordered[Math.ceil(ordered.length*.95)-1]??0),batchWorstMs:Math.round(ordered.at(-1)??0),
                        redisAggregateMs:Math.round(redisMs),queries:Object.fromEntries([...metrics].map(([key,value])=>[key,{count:value.count,ms:Math.round(value.ms)}]))});
                    console.log(report);
                    if(process.env.TEST_ADAPTIVE_LOAD_REPORT)appendFileSync(process.env.TEST_ADAPTIVE_LOAD_REPORT,report+'\n');
                    expect(Date.now()-now,'1000-tracker wave exceeded 10-second real cadence').toBeLessThan(10_000);
                }
            }
            const first=fleet[0], previous=last.get(first.jeepneyId).fix;
            expect((await shadow.apply(previous,lease)).disposition).toBe('DUPLICATE');
            expect((await shadow.apply(observation(first,now-5000),lease)).disposition).toBe('OUT_OF_ORDER');
            const always=size===5?3:200;
            for(let i=0;i<always;i++)expect(perVehicle.get(fleet[i].jeepneyId)).toEqual([0,60,120,180,240]);
            expect(accepted).toBe(size===5?138:23300);
            expect(checkpoints).toBe(size===5?23:4300);
            const migration012=(await pool.query("SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE filename LIKE '012_%') AS installed")).rows[0].installed;
            if(migration012){
                const samples=Number((await pool.query("SELECT count(*) FROM vehicle_tracking_history_samples WHERE jeepney_id=ANY($1::uuid[])",[fleet.map(v=>v.jeepneyId)])).rows[0].count);
                expect(samples).toBe(checkpoints);
                console.log(JSON.stringify({sampledHistoryRows:samples}));
            }
            expect(expiryCount).toBe(size===5?2:800);
            const summary=JSON.stringify({scenario:'mixed-pause-fleet',size,minutes:5,accepted,positionCheckpoints:checkpoints,expiryCount,livePositionsAcknowledged:accepted});
            console.log(summary);
            if(size===1000&&process.env.TEST_ADAPTIVE_LOAD_REPORT)appendFileSync(process.env.TEST_ADAPTIVE_LOAD_REPORT,summary+'\n');
        } finally {
            await redis.del(keys.flatMap(k=>[k+':latest',k+':version']));
            await redis.quit();
            await leases.heartbeat(lease);
        }
    }
    it.skipIf(!testRedis)('five trackers, five simulated minutes: three steady, two pause and resume',async()=>adaptiveFleetScenario(5),120_000);
    it.skipIf(!testRedis||process.env.TEST_ADAPTIVE_LOAD!=='1')('1000 trackers with staggered pauses/recovery and active remainder',async()=>adaptiveFleetScenario(1000),600_000);
    it('cold stale tracker resets under a verified lease; genuine next fix rebuilds current state',async()=>{
        const vehicle=await eligibleVehicle();
        const now=await dbNow(0);
        await writer.apply(observation(vehicle,now-100),lease);
        const expected=(await state(vehicle.jeepneyId)).fix_time;
        const delivered=[];
        const replacement=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async record=>{delivered.push(record);return 1;}});
        const reset=await replacement.resetAdaptiveForReconciliation(vehicle.uniqueId,lease);
        expect(reset.reason).toBe('RECOVERY_GAP');
        expect(await state(vehicle.jeepneyId)).toMatchObject({location_status:'UNKNOWN',route_compliance:'UNKNOWN',fix_time:expected});
        expect(delivered.at(-1).position).toBeNull();
        const fresh=await dbNow(0);
        await replacement.apply(observation(vehicle,fresh),lease);
        expect(await state(vehicle.jeepneyId)).toMatchObject({location_status:'FRESH'});
    });
    it('recovers routine anchored real-provider tail under a new lease and rejects ambiguous recovery', async () => {
        const vehicle=await eligibleVehicle();
        const fix=await dbNow(-5000);
        const initial=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>1});
        const first=observation(vehicle,fix,{motion:true});
        expect((await initial.apply(first,lease)).revision).toBe('1');
        await initial.applyStatus({deviceId:vehicle.deviceId,uniqueId:vehicle.uniqueId,status:'online',
            lastUpdate:first.fixTime,source:'DEVICE',sequence:'1'},lease);
        const second=observation(vehicle,fix+1000,{motion:true,latitude:10.3001});
        const third=observation(vehicle,fix+2000,{motion:true,latitude:10.3002});
        await initial.apply(second,lease);await initial.apply(third,lease);
        const old=await state(vehicle.jeepneyId);
        expect(old.revision).toBe('2');
        expect(old.traccar_position_id).toBe(first.positionId);
        await leases.release(lease);lease=await acquired(randomUUID());
        const raw = item=>({id:item.positionId,deviceId:item.deviceId,valid:item.valid,
            latitude:item.latitude,longitude:item.longitude,fixTime:item.fixTime,deviceTime:item.deviceTime,
            serverTime:item.serverTime,speed:item.speedKph/1.852,course:item.heading,motion:item.motion});
        const restored=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>1});
        const input={history:[raw(first),raw(second),raw(third)],latestPositionId:third.positionId,deviceStatus:'ONLINE',providerEvents:[]};
        await expect(restored.recoverAdaptiveRoutine(vehicle.uniqueId,lease,{...input,history:[raw(second),raw(third)]})).rejects.toThrow('anchor');
        const result=await restored.recoverAdaptiveRoutine(vehicle.uniqueId,lease,input);
        expect(result.revision).toBe('5');
        const recovered=await state(vehicle.jeepneyId);
        expect(recovered).toMatchObject({writer_fence:lease.fence,revision:'5',traccar_position_id:third.positionId,
            latitude:third.latitude,route_compliance:'ON_ROUTE'});
        expect((await restored.apply(observation(vehicle,fix+3000,{motion:true}),lease)).revision).toBe('6');
        expect((await state(vehicle.jeepneyId)).revision).toBe('5');
    });
    it('audited recovery persists each verified raw compliance event once with recovered checkpoint', async () => {
        const vehicle=await eligibleVehicle();
        const fix=await dbNow(-6000);
        const initial=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>1});
        const first=observation(vehicle,fix,{motion:true});
        await initial.apply(first,lease);
        await initial.applyStatus({deviceId:vehicle.deviceId,uniqueId:vehicle.uniqueId,status:'online',
            lastUpdate:first.fixTime,source:'DEVICE',sequence:'1'},lease);
        const outside=[1,2,3].map(n=>observation(vehicle,fix+n*1000,{motion:true,longitude:123.89}));
        await leases.release(lease);lease=await acquired(randomUUID());
        const raw=item=>({id:item.positionId,deviceId:item.deviceId,valid:item.valid,latitude:item.latitude,
            longitude:item.longitude,fixTime:item.fixTime,deviceTime:item.deviceTime,serverTime:item.serverTime,
            speed:item.speedKph/1.852,course:item.heading,motion:item.motion});
        const recovery={history:[raw(first),...outside.map(raw)],latestPositionId:outside.at(-1).positionId,
            deviceStatus:'ONLINE',providerEvents:[]};
        const restored=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>1});
        await expect(restored.recoverAdaptiveRoutine(vehicle.uniqueId,lease,recovery)).rejects.toThrow('compliance event');
        expect((await state(vehicle.jeepneyId)).revision).toBe('2');
        expect((await events(vehicle.jeepneyId))).toHaveLength(0);
        const result=await restored.recoverAdaptiveRoutine(vehicle.uniqueId,lease,{...recovery,allowHistoricalEvents:true});
        expect(result.revision).toBe('6');
        expect(await state(vehicle.jeepneyId)).toMatchObject({route_compliance:'OFF_ROUTE',revision:'6',writer_fence:lease.fence});
        expect(await events(vehicle.jeepneyId)).toMatchObject([{event_type:'ROUTE_DEVIATION',state_revision:'5',
            traccar_position_id:outside.at(-1).positionId}]);
        // A repeat starts from the atomically advanced anchor; no duplicate event.
        await restored.recoverAdaptiveRoutine(vehicle.uniqueId,lease,{...recovery,allowHistoricalEvents:true});
        expect(await events(vehicle.jeepneyId)).toHaveLength(1);
    });
    it('adaptive candidate forces reconciliation when private live commit is not acknowledged', async () => {
        const vehicle=await eligibleVehicle();
        let ok=true;
        const shadow=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:async()=>ok?1:0});
        const fix=await dbNow(-2000);
        expect((await shadow.apply(observation(vehicle,fix),lease)).revision).toBe('1');
        ok=false;
        await expect(shadow.apply(observation(vehicle,fix+1000),lease)).rejects.toThrow('tail recovery required');
        expect((await state(vehicle.jeepneyId)).revision).toBe('1');
        await expect(shadow.apply(observation(vehicle,fix+1500),lease)).rejects.toThrow('tail recovery required');
    });
    it('saves two distinct jeepneys in one atomic batch and rejects an expired lease', async () => {
        const a = await eligibleVehicle();
        const b = await eligibleVehicle();
        const fix = await dbNow(-2000);
        const pa = observation(a, fix);
        const pb = observation(b, fix, { latitude: 10.301 });
        const result = await writer.applyBatch([pa, pb], lease);
        expect(result.map(x => x.disposition)).toEqual(['APPLIED', 'APPLIED']);
        expect((await state(a.jeepneyId)).point).toBe('POINT(123.88 10.3)');
        expect((await state(b.jeepneyId)).point).toBe('POINT(123.88 10.301)');
        const staleLease = { ...lease, ownerId: randomUUID() };
        await expect(writer.applyBatch([observation(a, fix + 1000), observation(b, fix + 1000)], staleLease)).rejects.toBeInstanceOf(LeaseLostError);
        expect((await state(a.jeepneyId)).revision).toBe('1');
        expect((await state(b.jeepneyId)).revision).toBe('1');
    });

    it('bridges real HTTP/WebSocket frames into PostGIS and reconciles after reconnect without Fastify', async () => {
        const vehicle = await eligibleVehicle();
        const other = await eligibleVehicle();
        await leases.release(lease);
        const sockets = new Set();
        let upgrades = 0;
        let socket;
        let latest = [];
        const server = createServer((req, res) => {
            if (req.method === 'POST' && req.url === '/api/session') {
                res.writeHead(200, { 'Set-Cookie': 'JSESSIONID=isolated; Path=/' }).end('{}'); return;
            }
            if (req.headers.cookie !== 'JSESSIONID=isolated') { res.writeHead(401).end(); return; }
            if (req.url === '/api/devices') {
                res.end(JSON.stringify([vehicle, other].map(v => ({ id: Number(v.deviceId), uniqueId: v.uniqueId, status: 'online' })))); return;
            }
            if (req.url === '/api/positions') { res.end(JSON.stringify(latest)); return; }
            res.writeHead(404).end();
        });
        server.on('upgrade', (req, conn) => {
            const accept = createHash('sha1').update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
            conn.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
            upgrades++; socket = conn; sockets.add(conn);
            conn.on('error', () => undefined); conn.on('close', () => sockets.delete(conn));
        });
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
        const cfg = loadBridgeConfig({ TRACCAR_BASE_URL:'http://127.0.0.1:'+server.address().port, TRACCAR_EMAIL:'fixture@example.test', TRACCAR_PASSWORD:'fixture', BRIDGE_RECONNECT_BASE_MS:'10', BRIDGE_RECONNECT_MAX_MS:'20', BRIDGE_POSITION_WINDOW_MS:'15' });
        const persistence = new TrackingPersistence(writer, leases, { ownerId:randomUUID() });
        const bridge = new TrackingBridge(cfg, { client:new TraccarClient(cfg.traccar), sink:persistence.sink });
        const push = (point) => {
            const payload = Buffer.from(JSON.stringify({ positions:[point] }));
            const head = Buffer.alloc(4); head[0]=0x81; head[1]=126; head.writeUInt16BE(payload.length,2);
            socket.write(Buffer.concat([head,payload]));
        };
        const point = (v,id,ms,lat) => { const time = new Date(ms).toISOString(); return { id, deviceId:Number(v.deviceId), valid:true, latitude:lat, longitude:123.88, fixTime:time, deviceTime:time, serverTime:time, speed:10, course:0 }; };
        const until = async check => { const deadline=Date.now()+5000; while(Date.now()<deadline){ if (await check()) return; await delay(10); } throw new Error('Bridge acceptance timed out'); };
        try {
            expect(await persistence.start()).toBe(true);
            bridge.start();
            await until(() => bridge.state === 'RUNNING');
            const fix = await dbNow(-2000);
            push(point(vehicle, 100, fix, 10.30)); push(point(other, 101, fix, 10.301));
            await until(() => bridge.health().counters.positionsAccepted === 2);
            expect((await state(vehicle.jeepneyId)).point).toBe('POINT(123.88 10.3)');
            expect((await state(other.jeepneyId)).point).toBe('POINT(123.88 10.301)');
            latest = [point(vehicle, 102, fix + 1000, 10.302)];
            socket.destroy();
            await until(() => upgrades >= 2 && bridge.state === 'RUNNING');
            push(point(vehicle, 99, fix - 1000, 10.298));
            await until(() => bridge.health().counters.positionsOutOfOrder > 0);
            expect((await state(vehicle.jeepneyId)).point).toBe('POINT(123.88 10.302)');
        } finally {
            await bridge.stop();
            await persistence.stop();
            for (const c of sockets) c.destroy();
            await new Promise(resolve => server.close(resolve));
            lease = await acquired(randomUUID());
        }
    }, 15000);

    it.skipIf(!testRedis)('adaptive real HTTP/WebSocket plus actual Redis keeps routine checkpoint unchanged on reconnect', async () => {
        const vehicle = await eligibleVehicle();
        const other = await eligibleVehicle();
        await leases.release(lease);
        const sockets = new Set();
        let upgrades = 0;
        let socket;
        let latest = [];
        const statusAt=new Date(Date.now()-3000).toISOString();
        const redis=createClient({url:testRedis});
        await redis.connect();
        const k=v=>'valryde:tracking:v1:vehicle:{'+v.jeepneyId+'}';
        const publish=createLiveProjection(redis);
        const adaptiveWriter=new TrackingStateWriter(pool,contexts,{adaptiveCheckpoint:true,afterCommit:publish});
        const server = createServer((req, res) => {
            if (req.method === 'POST' && req.url === '/api/session') {
                res.writeHead(200, { 'Set-Cookie': 'JSESSIONID=isolated; Path=/' }).end('{}'); return;
            }
            if (req.headers.cookie !== 'JSESSIONID=isolated') { res.writeHead(401).end(); return; }
            if (req.url === '/api/devices') {
                res.end(JSON.stringify([vehicle, other].map(v => ({ id: Number(v.deviceId), uniqueId: v.uniqueId, status: 'online', lastUpdate:statusAt })))); return;
            }
            if (req.url === '/api/positions') { res.end(JSON.stringify(latest)); return; }
            res.writeHead(404).end();
        });
        server.on('upgrade', (req, conn) => {
            const accept = createHash('sha1').update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
            conn.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
            upgrades++; socket = conn; sockets.add(conn);
            conn.on('error', () => undefined); conn.on('close', () => sockets.delete(conn));
        });
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
        const cfg = loadBridgeConfig({ TRACCAR_BASE_URL:'http://127.0.0.1:'+server.address().port, TRACCAR_EMAIL:'fixture@example.test', TRACCAR_PASSWORD:'fixture', BRIDGE_RECONNECT_BASE_MS:'10', BRIDGE_RECONNECT_MAX_MS:'20', BRIDGE_POSITION_WINDOW_MS:'15' });
        const persistence = new TrackingPersistence(adaptiveWriter, leases, {ownerId:randomUUID(), recoverAdaptive:async()=>{throw Error('Unexpected cold recovery on same-fence reconnect');}});
        const bridge = new TrackingBridge(cfg, { client:new TraccarClient(cfg.traccar), sink:persistence.sink });
        const push = (point) => {
            const payload = Buffer.from(JSON.stringify({ positions:[point] }));
            const head = Buffer.alloc(4); head[0]=0x81; head[1]=126; head.writeUInt16BE(payload.length,2);
            socket.write(Buffer.concat([head,payload]));
        };
        const point = (v,id,ms,lat) => { const time = new Date(ms).toISOString(); return { id, deviceId:Number(v.deviceId), valid:true, latitude:lat, longitude:123.88, fixTime:time, deviceTime:time, serverTime:time, speed:10, course:0 }; };
        const until = async check => { const deadline=Date.now()+5000; while(Date.now()<deadline){ if (await check()) return; await delay(10); } throw new Error('Bridge acceptance timed out'); };
        try {
            expect(await persistence.start()).toBe(true);
            bridge.start();
            await until(() => bridge.state === 'RUNNING');
            const fix = await dbNow(-2000);
            push(point(vehicle, 100, fix, 10.30)); push(point(other, 101, fix, 10.301));
            await until(async () => bridge.health().counters.positionsAccepted === 2 && await redis.get(k(vehicle)+':latest')!==null && await redis.get(k(other)+':latest')!==null);
            expect((await state(vehicle.jeepneyId)).point).toBe('POINT(123.88 10.3)');
            expect((await state(other.jeepneyId)).point).toBe('POINT(123.88 10.301)');
            latest = [point(vehicle, 102, fix + 1000, 10.302)];
            socket.destroy();
            await until(() => upgrades >= 2 && bridge.state === 'RUNNING');
            push(point(vehicle, 99, fix - 1000, 10.298));
            await until(() => bridge.health().counters.positionsOutOfOrder > 0);
            await until(async()=>JSON.parse(await redis.get(k(vehicle)+':latest')??'null')?.position.latitude===10.302);
            expect((await state(vehicle.jeepneyId)).point).toBe('POINT(123.88 10.3)');
            expect(persistence.health()).toMatchObject({checkpointMode:'adaptive',recoveryReady:true,leaseHeld:true});
        } finally {
            await bridge.stop();
            await persistence.stop();
            await redis.del([vehicle,other].flatMap(v=>[k(v)+':latest',k(v)+':version']));
            await redis.quit();
            for (const c of sockets) c.destroy();
            await new Promise(resolve => server.close(resolve));
            lease = await acquired(randomUUID());
        }
    }, 15000);

    it('keeps duplicate replays, equal-time fixes and older fixes from advancing the revision', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-5_000);
        const first = observation(vehicle, fix);
        await writer.apply(first, lease);
        expect(await writer.apply(first, lease)).toMatchObject({ disposition: 'DUPLICATE', materializedChange: false, revision: '1' });
        expect(await writer.apply(observation(vehicle, fix), lease)).toMatchObject({ disposition: 'DUPLICATE', revision: '1' });
        expect(await writer.apply(observation(vehicle, fix - 1_000), lease)).toMatchObject({ disposition: 'OUT_OF_ORDER', revision: '1' });
        expect(await writer.apply(observation(vehicle, fix + 1_000), lease)).toMatchObject({ disposition: 'APPLIED', revision: '2' });
        expect((await state(vehicle.jeepneyId)).fix_time).toEqual(new Date(fix + 1_000));
    });
    it('excludes a stale writer after takeover and replays correctly after a restart', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-6_000);
        const old = observation(vehicle, fix);
        await writer.apply(old, lease);
        const previous = lease;
        expect(await leases.release(previous)).toBe(true);
        lease = await acquired(randomUUID());
        await expect(writer.apply(observation(vehicle, fix + 1_000), previous)).rejects.toBeInstanceOf(LeaseLostError);
        expect(await state(vehicle.jeepneyId)).toMatchObject({ revision: '1', writer_fence: previous.fence });
        // A restarted Bridge redelivers its REST snapshot: nothing older or equal moves the durable state.
        const restarted = new TrackingStateWriter(pool, contexts);
        expect(await restarted.apply(old, lease)).toMatchObject({ disposition: 'DUPLICATE', revision: '1' });
        expect(await restarted.apply(observation(vehicle, fix - 1_000), lease)).toMatchObject({ disposition: 'OUT_OF_ORDER' });
        expect(await restarted.apply(observation(vehicle, fix + 2_000), lease)).toMatchObject({ disposition: 'APPLIED', revision: '2' });
        expect((await state(vehicle.jeepneyId)).writer_fence).toBe(lease.fence);
    });
    it('records invalid fixes and speeds over 300 km/h as observations without a new valid point', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-10_000);
        await writer.apply(observation(vehicle, fix), lease);
        const before = await state(vehicle.jeepneyId);
        expect(await writer.apply(observation(vehicle, fix + 2_000, { speedKph: 300.5 }), lease))
            .toMatchObject({ disposition: 'APPLIED', revision: '2' });
        const invalid = await state(vehicle.jeepneyId);
        expect(invalid).toMatchObject({
            location_status: 'INVALID', location_reason: 'INVALID_FIX', route_compliance: 'UNKNOWN',
            point: before.point, speed_kph: 30, traccar_position_id: before.traccar_position_id,
        });
        expect(invalid.observed_at).toEqual(new Date(fix + 2_000));
        expect(invalid.last_successful_update_at).toEqual(before.last_successful_update_at);
        expect(await writer.apply(observation(vehicle, fix + 4_000, { valid: false }), lease)).toMatchObject({ revision: '3' });
        // A valid fix older than the invalid watermark is out of order, not a resurrection.
        expect(await writer.apply(observation(vehicle, fix + 3_000), lease)).toMatchObject({ disposition: 'OUT_OF_ORDER' });
        expect(await writer.apply(observation(vehicle, fix + 5_000), lease)).toMatchObject({ disposition: 'APPLIED', revision: '4' });
        expect((await state(vehicle.jeepneyId)).location_status).toBe('FRESH');
    });
    it('rejects fixes beyond the 5 s clock tolerance and malformed identities without touching state', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-1_000);
        await writer.apply(observation(vehicle, fix), lease);
        expect(await writer.apply(observation(vehicle, fix + 60_000), lease))
            .toEqual({ disposition: 'REJECTED', reason: 'CLOCK_AHEAD', materializedChange: false, revision: '1' });
        for (const malformed of [
            { positionId: '1.5' }, { positionId: '9223372036854775808' }, { deviceId: '0' }, { fixTime: 'not a time' },
        ]) {
            expect(await writer.apply(observation(vehicle, fix + 1_000, malformed), lease))
                .toMatchObject({ disposition: 'REJECTED', reason: 'MALFORMED' });
        }
        expect(await writer.apply(observation({ ...vehicle, uniqueId: `unmapped-${randomUUID()}` }, fix + 1_000), lease))
            .toMatchObject({ disposition: 'UNMAPPED' });
        expect((await state(vehicle.jeepneyId)).revision).toBe('1');
        // Within the tolerance a slightly-ahead fix is stored (commuter visibility is the gateway's rule).
        expect(await writer.apply(observation(vehicle, await dbNow(3_000)), lease)).toMatchObject({ disposition: 'APPLIED' });
    });
    it('stores a late fix as STALE and normalizes expiry strictly after fresh_until', async () => {
        const late = await eligibleVehicle();
        expect(await writer.apply(observation(late, await dbNow(-45_000)), lease)).toMatchObject({ disposition: 'APPLIED' });
        expect(await state(late.jeepneyId)).toMatchObject({ location_status: 'STALE', location_reason: 'EXPIRED' });
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-29_400);
        const first = observation(vehicle, fix);
        await writer.apply(first, lease);
        expect((await state(vehicle.jeepneyId)).location_status).toBe('FRESH');
        await delay(900);
        // The duplicate is not applied, but the overdue freshness is materialized in a new revision.
        expect(await writer.apply(first, lease)).toEqual({
            disposition: 'DUPLICATE', reason: null, materializedChange: true, revision: '2',
        });
        expect(await state(vehicle.jeepneyId)).toMatchObject({
            location_status: 'STALE', location_reason: 'EXPIRED', point: 'POINT(123.88 10.3)',
        });
    });
    it('fences fixes from before the mapping generation and before an A006 context cutover', async () => {
        const vehicle = await eligibleVehicle();
        expect(await writer.apply(observation(vehicle, vehicle.mappedAt.getTime() - 1_000), lease))
            .toEqual({ disposition: 'INVALIDATED', reason: 'PRE_MAPPING', materializedChange: false, revision: null });
        const beforeCutover = await dbNow(-3_000);
        await writer.apply(observation(vehicle, beforeCutover), lease);
        await bump(vehicle.jeepneyId);
        expect(await writer.apply(observation(vehicle, beforeCutover + 1_000), lease))
            .toMatchObject({ disposition: 'INVALIDATED', reason: 'PRE_CUTOVER', materializedChange: true, revision: '2' });
        // The context change clears the retained point; the revision keeps increasing.
        expect(await state(vehicle.jeepneyId)).toMatchObject({
            location_status: 'UNKNOWN', location_reason: 'CONTEXT_CHANGED', context_version: '2', point: null, fix_time: null,
        });
        expect(await writer.apply(observation(vehicle, await dbNow(1)), lease))
            .toMatchObject({ disposition: 'APPLIED', revision: '3' });
        expect(await state(vehicle.jeepneyId)).toMatchObject({ location_status: 'FRESH', context_version: '2' });
    });
    it('clears coordinates when telemetry eligibility is lost and keeps private GPS for unassigned routes', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-4_000);
        await writer.apply(observation(vehicle, fix), lease);
        await pool.query(`UPDATE gps_devices SET status = 'INACTIVE' WHERE id = $1`, [vehicle.gpsDeviceId]);
        expect(await writer.apply(observation(vehicle, fix + 1_000), lease))
            .toMatchObject({ disposition: 'REJECTED', reason: 'INELIGIBLE', materializedChange: true, revision: '2' });
        expect(await state(vehicle.jeepneyId)).toMatchObject({ location_reason: 'INELIGIBLE', point: null });
        expect(await writer.apply(observation(vehicle, fix + 2_000), lease))
            .toMatchObject({ disposition: 'REJECTED', materializedChange: false, revision: '2' });
        const unassigned = await eligibleVehicle(null);
        expect(await writer.apply(observation(unassigned, await dbNow(-1_000)), lease)).toMatchObject({ disposition: 'APPLIED' });
        expect(await state(unassigned.jeepneyId)).toMatchObject({
            location_status: 'FRESH', route_resolution: 'UNASSIGNED', route_direction_id: null, route_compliance: 'UNKNOWN',
        });
    });
    it('serializes concurrent writers per jeepney: one application per position, newest fix wins', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-8_000);
        const same = observation(vehicle, fix);
        const replays = await Promise.all(Array.from({ length: 6 }, () => writer.apply(same, lease)));
        expect(replays.filter((result) => result.disposition === 'APPLIED')).toHaveLength(1);
        expect(replays.filter((result) => result.disposition === 'DUPLICATE')).toHaveLength(5);
        const racing = await Promise.all([1_000, 3_000, 2_000].map((offset) => writer.apply(observation(vehicle, fix + offset), lease)));
        const applied = racing.filter((result) => result.disposition === 'APPLIED').length;
        expect(racing.every((result) => ['APPLIED', 'OUT_OF_ORDER'].includes(result.disposition))).toBe(true);
        const row = await state(vehicle.jeepneyId);
        expect(row.revision).toBe(String(1 + applied));
        expect(row.fix_time).toEqual(new Date(fix + 3_000));
    });
    it('retries the whole transaction on lock timeout and gives up after 3 attempts without a write', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-2_000);
        const waits = [];
        const counted = new TrackingStateWriter(pool, contexts, {
            sleep: async (ms) => { waits.push(ms); await delay(ms); },
        });
        await holdingKey(vehicle.jeepneyId, async () => {
            await expect(counted.apply(observation(vehicle, fix), lease)).rejects.toMatchObject({ code: '55P03' });
        });
        expect(waits).toHaveLength(2);
        expect(waits.every((ms) => ms >= 50 && ms < 200)).toBe(true);
        expect(await state(vehicle.jeepneyId).catch(() => null)).toBeNull();
        waits.length = 0;
        const holder = await pool.connect();
        try {
            await holder.query('BEGIN');
            await lockTrackingContexts(holder, [vehicle.jeepneyId]);
            const pending = counted.apply(observation(vehicle, fix), lease);
            setTimeout(() => void holder.query('COMMIT'), 1_200);
            expect(await pending).toMatchObject({ disposition: 'APPLIED', revision: '1' });
            expect(waits.length).toBeGreaterThanOrEqual(1);
        }
        finally {
            holder.release();
        }
    }, 20_000);
    it('B3: deviates after 3 outside fixes and re-enters after 2 inside, each event atomic with its revision', async () => {
        const vehicle = await eligibleVehicle();
        const t = await dbNow(-50_000);
        const away = await pointEast(300);
        const timed = clockedWriter();
        const step = (offsetMs, where = {}) => timed.at(t + offsetMs, observation(vehicle, t + offsetMs, where));
        await step(0);
        expect((await state(vehicle.jeepneyId)).route_compliance).toBe('ON_ROUTE');
        await step(10_000, away);
        await step(20_000, away);
        expect(await state(vehicle.jeepneyId)).toMatchObject({ route_compliance: 'ON_ROUTE', consecutive_outside: 2 });
        const deviation = await step(25_000, away);
        await step(27_000, away);
        await step(30_000);
        expect(await state(vehicle.jeepneyId)).toMatchObject({
            route_compliance: 'OFF_ROUTE', reentry_required: true, consecutive_inside: 1,
        });
        const reentryFix = observation(vehicle, t + 32_000);
        const reentry = await timed.at(t + 32_000, reentryFix);
        expect(await state(vehicle.jeepneyId)).toMatchObject({ route_compliance: 'ON_ROUTE', reentry_required: false });
        const recorded = await events(vehicle.jeepneyId);
        expect(recorded).toEqual([
            expect.objectContaining({
                event_type: 'ROUTE_DEVIATION', from_state: 'ON_ROUTE', to_state: 'OFF_ROUTE', state_revision: deviation.revision,
                route_direction_id: directionId, corridor_m: 100, context_version: '1', fix_time: new Date(t + 25_000),
            }),
            expect.objectContaining({
                event_type: 'ROUTE_REENTRY', from_state: 'OFF_ROUTE', to_state: 'ON_ROUTE', state_revision: reentry.revision,
            }),
        ]);
        expect(recorded[0]?.distance_m).toBeGreaterThan(100);
        expect(recorded[1]?.distance_m).toBeLessThanOrEqual(100);
        // Replays of the transition fix are duplicates: no revision and no second event.
        expect(await timed.at(t + 33_000, reentryFix)).toMatchObject({ disposition: 'DUPLICATE', revision: reentry.revision });
        expect(await events(vehicle.jeepneyId)).toHaveLength(2);
    });
    it('B3: two outside fixes exactly 30 s apart deviate even when the writer sees the first fix expired', async () => {
        const t = await dbNow(-50_000);
        const away = await pointEast(300);
        for (const lateMs of [0, 500]) {
            const vehicle = await eligibleVehicle();
            const timed = clockedWriter();
            await timed.at(t, observation(vehicle, t));
            await timed.at(t + 5_000, observation(vehicle, t + 5_000, away));
            // At +500 ms the previous fix has already expired at processing time; the source-time run decides.
            await timed.at(t + 35_000 + lateMs, observation(vehicle, t + 35_000, away));
            expect(await state(vehicle.jeepneyId)).toMatchObject({ route_compliance: 'OFF_ROUTE' });
            expect((await events(vehicle.jeepneyId)).map((event) => event.event_type)).toEqual(['ROUTE_DEVIATION']);
        }
        const gap = await eligibleVehicle();
        const timed = clockedWriter();
        await timed.at(t, observation(gap, t, away));
        await timed.at(t + 30_001, observation(gap, t + 30_001, away));
        expect(await state(gap.jeepneyId)).toMatchObject({ route_compliance: 'UNKNOWN', consecutive_outside: 1 });
        expect(await events(gap.jeepneyId)).toHaveLength(0);
    });
    it('B3: corridor distance is geodesic and inclusive; a direction can configure a wider corridor', async () => {
        const cases = [
            [99, directionId, 'ON_ROUTE', 0], [101, directionId, 'ON_ROUTE', 1],
            [140, wideDirectionId, 'ON_ROUTE', 0], [160, wideDirectionId, 'ON_ROUTE', 1],
        ];
        for (const [meters, direction, compliance, outside] of cases) {
            const vehicle = await eligibleVehicle(direction);
            await writer.apply(observation(vehicle, await dbNow(-2_000)), lease);
            await writer.apply(observation(vehicle, await dbNow(-1_000), await pointEast(meters)), lease);
            const row = await state(vehicle.jeepneyId);
            expect(row).toMatchObject({ route_compliance: compliance, consecutive_outside: outside });
            expect(row.distance_m).toBeCloseTo(meters, 0);
        }
        // At the 100 m boundary the verdict follows ST_DWithin exactly: inside iff distance <= corridor.
        const edge = await eligibleVehicle();
        await writer.apply(observation(edge, await dbNow(-2_000)), lease);
        await writer.apply(observation(edge, await dbNow(-1_000), await pointEast(100)), lease);
        const row = await state(edge.jeepneyId);
        expect(row.consecutive_outside === 0).toBe(row.distance_m <= 100);
    });
    it('B3: invalid fixes and A006 context changes reset to UNKNOWN; only the same context keeps the latch', async () => {
        const vehicle = await eligibleVehicle();
        const t = await dbNow(-50_000);
        const away = await pointEast(300);
        const timed = clockedWriter();
        await timed.at(t-1000, observation(vehicle,t-1000));
        for (const offset of [0, 2_000, 4_000])
            await timed.at(t + offset, observation(vehicle, t + offset, away));
        expect((await state(vehicle.jeepneyId)).route_compliance).toBe('OFF_ROUTE');
        await timed.at(t + 6_000, observation(vehicle, t + 6_000, { valid: false }));
        expect(await state(vehicle.jeepneyId)).toMatchObject({ route_compliance: 'UNKNOWN', reentry_required: true });
        await timed.at(t + 8_000, observation(vehicle, t + 8_000));
        expect((await state(vehicle.jeepneyId)).route_compliance).toBe('UNKNOWN');
        await timed.at(t + 10_000, observation(vehicle, t + 10_000));
        expect((await events(vehicle.jeepneyId)).map((event) => [event.event_type, event.from_state])).toEqual([
            ['ROUTE_DEVIATION', 'ON_ROUTE'], ['ROUTE_REENTRY', 'UNKNOWN'],
        ]);
        const moved = await eligibleVehicle();
        await timed.at(t-1000, observation(moved,t-1000));
        for (const offset of [0, 2_000, 4_000])
            await timed.at(t + offset, observation(moved, t + offset, away));
        await bump(moved.jeepneyId);
        // The new context bootstraps from a qualifying fix; the old latch and its pending re-entry are gone.
        await writer.apply(observation(moved, await dbNow(1)), lease);
        expect(await state(moved.jeepneyId)).toMatchObject({
            route_compliance: 'ON_ROUTE', reentry_required: false, context_version: '2',
        });
        expect((await events(moved.jeepneyId)).map((event) => event.event_type)).toEqual(['ROUTE_DEVIATION']);
    });
    it('timing edges on the DB clock: +5 s stored, +5.001 s rejected; age 30 s fresh, 30.001 s stale', async () => {
        const now = await dbNow(-20_000);
        const timed = clockedWriter();
        const ahead = await eligibleVehicle();
        expect(await timed.at(now, observation(ahead, now + 5_001)))
            .toMatchObject({ disposition: 'REJECTED', reason: 'CLOCK_AHEAD' });
        expect(await timed.at(now, observation(ahead, now + 5_000))).toMatchObject({ disposition: 'APPLIED' });
        // A fix still ahead of the DB clock is stored but never counts toward compliance.
        expect((await state(ahead.jeepneyId)).route_compliance).toBe('UNKNOWN');
        const aged = await eligibleVehicle();
        await timed.at(now, observation(aged, now - 30_000));
        expect((await state(aged.jeepneyId)).location_status).toBe('FRESH');
        const late = await eligibleVehicle();
        await timed.at(now, observation(late, now - 30_001));
        expect(await state(late.jeepneyId)).toMatchObject({ location_status: 'STALE', route_compliance: 'UNKNOWN' });
    });
    it('expiry is strictly DB now > fresh_until: equal is still fresh, 1 ms later is expired', async () => {
        const vehicle = await eligibleVehicle();
        const fix = await dbNow(-40_000);
        const timed = clockedWriter();
        const first = observation(vehicle, fix);
        await timed.at(fix, first);
        expect(await timed.at(fix + 30_000, first)).toMatchObject({ disposition: 'DUPLICATE', materializedChange: false });
        expect((await state(vehicle.jeepneyId)).location_status).toBe('FRESH');
        expect(await timed.at(fix + 30_001, first)).toMatchObject({ disposition: 'DUPLICATE', materializedChange: true });
        expect(await state(vehicle.jeepneyId)).toMatchObject({ location_status: 'STALE', route_compliance: 'UNKNOWN' });
    });
    it('a lost commit acknowledgement is retried by replay without a second revision or event', async () => {
        const vehicle = await eligibleVehicle();
        const t = await dbNow(-50_000);
        const away = await pointEast(300);
        const near = await pointEast(10);
        const timed = clockedWriter();
        await timed.at(t-1000, observation(vehicle,t-1000));
        for (const offset of [0, 2_000, 4_000])
            await timed.at(t + offset, observation(vehicle, t + offset, away));
        await timed.at(t + 6_000, observation(vehicle, t + 6_000, near));
        const before = await state(vehicle.jeepneyId);
        expect(before).toMatchObject({ route_compliance: 'OFF_ROUTE', consecutive_inside: 1 });
        const reentryFix = observation(vehicle, t + 8_000, near);
        const lossy = new TrackingStateWriter(lostAcknowledgementPool(), contexts, { databaseNow: () => new Date(t + 8_000) });
        await expect(lossy.apply(reentryFix, lease)).rejects.toMatchObject({ code: 'ECONNRESET' });
        // The commit happened even though the caller never saw it.
        const committed = await state(vehicle.jeepneyId);
        expect(BigInt(committed.revision)).toBe(BigInt(before.revision) + 1n);
        expect(committed.route_compliance).toBe('ON_ROUTE');
        expect(await timed.at(t + 8_500, reentryFix)).toMatchObject({ disposition: 'DUPLICATE', revision: committed.revision });
        expect((await events(vehicle.jeepneyId)).map((event) => event.event_type)).toEqual(['ROUTE_DEVIATION', 'ROUTE_REENTRY']);
    });
    it('B4: the sweep materializes expiry, A006 context changes and mapping removal without new GPS', async () => {
        const expired = await eligibleVehicle();
        const changed = await eligibleVehicle();
        const unmapped = await eligibleVehicle();
        const fresh = await eligibleVehicle();
        const t = await dbNow(-40_000);
        const timed = clockedWriter();
        await timed.at(t, observation(expired, t));
        await writer.apply(observation(changed, await dbNow(-1_000)), lease);
        await writer.apply(observation(unmapped, await dbNow(-1_000)), lease);
        await writer.apply(observation(fresh, await dbNow(-1_000)), lease);
        await bump(changed.jeepneyId);
        await pool.query('DELETE FROM traccar_device_mappings WHERE jeepney_id = $1', [unmapped.jeepneyId]);
        const before = await state(fresh.jeepneyId);
        await writer.sweep(lease);
        expect(await state(expired.jeepneyId)).toMatchObject({
            revision: '2', location_status: 'STALE', location_reason: 'EXPIRED', route_compliance: 'UNKNOWN',
        });
        expect(await state(changed.jeepneyId)).toMatchObject({
            revision: '2', location_status: 'UNKNOWN', location_reason: 'CONTEXT_CHANGED', context_version: '2', point: null,
        });
        expect(await state(unmapped.jeepneyId)).toMatchObject({
            revision: '2', location_reason: 'UNMAPPED', mapping_id: null, traccar_device_id: null, point: null,
        });
        // A still-fresh row is not a candidate, and reconciling it directly changes nothing.
        expect((await state(fresh.jeepneyId)).revision).toBe(before.revision);
        expect(await writer.reconcile(fresh.jeepneyId, lease)).toMatchObject({
            disposition: 'RECONCILED', materializedChange: false, revision: before.revision,
        });
        // Materialized rows stop being candidates: a second sweep leaves them alone.
        await writer.sweep(lease);
        for (const vehicle of [expired, changed, unmapped])
            expect((await state(vehicle.jeepneyId)).revision).toBe('2');
    });
    it('B4: reconcile clears coordinates on lost eligibility and a stale lease cannot reconcile', async () => {
        const vehicle = await eligibleVehicle();
        await writer.apply(observation(vehicle, await dbNow(-1_000)), lease);
        await pool.query(`UPDATE gps_setup_requests SET verification_status = 'FAILED', verified_by_user_id = NULL,
      verified_at = NULL WHERE jeepney_id = $1`, [vehicle.jeepneyId]);
        expect(await writer.reconcile(vehicle.jeepneyId, lease))
            .toMatchObject({ disposition: 'RECONCILED', materializedChange: true });
        expect(await state(vehicle.jeepneyId)).toMatchObject({ location_reason: 'INELIGIBLE', point: null });
        const stale = { ownerId: lease.ownerId, fence: String(BigInt(lease.fence) - 1n) };
        await expect(writer.reconcile(vehicle.jeepneyId, stale)).rejects.toBeInstanceOf(LeaseLostError);
    });
    /** A writer whose post-lock DB clock reading is pinned per call (test hook), for exact boundaries. */
    function clockedWriter() {
        let pinned = 0;
        const pinnedWriter = new TrackingStateWriter(pool, contexts, { databaseNow: () => new Date(pinned) });
        return {
            at: (nowMs, item) => {
                pinned = nowMs;
                return pinnedWriter.apply(item, lease);
            },
        };
    }
    // Geodesic offset due east of the north-south fixture line at latitude 10.3.
    async function pointEast(meters) {
        const result = await pool.query(`SELECT ST_Y(p::geometry) AS latitude, ST_X(p::geometry) AS longitude
       FROM (SELECT ST_Project('SRID=4326;POINT(123.88 10.3)'::geography, $1::float8, pi() / 2) AS p) projected`, [meters]);
        const point = result.rows[0];
        if (point === undefined)
            throw new Error('Projection failed');
        return point;
    }
    async function events(jeepneyId) {
        const result = await pool.query(`SELECT *, state_revision::text AS state_revision, context_version::text AS context_version
       FROM route_compliance_events WHERE jeepney_id = $1 ORDER BY route_compliance_events.state_revision`, [jeepneyId]);
        return result.rows;
    }
    // The real COMMIT runs, then the client reports a dropped connection, as a lost acknowledgement would.
    function lostAcknowledgementPool() {
        let armed = true;
        return {
            query: pool.query.bind(pool),
            connect: async () => {
                const client = await pool.connect();
                return new Proxy(client, {
                    get(target, property) {
                        if (property === 'query') {
                            return async (text, values) => {
                                const result = await target.query(text, values);
                                if (armed && text === 'COMMIT') {
                                    armed = false;
                                    throw Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' });
                                }
                                return result;
                            };
                        }
                        const value = Reflect.get(target, property);
                        return typeof value === 'function' ? value.bind(target) : value;
                    },
                });
            },
        };
    }
    function observation(vehicle, fixMs, overrides = {}) {
        const fixTime = new Date(fixMs).toISOString();
        positionSequence += 1;
        return {
            deviceId: vehicle.deviceId, uniqueId: vehicle.uniqueId, positionId: String(positionSequence), valid: true,
            latitude: 10.3, longitude: 123.88, fixTime, deviceTime: fixTime, serverTime: fixTime,
            speedKph: 30, heading: 0, receivedAt: new Date().toISOString(), ...overrides,
        };
    }
    it('canonical route survives unknown direction and resolves opposite travel without historical assignment', async () => {
        const opposite=await pool.query(`INSERT INTO route_directions(route_id,direction_label,origin_name,destination_name,geometry,status)
            VALUES ($1,'REVERSE','B','A',ST_GeomFromText('LINESTRING(123.88 10.31,123.88 10.29)',4326),'ACTIVE') RETURNING id`,[routeId]);
        oppositeDirectionId=opposite.rows[0].id;
        const vehicle=await eligibleVehicle();
        const t=await dbNow(-12000);
        let projected;const routeWriter=new TrackingStateWriter(pool,contexts,{afterCommit:async record=>{projected=record;return 1;}});
        await routeWriter.apply(observation(vehicle,t,{motion:false,speedKph:0}),lease);
        expect(await state(vehicle.jeepneyId)).toMatchObject({route_id:routeId,route_direction_id:null,route_resolution:'AMBIGUOUS',route_compliance:'UNKNOWN',location_status:'FRESH'});
        await routeWriter.applyStatus({deviceId:vehicle.deviceId,uniqueId:vehicle.uniqueId,status:'online',lastUpdate:new Date(t).toISOString(),source:'DEVICE',sequence:'1'},lease);
        expect(projected).toMatchObject({routeCorridorEligible:true,commuterEligible:false,directionId:null});
        const sample=await pool.query('SELECT route_id,route_direction_id FROM vehicle_tracking_history_samples WHERE jeepney_id=$1',[vehicle.jeepneyId]);
        expect(sample.rows).toEqual([{route_id:routeId,route_direction_id:null}]);
        await routeWriter.apply(observation(vehicle,t+1000,{motion:true,heading:0}),lease);
        expect(await state(vehicle.jeepneyId)).toMatchObject({route_id:routeId,route_direction_id:directionId,route_compliance:'ON_ROUTE'});
        await routeWriter.apply(observation(vehicle,t+2000,{motion:false,speedKph:0}),lease);
        expect(await state(vehicle.jeepneyId)).toMatchObject({route_direction_id:null,route_resolution:'AMBIGUOUS'});
        await routeWriter.apply(observation(vehicle,t+3000,{motion:true,heading:180}),lease);
        expect(await state(vehicle.jeepneyId)).toMatchObject({route_direction_id:oppositeDirectionId,route_compliance:'ON_ROUTE'});
        // Same canonical route, new active-plan projection and cutover.
        await pool.query("UPDATE route_directions SET status='INACTIVE' WHERE id=$1",[oppositeDirectionId]);
        await bump(vehicle.jeepneyId);
        await routeWriter.reconcile(vehicle.jeepneyId,lease);
        expect(await state(vehicle.jeepneyId)).toMatchObject({route_id:routeId,route_direction_id:null,route_resolution:'AMBIGUOUS',route_compliance:'UNKNOWN'});
        const assignedRoute=await pool.query('SELECT route_id,route_direction_id FROM vehicle_route_assignments WHERE jeepney_id=$1',[vehicle.jeepneyId]);
        expect(assignedRoute.rows[0]).toMatchObject({route_id:routeId,route_direction_id:null});
        await pool.query("UPDATE route_directions SET status='ACTIVE' WHERE id=$1",[oppositeDirectionId]);
        const marginal=await eligibleVehicle();
        const marginalPoint=await pointEast(105);
        for(const offset of [0,1000,2000]) await routeWriter.apply(observation(marginal,t+offset,{...marginalPoint,motion:false,speedKph:0}),lease);
        expect(await state(marginal.jeepneyId)).toMatchObject({route_direction_id:null,route_compliance:'UNKNOWN',distance_m:null});
        expect(projected.routeCorridorEligible).toBe(false);
        expect(await events(marginal.jeepneyId)).toHaveLength(0);
        const distant=await eligibleVehicle();
        for(const offset of [0,1000,2000]) await routeWriter.apply(observation(distant,t+offset,{longitude:123.91}),lease);
        expect(await state(distant.jeepneyId)).toMatchObject({route_id:routeId,route_direction_id:null,
            route_resolution:'AMBIGUOUS',route_compliance:'OFF_ROUTE'});
        const routeEvents=await events(distant.jeepneyId);
        expect(routeEvents).toHaveLength(1);
        expect(routeEvents[0]).toMatchObject({route_id:routeId,route_direction_id:null,event_type:'ROUTE_DEVIATION'});
        await pool.query("UPDATE route_directions SET status='INACTIVE' WHERE id=$1",[oppositeDirectionId]);
    });
    async function eligibleVehicle(assignedDirection = directionId) {
        const jeepney = await pool.query(`INSERT INTO jeepneys(created_by_user_id, plate_no, color_hex, status) VALUES ($1, $2, '#112233', 'ACTIVE')
       RETURNING id`, [userId, `B2-${suffix}-${randomUUID().slice(0, 8)}`]);
        const jeepneyId = jeepney.rows[0]?.id ?? '';
        jeepneyIds.push(jeepneyId);
        const application = await pool.query(`INSERT INTO vehicle_applications(jeepney_id, submitted_by_user_id, status, reviewed_by_user_id, reviewed_at)
       VALUES ($1, $2, 'APPROVED', $2, now()) RETURNING id`, [jeepneyId, userId]);
        const request = await pool.query(`INSERT INTO gps_setup_requests(vehicle_application_id, jeepney_id, requested_by_user_id, status,
         scheduled_at, installed_at, verification_status, verified_by_user_id, verified_at)
       VALUES ($1, $2, $3, 'INSTALLED', now(), now(), 'VERIFIED', $3, now()) RETURNING id`, [application.rows[0]?.id, jeepneyId, userId]);
        const imei = String(100_000_000_000_000 + Math.floor(Math.random() * 899_999_999_999_999));
        const device = await pool.query('INSERT INTO gps_devices(imei, serial_number) VALUES ($1, $2) RETURNING id', [imei, `B2-${suffix}-${randomUUID().slice(0, 8)}`]);
        const gpsDeviceId = device.rows[0]?.id ?? '';
        const uniqueId = `b2-${randomUUID()}`;
        const mapping = await pool.query(`INSERT INTO traccar_device_mappings(gps_setup_request_id, gps_device_id, jeepney_id, traccar_unique_id, mapped_by_user_id,
         mapped_at)
       VALUES ($1, $2, $3, $4, $5, clock_timestamp() - interval '1 minute') RETURNING mapped_at`, [request.rows[0]?.id, gpsDeviceId, jeepneyId, uniqueId, userId]);
        if (assignedDirection !== null) {
            await pool.query('INSERT INTO vehicle_route_assignments(jeepney_id, route_id, assigned_by_user_id) SELECT $1, route_id, $3 FROM route_directions WHERE id=$2', [jeepneyId, assignedDirection, userId]);
        }
        // Mapping and cutover precede the fixtures' fixes, as a real mapping workflow's version bump would.
        await pool.query(`UPDATE jeepneys SET tracking_context_changed_at = clock_timestamp() - interval '1 minute' WHERE id = $1`, [jeepneyId]);
        return {
            jeepneyId, gpsDeviceId, uniqueId, deviceId: String(jeepneyIds.length + 100), mappedAt: mapping.rows[0]?.mapped_at ?? new Date(),
        };
    }
    async function state(jeepneyId) {
        const result = await pool.query(`SELECT *, revision::text AS revision, ST_AsText(position) AS point FROM vehicle_latest_states WHERE jeepney_id = $1`, [jeepneyId]);
        const row = result.rows[0];
        if (row === undefined)
            throw new Error('No tracking state row');
        return row;
    }
    // Millisecond precision: callers after an A006 bump add >= 1 ms so a fix cannot share the
    // (microsecond) cutover's millisecond and be fenced as PRE_CUTOVER.
    async function dbNow(offsetMs) {
        const result = await pool.query('SELECT clock_timestamp() AS now');
        return (result.rows[0]?.now ?? new Date()).getTime() + offsetMs;
    }
    async function bump(jeepneyId) {
        const client = await pool.connect();
        try {
            await client.query('BEGIN');
            await lockTrackingContexts(client, [jeepneyId]);
            await bumpTrackingContexts(client, [jeepneyId]);
            await client.query('COMMIT');
        }
        finally {
            client.release();
        }
    }
    async function holdingKey(jeepneyId, work) {
        const client = await pool.connect();
        try {
            await client.query('BEGIN');
            await lockTrackingContexts(client, [jeepneyId]);
            await work();
        }
        finally {
            await client.query('ROLLBACK');
            client.release();
        }
    }
    async function acquired(ownerId) {
        const taken = await leases.acquire(ownerId);
        if (taken === null)
            throw new Error('Lease was not acquired');
        return taken;
    }
    async function releaseLease() {
        await pool.query(`UPDATE tracking_bridge_leases SET owner_id = NULL, expires_at = NULL, heartbeat_at = NULL,
      phase = 'STOPPED' WHERE deployment_key = 'primary'`);
    }
});
