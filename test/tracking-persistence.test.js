import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { loadBridgeConfig } from '../src/tracking/bridge-config.js';
import { LeaseLostError } from '../src/tracking/tracking-lease.js';
import { TrackingPersistence } from '../src/tracking/tracking-persistence.js';
const T = Date.parse('2026-10-23T00:00:00.000Z');
const applied = { disposition: 'APPLIED', reason: null, materializedChange: true, revision: '1' };
function position(id, offsetMs) {
    const time = new Date(T + offsetMs).toISOString();
    return {
        deviceId: 7, uniqueId: 'VALRYDE-SIM-0001', positionId: id, latitude: 10.3, longitude: 123.88,
        fixTime: time, deviceTime: time, serverTime: time, speedKph: 20, heading: 90, motion: true,
    };
}
function batch(positions, invalidPositions = []) {
    return { devices: [], positions, invalidPositions, events: [], reconciliation: false };
}
function setup(lanes = 1) {
    let fence = 0;
    const calls = [];
    const writer = {
        apply: vi.fn(async (item, lease) => { calls.push({ item, lease }); return applied; }),
        applyStatus: vi.fn(async () => applied),
        sweep: vi.fn(async () => 0),
    };
    const leases = {
        acquire: vi.fn(async (ownerId) => ({ ownerId, fence: String(++fence) })),
        heartbeat: vi.fn(async () => true),
        release: vi.fn(async () => true),
    };
    const persistence = new TrackingPersistence(writer, leases, { ownerId: 'owner-1', now: () => T + 100, lanes });
    return { writer, leases, persistence, calls };
}
beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });
describe('Stage 13b B4 durable persistence supervisor', () => {
    it('acquires the lease and writes valid and invalid fixes in fix-time order with decimal-string IDs', async () => {
        const f = setup();
        expect(await f.persistence.start()).toBe(true);
        await f.persistence.sink(batch([position(11, 0), position(13, 2_000)], [position(12, 1_000)]));
        expect(f.calls.map(({ item }) => [item.positionId, item.valid])).toEqual([['11', true], ['12', false], ['13', true]]);
        expect(f.calls[0]?.item).toMatchObject({ deviceId: '7', receivedAt: new Date(T + 100).toISOString() });
        expect(f.calls.every(({ lease }) => lease.fence === '1')).toBe(true);
        await f.persistence.stop();
    });
    it('bounds parallel transactions and waits before seeing a second update for the same tracker', async () => {
        const f = setup(2);
        const active = [];
        const seen = [];
        f.writer.applyBatch = vi.fn(part => new Promise(resolve => {
            seen.push(part.map(item => item.uniqueId));
            active.push(() => resolve(part.map(() => applied)));
        }));
        await f.persistence.start();
        const first = Array.from({ length:20 }, (_,i) => ({ ...position(i+1,i), uniqueId:'t-'+i, deviceId:i+1 }));
        const promise = f.persistence.sink(batch([...first,{ ...position(21,20), uniqueId:'t-0', deviceId:1 }]));
        expect(seen.map(part => part.length)).toEqual([16,4]);
        active[0]();
        await vi.advanceTimersByTimeAsync(0);
        expect(seen).toHaveLength(2);
        active[1]();
        await vi.advanceTimersByTimeAsync(0);
        expect(seen[2]).toEqual(['t-0']);
        active[2]();
        await promise;
        await f.persistence.stop();
    });
    it('fails the batch on a lost lease, then reacquires with a new fence on the next heartbeat', async () => {
        const f = setup();
        await f.persistence.start();
        f.writer.apply.mockRejectedValueOnce(new LeaseLostError());
        await expect(f.persistence.sink(batch([position(21, 0)]))).rejects.toBeInstanceOf(LeaseLostError);
        // With no lease nothing is written: the Bridge reconnects and redelivers instead.
        await expect(f.persistence.sink(batch([position(22, 0)]))).rejects.toBeInstanceOf(LeaseLostError);
        expect(f.persistence.health()).toMatchObject({ leaseHeld: false, lastError: 'LEASE_LOST' });
        await vi.advanceTimersByTimeAsync(5_000);
        expect(f.persistence.health()).toMatchObject({ leaseHeld: true, fence: '2' });
        await f.persistence.sink(batch([position(22, 0)]));
        expect(f.calls.at(-1)?.lease.fence).toBe('2');
        await f.persistence.stop();
    });
    it('drops the lease when a heartbeat is refused and runs the sweep only while it holds one', async () => {
        const f = setup();
        await f.persistence.start();
        await vi.advanceTimersByTimeAsync(1_000);
        expect(f.writer.sweep).toHaveBeenCalledWith({ ownerId: 'owner-1', fence: '1' }, 100);
        f.leases.heartbeat.mockResolvedValueOnce(false);
        f.leases.acquire.mockResolvedValueOnce(null);
        await vi.advanceTimersByTimeAsync(5_000);
        expect(f.persistence.health().leaseHeld).toBe(false);
        const sweeps = f.writer.sweep.mock.calls.length;
        await vi.advanceTimersByTimeAsync(1_000);
        expect(f.writer.sweep.mock.calls.length).toBe(sweeps);
        await f.persistence.stop();
    });
    it('fails closed on a database outage and resumes only after acquiring a new fence', async () => {
        const f = setup();
        await f.persistence.start();
        f.writer.apply.mockRejectedValueOnce(new Error('database unavailable'));
        await expect(f.persistence.sink(batch([position(23, 0)]))).rejects.toThrow('database unavailable');
        expect(f.persistence.health()).toMatchObject({ leaseHeld: false, lastError: 'WRITE_FAILED' });
        await expect(f.persistence.sink(batch([position(24, 0)]))).rejects.toBeInstanceOf(LeaseLostError);
        f.leases.acquire.mockResolvedValueOnce(null);
        await vi.advanceTimersByTimeAsync(5_000);
        expect(f.persistence.health().leaseHeld).toBe(false);
        await vi.advanceTimersByTimeAsync(5_000);
        expect(f.persistence.health()).toMatchObject({ leaseHeld: true, fence: '2' });
        await f.persistence.sink(batch([position(24, 0)]));
        expect(f.calls.at(-1)?.lease.fence).toBe('2');
        await f.persistence.stop();
    });
    it('discards an uncertain lease after a heartbeat exception', async () => {
        const f = setup();
        await f.persistence.start();
        f.leases.heartbeat.mockRejectedValueOnce(new Error('database unavailable'));
        await vi.advanceTimersByTimeAsync(5_000);
        expect(f.persistence.health()).toMatchObject({ leaseHeld: false, lastError: 'LEASE_UNAVAILABLE' });
        await expect(f.persistence.sink(batch([position(25, 0)]))).rejects.toBeInstanceOf(LeaseLostError);
        await vi.advanceTimersByTimeAsync(5_000);
        expect(f.persistence.health()).toMatchObject({ leaseHeld: true, fence: '2' });
        await f.persistence.stop();
    });
    it('stops ticking and releases only the lease it still holds; health carries no identities or points', async () => {
        const f = setup();
        await f.persistence.start();
        await f.persistence.sink(batch([position(31, 0)]));
        const health = JSON.stringify(f.persistence.health());
        expect(health).not.toMatch(/VALRYDE-SIM|123\.88|10\.3|owner-1/);
        await f.persistence.stop();
        expect(f.leases.release).toHaveBeenCalledWith({ ownerId: 'owner-1', fence: '1' });
        const sweeps = f.writer.sweep.mock.calls.length;
        await vi.advanceTimersByTimeAsync(10_000);
        expect(f.writer.sweep.mock.calls.length).toBe(sweeps);
        await f.persistence.stop();
        expect(f.leases.release).toHaveBeenCalledTimes(1);
    });
    it('reconciles one stale tracker gap without preventing other tracker writes; new fence must reconcile',async()=>{
        const f=setup();
        f.writer.adaptiveRecoveryRequest=vi.fn(async unique=>unique==='stale'?{reset:true}:null);
        f.writer.resetAdaptiveForReconciliation=vi.fn(async()=>({...applied,durableCheckpoint:true}));
        const persistence=new TrackingPersistence(f.writer,f.leases,{ownerId:'owner-1',recoverAdaptive:async()=>{throw Error('unexpected recovery');},phase:()=> 'RUNNING'});
        try{
            await persistence.start();
            expect(persistence.health()).toMatchObject({checkpointMode:'adaptive',recoveryReady:false});
            await expect(persistence.sink(batch([position(1,0)]))).rejects.toBeInstanceOf(LeaseLostError);
            const devices=[{id:7,uniqueId:'stale',status:'offline'},{id:8,uniqueId:'ready',status:'online'}];
            await persistence.sink({...batch([{...position(2,0),deviceId:8,uniqueId:'ready'}]),devices,reconciliation:true});
            expect(f.writer.resetAdaptiveForReconciliation).toHaveBeenCalledWith('stale',{ownerId:'owner-1',fence:'1'});
            expect(f.writer.apply).toHaveBeenCalledTimes(1);
            expect(persistence.health()).toMatchObject({recoveryReady:true,recoveryGaps:1,checkpointCommits:1});
            f.leases.heartbeat.mockResolvedValueOnce(false);
            await vi.advanceTimersByTimeAsync(5000);
            expect(persistence.health()).toMatchObject({recoveryReady:false,fence:'2'});
            await expect(persistence.sink(batch([position(3,0)]))).rejects.toBeInstanceOf(LeaseLostError);
            f.writer.adaptiveRecoveryRequest.mockRejectedValueOnce(Error('DB unavailable'));
            await expect(persistence.sink({...batch([]),devices,reconciliation:true})).rejects.toThrow('DB unavailable');
            expect(persistence.health()).toMatchObject({leaseHeld:false,recoveryReady:false,lastError:'RECOVERY_FAILED'});
        }finally{await persistence.stop();}
    });
    it('renews the original fenced lease through slow sweeps and five fixes per ten seconds without accumulating sweep work',async()=>{
        const f=setup();
        let expires=Date.now()+15000, sweeping=0, maximum=0;
        const wait=ms=>new Promise(resolve=>setTimeout(resolve,ms));
        f.leases.heartbeat.mockImplementation(async()=>{
            await wait(100);
            if(Date.now()>=expires)return false;
            expires=Date.now()+15000;return true;
        });
        f.writer.sweep.mockImplementation(async()=>{
            maximum=Math.max(maximum,++sweeping);
            await wait(12000);sweeping--;return 0;
        });
        f.writer.apply.mockImplementation(async()=>{
            await wait(1100);
            if(Date.now()>=expires)throw new LeaseLostError();
            return applied;
        });
        await f.persistence.start();
        for(let wave=0;wave<3;wave++){
            const fixes=Array.from({length:5},(_,i)=>({...position(wave*5+i+1,i*100),uniqueId:'synthetic-'+i}));
            const sink=f.persistence.sink(batch(fixes)).then(()=>null,error=>error);
            await vi.advanceTimersByTimeAsync(10000);expect(await sink).toBeNull();
            expect(f.persistence.health()).toMatchObject({leaseHeld:true,fence:'1',lastError:null});
        }
        expect(f.leases.heartbeat.mock.calls.length).toBeGreaterThanOrEqual(5);
        expect(f.leases.acquire).toHaveBeenCalledTimes(1);
        expect(f.writer.apply).toHaveBeenCalledTimes(15);
        expect(maximum).toBe(1);
        expect(f.writer.sweep.mock.calls.length).toBeLessThanOrEqual(3);
        const stop=f.persistence.stop();await vi.advanceTimersByTimeAsync(15000);await stop;
        expect(f.leases.release).toHaveBeenCalledWith({ownerId:'owner-1',fence:'1'});
    });
    it('does not let an old sweep failure invalidate a newly acquired fence',async()=>{
        const f=setup();let rejectSweep;
        f.writer.sweep.mockImplementationOnce(()=>new Promise((_,reject)=>{rejectSweep=reject;}));
        await f.persistence.start();await vi.advanceTimersByTimeAsync(1000);
        f.leases.heartbeat.mockResolvedValueOnce(false);
        await vi.advanceTimersByTimeAsync(4000);
        expect(f.persistence.health()).toMatchObject({leaseHeld:true,fence:'2'});
        rejectSweep(new LeaseLostError());await vi.advanceTimersByTimeAsync(0);
        expect(f.persistence.health()).toMatchObject({leaseHeld:true,fence:'2'});
        await f.persistence.sink(batch([position(99,0)]));
        expect(f.calls.at(-1).lease.fence).toBe('2');await f.persistence.stop();
    });
    it('requires Redis for explicit deployment checkpoint mode and preserves legacy compatibility',()=>{
        const env={TRACCAR_BASE_URL:'http://127.0.0.1:8082',TRACCAR_EMAIL:'bridge@example.test',TRACCAR_PASSWORD:'x',
          VALRYDE_DATABASE_URL:'postgres://bridge@localhost/valryde'};
        expect(loadBridgeConfig(env).checkpointMode).toBe('every-fix');
        expect(()=>loadBridgeConfig({...env,BRIDGE_CHECKPOINT_MODE:'adaptive'})).toThrow('require durable mode and Redis');
        expect(()=>loadBridgeConfig({...env,BRIDGE_CHECKPOINT_MODE:'typo'})).toThrow('must be every-fix or adaptive');
        expect(loadBridgeConfig({...env,BRIDGE_CHECKPOINT_MODE:'adaptive',BRIDGE_REDIS_URL:'redis://127.0.0.1:16479'}).checkpointMode).toBe('adaptive');
        expect(()=>loadBridgeConfig({...env,BRIDGE_CHECKPOINT_MODE:'adaptive',BRIDGE_REDIS_URL:'redis://remote.invalid:6379'})).toThrow('verified TLS');
    });
    it('requires VALRYDE Postgres normally and skips it only for diagnostics', () => {
        const env = { TRACCAR_BASE_URL: 'http://127.0.0.1:8082', TRACCAR_EMAIL: 'bridge@example.test', TRACCAR_PASSWORD: 'x' };
        const db = { VALRYDE_DATABASE_URL: 'postgres://bridge@localhost/valryde' };
        expect(() => loadBridgeConfig(env)).toThrow('VALRYDE_DATABASE_URL is required');
        expect(() => loadBridgeConfig({ ...env, VALRYDE_DATABASE_URL: 'https://example.test/foo' })).toThrow('PostgreSQL URL');
        expect(loadBridgeConfig({ ...env, ...db }).persistence).toEqual({ databaseUrl: db.VALRYDE_DATABASE_URL, databaseSchema: 'dbo', databaseSsl: false });
        expect(loadBridgeConfig({ ...env, ...db }).healthPort).toBe(8091);
        expect(loadBridgeConfig({ ...env, VALRYDE_DATABASE_URL: 'not-a-url' }, { diagnostic: true }).persistence).toBeNull();
    });
});
