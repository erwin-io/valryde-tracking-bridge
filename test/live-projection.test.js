import { describe, it, expect } from 'vitest';
import { projectionOf, createLiveProjection, validateRedisUrl } from '../src/tracking/live-projection.js';
const now=new Date();
const state={ location_status:'FRESH',tracker_status:'ONLINE',latitude:10.32,longitude:123.9,
  fix_time:now, fresh_until:new Date(+now+30000),route_id:'canonical',route_direction_id:'route',context_version:'9007199254740993',
  route_compliance:'ON_ROUTE',route_resolution:'RESOLVED',distance_m:20,motion_status:'MOVING',heading:45,speed_kph:20,traccar_device_id:'private',gps_device_id:'private' };
describe('private live projection',()=>{
  it('exposes only allowlisted fields, H3 candidate cell and exact version strings',()=>{
    const p=projectionOf('vehicle',state,{fence:'9007199254740993'},'9007199254740994',100);
    expect(p).toMatchObject({writerFence:'9007199254740993',revision:'9007199254740994',contextVersion:'9007199254740993'});
    expect(p.commuterEligible).toBe(true);
    expect(p.routeId).toBe('canonical');
    expect(projectionOf('vehicle',{...state,route_direction_id:null,route_resolution:'AMBIGUOUS',route_compliance:'OFF_ROUTE'},{fence:'1'},'2',100)).toMatchObject({
      routeId:'canonical',directionId:null,routeCompliance:'OFF_ROUTE',commuterEligible:false,position:{latitude:10.32,longitude:123.9},
    });
    expect(projectionOf('vehicle',{...state,location_status:'STALE'},{fence:'1'},'2')).toMatchObject({directionId:null,position:null});
    expect(projectionOf('vehicle',{...state,distance_m:120},{fence:'1'},'2',100).commuterEligible).toBe(false);
    expect(p.cell).toMatch(/^[0-9a-f]+$/);expect(p.gps_device_id).toBeUndefined();expect(p.traccar_device_id).toBeUndefined();
    expect(projectionOf('vehicle',{...state,tracker_status:'OFFLINE'},{fence:'1'},'2').position).toBeNull();
  });
  it('publishes positive corridor evidence independently of direction, and fails closed',()=>{
    const unknown={...state,route_direction_id:null,route_resolution:'AMBIGUOUS',route_compliance:'UNKNOWN'};
    const project=(row,bound=100)=>projectionOf('vehicle',row,{fence:'1'},'2',undefined,bound);
    expect(project(unknown)).toMatchObject({routeCorridorEligible:true,commuterEligible:false,directionId:null});
    for(const patch of [{distance_m:null},{distance_m:101},{route_compliance:'OFF_ROUTE'},{location_status:'STALE'},
      {tracker_status:'OFFLINE'},{route_id:null},{route_resolution:'INACTIVE'},{reentry_required:true}]){
      expect(project({...unknown,...patch}).routeCorridorEligible).toBe(false);
    }
    expect(project(unknown,10).routeCorridorEligible).toBe(false);
  });
  it('atomic projection evaluates version and TTL script with private channel',async()=>{
    const record=projectionOf('vehicle',state,{fence:'1'},'2');
    const publish=createLiveProjection({eval:(script,args)=>{
      expect(script).toContain("redis.call('PUBLISH'");
      expect(args.keys).toEqual(['valryde:tracking:v1:vehicle:{vehicle}:version','valryde:tracking:v1:vehicle:{vehicle}:latest']);
      expect(args.arguments).toEqual(['1','2',JSON.stringify(record),'valryde:tracking:v1:updates',String(+state.fresh_until)]);
      return 1;
    }});
    expect(await publish(record)).toBe(1);
    await expect(publish({...record,revision:'x'})).rejects.toThrow('Invalid live state version');
  });
  it('only accepts remote Redis with TLS',()=>{
    expect(validateRedisUrl('redis://127.0.0.1:6379')).toBe('redis://127.0.0.1:6379');
    expect(()=>validateRedisUrl('redis://example.com:6379')).toThrow();
    expect(validateRedisUrl('rediss://example.com:6379')).toBe('rediss://example.com:6379');
  });
});

const redisUrl=process.env.TEST_REDIS_URL;
if (redisUrl && !['127.0.0.1','localhost','[::1]'].includes(new URL(redisUrl).hostname)) {
  throw new Error('Live projection tests use a disposable loopback Redis instance only');
}
it.skipIf(!redisUrl)('real Redis atomic fence, revision, TTL and tombstone',async()=>{
  const {createClient}=await import('redis');
  const {randomUUID}=await import('node:crypto');
  const client=createClient({url:redisUrl});
  await client.connect();
  const id=randomUUID(), key='valryde:tracking:v1:vehicle:{'+id+'}';
  const publish=createLiveProjection(client);
  const time=new Date();
  const record=projectionOf(id,{...state,fix_time:time,fresh_until:new Date(+time+10_000)},
    {fence:'9007199254740993'},'9007199254740995');
  try {
    expect(await publish(record)).toBe(1);
    expect(JSON.parse(await client.get(key+':latest'))).toEqual(record);
    expect(await client.pTTL(key+':latest')).toBeGreaterThan(0);
    expect(await publish({...record,revision:'9007199254740994'})).toBe(0);
    expect(await publish({...record,writerFence:'9007199254740992',revision:'9007199254740999'})).toBe(0);
    expect(await publish({...record,revision:'9007199254740996',position:null,availableUntil:null})).toBe(1);
    expect(await client.get(key+':latest')).toBeNull();
    expect(await publish(record)).toBe(0);
    expect(await publish({...record,writerFence:'9007199254740994',revision:'1'})).toBe(1);
    expect(await client.get(key+':latest')).not.toBeNull();
  } finally {
    await client.del([key+':latest',key+':version']);
    await client.quit();
  }
});
