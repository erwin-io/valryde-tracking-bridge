import { expect,it } from 'vitest';
import { selectCheckpointTail,replayRoutineTail } from '../src/tracking/checkpoint-tail.js';
const time=Date.parse('2026-12-22T00:00:00Z');
const iso=ms=>new Date(time+ms).toISOString();
const checkpoint={traccar_device_id:'7',traccar_position_id:'100',context_version:'3',mapping_fingerprint:'mapped',
  fix_time:new Date(time),observed_at:new Date(time),route_compliance:'ON_ROUTE',motion_status:'MOVING',
  reentry_required:false,consecutive_outside:0,consecutive_inside:0,outside_since:null};
const scope={deviceId:7,contextVersion:3,mappingFingerprint:'mapped'};
const point=(id,offset)=>({id,deviceId:7,valid:true,latitude:10.3,longitude:123.88,fixTime:iso(offset),
  serverTime:iso(offset+100),deviceTime:iso(offset),speed:10,course:90,motion:true});
it('selects exact mapped anchor and replays every chronological routine fix without inventing coordinates',async()=>{
  const history=[point(102,20000),point(100,0),point(101,10000)];
  const tail=selectCheckpointTail(checkpoint,history,scope);
  expect(tail.map(p=>p.id)).toEqual([101,102]);
  const restored=await replayRoutineTail(checkpoint,tail,async()=>({inside:false,distanceM:110}));
  expect(restored.consecutive_outside).toBe(2);
  expect(restored.route_compliance).toBe('ON_ROUTE');
  expect(restored.traccar_position_id).toBe('102');
  expect(restored.fix_time).toEqual(new Date(time+20000));
});
it('fails closed on missing anchor, changed mapping, ambiguous times, gap or missed required event',async()=>{
  expect(()=>selectCheckpointTail(checkpoint,[point(101,10000)],scope)).toThrow('anchor');
  expect(()=>selectCheckpointTail(checkpoint,[point(100,0)],{...scope,contextVersion:4})).toThrow('anchor');
  expect(()=>selectCheckpointTail(checkpoint,[point(100,0),point(101,10000),point(102,10000)],scope)).toThrow('Ambiguous');
  await expect(replayRoutineTail(checkpoint,[point(101,31000)],async()=>({inside:true,distanceM:0}))).rejects.toThrow('Gap');
  await expect(replayRoutineTail(checkpoint,[point(101,10000),point(102,20000),point(103,30000)],async()=>({inside:false,distanceM:110}))).rejects.toThrow('compliance event');
});
