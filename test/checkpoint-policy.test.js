import {describe,it,expect} from 'vitest';
import {checkpointRequired} from '../src/tracking/checkpoint-policy.js';
const base={writer_fence:'1',mapping_id:'a',context_version:'1',route_direction_id:'r',
  location_status:'FRESH',location_reason:'VALID_FIX',tracker_status:'ONLINE',motion_status:'MOVING',
  route_compliance:'ON_ROUTE',latitude:10.32,longitude:123.9};
describe('adaptive checkpoint policy candidate',()=>{
  it('routine position samples checkpoint at most once per minute measured from durable acknowledgement',()=>{
    expect(checkpointRequired(null,base,0)).toBe(true);
    const last={state:base,acknowledgedAt:0};
    for(let now=10_000;now<60_000;now+=10_000){
      expect(checkpointRequired(last,{...base,latitude:10.32+now/1e7},now)).toBe(false);
    }
    expect(checkpointRequired(last,{...base,latitude:10.326},60_000)).toBe(true);
  });
  it('forces state transitions, generation changes, events and clock uncertainty',()=>{
    const last={state:base,acknowledgedAt:0};
    for(const change of [{writer_fence:'2'},{mapping_id:'b'},{context_version:'2'},{route_direction_id:null},
      {route_compliance:'OFF_ROUTE'},{tracker_status:'OFFLINE'},{location_status:'STALE'},{motion_status:'STOPPED'}]){
      expect(checkpointRequired(last,{...base,...change},10)).toBe(true);
    }
    expect(checkpointRequired(last,base,10,{hasDurableEvent:true})).toBe(true);
    expect(checkpointRequired(last,base,-1)).toBe(true);
  });
});

import {applyQualifyingFix} from '../src/tracking/route-compliance.js';
it('evaluates every accepted fix before checkpoint selection and never drops deviation/re-entry events',()=>{
  const state={...base,route_compliance:'ON_ROUTE',consecutive_inside:0,consecutive_outside:0,
    reentry_required:false,outside_since:null,compliance_changed_at:new Date(0)};
  let last={state:{...state},acknowledgedAt:0};
  const checkpoints=[],events=[];
  for(const [seconds,inside] of [[10,false],[20,false],[30,false],[40,true],[50,true],[60,true],[70,true],[80,true],[90,true],[100,true],[110,true]]){
    const now=seconds*1000;
    const event=applyQualifyingFix(state,{continuous:true,inside,distanceM:inside?0:120,
      fixTime:new Date(now),now:new Date(now)});
    if(event)events.push({seconds,type:event.eventType});
    if(checkpointRequired(last,state,now,{hasDurableEvent:!!event})){
      checkpoints.push(seconds);last={state:{...state},acknowledgedAt:now};
    }
  }
  expect(events).toEqual([{seconds:30,type:'ROUTE_DEVIATION'},{seconds:50,type:'ROUTE_REENTRY'}]);
  expect(checkpoints).toEqual([30,50,110]);
});
