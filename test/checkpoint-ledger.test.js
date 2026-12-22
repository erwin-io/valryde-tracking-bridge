import { expect,it } from 'vitest';
import { CheckpointLedger } from '../src/tracking/checkpoint-ledger.js';
import { applyQualifyingFix } from '../src/tracking/route-compliance.js';
const base={writer_fence:'3',route_compliance:'ON_ROUTE',consecutive_inside:0,consecutive_outside:0,
  outside_since:null,reentry_required:false,location_status:'FRESH',tracker_status:'ONLINE',context_version:'1'};
it('maintains every accepted observation in hot state, throttles routine checkpoints, and persists transitions immediately',()=>{
  const ledger=new CheckpointLedger('3');
  ledger.restore('vehicle',{state:base,revision:'9007199254740993',acknowledgedAt:0},null);
  const observed=[];
  for(const [seconds,inside] of [[10,false],[20,false],[30,false],[40,true],[50,true],[60,true],[70,true],[80,true],[90,true],[100,true],[110,true]]){
    const next=ledger.previous('vehicle'),now=seconds*1000;
    const event=applyQualifyingFix(next,{inside,distanceM:inside?0:120,continuous:true,fixTime:new Date(now),now:new Date(now)});
    const stage=ledger.stage('vehicle',next,now,{event});
    ledger.acknowledge(stage,{hotRevision:stage.revision,durableRevision:stage.checkpoint?stage.revision:null,eventCommitted:!!event});
    if(stage.checkpoint)observed.push([seconds,event?.eventType??null]);
  }
  expect(observed).toEqual([[30,'ROUTE_DEVIATION'],[50,'ROUTE_REENTRY'],[110,null]]);
});
it('does not accept missing hot/event commit or overlapping observations; durable-only failure forces reconciliation',()=>{
  const ledger=new CheckpointLedger('3');
  const stage=ledger.stage('vehicle',base,0,{event:{eventType:'ROUTE_DEVIATION'}});
  expect(()=>ledger.stage('vehicle',base,1)).toThrow('Outstanding');
  expect(()=>ledger.acknowledge(stage,{hotRevision:stage.revision,durableRevision:stage.revision})).toThrow('Missing');
  expect(ledger.previous('vehicle')).toBeNull();
  expect(()=>ledger.abandon(stage,{durableCommitted:true})).toThrow('reconciliation');
  expect(()=>ledger.stage('vehicle',base,2)).toThrow('reconciliation');
  ledger.restore('vehicle',{state:base,revision:stage.revision,acknowledgedAt:0},null);
  expect(()=>ledger.stage('vehicle',{...base,writer_fence:'2'},2)).toThrow('fence');
});
