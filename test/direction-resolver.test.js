import {describe,it,expect} from 'vitest';
import {resolveObservedDirection} from '../src/tracking/direction-resolver.js';
const direction=(id,coordinates)=>({id,corridorM:100,geometry:{type:'LineString',coordinates}});
const north=direction('north',[[123.88,10.29],[123.88,10.31]]);
const south=direction('south',[[123.88,10.31],[123.88,10.29]]);
const fix=(overrides={})=>({latitude:10.3,longitude:123.88,speedKph:20,heading:0,motion:true,...overrides});
describe('Observed direction resolver',()=>{
 it('chooses opposite directions by evidence, independent of candidate order',()=>{
   expect(resolveObservedDirection([south,north],fix())?.id).toBe('north');
   expect(resolveObservedDirection([north,south],fix({heading:180}))?.id).toBe('south');
 });
 it('does not invent direction for stopped, overlapping, conflicting or terminal evidence',()=>{
   expect(resolveObservedDirection([north,south],fix({motion:false}))).toBeNull();
   expect(resolveObservedDirection([north,{...north,id:'overlap'}],fix())).toBeNull();
   expect(resolveObservedDirection([north,south],fix(),{latitude:10.301,longitude:123.88})).toBeNull();
   expect(resolveObservedDirection([north,south],fix({latitude:10.31}))).toBeNull();
 });
 it('uses uniquely confirmed path order across a sharp turn, not the straight GPS chord',()=>{
   const bend=direction('bend',[[123.88,10.29],[123.88,10.3],[123.881,10.3],[123.882,10.3]]);
   const reverse=direction('reverse',[...bend.geometry.coordinates].reverse());
   const prior={latitude:10.2992,longitude:123.88,route_direction_id:'bend'};
   const current=fix({latitude:10.3,longitude:123.8802,heading:90,speedKph:20,motion:true});
   // The chord disagrees with the measured tangent after a bend; ordered
   // progress can recover it only when current motion supports movement.
   expect(resolveObservedDirection([bend,reverse],current,prior)?.id).toBe('bend');
   expect(resolveObservedDirection([bend,reverse],{...current,motion:false,speedKph:0},prior)).toBeNull();
   expect(resolveObservedDirection([bend,reverse],{...current,motion:true,speedKph:3},prior)).toBeNull();
   expect(resolveObservedDirection([bend,reverse],{...current,motion:false,speedKph:20},prior)).toBeNull();
   expect(resolveObservedDirection([bend,reverse],current,{...prior,route_direction_id:null})).toBeNull();
   expect(resolveObservedDirection([bend,reverse,{...bend,id:'same-travel'}],current,prior)).toBeNull();
   expect(resolveObservedDirection([bend,reverse],fix({latitude:10.3,longitude:123.882,heading:90,speedKph:0,motion:false}),prior)).toBeNull();
 });
 it('uses unique geography; retains continuous previously resolved deviation, otherwise unknown',()=>{
   expect(resolveObservedDirection([north],fix({motion:false}))?.id).toBe('north');
   expect(resolveObservedDirection([north,south],fix({longitude:123.9}))).toBeNull();
   expect(resolveObservedDirection([north,south],fix({longitude:123.9}),{latitude:10.3,longitude:123.88,route_direction_id:'north'})?.id).toBe('north');
   expect(resolveObservedDirection([south],fix({longitude:123.9}),{route_direction_id:'north'})).toBeNull();
 });
});
