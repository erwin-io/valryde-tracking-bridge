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
 it('uses unique geography; retains continuous previously resolved deviation, otherwise unknown',()=>{
   expect(resolveObservedDirection([north],fix({motion:false}))?.id).toBe('north');
   expect(resolveObservedDirection([north,south],fix({longitude:123.9}))).toBeNull();
   expect(resolveObservedDirection([north,south],fix({longitude:123.9}),{latitude:10.3,longitude:123.88,route_direction_id:'north'})?.id).toBe('north');
   expect(resolveObservedDirection([south],fix({longitude:123.9}),{route_direction_id:'north'})).toBeNull();
 });
});
