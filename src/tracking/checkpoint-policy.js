// Candidate policy evaluated against the last durable checkpoint, never the
// immediately preceding fix. This is deliberately separate from the legacy SQL
// writer: dropping legacy writes before all readers and restart recovery are
// migrated would change compliance debounce and availability semantics.
const materialFields=[
    'writer_fence','mapping_id','gps_device_id','mapping_fingerprint',
    'context_version','context_fingerprint','route_id','route_direction_id','route_assignment_id',
    'route_resolution','location_status','location_reason','tracker_status','motion_status',
    'route_compliance','reentry_required',
];
const equal=(a,b)=>a===b || (a instanceof Date&&b instanceof Date&&+a===+b);

/** Returns true for first/new generation or material transition, or after
 * 60 seconds from last acknowledged durable checkpoint; never throttle audit
 * events. Valid fix processing and compliance evaluation happen before this. */
export function checkpointRequired(last,next,now,{hasDurableEvent=false}={}){
    if(!Number.isFinite(now))throw new TypeError('Checkpoint clock must be finite');
    if(!last||hasDurableEvent)return true;
    if(!Number.isFinite(last.acknowledgedAt)||now<last.acknowledgedAt)return true;
    if(materialFields.some(key=>!equal(last.state[key],next[key])))return true;
    return now-last.acknowledgedAt>=60_000;
}
