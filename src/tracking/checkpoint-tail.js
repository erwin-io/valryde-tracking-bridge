import { applyQualifyingFix } from './route-compliance.js';

export class AdaptiveRecoveryUnavailableError extends Error {}

// Only reconstruct a routine tail whose anchor, generation, status and every
// real raw sample are verifiable. Ambiguity or a missed event must stop
// recovery, rather than fabricate state or silently skip a required event.
export function selectCheckpointTail(checkpoint, history, {deviceId, contextVersion, mappingFingerprint}) {
    if(!checkpoint||!Array.isArray(history)||String(checkpoint.traccar_device_id)!==String(deviceId)||
       String(checkpoint.context_version)!==String(contextVersion)||checkpoint.mapping_fingerprint!==mappingFingerprint||
       !(checkpoint.fix_time instanceof Date)||!(checkpoint.observed_at instanceof Date)||
       +checkpoint.fix_time!==+checkpoint.observed_at)throw new AdaptiveRecoveryUnavailableError('Unverified checkpoint anchor');
    if(history.some(p=>String(p.deviceId)!==String(deviceId)||!Number.isFinite(Date.parse(p.fixTime))))throw new AdaptiveRecoveryUnavailableError('Ambiguous Traccar history');
    const anchor=history.find(p=>String(p.id)===String(checkpoint.traccar_position_id)&&
        String(p.deviceId)===String(deviceId)&&Date.parse(p.fixTime)===+checkpoint.fix_time);
    if(!anchor)throw new AdaptiveRecoveryUnavailableError('Traccar history has no matching checkpoint anchor');
    const tail=history.filter(p=>Date.parse(p.fixTime)>+checkpoint.observed_at);
    if(tail.length>120)throw new AdaptiveRecoveryUnavailableError('Checkpoint tail exceeds bounded recovery');
    const seen=new Set(), times=new Set();
    for(const p of tail){
        const fix=Date.parse(p.fixTime),server=Date.parse(p.serverTime);
        if(String(p.deviceId)!==String(deviceId)||!p.valid||!Number.isFinite(fix)||!Number.isFinite(server)||
            server<fix||server-fix>30000||seen.has(p.id)||times.has(fix)||
            !Number.isFinite(p.latitude)||Math.abs(p.latitude)>90||
            !Number.isFinite(p.longitude)||Math.abs(p.longitude)>180)throw new AdaptiveRecoveryUnavailableError('Ambiguous Traccar checkpoint tail');
        seen.add(p.id);times.add(fix);
    }
    return tail.sort((a,b)=>Date.parse(a.fixTime)-Date.parse(b.fixTime));
}

/** Candidate replay of a known, routine tail. A required event is different
 * from a routine hot state and must be persisted via the audited full replay
 * path; never silently mark it recovered here. */
export async function replayRoutineTail(checkpoint, tail, distanceFor) {
    const result=await replayValidatedTail(checkpoint,tail,distanceFor,{allowHistoricalEvents:false});
    return result.next;
}

export async function replayValidatedTail(checkpoint,tail,distanceFor,{allowHistoricalEvents=false}={}) {
    const next=structuredClone(checkpoint), events=[];
    let sequence=0;
    for(const position of tail){
        sequence++;
        const fix=new Date(position.fixTime), now=new Date(position.serverTime);
        const previous=next.fix_time;
        if(!(previous instanceof Date)||+fix-+previous>30000)throw new AdaptiveRecoveryUnavailableError('Gap in adaptive checkpoint tail');
        const verdict=await distanceFor(position);
        if(!verdict||!Number.isFinite(verdict.distanceM)||typeof verdict.inside!=='boolean')
            throw new AdaptiveRecoveryUnavailableError('Unverified route geometry');
        const transition=applyQualifyingFix(next,{inside:verdict.inside,distanceM:verdict.distanceM,
            continuous:true,fixTime:fix,now});
        if(transition){
            if(!allowHistoricalEvents)throw new AdaptiveRecoveryUnavailableError('Checkpoint tail contains an uncommitted compliance event');
            if(!Number.isInteger(verdict.corridorM))throw new AdaptiveRecoveryUnavailableError('Unverified compliance event corridor');
            events.push({...transition,sequence,fixTime:fix,positionId:String(position.id),
                distanceM:verdict.distanceM,corridorM:verdict.corridorM});
        }
        if(!allowHistoricalEvents&&(next.route_compliance!==checkpoint.route_compliance||next.reentry_required!==checkpoint.reentry_required))
            throw new AdaptiveRecoveryUnavailableError('Checkpoint tail contains a material transition');
        Object.assign(next,{traccar_position_id:String(position.id),fix_time:fix,device_time:new Date(position.deviceTime),
            server_time:now,latitude:position.latitude,longitude:position.longitude,
            speed_kph:position.speed*1.852,heading:position.course===360?0:position.course,
            last_successful_update_at:now,fresh_until:new Date(+fix+30000),observed_at:fix,received_at:now,
            motion_status:typeof position.motion==='boolean'?(position.motion?'MOVING':'STOPPED'):'UNKNOWN'});
        if(next.motion_status!==checkpoint.motion_status||!Number.isFinite(+next.device_time)||
            !Number.isFinite(next.speed_kph)||next.speed_kph<0||next.speed_kph>300||
            !Number.isFinite(next.heading)||next.heading<0||next.heading>=360)
            throw new AdaptiveRecoveryUnavailableError('Checkpoint tail contains unverifiable motion or time');
    }
    return {next,events};
}
