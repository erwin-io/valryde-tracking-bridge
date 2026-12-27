// Resolve actual travel direction, never the stored historical assignment direction.
// Local tangent projection is only evidence selection; authoritative compliance uses PostGIS.
const rad=Math.PI/180;
const angle=(a,b)=>Math.abs(((a-b+540)%360)-180);
function segmentEvidence(direction, fix) {
    const points=direction.geometry?.coordinates;
    if(!Array.isArray(points)||points.length<2)return null;
    const scale=111195, xScale=scale*Math.cos(fix.latitude*rad);
    const candidates=[];
    let progress=0;
    for(let i=1;i<points.length;i++){
        const a=points[i-1],b=points[i];
        const ax=(a[0]-fix.longitude)*xScale,ay=(a[1]-fix.latitude)*scale;
        const dx=(b[0]-a[0])*xScale,dy=(b[1]-a[1])*scale;
        const length=dx*dx+dy*dy;
        if(!Number.isFinite(length)||length<1)continue;
        const meters=Math.sqrt(length);
        const t=Math.max(0,Math.min(1,-(ax*dx+ay*dy)/length));
        candidates.push({distance:Math.hypot(ax+t*dx,ay+t*dy),bearing:(Math.atan2(dx,dy)/rad+360)%360,progress:progress+t*meters});
        progress+=meters;
    }
    if(!candidates.length)return null;
    const nearest=candidates.reduce((best,c)=>c.distance<best.distance?c:best);
    // Multiple adjacent/overlapping or turning segments count as ambiguous when
    // their headings disagree materially within GPS uncertainty.
    const tangent=candidates.filter(c=>c.distance<=nearest.distance+12);
    const terminal=Math.min(...[points[0],points.at(-1)].map(p=>Math.hypot((p[0]-fix.longitude)*xScale,(p[1]-fix.latitude)*scale)))<=35;
    return {direction,distance:nearest.distance,bearings:tangent.map(c=>c.bearing),progress:tangent.map(c=>c.progress),terminal};
}
function motionBearing(fix,prior) {
    if(fix.motion===false||fix.speedKph<5)return null;
    let observed=null;
    if(prior&&Number.isFinite(prior.latitude)&&Number.isFinite(prior.longitude)){
        const dx=(fix.longitude-prior.longitude)*111195*Math.cos(fix.latitude*rad);
        const dy=(fix.latitude-prior.latitude)*111195;
        if(Math.hypot(dx,dy)>=12)observed=(Math.atan2(dx,dy)/rad+360)%360;
    }
    const reported=Number.isFinite(fix.heading)?fix.heading:null;
    if(observed!==null&&reported!==null&&angle(observed,reported)>60)return null;
    return observed??reported;
}
// When a continuous, previously confirmed trip crosses a sharp bend, the
// straight line between two measured fixes is not the road tangent. Accept
// ordered progress only when *all* plausible projections advance on that
// direction and no other direction has plausible forward progress. Never
// carry a direction through a terminal, a stationary fix, or ambiguous loops.
function confirmOrderedProgress(near,fix,prior){
    // Stationary GPS jitter is not evidence of a moving vehicle.
    if(fix.motion===false||!Number.isFinite(fix.speedKph)||fix.speedKph<5)return null;
    if(!prior?.route_direction_id||!Number.isFinite(prior.latitude)||!Number.isFinite(prior.longitude)||near.some(e=>e.terminal))return null;
    const displacement=Math.hypot((fix.latitude-prior.latitude)*111195,(fix.longitude-prior.longitude)*111195*Math.cos(fix.latitude*rad));
    if(displacement<12)return null;
    const progress=near.map(current=>{
        const previous=segmentEvidence(current.direction,prior);
        if(!previous||previous.terminal||previous.distance>20||current.distance>20)return null;
        const differences=current.progress.flatMap(a=>previous.progress.map(b=>a-b));
        return {current,allForward:differences.every(d=>d>=12&&d<=300),couldForward:differences.some(d=>d>=12&&d<=300)};
    }).filter(Boolean);
    const confirmed=progress.find(p=>p.current.direction.id===prior.route_direction_id&&p.allForward);
    if(!confirmed||progress.some(p=>p!==confirmed&&p.couldForward))return null;
    return confirmed.current.direction;
}
export function resolveObservedDirection(directions,fix,prior=null){
    const evidence=directions.map(direction=>segmentEvidence(direction,fix)).filter(Boolean);
    const near=evidence.filter(e=>e.distance<=e.direction.corridorM);
    const bearing=motionBearing(fix,prior);
    if(near.length===0){
        // Maintain a continuous known trip through an off-corridor deviation;
        // absence of a nearby candidate cannot establish a new direction.
        return prior?.route_direction_id?directions.find(d=>d.id===prior.route_direction_id)??null:null;
    }
    if(near.length===1){
        const only=near[0];
        if(bearing===null)return only.direction;
        return only.bearings.some(b=>angle(b,bearing)<=55)?only.direction:null;
    }
    if(near.some(e=>e.terminal))return null;
    if(bearing===null)return confirmOrderedProgress(near,fix,prior);
    const matched=near.filter(e=>e.bearings.every(b=>angle(b,bearing)<=55));
    // Reject close runner-up evidence and opposing tangents at turnarounds.
    if(matched.length!==1||near.some(e=>e!==matched[0]&&e.bearings.some(b=>angle(b,bearing)<=80)))return confirmOrderedProgress(near,fix,prior);
    return matched[0].direction;
}
