// Resolve actual travel direction, never the stored historical assignment direction.
// Local tangent projection is only evidence selection; authoritative compliance uses PostGIS.
const rad=Math.PI/180;
const angle=(a,b)=>Math.abs(((a-b+540)%360)-180);
function segmentEvidence(direction, fix) {
    const points=direction.geometry?.coordinates;
    if(!Array.isArray(points)||points.length<2)return null;
    const scale=111195, xScale=scale*Math.cos(fix.latitude*rad);
    const candidates=[];
    for(let i=1;i<points.length;i++){
        const a=points[i-1],b=points[i];
        const ax=(a[0]-fix.longitude)*xScale,ay=(a[1]-fix.latitude)*scale;
        const dx=(b[0]-a[0])*xScale,dy=(b[1]-a[1])*scale;
        const length=dx*dx+dy*dy;
        if(!Number.isFinite(length)||length<1)continue;
        const t=Math.max(0,Math.min(1,-(ax*dx+ay*dy)/length));
        candidates.push({distance:Math.hypot(ax+t*dx,ay+t*dy),bearing:(Math.atan2(dx,dy)/rad+360)%360});
    }
    if(!candidates.length)return null;
    const nearest=candidates.reduce((best,c)=>c.distance<best.distance?c:best);
    // Multiple adjacent/overlapping or turning segments count as ambiguous when
    // their headings disagree materially within GPS uncertainty.
    const tangent=candidates.filter(c=>c.distance<=nearest.distance+12);
    const terminal=Math.min(...[points[0],points.at(-1)].map(p=>Math.hypot((p[0]-fix.longitude)*xScale,(p[1]-fix.latitude)*scale)))<=35;
    return {direction,distance:nearest.distance,bearings:tangent.map(c=>c.bearing),terminal};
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
    if(bearing===null||near.some(e=>e.terminal))return null;
    const matched=near.filter(e=>e.bearings.every(b=>angle(b,bearing)<=55));
    // Reject close runner-up evidence and opposing tangents at turnarounds.
    if(matched.length!==1||near.some(e=>e!==matched[0]&&e.bearings.some(b=>angle(b,bearing)<=80)))return null;
    return matched[0].direction;
}
