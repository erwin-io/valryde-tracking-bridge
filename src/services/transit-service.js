// Canonical route assignment, with all current active direction geometry.
import { ApiError } from '../lib/api-error.js';
export class TransitService {
    constructor(pool) { this.pool = pool; }
    async resolveEffectiveRouteDirection(jeepneyId, executor = this.pool, point = null) {
        const {rows} = await executor.query(`WITH direct AS (
            SELECT * FROM vehicle_route_assignments WHERE jeepney_id=$1 AND active_to IS NULL
        ), inherited AS (
            SELECT a.* FROM fleet_group_jeepneys m JOIN vehicle_route_assignments a
              ON a.group_id=m.group_id AND a.active_to IS NULL WHERE m.jeepney_id=$1
        ), chosen AS (
            SELECT d.*, 'DIRECT' AS source FROM direct d
            UNION ALL SELECT i.*, 'GROUP' AS source FROM inherited i WHERE NOT EXISTS (SELECT 1 FROM direct)
        )
        SELECT c.id AS assignment_id,c.group_id,c.active_from,c.source,c.route_id,r.status AS route_status,
          rd.id,rd.direction_label,rd.origin_name,rd.destination_name,ST_AsGeoJSON(rd.geometry)::json AS geometry,
          rd.corridor_m,rd.status,
          CASE WHEN $2::float8 IS NOT NULL AND rd.id IS NOT NULL
            THEN ST_Distance(ST_SetSRID(ST_MakePoint($2,$3),4326)::geography,rd.geometry::geography,true) END AS distance_m,
          CASE WHEN $2::float8 IS NOT NULL AND rd.id IS NOT NULL
            THEN ST_DWithin(ST_SetSRID(ST_MakePoint($2,$3),4326)::geography,rd.geometry::geography,rd.corridor_m,true) END AS inside
        FROM chosen c JOIN transit_routes r ON r.id=c.route_id
        LEFT JOIN route_directions rd ON rd.route_id=r.id AND rd.status='ACTIVE' ORDER BY c.id,rd.id`,[jeepneyId,point?.longitude??null,point?.latitude??null]);
        const first=rows[0];
        if(!first) return null;
        if(rows.some(row=>row.assignment_id!==first.assignment_id))
            throw new ApiError(409,'ROUTE_ASSIGNMENT_CONFLICT','Jeepney inherits more than one active fleet-group route');
        return {source:first.source,assignmentId:first.assignment_id,groupId:first.group_id,activeFrom:first.active_from,
          routeId:first.route_id,routeStatus:first.route_status,directions:rows.filter(row=>row.id!==null).map(row=>({
            id:row.id,routeId:row.route_id,directionLabel:row.direction_label,originName:row.origin_name,
            destinationName:row.destination_name,geometry:row.geometry,corridorM:row.corridor_m,status:row.status,
          })),evidence:point?rows.filter(row=>row.id!==null).map(row=>({id:row.id,distance_m:row.distance_m,inside:row.inside,corridor_m:row.corridor_m})):[]};
    }
}
