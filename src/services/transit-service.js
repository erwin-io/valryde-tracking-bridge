// Read-only effective route resolution, extracted from valryde-api 7f05978af2d8593e205ef1cf12e3f9bc65b1417e.
import { ApiError } from '../lib/api-error.js';
export class TransitService {
    constructor(pool) { this.pool = pool; }
    async resolveEffectiveRouteDirection(jeepneyId, executor = this.pool) {
        const result = await executor.query(`WITH ${effectiveRouteDecisions('jeepney.id = $1')}
       SELECT decision.source AS decision_source, assignment.id AS assignment_id,
         assignment.group_id AS assignment_group_id, assignment.active_from AS assignment_active_from,
         rd.id, rd.route_id, rd.direction_label, rd.origin_name, rd.destination_name,
         ST_AsGeoJSON(rd.geometry)::json AS geometry, rd.corridor_m, rd.status,
         rd.created_at, rd.updated_at
       FROM effective_route_decisions decision
       LEFT JOIN vehicle_route_assignments assignment ON assignment.id = decision.assignment_id
       LEFT JOIN route_directions rd ON rd.id = assignment.route_direction_id`, [jeepneyId]);
        const row = result.rows[0];
        if (row?.decision_source === 'CONFLICT') {
            throw new ApiError(409, 'ROUTE_ASSIGNMENT_CONFLICT', 'Jeepney inherits more than one active fleet-group route');
        }
        if (row === undefined || row.decision_source === null)
            return null;
        return mapEffectiveRoute(row, row.decision_source);
    }
}
function effectiveRouteDecisions(jeepneyScope) {
    return `scoped_jeepneys AS (
    SELECT jeepney.id, jeepney.plate_no FROM jeepneys jeepney WHERE ${jeepneyScope}
  ),
  direct_active AS (
    SELECT assignment.id, assignment.jeepney_id, assignment.route_direction_id
    FROM vehicle_route_assignments assignment
    JOIN scoped_jeepneys scoped ON scoped.id = assignment.jeepney_id
    WHERE assignment.active_to IS NULL
  ),
  group_active AS (
    SELECT membership.jeepney_id,
      (array_agg(assignment.id ORDER BY assignment.active_from DESC, assignment.id))[1] AS assignment_id,
      (array_agg(assignment.group_id ORDER BY assignment.active_from DESC, assignment.id))[1] AS group_id,
      (array_agg(assignment.route_direction_id ORDER BY assignment.active_from DESC, assignment.id))[1]
        AS route_direction_id,
      array_agg(assignment.route_direction_id) AS route_direction_ids,
      count(*) AS assignment_count
    FROM scoped_jeepneys scoped
    JOIN fleet_group_jeepneys membership ON membership.jeepney_id = scoped.id
    JOIN vehicle_route_assignments assignment
      ON assignment.group_id = membership.group_id AND assignment.active_to IS NULL
    GROUP BY membership.jeepney_id
  ),
  effective_route_decisions AS (
    SELECT scoped.id AS jeepney_id, scoped.plate_no,
      CASE
        WHEN direct.id IS NOT NULL THEN 'DIRECT'
        WHEN inherited.assignment_count = 1 THEN 'GROUP'
        WHEN inherited.assignment_count > 1 THEN 'CONFLICT'
      END AS source,
      CASE
        WHEN direct.id IS NOT NULL THEN direct.id
        WHEN inherited.assignment_count = 1 THEN inherited.assignment_id
      END AS assignment_id,
      CASE WHEN direct.id IS NULL AND inherited.assignment_count = 1 THEN inherited.group_id END AS group_id,
      CASE
        WHEN direct.id IS NOT NULL THEN direct.route_direction_id
        WHEN inherited.assignment_count = 1 THEN inherited.route_direction_id
      END AS route_direction_id,
      CASE WHEN direct.id IS NULL THEN inherited.route_direction_ids END AS inherited_direction_ids
    FROM scoped_jeepneys scoped
    LEFT JOIN direct_active direct ON direct.jeepney_id = scoped.id
    LEFT JOIN group_active inherited ON inherited.jeepney_id = scoped.id
  )`;
}
function mapDirection(row) {
    return {
        id: row.id,
        routeId: row.route_id,
        directionLabel: row.direction_label,
        originName: row.origin_name,
        destinationName: row.destination_name,
        geometry: row.geometry,
        corridorM: row.corridor_m,
        status: row.status,
        createdAt: row.created_at,
        updatedAt: row.updated_at,
    };
}
function mapEffectiveRoute(row, source) {
    return {
        source,
        assignmentId: row.assignment_id,
        groupId: row.assignment_group_id,
        activeFrom: row.assignment_active_from,
        direction: mapDirection(row),
    };
}
