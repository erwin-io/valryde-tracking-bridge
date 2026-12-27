import { latLngToCell } from 'h3-js';

// Private projection only; durable state and authoritative business gates remain
// PostgreSQL until the reduced-checkpoint cutover has independent acceptance.
const prefix = 'valryde:tracking:v1';
const script = `
local function gt(a,b)
  if string.len(a) ~= string.len(b) then return string.len(a) > string.len(b) end
  return a > b
end
local oldFence = redis.call('HGET', KEYS[1], 'fence')
local oldRev = redis.call('HGET', KEYS[1], 'revision')
if oldFence and (gt(oldFence, ARGV[1]) or (oldFence == ARGV[1] and not gt(ARGV[2],oldRev))) then return 0 end
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2])/1000)
local ttl = tonumber(ARGV[5]) - now
redis.call('HSET', KEYS[1], 'fence', ARGV[1], 'revision', ARGV[2])
redis.call('PEXPIRE', KEYS[1], 86400000)
if ttl > 0 then
  redis.call('SET', KEYS[2], ARGV[3], 'PX', ttl)
else
  redis.call('DEL', KEYS[2])
end
redis.call('PUBLISH', ARGV[4], ARGV[3])
return 1
`;
const decimal = /^[1-9][0-9]*$/;
const asIso = value => value == null ? null : new Date(value).toISOString();

export function projectionOf(jeepneyId, next, lease, revision, corridorM, routeCorridorM=corridorM) {
  const fresh = next.location_status === 'FRESH' && next.tracker_status === 'ONLINE' &&
    next.latitude !== null && next.longitude !== null && next.fix_time !== null &&
    next.fresh_until !== null;
  return {schemaVersion:1, jeepneyId, writerFence:String(lease.fence), revision:String(revision),
    contextVersion:String(next.context_version), routeId:next.route_id??null, directionId:fresh && next.route_resolution==='RESOLVED' ? next.route_direction_id : null,
    routeCompliance:next.route_compliance, trackerStatus:next.tracker_status,
    motionStatus:next.motion_status, distanceM:next.distance_m,
    commuterEligible:fresh && next.route_resolution==='RESOLVED' && next.route_compliance==='ON_ROUTE' &&
      Number.isFinite(next.distance_m) && Number.isFinite(corridorM) && next.distance_m<=corridorM,
    routeCorridorEligible:fresh && next.route_id!=null && ['RESOLVED','AMBIGUOUS'].includes(next.route_resolution) &&
      next.route_compliance!=='OFF_ROUTE' && !next.reentry_required && Number.isFinite(next.distance_m) &&
      Number.isFinite(routeCorridorM) && next.distance_m<=routeCorridorM,
    position:fresh ? {latitude:next.latitude,longitude:next.longitude,heading:next.heading,
      speedKph:next.speed_kph,fixTime:asIso(next.fix_time)} : null,
    availableUntil:fresh ? asIso(next.fresh_until) : null,
    cell:fresh ? latLngToCell(next.latitude,next.longitude,7) : null};
}

export function createLiveProjection(client) {
  return async record => {
    if (!decimal.test(record.writerFence) || !decimal.test(record.revision)) throw new Error('Invalid live state version');
    // Store only fresh state; tombstones are sent privately and leave a version fence.
    const expiry=record.availableUntil === null ? 0 : Date.parse(record.availableUntil);
    if (!Number.isFinite(expiry)) throw new Error('Invalid live state expiry');
    const key=prefix+':vehicle:{'+record.jeepneyId+'}';
    return client.eval(script,{keys:[key+':version',key+':latest'],
      arguments:[record.writerFence,record.revision,JSON.stringify(record),prefix+':updates',String(expiry)]});
  };
}

export { validateRedisUrl } from './redis-config.js';
