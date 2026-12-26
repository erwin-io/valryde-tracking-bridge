# Adaptive tracking checkpoint cutover — implementation gates (22 December 2026)
Status: explicit deployment-capable adaptive mode; enabling it is a separate deployment step.

Set BRIDGE_CHECKPOINT_MODE=adaptive with a verified ready BRIDGE_REDIS_URL and the existing API/Gateway live overlay. Optional BRIDGE_POSITION_WINDOW_MS=15 combines distinct-device routine fixes; status/event/invalid and same-device frames are barriers. Health reports checkpointMode, recoveryReady, checkpointCommits, acknowledgedStates, and recoveryGaps. No change to actual service is made by editing this repository. Routine updates still do SQL authorization, context, lease and PostGIS reads; write-count reduction is not a six-fold compute-cost guarantee.

## Existing reader and event contracts
- Traccar is the full raw telemetry/history authority. The API tracking-history
  service resolves current approved mapping and reads Traccar history/events
  directly; thinning app checkpoints must not thin Traccar history.
- Existing mobile tracking reads enforce active route, mapping identity,
  approval, context version, live writer fence and 30-second freshness with
  PostgreSQL joins. Existing Admin reads also derive current/last-known state,
  status, compliance, map filters and reports from the same live SQL row.
- Existing Bridge compliance state machine counts **each accepted fix**:
  three outside or 30-second excursion, two consecutive inside for re-entry.
  A database revision plus event transition is atomic today. It is not safe
  to simply omit five out of six calls to TrackingStateWriter.apply: this
  would change route deviation thresholds and stale/last-known behavior.
- Existing SQL revision triggers serve legacy Admin and compatibility sockets;
  those cannot remain the only cross-instance delivery source after cutover.

## New design and required implementation sequence
1. Private writer shadow (implemented): actual Traccar-normalized mapped fixes
   still commit SQL; sanitized versioned Redis state + H3 cell, TTL, tombstone
   and after-commit event. Redis shadow failure is observable and does not
   roll back a committed business transition. No raw provider IDs in feed.
2. Shared gateway (candidate implemented): subscribe before scan, compare
   fence/revision, one route/H3 index per worker, exact radius; overlay only
   current authorized scope with matching generation and original SQL lease
   expiry. Revocation/reconnect still use actual scoped REST. Keep old WSS
   contract for non-adaptive clients until all readers migrate.
3. Private **entitlement** reads (candidate implemented; injection-only): independent of checkpoint freshness:
   business route/fleet/role membership, actual mapping/context generation,
   current writer fence and lease expiry, eligible vehicle IDs. The current
   public snapshot contracts remain stable while their implementation changes.
   Redis GET/MGET only eligible IDs; no public raw IDs or viewer coordinates.
   Compare context and fence and actual fix timestamp. Admin must still list
   authorized vehicles with explicit LAST_KNOWN/NONE when Redis fails; mobile
   marks scope unavailable and never promotes a durable checkpoint to live.
   Preserve events, reports and private fleet scope; no per-fix DB read.
4. Bridge hot-state transaction boundary (restricted uninterrupted-lease loopback candidate implemented); recovery protocol remains open.
   Carry complete private machine state (fix ordering, revision, status,
   mapping generation, consecutive-inside/outside, outstanding latch).
   Fenced writer lease and mapping/context revalidation are mandatory. Stage
   each proposed next state during the current observation; do not expose a
   state before authorization and durable-event requirements complete.
   For routine fixes, atomically publish/store the new hot revision; only
   commit a durable checkpoint when checkpointRequired decides true based on
   last *acknowledged* checkpoint. For event transitions, persist checkpoint
   and event in the same PostgreSQL transaction; then publish the committed
   hot revision. A Redis failure must not acknowledge unpublished routine
   state, skip critical event persistence or claim a stale checkpoint live.
5. Recovery (bounded unchanged-generation actual restart and audited raw event tail candidate implemented): before marking a new fence RUNNING, read authorized durable
   checkpoints and retrieve Traccar retained raw fixes after each checkpoint,
   in stable fix-time/provider-position order. Reevaluate each accepted sample
   with original source chronology and reject pre-mapping/pre-context fixes.
   Reconstruct counters/status, never synthesize missing samples. Recover
   durable events exactly once using a stable dedup key including vehicle,
   mapping/context, Traccar position identity and event type (new additive
   migration/constraint necessary before mode activation, with historic event
   compatibility tests). Rebuild Redis latest atomically under the new writer
   fence, then make scopes available. If history is missing or the mapping
   generation changed, remain UNKNOWN until sufficient real fixes reconcile.
6. Verify parity with the current every-fix writer for every movement scenario,
   including boundary, stale state, clock skew, duplicate/future fixes, remap,
   context changes, delayed commit, Redis outage/restart, bridge half-written
   event and writer takeover. Only activate checkpoint mode when all current
   readers and restart recovery pass. Keep a rollback switch; rebuild latest
   SQL rows from verified full hot state/Traccar before returning to legacy
   reads. No irreversible schema or production rollout during development.

The checkpoint policy, transactional ledger, injected writer and reader overlays, actual PostgreSQL reduced-write and compliance transition tests, and bounded real Traccar-to-client smoke are implemented. The default remains every-fix unless an operator explicitly enables adaptive mode. Actual routine new-fence restart from authenticated Traccar raw history and audited event replay/dedup tests passed. Ambiguous/missing history and unverifiable provider status/material changes fail closed. Comprehensive recovery and generation-handoff parity remain production prerequisites. This avoids app state regression, silent compliance event loss
or misrepresenting cost savings.

## Per-device recovery gap

An unavailable or unverifiable bounded tail resets only that tracker to UNKNOWN, preserving previously committed events and a same-identity last measured point/watermark/latch. A genuine subsequent qualifying fix can rebuild state; missing telemetry or deviation events are not synthesized. Gaps are counted in local health and sanitized logs. A Redis/SQL/fence failure still stops acknowledgement, triggers a reconnect and requires a reconciled fence before RUNNING. Redis loses fresh keys by real 30-second TTL or explicit tombstone; a cold/old durable checkpoint is not live.

Rollback: after adaptive is used, do not abruptly switch back to every-fix from a possibly older checkpoint. First verify current provider reconciliation in adaptive mode, then stop safely; a controlled full checkpoint flush or confirmed recovered checkpoint is required before legacy reader fallback.

### Route-level assignment (API migration 016 required)

Assignments name the permanent route. The writer reads only that route's active
materialized plan directions under the existing tracking-context lock. A
measured direction is selected from local segment tangent, measured heading,
continuous displacement and corridor proximity; shared/ambiguous paths and
terminal turns are not resolved by assignment order. Current unresolved
positions remain private to authorized fleet/administrative readers; commuter
eligibility requires a resolved active direction and on-route evidence.
A current accepted fix outside every active direction corridor by at least
12 additional metres can start a route-wide deviation debounce, with nullable
observed direction; recorded events retain canonical route identity. Geometry
verdicts are exact PostGIS geography calculations in the existing one
assigned-route geometry query. Direction/route changes remain material
checkpoints, and adaptive replay fails closed on unverifiable direction
transitions. Deploy only after migration 016; pin CI schema checkout to the
actual published API migration commit.
