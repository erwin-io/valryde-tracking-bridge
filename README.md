# VALRYDE Tracking Bridge

A standalone Node.js worker that reads Traccar's authenticated WebSocket and REST snapshots, validates GPS observations, and optionally writes tracking state to VALRYDE PostgreSQL/PostGIS. It does not run on Vercel, call Fastify per fix, or serve commuter traffic.

## Run

Use Node 22.12+ or 24. Run `npm ci` and copy `.env.example` to `.env`. Set the dedicated read-only Traccar account and `VALRYDE_DATABASE_URL` for the VALRYDE application database. They are separate connections. On the Traccar host the provider connection can be loopback; remote Traccar requires HTTPS.

Run migrations in [valryde-api](https://github.com/erwin-io/valryde-api) against the intended application database, and provision the restricted writer login using its `db/grants/tracking_bridge_role.sql`. Never point the worker at Traccar’s database. The API remains the migration owner.

- `npm start`: durable worker. Requires Postgres, the tracking schema, and the writer lease before listening to Traccar. Startup fails if any are unavailable. Later, while the database lease is lost, loopback health reports not ready. The default health port is 8091; `BRIDGE_HEALTH_PORT=0` disables the endpoint.
- `npm run start:diagnostic`: explicit log-only worker, no Postgres connection or writes. If you enable its health port, the response identifies diagnostic mode.

## Correctness and load

- Ordering, replay protection, lease fencing, route compliance and freshness were carried over from API revision `7f05978af2d8593e205ef1cf12e3f9bc65b1417e`.
- The optional short position window combines ordinary single-device frames across distinct devices. Each transaction holds at most 16 positions. Up to four transaction lanes are opt-in; the next set waits for all in-flight transactions, and the same device never appears in parallel lanes. Same-device frames, invalid fixes and packets containing status or events act as barriers. No distance filter; no confirmed stop or route transition is dropped to save writes.
- PostgreSQL shares advisory lock order and the mapping/route-context contract with the API. A writer acknowledges results only after commit; a failed write triggers reconnect reconciliation. This recovers the current position, not a guaranteed replay of all missed historical observations.
- This reduces transaction and mapping-query overhead. It does not skip the compliance check for valid fixes, change the 30-second freshness rule, or implement client push.
- `BRIDGE_POSITION_WINDOW_MS=0` and `BRIDGE_WRITE_LANES=1` are the conservative defaults. Test the window and load on isolated infrastructure first. Do not treat a local replay as a production throughput rating.

## Verify

Run `npm test` for local behavior and wire tests. The PostGIS suite runs only when `TEST_DATABASE_URL` points to a disposable **loopback** database named **valryde_test** with the API migrations applied. Run `npm run test:db` for that focused suite. Never run it against a shared or production DB. Tests cover batches, lease rejection, duplicate and stale samples, route compliance, and WebSocket reconnect to durable state without Fastify.

## Synthetic write replay

On a freshly migrated, disposable loopback database named `valryde_test`, set
`REPLAY_WRITE_LANES` to 1–4 and run
`CONFIRM_DISPOSABLE_REPLAY=yes node scripts/replay-5000.js` with `TEST_DATABASE_URL`.
It creates 5,000 synthetic vehicles and offers one fix each at 1,000 fixes/s to the production SQL writer. It reports completions and scheduled-to-commit lag. Discard the test database afterward. This isolates the database path and excludes actual tracker transport and client delivery.

## Deploy and roll back

Use a separately supervised process, a release pinned by commit, and a restricted database role. No change to the API deployment is needed to restart the bridge. Keep the old version available until validation passes; stop its writer and release the lease before allowing a replacement to write. On rollback reverse that order and reconcile from Traccar. A production cutover is an explicit operational step, not a side effect of importing or cloning this repo.

## Initial validation (2026-12-20, Philippine time)

Functional staging used a loopback Traccar test double over real HTTP and
WebSocket and a disposable PostgreSQL 17 / PostGIS 3.5 database. It saved
positions for distinct mapped jeepneys, reconnected, reconciled the newest fix,
and rejected an older fix. No production tracker, database, or host was used.

The local 5,000-vehicle SQL replay offered 1,000 fixes/s: one lane committed
266 fixes/s with roughly 13.1 s p95 scheduled-to-commit lag. Four lanes committed
all 5,000 fixes in 5.12 s (977 fixes/s including the final drain), with 326 ms
p95 lag and 126 ms final drain after the last batch's scheduled time. This is one
short run against loopback PostGIS, not sustained capacity, reconnect-burst,
wide-area database, live Traccar, or map-delivery acceptance.

There is no silent dropping of intermediate qualifying fixes. A future
time-throttled latest-location projection needs its own parity tests because
subsampling fixes before compliance evaluation changes the off-route behavior.

## Realtime boundary

The Tracking Bridge only ingests Traccar's private WebSocket/REST stream and commits
authorized application tracking state. It has no client transport or provider
credentials. The separate VALRYDE API WebSocket gateway detects committed
`vehicle_latest_states` revisions and authorized clients reconcile via REST.
A gateway outage therefore does not affect the Bridge writer lease or GPS commits.

## Optional adaptive live-store shadow (development slice)
Set `BRIDGE_REDIS_URL` to a private verified-TLS Redis URL or loopback URL in
disposable development only. The fenced SQL writer remains unchanged in
authority, frequency, compliance evaluation, and event persistence. After a
material state commit, it publishes a private sanitized vehicle projection
with fence, revision, context, route, measured telemetry and resolution-7 H3
candidate cell. Redis commits the latest key and publish together, compares
decimal-string versions without floating-point truncation, expires live
state at the actual fix's expiry and removes the latest key on tombstones.
The optional shadow's failure does not roll back durable SQL updates. It is
not a production read authority or the reduced-checkpoint writer yet; the
remaining changes require a safe rebuild/recovery and lease/context
validation across the gateway. Never expose the private Redis channel.

### Reduced-checkpoint candidate (loopback integration only)
An injected adaptive writer mode maintains the whole accepted fix state under
an uninterrupted fence, acknowledges private live-store publication, and
persists first/periodic/material checkpoints and significant compliance
events. It rejects any unacknowledged live write and restart requiring tail
recovery. It is deliberately not a production configuration. The explicit
`BRIDGE_ADAPTIVE_TEST_ONLY=yes` path accepts only NODE_ENV=test with loopback
`valryde_test` Postgres, Traccar and Redis; no real customer data or remote
connections. See docs-adaptive-checkpoint-cutover.md for recovery and
reader-cutover conditions.

The restricted candidate now recovers a bounded, anchored unchanged-generation
Traccar raw history tail before publishing under the replacement lease. Actual
routine restart and follow-up real fix pass. Historical compliance transitions
with verified inputs are written atomically with the recovered checkpoint;
conflicting or unverifiable history/status remains fail-closed. Production
release, long outage recovery and complete scenario/load parity are not proven.

### Windows development service (existing checkout)

Run from the existing Bridge checkout, not a second runtime folder. Install
Node 24 and supply a trusted existing NSSM executable (the script never
downloads or installs a wrapper). Fill the ignored `.env` first with a
dedicated read-only Traccar account and the intended VALRYDE database
writer connection. The Traccar database is not the VALRYDE database.

```powershell
.\scripts\deployment\Manage-BridgeService.ps1 -Action Validate
# Elevated PowerShell, install once (use your actual trusted NSSM path):
.\scripts\deployment\Manage-BridgeService.ps1 -Action Install -NssmExe C:\Tools\nssm\nssm.exe
# Thereafter, fetch/fast-forward main, install dependencies, test and restart:
.\scripts\deployment\Manage-BridgeService.ps1 -Action Update -NssmExe C:\Tools\nssm\nssm.exe
# Restart the same checkout without fetching:
.\scripts\deployment\Manage-BridgeService.ps1 -Action Restart -NssmExe C:\Tools\nssm\nssm.exe
```

The service runs Node directly from the checkout, uses Automatic startup
after health passes, and does not duplicate Traccar or PostgreSQL. Its
NetworkService identity needs read/execute access to the checkout, Node,
and the protected `.env` (grant only required access, especially to the
secret file). Keep `.env` and logs out of Git. Logs are written in ignored
`logs/` and rotated. Validate is offline; service actions additionally
make an authenticated read-only Traccar request before startup. Health
requires durable RUNNING state plus the actual writer lease, not just an
open port. No service operation applies a database migration or enables
test-only adaptive checkpoint mode.

Update refuses a dirty checkout, requires a fast-forward from main, and
tests using no shared database or Redis URL. If a new release fails readiness,
the script stops it and switches to the previous commit on the same local main checkout using `git reset --keep`
only if the working tree is still clean and the current revision is the one
this update attempted. It reinstalls dependencies and verifies rollback
health. Review the failure before updating again; never force-push rollback. Linux/Vultr and private Redis provisioning are deferred.

### Clean deploy and uninstall (Windows)

From the existing repo in an elevated PowerShell session, use:

```powershell
.\scripts\deployment\Manage-BridgeService.ps1 -Action Deploy
.\scripts\deployment\Uninstall-BridgeService.ps1
```

Deploy fetches and fast-forwards main, installs dependencies and runs safe tests, then recreates the Windows service (or installs it if absent), verifies durable health, and sets Automatic startup. It never deletes or copies the checkout, .env, logs, local Redis, Traccar or databases. A failed update restores the previous tracked-clean local main when safe; no push. Uninstall only stops and removes the exact matching service registration, works without valid app credentials, and is safe to repeat when the service is absent. The trusted NSSM wrapper stays installed for subsequent deployments. Never run Uninstall merely to verify an active deployment; use Status instead.
